use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::log::log;
use anyhow::{Context, Result, anyhow, ensure};
use async_nats::jetstream::{self, kv};
use async_nats::{Client, Subscriber};
use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use serde::de::DeserializeOwned;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::access;
use crate::environment::hash;
use crate::protocol::{
    Engine, EnvironmentRef, FETCH_CHUNK, FETCH_SUBJECT, FetchReply, FetchRequest,
    HEARTBEAT_SUBJECT, Heartbeat, INLINE_LIMIT, JobRequest, JobResponse, PROTOCOL, RESULT_SUBJECT,
    Stores, WORK_SUBJECT, WorkRequest, find, from_text, get, guest_of, guest_subject, put, to_text,
};
use crate::queue::{Delivery, Finished, Job, JobOptions, Output, Queue, Stored};

const LEASE_CHECK: Duration = Duration::from_secs(1);
const PENDING_CHECK: Duration = Duration::from_millis(50);
/// How long to try to tell the workers to stop. Those that miss it notice later.
const STOP_WAIT: Duration = Duration::from_secs(1);
/// How many inputs are stored at the same time.
const TRANSFERS: usize = 16;
/// Workers need a moment to show up before warning that none can run a job.
const STUCK_WARNING_DELAY: Duration = Duration::from_secs(5);
const STUCK_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// Guests that gave a wrong result, by name. It outlives the masters.
const BANS_BUCKET: &str = "alloy-bans";

/// Connection to the cluster. It hands jobs to the workers that ask for them.
pub struct Cluster {
    stores: Stores,
    queue: Arc<Mutex<Queue>>,
    client: Client,
    runtime: Handle,
    /// Aborted when the cluster is dropped.
    _tasks: JoinSet<()>,
}

/// The script ends or needs nothing else, so the workers do not have to go on.
impl Drop for Cluster {
    fn drop(&mut self) {
        let stops = {
            let mut queue = self.queue.lock().unwrap();
            queue.stop("the master left");
            queue.stops()
        };
        if stops.is_empty() {
            return;
        }
        let tell = tell_to_stop(self.client.clone(), stops);
        // The process may end right after this, so it waits if it can.
        if Handle::try_current().is_ok() {
            self.runtime.spawn(tell);
        } else {
            self.runtime.block_on(tell);
        }
    }
}

impl Cluster {
    /// Connects with the files that `alloy-setup` created in `folder`.
    ///
    /// Another machine runs each job of a guest as well, and the outputs must be
    /// equal: another guest if there is one, and a machine of the owner for the
    /// share `check_guests` of those jobs, from 0 to 1.
    pub async fn connect(folder: &Path, check_guests: f64) -> Result<Arc<Self>> {
        ensure!(
            (0.0..=1.0).contains(&check_guests),
            "check_guests goes from 0 to 1"
        );
        let client = access::connect(folder, false).await?;
        let stores = Stores::create(&client)
            .await
            .context("this key cannot manage the cluster")?;
        let queue = Arc::new(Mutex::new(Queue::new(check_guests)));
        let bans = jetstream::new(client.clone());
        let bans = bans.create_key_value(kv::Config {
            bucket: BANS_BUCKET.into(),
            ..Default::default()
        });
        let bans = Arc::new(Bans {
            store: bans.await?,
            known: Mutex::default(),
        });

        let mut tasks = JoinSet::new();
        // Guests have subjects of their own, which say who they are.
        for guests in [false, true] {
            let subject = |subject: &str| match guests {
                true => guest_subject("*", subject),
                false => subject.to_string(),
            };
            let results = client.subscribe(subject(RESULT_SUBJECT)).await?;
            let heartbeats = client.subscribe(subject(HEARTBEAT_SUBJECT)).await?;
            let shared = (client.clone(), stores.clone(), queue.clone());
            tasks.spawn(collect_results(results, shared, bans.clone()));
            tasks.spawn(renew_leases(heartbeats, client.clone(), queue.clone()));
            let work = subject(WORK_SUBJECT);
            tasks.spawn(hand_out_jobs(
                work,
                client.clone(),
                queue.clone(),
                bans.clone(),
            ));
        }
        let fetches = client.subscribe(guest_subject("*", FETCH_SUBJECT)).await?;
        let shared = (client.clone(), stores.clone(), queue.clone());
        tasks.spawn(serve_objects(fetches, shared.clone()));
        tasks.spawn(expire_leases(shared, bans));
        tasks.spawn(warn_about_stuck_jobs(queue.clone()));
        Ok(Arc::new(Self {
            stores,
            queue,
            client,
            runtime: Handle::current(),
            _tasks: tasks,
        }))
    }

    /// Runs `module` once per input. It is a Python file, or a WebAssembly module.
    pub async fn map(
        self: &Arc<Self>,
        module: &[u8],
        inputs: &[Vec<u8>],
        options: &JobOptions,
    ) -> Result<Batch> {
        if let Some(error) = self.queue.lock().unwrap().stopped() {
            return Err(anyhow!("{error}"));
        }
        let engine = Engine::of(module);
        if engine == Engine::Wasm {
            let needs = &options.resources;
            ensure!(
                options.environment.is_none(),
                "a wasm module cannot use Python packages"
            );
            ensure!(needs.vram_mb == 0, "a wasm module cannot use the GPU");
            ensure!(needs.threads == 1, "a wasm module runs on 1 thread");
        }
        let batch_id = Uuid::new_v4();
        let module_name = format!("{batch_id}/module");
        put(&self.stores.jobs, &module_name, module).await?;
        let mut environment = None;
        if let Some(env) = &options.environment {
            let object = format!("{batch_id}/environment");
            put(&self.stores.jobs, &object, &env.bundle).await?;
            let hash = env.hash.clone();
            environment = Some(EnvironmentRef { object, hash });
        }

        let (sender, receiver) = mpsc::unbounded_channel();
        let batch = NewBatch {
            engine,
            module,
            module_name,
            environment,
            options,
            sender,
        };
        // Several at a time, since each one waits for the network. Jobs still enter
        // the queue in the order of the inputs.
        let mut inputs = inputs.iter().enumerate();
        let mut preparing = FuturesOrdered::new();
        loop {
            while preparing.len() < TRANSFERS
                && let Some((index, input)) = inputs.next()
            {
                preparing.push_back(self.prepare(&batch, index, input));
            }
            let Some(job) = preparing.next().await else {
                break;
            };
            if let Some(job) = job? {
                self.queue.lock().unwrap().push(job);
            }
        }
        drop(preparing);
        Ok(Batch {
            _cluster: self.clone(),
            receiver,
            ready: BTreeMap::new(),
            next: 0,
            worker: None,
        })
    }
}

/// What the jobs of a `map` call have in common.
struct NewBatch<'a> {
    engine: Engine,
    module: &'a [u8],
    module_name: String,
    environment: Option<EnvironmentRef>,
    options: &'a JobOptions,
    sender: mpsc::UnboundedSender<Delivery>,
}

impl Cluster {
    /// Sends a saved output to the caller, or else creates the job of an input.
    async fn prepare(
        &self,
        batch: &NewBatch<'_>,
        index: usize,
        input: &[u8],
    ) -> Result<Option<Job>> {
        let options = batch.options;
        let save_as = options
            .resume
            .then(|| saved_name(batch.module, &batch.environment, input));
        if let Some(name) = &save_as
            && let Ok(Some(output)) = find(&self.stores.jobs, name).await
        {
            let _ = batch.sender.send((index, Ok(output), None));
            return Ok(None);
        }
        let job_id = Uuid::new_v4().to_string();
        let mut inputs = Vec::new();
        let mut inline_input = None;
        if input.len() <= INLINE_LIMIT {
            inline_input = Some(to_text(input));
        } else {
            inputs.push(format!("{job_id}/input"));
            put(&self.stores.jobs, &inputs[0], input).await?;
        }
        let request = JobRequest {
            protocol: PROTOCOL,
            job_id,
            attempt: 0,
            engine: batch.engine,
            module: batch.module_name.clone(),
            environment: batch.environment.clone(),
            inputs,
            inline_input,
            resources: options.resources,
            declared_mb: None,
            timeout_ms: options.timeout.as_millis() as u64,
            lease_ms: options.lease.as_millis() as u64,
        };
        let sender = batch.sender.clone();
        let mut job = Job::new(request, index, sender, save_as);
        job.copies = options.copies;
        Ok(Some(job))
    }
}

/// Equal jobs have the same name, whatever batch they are in.
fn saved_name(module: &[u8], environment: &Option<EnvironmentRef>, input: &[u8]) -> String {
    let environment = environment.as_ref().map_or("", |env| &env.hash);
    let parts = format!("{} {environment} {}", hash(module), hash(input));
    format!("saved/{}", hash(parts.as_bytes()))
}

/// Outputs of one `map` call, in the same order as its inputs.
pub struct Batch {
    // Keeps the cluster serving jobs while there are outputs to wait for.
    _cluster: Arc<Cluster>,
    receiver: mpsc::UnboundedReceiver<Delivery>,
    ready: BTreeMap<usize, (Output, Option<String>)>,
    next: usize,
    worker: Option<String>,
}

impl Batch {
    /// Waits for the next output, or returns `None` after the last one.
    /// Safe to cancel: no output is lost if the future is dropped.
    pub async fn next(&mut self) -> Option<Output> {
        loop {
            if let Some((output, worker)) = self.ready.remove(&self.next) {
                self.next += 1;
                self.worker = worker;
                return Some(output);
            }
            let (index, output, worker) = self.receiver.recv().await?;
            self.ready.insert(index, (output, worker));
        }
    }

    /// Name of the node that ran the job of the output returned last. `None` if
    /// that job failed, or if its output was saved by an earlier batch.
    pub fn worker(&self) -> Option<&str> {
        self.worker.as_deref()
    }
}

/// Answers the workers that ask for work, while there are jobs to give.
///
/// NATS sends each request to one master of the group, so two scripts never hand
/// two jobs to the same request. A master without pending jobs leaves the group,
/// so that the requests go to the masters that have some.
async fn hand_out_jobs(subject: String, client: Client, queue: Arc<Mutex<Queue>>, bans: Arc<Bans>) {
    let has_pending = || queue.lock().unwrap().has_pending();
    let mut warned = HashSet::new();
    loop {
        while !has_pending() {
            tokio::time::sleep(PENDING_CHECK).await;
        }
        let group = "masters".into();
        let Ok(mut requests) = client.queue_subscribe(subject.clone(), group).await else {
            tokio::time::sleep(LEASE_CHECK).await;
            continue;
        };
        let mut leaving = false;
        loop {
            // Requests that were already on their way still get an answer.
            if !leaving && !has_pending() {
                leaving = requests.drain().await.is_ok();
            }
            let message = match tokio::time::timeout(PENDING_CHECK, requests.next()).await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(_) => continue,
            };
            let Some(reply) = message.reply else { continue };
            let Some(mut work) = parse::<WorkRequest>(&message.payload) else {
                continue;
            };
            let guest = guest_of(&message.subject);
            if let Some(guest) = guest {
                name_guest(guest, &mut work.worker, &mut work.session);
            }
            let banned = match guest {
                Some(guest) => bans.has(guest).await,
                None => false,
            };
            // It would misread the jobs, or this master would misread its answers.
            let request = if banned {
                None
            } else if work.protocol == PROTOCOL {
                queue.lock().unwrap().take(&work, guest, Instant::now())
            } else {
                if warned.insert(work.session) {
                    log(format!(
                        "alloy: {} gets no jobs, because it runs another version of alloy. \
                         Use the same version on every machine",
                        work.worker
                    ));
                }
                None
            };
            let body = serde_json::to_vec(&request).expect("job requests are valid JSON");
            if let Err(error) = client.publish(reply, body.into()).await {
                log(format!("alloy: could not hand out a job: {error}"));
            }
        }
    }
}

/// Answers each heartbeat with whether the job is still wanted, so that workers
/// stop jobs that nobody waits for. Only the master of the job answers.
async fn renew_leases(mut heartbeats: Subscriber, client: Client, queue: Arc<Mutex<Queue>>) {
    while let Some(message) = heartbeats.next().await {
        let Some(heartbeat) = parse::<Heartbeat>(&message.payload) else {
            continue;
        };
        let wanted = queue.lock().unwrap().renew(&heartbeat, Instant::now());
        if let (Some(reply), Some(wanted)) = (message.reply, wanted) {
            let _ = client.publish(reply, wanted.to_string().into()).await;
        }
    }
}

async fn expire_leases(shared: Shared, bans: Arc<Bans>) {
    loop {
        tokio::time::sleep(LEASE_CHECK).await;
        // No worker can renew its lease, but the jobs go on.
        if !access::is_connected(&shared.0) {
            shared.2.lock().unwrap().hold(Instant::now());
            continue;
        }
        let (finished, caught) = {
            let mut queue = shared.2.lock().unwrap();
            (queue.expire(Instant::now()), queue.caught())
        };
        end_jobs(finished, &shared);
        punish(caught, &bans, &shared).await;
    }
}

/// Tells the workers that still run the jobs to stop, and then sends the outputs.
/// The script may end as soon as it has the last one.
fn end_jobs(finished: Vec<Finished>, (client, stores, queue): &Shared) {
    if finished.is_empty() {
        return;
    }
    let stops = queue.lock().unwrap().stops();
    let (client, stores) = (client.clone(), stores.clone());
    tokio::spawn(async move {
        tell_to_stop(client, stops).await;
        for job in finished {
            tokio::spawn(deliver(stores.clone(), job));
        }
    });
}

async fn tell_to_stop(client: Client, stops: Vec<String>) {
    if stops.is_empty() {
        return;
    }
    let tell = async {
        for subject in stops {
            let _ = client.publish(subject, "".into()).await;
        }
        let _ = client.flush().await;
    };
    let _ = tokio::time::timeout(STOP_WAIT, tell).await;
}

/// Jobs that fit nowhere stay in the queue, in case a bigger node joins.
async fn warn_about_stuck_jobs(queue: Arc<Mutex<Queue>>) {
    let mut next_warning = None;
    loop {
        tokio::time::sleep(LEASE_CHECK).await;
        let now = Instant::now();
        let Some(problem) = queue.lock().unwrap().stuck(now) else {
            next_warning = None;
            continue;
        };
        if now >= *next_warning.get_or_insert(now + STUCK_WARNING_DELAY) {
            log(format!("alloy: {problem}"));
            next_warning = Some(now + STUCK_WARNING_INTERVAL);
        }
    }
}

/// What the tasks of a master share.
type Shared = (Client, Stores, Arc<Mutex<Queue>>);

/// A guest says its own name and session, which could be those of someone else.
/// The master uses the name that NATS proves instead.
fn name_guest(guest: &str, worker: &mut String, session: &mut String) {
    *worker = guest.into();
    *session = format!("{guest} {session}");
}

/// Guests that get no more jobs from any master.
struct Bans {
    store: kv::Store,
    /// Those that the store has for sure. Nothing takes a ban back.
    known: Mutex<HashSet<String>>,
}

impl Bans {
    /// Asks the store each time, since another master may have banned the guest in the
    /// meantime. A store that does not answer counts as a ban for now, since a banned
    /// guest must not get a job.
    async fn has(&self, guest: &str) -> bool {
        if self.known.lock().unwrap().contains(guest) {
            return true;
        }
        match self.store.get(guest).await {
            Ok(None) => false,
            Ok(Some(_)) => {
                self.known.lock().unwrap().insert(guest.into());
                true
            }
            Err(_) => true,
        }
    }

    async fn add(&self, guest: &str) {
        self.known.lock().unwrap().insert(guest.into());
        if let Err(error) = self.store.put(guest, "".into()).await {
            log(format!("alloy: could not save the ban of {guest}: {error}"));
        }
    }
}

async fn collect_results(mut results: Subscriber, shared: Shared, bans: Arc<Bans>) {
    let (client, _, queue) = &shared;
    while let Some(message) = results.next().await {
        let Some(mut response) = parse::<JobResponse>(&message.payload) else {
            continue;
        };
        let guest = guest_of(&message.subject);
        if let Some(guest) = guest {
            name_guest(guest, &mut response.worker, &mut response.session);
        }
        let (mine, finished, caught) = {
            let mut queue = queue.lock().unwrap();
            let mine = queue.has(&response.job_id);
            let finished = queue.finish(response, guest, Instant::now());
            (mine, finished, queue.caught())
        };
        // The worker sends the result again until its master confirms it.
        if let (true, Some(reply)) = (mine, message.reply) {
            let _ = client.publish(reply, "".into()).await;
        }
        end_jobs(finished.into_iter().collect(), &shared);
        punish(caught, &bans, &shared).await;
    }
}

/// Bans the guests whose output differs from the one of a machine of the owner,
/// and ends every job of this master.
async fn punish(guests: Vec<String>, bans: &Bans, shared: &Shared) {
    for guest in guests {
        bans.add(&guest).await;
        // Nobody knows which of the results that it gave alone are wrong.
        let error = format!(
            "stopped: the guest {guest} gave a wrong result to a job that a machine of yours \
             ran as well. It gets no more jobs, and other results that it gave may be wrong \
             too. Take its key away on the server with: alloy-setup revoke {guest}"
        );
        log(format!("alloy: {error}"));
        let stopped = shared.2.lock().unwrap().stop(&error);
        end_jobs(stopped, shared);
    }
}

/// Gives a guest the objects of the jobs that it has, in pieces. Only the master
/// of those jobs answers.
// shortcut: one request at a time, and each one reads the whole object unless it
// is the same as the last. Read ranges from the store if guests get big inputs.
async fn serve_objects(mut requests: Subscriber, (client, stores, queue): Shared) {
    let mut last: Option<(String, Vec<u8>)> = None;
    while let Some(message) = requests.next().await {
        let (Some(guest), Some(reply)) = (guest_of(&message.subject), message.reply) else {
            continue;
        };
        let Some(request) = parse::<FetchRequest>(&message.payload) else {
            continue;
        };
        if !queue.lock().unwrap().guest_reads(guest, &request.object) {
            continue;
        }
        if last
            .as_ref()
            .is_none_or(|(name, _)| *name != request.object)
        {
            let Ok(data) = get(&stores.jobs, &request.object).await else {
                continue;
            };
            last = Some((request.object, data));
        }
        let Some((_, data)) = &last else { continue };
        let start = data.len().min(request.offset as usize);
        let end = data.len().min(start + FETCH_CHUNK);
        let body = FetchReply {
            size: data.len() as u64,
            data: to_text(&data[start..end]),
        };
        let body = serde_json::to_vec(&body).expect("replies are valid JSON");
        let _ = client.publish(reply, body.into()).await;
    }
}

/// Sends the output to the caller and deletes the objects of the job.
async fn deliver(stores: Stores, (job, result): Finished) {
    let output = match result {
        Ok(Stored::Inline(text)) => from_text(&text),
        Ok(Stored::Object(name)) => {
            let data = get(&stores.outputs, &name).await;
            // An output that could not be read stays, so that the work is not lost
            // for good. Otherwise, best effort: the store expires what is left behind.
            if data.is_ok() {
                let _ = stores.outputs.delete(name).await;
            }
            data
        }
        Err(error) => Err(anyhow!("job {} {error}", job.index)),
    };
    // What one guest alone gave may be wrong, so later batches do not reuse it.
    if let (Some(name), Ok(data), true) = (&job.save_as, &output, job.confirmed)
        && let Err(error) = put(&stores.jobs, name, data).await
    {
        log(format!(
            "alloy: could not save the output of job {}: {error}",
            job.index
        ));
    }
    // The receiver is gone if the caller stopped reading the batch.
    let _ = job.sender.send((job.index, output, job.worker));
    for name in job.request.inputs {
        let _ = stores.jobs.delete(name).await;
    }
}

fn parse<T: DeserializeOwned>(payload: &[u8]) -> Option<T> {
    serde_json::from_slice(payload)
        .inspect_err(|error| log(format!("alloy: ignoring an invalid message: {error}")))
        .ok()
}
