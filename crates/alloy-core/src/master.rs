use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::log::log;
use anyhow::{Context, Result, anyhow, ensure};
use async_nats::{Client, Subscriber};
use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::access;
use crate::environment::hash;
use crate::protocol::{
    Engine, EnvironmentRef, HEARTBEAT_SUBJECT, Heartbeat, INLINE_LIMIT, JobRequest, JobResponse,
    PROTOCOL, RESULT_SUBJECT, Stores, WORK_SUBJECT, WorkRequest, find, from_text, get, put,
    to_text,
};
use crate::queue::{Delivery, Finished, Job, JobOptions, Output, Queue, Stored};

const LEASE_CHECK: Duration = Duration::from_secs(1);
const PENDING_CHECK: Duration = Duration::from_millis(50);
/// How many inputs are stored at the same time.
const TRANSFERS: usize = 16;
/// Workers need a moment to show up before warning that none can run a job.
const STUCK_WARNING_DELAY: Duration = Duration::from_secs(5);
const STUCK_WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// Connection to the cluster. It hands jobs to the workers that ask for them.
pub struct Cluster {
    stores: Stores,
    queue: Arc<Mutex<Queue>>,
    /// Aborted when the cluster is dropped.
    _tasks: JoinSet<()>,
}

impl Cluster {
    /// Connects with the files that `alloy-setup` created in `folder`.
    pub async fn connect(folder: &Path) -> Result<Arc<Self>> {
        let client = access::connect(folder, false).await?;
        let stores = Stores::create(&client)
            .await
            .context("this key cannot manage the cluster")?;
        let queue = Arc::new(Mutex::new(Queue::default()));

        let results = client.subscribe(RESULT_SUBJECT).await?;
        let heartbeats = client.subscribe(HEARTBEAT_SUBJECT).await?;
        let mut tasks = JoinSet::new();
        let collect = collect_results(results, client.clone(), stores.clone(), queue.clone());
        tasks.spawn(collect);
        tasks.spawn(renew_leases(heartbeats, client.clone(), queue.clone()));
        tasks.spawn(expire_leases(stores.clone(), queue.clone()));
        tasks.spawn(warn_about_stuck_jobs(queue.clone()));
        tasks.spawn(hand_out_jobs(client, queue.clone()));
        Ok(Arc::new(Self {
            stores,
            queue,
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
            timeout_ms: options.timeout.as_millis() as u64,
            lease_ms: options.lease.as_millis() as u64,
        };
        let sender = batch.sender.clone();
        Ok(Some(Job::new(request, index, sender, save_as)))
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
async fn hand_out_jobs(client: Client, queue: Arc<Mutex<Queue>>) {
    let has_pending = || queue.lock().unwrap().has_pending();
    let mut warned = HashSet::new();
    loop {
        while !has_pending() {
            tokio::time::sleep(PENDING_CHECK).await;
        }
        let group = "masters".into();
        let Ok(mut requests) = client.queue_subscribe(WORK_SUBJECT, group).await else {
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
            let Some(work) = parse::<WorkRequest>(&message.payload) else {
                continue;
            };
            // It would misread the jobs, or this master would misread its answers.
            let request = if work.protocol == PROTOCOL {
                queue.lock().unwrap().take(&work, Instant::now())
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

async fn expire_leases(stores: Stores, queue: Arc<Mutex<Queue>>) {
    loop {
        tokio::time::sleep(LEASE_CHECK).await;
        let finished = queue.lock().unwrap().expire(Instant::now());
        for job in finished {
            tokio::spawn(deliver(stores.clone(), job));
        }
    }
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

async fn collect_results(
    mut results: Subscriber,
    client: Client,
    stores: Stores,
    queue: Arc<Mutex<Queue>>,
) {
    while let Some(message) = results.next().await {
        let Some(response) = parse::<JobResponse>(&message.payload) else {
            continue;
        };
        let (mine, finished) = {
            let mut queue = queue.lock().unwrap();
            let mine = queue.has(&response.job_id);
            (mine, queue.finish(response, Instant::now()))
        };
        // The worker sends the result again until its master confirms it.
        if let (true, Some(reply)) = (mine, message.reply) {
            let _ = client.publish(reply, "".into()).await;
        }
        if let Some(job) = finished {
            tokio::spawn(deliver(stores.clone(), job));
        }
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
    if let (Some(name), Ok(data)) = (&job.save_as, &output)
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
