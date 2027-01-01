//! Asks the master for jobs that fit what this machine gives, and runs them.
//!
//! Python jobs have no sandbox: they run with the permissions of this process.
//! WebAssembly jobs run in a sandbox, inside this process.

mod config;
mod environments;
mod gpu;
mod monitor;
mod process;
mod wasm;

use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use alloy_core::access;
use alloy_core::log::log;
use alloy_core::protocol::{
    Engine, HEARTBEAT_SUBJECT, Heartbeat, INLINE_LIMIT, JobRequest, JobResponse, Outcome, PROTOCOL,
    RESULT_SUBJECT, Resources, Stores, WORK_SUBJECT, WorkRequest, from_text, get, get_to_file,
    put_file, stop_subject, to_text,
};
use anyhow::{Context, Result, anyhow};
use async_nats::Client;
use futures_util::StreamExt;
use tokio::sync::watch;
use tokio::task::JoinSet;
use uuid::Uuid;

use config::Config;
use environments::Environments;
use monitor::Monitor;
use wasm::Wasm;

const IDLE_WAIT: Duration = Duration::from_millis(500);
/// How many tenths of `IDLE_WAIT` the first connection may take before the worker
/// says that the server is away.
const CONNECT_WAITS: u32 = 60;
const MAX_MODULES: usize = 32;
/// How long the master may take to confirm a result, each time and in total. A server
/// that is away is noticed before the total is over.
const REPORT_WAIT: Duration = Duration::from_secs(2);
const REPORT_TIME: Duration = Duration::from_secs(20);
/// How long a worker that was told to stop takes at most to give its jobs back. Windows
/// gives a program whose window was closed 5 seconds.
const LEAVE_TIME: Duration = Duration::from_secs(4);

struct Worker {
    config: Config,
    session: String,
    client: Client,
    stores: Stores,
    monitor: Monitor,
    /// Code of the latest batches, by object name.
    modules: Mutex<HashMap<String, Arc<Vec<u8>>>>,
    wasm: Arc<Wasm>,
    jobs_dir: PathBuf,
    environments: Environments,
    /// Whether the worker was told to stop.
    leaving: watch::Sender<bool>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let path = PathBuf::from(std::env::args().nth(1).unwrap_or("node-config.toml".into()));
    let config = Config::load(&path)?;

    let data_dir = &config.node.data_dir;
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("could not create {}", data_dir.display()))?;
    // Held until the process ends.
    let lock = File::create(data_dir.join("lock"))?;
    lock.try_lock()
        .with_context(|| format!("another worker is using {}", data_dir.display()))?;
    // Left behind by a worker that was killed.
    let jobs_dir = data_dir.join("jobs");
    let _ = std::fs::remove_dir_all(&jobs_dir);
    std::fs::create_dir_all(&jobs_dir)?;

    let native = &config.engines.native;
    if native.enabled && native.allow_install {
        let uv = tokio::process::Command::new("uv").arg("--version").output();
        uv.await
            .context("allow_install needs uv, which could not be started")?;
    }
    let environments = Environments::open(
        data_dir,
        Duration::from_secs(native.install_timeout_s),
        config.limits.storage.max_mb,
    )?;

    // A worker often starts with its machine, before the server can be reached.
    let client = access::connect(&config.folder, true).await?;
    let ready = format!(
        "{} is waiting for jobs (alloy {})",
        config.node.name,
        env!("CARGO_PKG_VERSION")
    );
    // The connection is made in the background, and takes a moment.
    let mut connected = false;
    for _ in 0..CONNECT_WAITS {
        connected = access::is_connected(&client);
        if connected {
            break;
        }
        tokio::time::sleep(IDLE_WAIT / 10).await;
    }
    log(if connected {
        ready.clone()
    } else {
        format!(
            "{} cannot reach the server yet, and keeps trying",
            config.node.name
        )
    });
    // They do not exist until the first master connects.
    let stores = loop {
        match Stores::open(&client).await {
            Ok(stores) => break stores,
            Err(_) => tokio::time::sleep(IDLE_WAIT).await,
        }
    };
    if !connected {
        log(ready);
    }
    let monitor = Monitor::start(config.limits.gpu.max_vram_mb > 0)?;
    let worker = Worker {
        config,
        session: Uuid::new_v4().to_string(),
        client,
        stores,
        monitor,
        modules: Mutex::default(),
        wasm: Wasm::start()?,
        jobs_dir,
        environments,
        leaving: watch::Sender::new(false),
    };
    let worker = Arc::new(worker);
    let told = told_to_stop()?;
    let told_worker = worker.clone();
    tokio::spawn(async move {
        told.await;
        told_worker.leaving.send_replace(true);
    });
    worker.serve().await
}

/// Waits until the user or the system tells this program to stop.
#[cfg(unix)]
fn told_to_stop() -> Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// Waits until the user or the system tells this program to stop.
#[cfg(windows)]
fn told_to_stop() -> Result<impl Future<Output = ()>> {
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close};
    let (mut interrupt, mut stop, mut close) = (ctrl_c()?, ctrl_break()?, ctrl_close()?);
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = stop.recv() => {}
            _ = close.recv() => {}
        }
    })
}

impl Worker {
    async fn serve(self: Arc<Self>) -> Result<()> {
        let mut free = self.config.resources();
        let mut running = JoinSet::new();
        while !*self.leaving.borrow() {
            while let Some(done) = running.try_join_next() {
                let resources: Resources = done?;
                free = free.plus(&resources);
            }
            let job = tokio::select! {
                job = self.ask_for_job(free) => job,
                // A master may have a job on its way here, which must go back too.
                _ = async { self.left().await; tokio::time::sleep(REPORT_WAIT).await } => None,
            };
            if let Some(job) = job {
                free = free.minus(&job.resources);
                let worker = self.clone();
                running.spawn(async move {
                    worker.handle(&job).await;
                    job.resources
                });
                continue;
            }
            // Ask again after a while, or as soon as a job frees its resources.
            tokio::select! {
                _ = tokio::time::sleep(IDLE_WAIT) => {}
                Some(done) = running.join_next() => free = free.plus(&done?),
                _ = self.left() => {}
            }
        }
        let give_back = async { while running.join_next().await.is_some() {} };
        let _ = tokio::time::timeout(LEAVE_TIME, give_back).await;
        Ok(())
    }

    /// Waits until the worker is told to stop.
    async fn left(&self) {
        // It only fails without the sender, which the worker has.
        let _ = self.leaving.subscribe().wait_for(|leaving| *leaving).await;
    }

    /// Returns `None` when there is no job that fits or no master to answer.
    async fn ask_for_job(&self, mut free: Resources) -> Option<JobRequest> {
        // Other programs may be using the memory that the owner offered.
        if let Ok(available) = monitor::available_mb() {
            free = monitor::cap(free, available, cfg!(target_os = "macos"));
        }
        let native = &self.config.engines.native;
        let request = WorkRequest {
            protocol: PROTOCOL,
            worker: self.config.node.name.clone(),
            session: self.session.clone(),
            limits: self.config.resources(),
            allow_install: native.enabled && native.allow_install,
            engines: self.config.engines(),
            free,
            priority: self.config.node.priority,
        };
        let body = serde_json::to_vec(&request).expect("requests are valid JSON");
        let message = self.client.request(WORK_SUBJECT, body.into()).await.ok()?;
        let job: Option<JobRequest> =
            serde_json::from_slice(&message.payload).unwrap_or_else(|error| {
                log(format!("ignoring an invalid job: {error}"));
                None
            });
        let mut job = job?;
        // With less, more jobs may fit. If each free thread has room for all that the job
        // declared, that only makes it start again when it needs more.
        let declared = job.declared();
        if declared.ram_mb * u64::from(free.threads) <= free.ram_mb {
            job.resources = declared;
        }
        Some(job)
    }

    /// Runs the job while keeping its lease, and reports how it went.
    async fn handle(&self, job: &JobRequest) {
        let start = Instant::now();
        let result = tokio::select! {
            result = self.run_job(job) => result,
            reason = self.wait_for_stop(job) => {
                // Dropping `run_job` killed the processes of the job.
                log(format!("{} stopped: {reason}", job.job_id));
                return;
            }
            // Another worker gets the job at once, and the job loses no attempt.
            _ = self.left() => Err(anyhow!("the worker is closing")),
        };
        // Errors from the job itself are part of the outcome. The others are problems
        // of this node, and the job may run elsewhere. Those that get here come from
        // the network or the disk, and may not happen again.
        let outcome = result.unwrap_or_else(|error| rejected(error, true));
        let status = match &outcome {
            Outcome::Success { .. } => "done".into(),
            Outcome::Failed { reason, .. } => format!("failed ({reason:?})"),
            Outcome::Rejected { error, .. } => format!("rejected: {error}"),
        };
        log(format!(
            "{} {status} in {:.1?}",
            job.job_id,
            start.elapsed()
        ));

        let response = JobResponse {
            job_id: job.job_id.clone(),
            attempt: job.attempt,
            worker: self.config.node.name.clone(),
            session: self.session.clone(),
            outcome,
        };
        let body = serde_json::to_vec(&response).expect("responses are valid JSON");
        if !self.report(job, body).await {
            // The lease will end, and the job will run again somewhere.
            log(format!("could not report {}", job.job_id));
        }
    }

    /// Sends the result until the master confirms it, and waits for a server that is
    /// away. A result that got lost would make the job run again, and count as a failure.
    async fn report(&self, job: &JobRequest, body: Vec<u8>) -> bool {
        // Masters before version 2 do not confirm.
        if job.protocol < 2 {
            let sent = self.client.publish(RESULT_SUBJECT, body.into());
            return sent.await.is_ok();
        }
        let mut since = Instant::now();
        while since.elapsed() < REPORT_TIME {
            if !access::is_connected(&self.client) {
                since = Instant::now();
                tokio::time::sleep(IDLE_WAIT).await;
                continue;
            }
            let request = self.client.request(RESULT_SUBJECT, body.clone().into());
            match tokio::time::timeout(REPORT_WAIT, request).await {
                Ok(Ok(_)) => return true,
                // Nobody listens. The master may still be connecting again.
                Ok(Err(_)) => tokio::time::sleep(IDLE_WAIT).await,
                Err(_) => {}
            }
        }
        false
    }

    /// Only returns when the job must stop, with the reason.
    async fn wait_for_stop(&self, job: &JobRequest) -> &'static str {
        let subject = stop_subject(None, &job.job_id);
        // Without this, the answer to the next heartbeat says the same.
        let told = async {
            let mut stops = self.client.subscribe(subject).await.ok()?;
            stops.next().await
        };
        tokio::select! {
            Some(_) = told => "the master does not want it anymore",
            reason = self.send_heartbeats(job) => reason,
        }
    }

    /// Keeps the lease of the job. Only returns when the job must stop, with the reason.
    async fn send_heartbeats(&self, job: &JobRequest) -> &'static str {
        let heartbeat = Heartbeat {
            job_id: job.job_id.clone(),
            attempt: job.attempt,
        };
        let body = serde_json::to_vec(&heartbeat).expect("heartbeats are valid JSON");
        let lease = Duration::from_millis(job.lease_ms);
        let mut answered = Instant::now();
        loop {
            tokio::time::sleep(lease / 3).await;
            // Masters before version 2 do not answer.
            if job.protocol < 2 {
                let sent = self.client.publish(HEARTBEAT_SUBJECT, body.clone().into());
                if sent.await.is_err() {
                    return "the connection closed";
                }
                continue;
            }
            let request = self.client.request(HEARTBEAT_SUBJECT, body.clone().into());
            match tokio::time::timeout(lease / 3, request).await {
                Ok(Ok(answer)) if *answer.payload == *b"false" => {
                    return "the master does not want it anymore";
                }
                Ok(Ok(_)) => answered = Instant::now(),
                // The master cannot hear this worker, and may still want the job.
                _ if !access::is_connected(&self.client) => answered = Instant::now(),
                // By now the master has given the job to another worker, or is gone.
                _ if answered.elapsed() >= lease => return "the master does not answer",
                _ => {}
            }
        }
    }

    /// Runs the job in a temporary folder and stores its output.
    async fn run_job(&self, job: &JobRequest) -> Result<Outcome> {
        // A master older than the list of engines does not look at it.
        if !self.config.engines().contains(&job.engine) {
            let error = anyhow!("this node does not run {:?} jobs", job.engine);
            return Ok(rejected(error, false));
        }
        let folder = tempfile::tempdir_in(&self.jobs_dir)?;
        let module = self.module(&job.module).await?;

        // Big inputs and outputs go between the network and the disk in pieces. In
        // the memory of the worker, they would be outside of what the owner gave.
        let mut inputs = Vec::new();
        let mut next_path = || {
            inputs.push(folder.path().join(format!("input-{}", inputs.len())));
            inputs.last().unwrap().clone()
        };
        if let Some(text) = &job.inline_input {
            tokio::fs::write(next_path(), from_text(text)?).await?;
        }
        for name in &job.inputs {
            get_to_file(&self.stores.jobs, name, &next_path()).await?;
        }

        let output = folder.path().join("output");
        let priority = self.config.limits.cpu.priority;
        let result = if job.engine == Engine::Wasm {
            let [input] = &inputs[..] else {
                return Ok(rejected(anyhow!("a wasm job takes one input"), false));
            };
            let run = wasm::Run {
                name: job.module.clone(),
                module,
                input: input.clone(),
                output: output.clone(),
                ram_mb: job.resources.ram_mb,
                timeout: Duration::from_millis(job.timeout_ms),
                priority,
            };
            self.wasm.run(run).await.map(|result| result.map(Some))
        } else {
            tokio::fs::write(folder.path().join("job_module.py"), &*module).await?;
            let mut environment = None;
            if let Some(env) = &job.environment {
                let bundle = get(&self.stores.jobs, &env.object);
                let prepared = self
                    .environments
                    .prepare(&env.hash, job.resources.disk_mb, bundle);
                environment = match prepared.await.context("ENV_SETUP_FAILED") {
                    Ok(environment) => Some(environment),
                    Err(error) => return Ok(rejected(error, false)),
                };
            }
            let python = match &environment {
                Some(environment) => &environment.python,
                None => &self.config.engines.native.python,
            };
            let monitor = &self.monitor;
            let result = process::run(python, folder.path(), &inputs, job, priority, monitor);
            // The monitor only looks at a process now and then, and may miss its most.
            result.await.map(|result| result.map(|()| None))
        };
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                // Other programs, or other jobs, may give the memory back soon.
                let kind = error.downcast_ref().map(std::io::Error::kind);
                let transient = kind == Some(std::io::ErrorKind::OutOfMemory);
                return Ok(rejected(error, transient));
            }
        };
        let used_mb = match result {
            Ok(used_mb) => used_mb,
            Err(failure) => {
                return Ok(Outcome::Failed {
                    reason: failure.reason,
                    error: failure.error,
                });
            }
        };

        // Each attempt has its own name, so a slow worker cannot replace an output.
        let name = format!("{}/output-{}", job.job_id, job.attempt);
        let size = tokio::fs::metadata(&output).await?.len();
        // Masters before version 2 only read outputs from the store.
        if job.protocol >= 2 && size <= INLINE_LIMIT as u64 {
            return Ok(Outcome::Success {
                output: String::new(),
                data: Some(to_text(&tokio::fs::read(output).await?)),
                used_mb,
            });
        }
        put_file(&self.stores.outputs, &name, &output).await?;
        Ok(Outcome::Success {
            output: name,
            data: None,
            used_mb,
        })
    }

    /// The code of a job. All jobs of a batch have the same one, so it is only
    /// downloaded for the first.
    async fn module(&self, name: &str) -> Result<Arc<Vec<u8>>> {
        if let Some(module) = self.modules.lock().unwrap().get(name) {
            return Ok(module.clone());
        }
        let module = Arc::new(get(&self.stores.jobs, name).await?);
        let mut modules = self.modules.lock().unwrap();
        // Old batches are not coming back.
        if modules.len() >= MAX_MODULES {
            modules.clear();
        }
        modules.insert(name.into(), module.clone());
        Ok(module)
    }
}

fn rejected(error: anyhow::Error, transient: bool) -> Outcome {
    Outcome::Rejected {
        error: process::last_chars(&format!("{error:#}"), process::MAX_ERROR_CHARS),
        transient,
    }
}
