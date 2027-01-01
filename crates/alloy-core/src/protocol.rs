//! Messages and storage shared by the master and the workers.
//!
//! Small payloads travel inside the messages. Bigger ones go through the Object
//! Store, and the messages carry their names, because NATS limits each message to
//! 1 MB by default.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use async_nats::Client;
use async_nats::jetstream::{
    self,
    object_store::{self, GetErrorKind, ObjectStore},
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;

/// Payloads up to this size travel inside the messages, which takes far fewer
/// trips over the network. As text, they get a third bigger.
pub const INLINE_LIMIT: usize = 256 * 1024;

/// Turns a payload into text that fits in a message.
pub fn to_text(data: &[u8]) -> String {
    STANDARD.encode(data)
}

pub fn from_text(text: &str) -> Result<Vec<u8>> {
    STANDARD.decode(text).context("invalid payload")
}

const STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// A worker publishes a `WorkRequest` here. The reply is an `Option<JobRequest>`.
pub const WORK_SUBJECT: &str = "alloy.work";
/// A worker publishes a `JobResponse` here.
pub const RESULT_SUBJECT: &str = "alloy.results";

/// A worker publishes a `Heartbeat` here while it works on a job.
pub const HEARTBEAT_SUBJECT: &str = "alloy.heartbeat";

/// A guest asks the master for an object of one of its jobs here, with a
/// `FetchRequest`. The reply is a `FetchReply`. Guests cannot read the store.
pub const FETCH_SUBJECT: &str = "alloy.fetch";
/// How much of an object goes in one `FetchReply`.
pub const FETCH_CHUNK: usize = 512 * 1024;

/// The subject that a guest uses in place of `subject`. NATS lets nobody else
/// publish there, so the master knows which guest sent a message.
pub fn guest_subject(guest: &str, subject: &str) -> String {
    let subject = subject.strip_prefix("alloy.").unwrap_or(subject);
    format!("alloy.guest.{guest}.{subject}")
}

/// The guest that a subject belongs to, or `None` for the other workers.
pub fn guest_of(subject: &str) -> Option<&str> {
    subject.strip_prefix("alloy.guest.")?.split('.').next()
}

/// Where a guest gets its replies. With the common place, it could read the
/// replies to everyone else.
pub fn guest_inbox(guest: &str) -> String {
    format!("_INBOX_{guest}")
}

/// The master publishes here when nobody waits for a run anymore, so that its worker
/// stops at once. It is where the worker gets its replies, so it may listen there.
pub fn stop_subject(guest: Option<&str>, job_id: &str) -> String {
    let inbox = guest.map_or("_INBOX".into(), guest_inbox);
    format!("{inbox}.stop.{job_id}")
}

/// The job that a subject says to stop, if it is one of those.
pub fn stop_of(subject: &str) -> Option<&str> {
    let (inbox, job_id) = subject.split_once(".stop.")?;
    (inbox.starts_with("_INBOX") && !inbox.contains('.')).then_some(job_id)
}

/// Version of these messages. It changes when an older program would misread them.
pub const PROTOCOL: u32 = 2;

/// Programs older than the version field do not send it.
fn first_protocol() -> u32 {
    1
}

/// What runs the code of a job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Engine {
    /// A Python file, in its own process and without a sandbox.
    #[default]
    Native,
    /// A WebAssembly module, in a sandbox inside the worker.
    Wasm,
}

impl Engine {
    /// The engine that runs `module`. WebAssembly modules start with fixed bytes.
    pub fn of(module: &[u8]) -> Self {
        if module.starts_with(b"\0asm") {
            Self::Wasm
        } else {
            Self::Native
        }
    }
}

/// Workers older than the list of engines only run Python.
fn first_engines() -> Vec<Engine> {
    vec![Engine::Native]
}

/// The priority of a node that does not wait to copy the jobs of the others.
pub const FIRST_PRIORITY: u8 = 1;

/// The priority of the other nodes. Browsers and older workers do not send theirs.
pub fn usual_priority() -> u8 {
    2
}

/// What a job needs, or what a node gives.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Resources {
    pub threads: u32,
    pub ram_mb: u64,
    /// Memory of the GPU. Workers older than this field do not send it.
    #[serde(default)]
    pub vram_mb: u64,
    pub disk_mb: u64,
}

impl Resources {
    pub fn fits(&self, offer: &Resources) -> bool {
        self.threads <= offer.threads
            && self.ram_mb <= offer.ram_mb
            && self.vram_mb <= offer.vram_mb
            && self.disk_mb <= offer.disk_mb
    }

    pub fn plus(&self, other: &Resources) -> Resources {
        Resources {
            threads: self.threads + other.threads,
            ram_mb: self.ram_mb + other.ram_mb,
            vram_mb: self.vram_mb + other.vram_mb,
            disk_mb: self.disk_mb + other.disk_mb,
        }
    }

    pub fn minus(&self, used: &Resources) -> Resources {
        Resources {
            threads: self.threads.saturating_sub(used.threads),
            ram_mb: self.ram_mb.saturating_sub(used.ram_mb),
            vram_mb: self.vram_mb.saturating_sub(used.vram_mb),
            disk_mb: self.disk_mb.saturating_sub(used.disk_mb),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkRequest {
    #[serde(default = "first_protocol")]
    pub protocol: u32,
    /// Name that the owner gave to the node.
    pub worker: String,
    /// Changes every time the worker starts.
    pub session: String,
    /// What the worker gives when it is idle.
    pub limits: Resources,
    /// Whether the node may install Python packages for a job.
    pub allow_install: bool,
    /// What the node runs.
    #[serde(default = "first_engines")]
    pub engines: Vec<Engine>,
    /// What the worker can give right now.
    pub free: Resources,
    #[serde(default = "usual_priority")]
    pub priority: u8,
}

/// Object with the files of an `Environment`, and their hash.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnvironmentRef {
    pub object: String,
    pub hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRequest {
    /// Version of the master. A worker gives back the jobs of another version.
    #[serde(default = "first_protocol")]
    pub protocol: u32,
    pub job_id: String,
    /// Counts how many times the job was handed out, starting at 1.
    pub attempt: u32,
    /// Masters older than this field only send Python.
    #[serde(default)]
    pub engine: Engine,
    /// Object holding the code: a Python file that defines `run`, or a WebAssembly
    /// module that exports `memory`, `alloc` and `run`.
    pub module: String,
    /// Packages to install. Without them, the job uses the Python of the node.
    pub environment: Option<EnvironmentRef>,
    /// Objects given to `run`, in order.
    pub inputs: Vec<String>,
    /// A small input, as text. It comes before the objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_input: Option<String>,
    /// What the job needs. The worker stops a job that uses more memory.
    pub resources: Resources,
    /// The RAM that the job declared, if `resources` has less because jobs like it
    /// use less. If the job needs more, it runs again with this. A worker that has room
    /// for it may give it at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_mb: Option<u64>,
    /// Maximum execution time.
    pub timeout_ms: u64,
    /// The job goes to another worker after this long without a heartbeat.
    pub lease_ms: u64,
}

impl JobRequest {
    pub fn declared(&self) -> Resources {
        Resources {
            ram_mb: self.declared_mb.unwrap_or(self.resources.ram_mb),
            ..self.resources
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FetchRequest {
    pub object: String,
    /// How many bytes the guest has already.
    pub offset: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FetchReply {
    /// Size of the whole object.
    pub size: u64,
    /// The next bytes, as text.
    pub data: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Heartbeat {
    pub job_id: String,
    pub attempt: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobResponse {
    pub job_id: String,
    pub attempt: u32,
    pub worker: String,
    pub session: String,
    #[serde(flatten)]
    pub outcome: Outcome,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Outcome {
    Success {
        /// Object with the output, unless it is in `data`.
        output: String,
        /// A small output, as text.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<String>,
        /// The most RAM that the job had, if the worker knows it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        used_mb: Option<u64>,
    },
    /// The job is to blame.
    Failed { reason: FailReason, error: String },
    /// The node is to blame. Another one may be able to run the job.
    Rejected {
        error: String,
        /// The cause may be gone soon, like a download that stalled.
        #[serde(default)]
        transient: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FailReason {
    Exception,
    /// The job ran for longer than it declared. It is not tried again.
    Timeout,
    /// The job needed more than it had. If that was all that it declared, it would
    /// do so on any node.
    ResourceLimitExceeded,
}

/// Only the master writes here: modules, environments, inputs and saved outputs.
pub const JOBS_BUCKET: &str = "alloy-jobs";
/// Workers write here.
pub const OUTPUTS_BUCKET: &str = "alloy-outputs";
/// Guests that gave a wrong result, by name. It outlives the masters.
pub const BANS_BUCKET: &str = "alloy-bans";

#[derive(Clone)]
pub struct Stores {
    pub jobs: ObjectStore,
    pub outputs: ObjectStore,
}

impl Stores {
    /// Creates the buckets that do not exist yet. Only the master may do it.
    pub async fn create(client: &Client) -> Result<Self> {
        let context = jetstream::new(client.clone());
        let create = |bucket: &str| {
            context.create_object_store(object_store::Config {
                bucket: bucket.into(),
                // shortcut: expiry is the only cleanup for modules and abandoned batches,
                // delete them explicitly when batches can outlive a week.
                max_age: Duration::from_secs(7 * 24 * 60 * 60),
                ..Default::default()
            })
        };
        Ok(Self {
            jobs: create(JOBS_BUCKET).await?,
            outputs: create(OUTPUTS_BUCKET).await?,
        })
    }

    /// Fails if no master has connected to the cluster yet.
    pub async fn open(client: &Client) -> Result<Self> {
        let context = jetstream::new(client.clone());
        Ok(Self {
            jobs: context.get_object_store(JOBS_BUCKET).await?,
            outputs: context.get_object_store(OUTPUTS_BUCKET).await?,
        })
    }
}

const ATTEMPTS: u32 = 3;
const RETRY_PAUSE: Duration = Duration::from_secs(2);

/// Tries again when `action` fails, since most problems of a network pass.
async fn retry<T, F: Future<Output = Result<T>>>(
    pause: Duration,
    mut action: impl FnMut() -> F,
) -> Result<T> {
    let mut attempt = 1;
    loop {
        match action().await {
            Err(_) if attempt < ATTEMPTS => {
                attempt += 1;
                tokio::time::sleep(pause).await;
            }
            result => return result,
        }
    }
}

pub async fn put(store: &ObjectStore, name: &str, data: &[u8]) -> Result<()> {
    retry(RETRY_PAUSE, || async {
        let mut data = data;
        store.put(name, &mut data).await?;
        Ok(())
    })
    .await
}

pub async fn get(store: &ObjectStore, name: &str) -> Result<Vec<u8>> {
    retry(RETRY_PAUSE, || find(store, name))
        .await?
        .with_context(|| format!("{name} does not exist"))
}

/// Returns `None` if the object does not exist.
pub async fn find(store: &ObjectStore, name: &str) -> Result<Option<Vec<u8>>> {
    let mut data = Vec::new();
    let found = download(store, name, &mut data).await?;
    Ok(found.then_some(data))
}

/// Uploads a file, without holding it in memory.
pub async fn put_file(store: &ObjectStore, name: &str, path: &Path) -> Result<()> {
    retry(RETRY_PAUSE, || async {
        let mut file = File::open(path).await?;
        store.put(name, &mut file).await?;
        Ok(())
    })
    .await
}

/// Downloads an object to a file, without holding it in memory.
pub async fn get_to_file(store: &ObjectStore, name: &str, path: &Path) -> Result<()> {
    retry(RETRY_PAUSE, || async {
        let mut file = File::create(path).await?;
        let found = download(store, name, &mut file).await?;
        file.flush().await?;
        ensure!(found, "{name} does not exist");
        Ok(())
    })
    .await
}

/// Copies an object to `output`, and returns whether the object exists.
///
/// Fails if the transfer stalls. The client would wait forever, and a job with a
/// stalled download would keep its lease.
async fn download(
    store: &ObjectStore,
    name: &str,
    output: &mut (impl AsyncWrite + Unpin),
) -> Result<bool> {
    let stalled = || format!("the download of {name} stalled");
    let mut object = match timeout(STALL_TIMEOUT, store.get(name))
        .await
        .with_context(stalled)?
    {
        Ok(object) => object,
        Err(error) if error.kind() == GetErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let read = timeout(STALL_TIMEOUT, object.read(&mut buffer))
            .await
            .with_context(stalled)??;
        if read == 0 {
            return Ok(true);
        }
        output.write_all(&buffer[..read]).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails the first `failures` calls, and returns how many calls it took.
    async fn fail_first(failures: u32) -> Result<u32> {
        let calls = std::cell::Cell::new(0);
        retry(Duration::ZERO, || {
            calls.set(calls.get() + 1);
            let done = calls.get() > failures;
            async move { done.then_some(()).context("no") }
        })
        .await?;
        Ok(calls.get())
    }

    #[tokio::test]
    async fn failures_are_tried_again_a_few_times() {
        assert_eq!(fail_first(0).await.unwrap(), 1);
        assert_eq!(fail_first(ATTEMPTS - 1).await.unwrap(), ATTEMPTS);
        assert!(fail_first(ATTEMPTS).await.is_err());
    }
}
