//! Messages and storage shared by the master and the workers.
//!
//! Messages only carry object names. Payloads go through the Object Store,
//! because NATS limits each message to 1 MB by default.

use std::time::Duration;

use anyhow::Result;
use async_nats::jetstream::{self, object_store};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;

/// A worker publishes a `WorkRequest` here. The reply is an `Option<JobRequest>`.
pub const WORK_SUBJECT: &str = "alloy.work";
/// A worker publishes a `JobResponse` here.
pub const RESULT_SUBJECT: &str = "alloy.results";

/// A worker publishes a `Heartbeat` here while it works on a job.
pub const HEARTBEAT_SUBJECT: &str = "alloy.heartbeat";

/// What a job needs, or what a node gives.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Resources {
    pub threads: u32,
    pub ram_mb: u64,
    pub disk_mb: u64,
}

impl Resources {
    pub fn fits(&self, offer: &Resources) -> bool {
        self.threads <= offer.threads
            && self.ram_mb <= offer.ram_mb
            && self.disk_mb <= offer.disk_mb
    }

    pub fn plus(&self, other: &Resources) -> Resources {
        Resources {
            threads: self.threads + other.threads,
            ram_mb: self.ram_mb + other.ram_mb,
            disk_mb: self.disk_mb + other.disk_mb,
        }
    }

    pub fn minus(&self, used: &Resources) -> Resources {
        Resources {
            threads: self.threads.saturating_sub(used.threads),
            ram_mb: self.ram_mb.saturating_sub(used.ram_mb),
            disk_mb: self.disk_mb.saturating_sub(used.disk_mb),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkRequest {
    /// Name that the owner gave to the node.
    pub worker: String,
    /// Changes every time the worker starts.
    pub session: String,
    /// What the worker gives when it is idle.
    pub limits: Resources,
    /// Whether the node may install Python packages for a job.
    pub allow_install: bool,
    /// What the worker can give right now.
    pub free: Resources,
}

/// Object with the files of an `Environment`, and their hash.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnvironmentRef {
    pub object: String,
    pub hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRequest {
    pub job_id: String,
    /// Counts how many times the job was handed out, starting at 1.
    pub attempt: u32,
    /// Object holding the Python file that defines `run`.
    pub module: String,
    /// Packages to install. Without them, the job uses the Python of the node.
    pub environment: Option<EnvironmentRef>,
    /// Objects given to `run`, in order.
    pub inputs: Vec<String>,
    /// What the job needs. The worker stops a job that uses more memory.
    pub resources: Resources,
    /// Maximum execution time.
    pub timeout_ms: u64,
    /// The job goes to another worker after this long without a heartbeat.
    pub lease_ms: u64,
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
        output: String,
    },
    /// The job is to blame.
    Failed {
        reason: FailReason,
        error: String,
    },
    /// The node is to blame. Another one may be able to run the job.
    Rejected {
        error: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FailReason {
    Exception,
    Timeout,
    /// The job used more than it declared. It would do so on any node.
    ResourceLimitExceeded,
}

pub async fn open_store(client: &async_nats::Client) -> Result<object_store::ObjectStore> {
    let config = object_store::Config {
        bucket: "alloy".into(),
        // shortcut: expiry is the only cleanup for modules and abandoned batches,
        // delete them explicitly when batches can outlive a week.
        max_age: Duration::from_secs(7 * 24 * 60 * 60),
        ..Default::default()
    };
    Ok(jetstream::new(client.clone())
        .create_object_store(config)
        .await?)
}

pub async fn put(store: &object_store::ObjectStore, name: &str, mut data: &[u8]) -> Result<()> {
    store.put(name, &mut data).await?;
    Ok(())
}

pub async fn get(store: &object_store::ObjectStore, name: &str) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    store.get(name).await?.read_to_end(&mut data).await?;
    Ok(data)
}
