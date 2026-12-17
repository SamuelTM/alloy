//! Messages and storage shared by the master and the workers.
//!
//! Messages only carry object names. Payloads go through the Object Store,
//! because NATS limits each message to 1 MB by default.

use std::time::Duration;

use anyhow::Result;
use async_nats::jetstream::{self, object_store};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;

/// A worker asks for a job here. The reply is an `Option<JobRequest>`.
pub const WORK_SUBJECT: &str = "alloy.work";
/// A worker publishes a `JobResponse` here.
pub const RESULT_SUBJECT: &str = "alloy.results";

/// A worker publishes a `Heartbeat` here while it works on a job.
pub const HEARTBEAT_SUBJECT: &str = "alloy.heartbeat";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRequest {
    pub job_id: String,
    /// Counts how many times the job was handed out, starting at 1.
    pub attempt: u32,
    /// Object holding the Python file that defines `run`.
    pub module: String,
    /// Objects given to `run`, in order.
    pub inputs: Vec<String>,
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
    #[serde(flatten)]
    pub outcome: Outcome,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Outcome {
    Success { output: String },
    Failed { reason: FailReason, error: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FailReason {
    Exception,
    Timeout,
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
