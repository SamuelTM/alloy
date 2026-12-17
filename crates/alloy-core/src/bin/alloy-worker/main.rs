//! Asks the master for jobs and runs them, one at a time.
//!
//! There is no sandbox: jobs run with the permissions of this process.

mod process;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use alloy_core::protocol::{
    FailReason, HEARTBEAT_SUBJECT, Heartbeat, JobRequest, JobResponse, Outcome, RESULT_SUBJECT,
    WORK_SUBJECT, get, open_store, put,
};
use anyhow::Result;
use async_nats::Client;
use async_nats::jetstream::object_store::ObjectStore;

const IDLE_WAIT: Duration = Duration::from_millis(500);

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let url = args.next().unwrap_or("nats://127.0.0.1:4222".into());
    let python = PathBuf::from(args.next().unwrap_or("python3".into()));

    let client = async_nats::connect(&url).await?;
    let store = open_store(&client).await?;
    println!("connected to {url}, waiting for jobs");

    loop {
        let Some(job) = ask_for_job(&client).await else {
            tokio::time::sleep(IDLE_WAIT).await;
            continue;
        };
        let start = Instant::now();
        let result = tokio::select! {
            result = run_job(&store, &python, &job) => result,
            error = send_heartbeats(&client, &job) => Err(error),
        };
        let outcome = result.unwrap_or_else(|error| Outcome::Failed {
            reason: FailReason::Exception,
            error: format!("{error:#}"),
        });
        let status = match outcome {
            Outcome::Success { .. } => "done",
            Outcome::Failed { .. } => "failed",
        };
        println!("{} {status} in {:.1?}", job.job_id, start.elapsed());

        let response = JobResponse {
            job_id: job.job_id,
            attempt: job.attempt,
            outcome,
        };
        client
            .publish(RESULT_SUBJECT, serde_json::to_vec(&response)?.into())
            .await?;
    }
}

/// Returns `None` when there is no work or no master to answer.
async fn ask_for_job(client: &Client) -> Option<JobRequest> {
    let message = client.request(WORK_SUBJECT, "".into()).await.ok()?;
    serde_json::from_slice(&message.payload).unwrap_or_else(|error| {
        eprintln!("ignoring an invalid job: {error}");
        None
    })
}

/// Keeps the lease of the job alive. Only returns if it cannot.
async fn send_heartbeats(client: &Client, job: &JobRequest) -> anyhow::Error {
    let heartbeat = Heartbeat {
        job_id: job.job_id.clone(),
        attempt: job.attempt,
    };
    let body = serde_json::to_vec(&heartbeat).expect("heartbeats are valid JSON");
    loop {
        tokio::time::sleep(Duration::from_millis(job.lease_ms / 3)).await;
        if let Err(error) = client.publish(HEARTBEAT_SUBJECT, body.clone().into()).await {
            return error.into();
        }
    }
}

/// Runs the job in a temporary folder and stores its output.
async fn run_job(store: &ObjectStore, python: &Path, job: &JobRequest) -> Result<Outcome> {
    let folder = tempfile::tempdir()?;
    let module = get(store, &job.module).await?;
    tokio::fs::write(folder.path().join("job_module.py"), module).await?;

    let mut inputs = Vec::new();
    for (index, name) in job.inputs.iter().enumerate() {
        let path = folder.path().join(format!("input-{index}"));
        tokio::fs::write(&path, get(store, name).await?).await?;
        inputs.push(path);
    }

    let timeout = Duration::from_millis(job.timeout_ms);
    if let Err(failure) = process::run(python, folder.path(), &inputs, timeout).await? {
        return Ok(Outcome::Failed {
            reason: failure.reason,
            error: failure.error,
        });
    }

    // Each attempt has its own name, so a slow worker cannot replace an output.
    let name = format!("{}/output-{}", job.job_id, job.attempt);
    let output = tokio::fs::read(folder.path().join("output")).await?;
    put(store, &name, &output).await?;
    Ok(Outcome::Success { output: name })
}
