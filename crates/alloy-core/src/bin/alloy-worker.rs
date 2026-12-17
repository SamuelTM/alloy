//! Asks the master for jobs and runs them, one at a time.
//!
//! There is no sandbox: jobs run with the permissions of this process.

use std::time::{Duration, Instant};

use alloy_core::protocol::{
    JobRequest, JobResponse, Outcome, RESULT_SUBJECT, WORK_SUBJECT, get, open_store, put,
};
use anyhow::{Result, bail};
use async_nats::Client;
use async_nats::jetstream::object_store::ObjectStore;
use tokio::process::Command;

const IDLE_WAIT: Duration = Duration::from_millis(500);
/// Keeps error messages well below the NATS message limit.
const MAX_ERROR_CHARS: usize = 8_000;

/// Runs inside the job folder, so `job_module` is the file sent by the user.
const RUNNER: &str = "
import sys
from job_module import run
output = run(sys.argv[1:])
with open('output', 'wb') as file:
    file.write(output)
";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let url = args.next().unwrap_or("nats://127.0.0.1:4222".into());
    let python = args.next().unwrap_or("python3".into());

    let client = async_nats::connect(&url).await?;
    let store = open_store(&client).await?;
    println!("connected to {url}, waiting for jobs");

    loop {
        let Some(job) = ask_for_job(&client).await else {
            tokio::time::sleep(IDLE_WAIT).await;
            continue;
        };
        let start = Instant::now();
        let outcome = match run_job(&store, &python, &job).await {
            Ok(output) => Outcome::Success { output },
            Err(error) => Outcome::Failed {
                error: last_chars(&format!("{error:#}"), MAX_ERROR_CHARS),
            },
        };
        let status = match outcome {
            Outcome::Success { .. } => "done",
            Outcome::Failed { .. } => "failed",
        };
        println!("{} {status} in {:.1?}", job.job_id, start.elapsed());

        let response = JobResponse {
            job_id: job.job_id,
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

/// Runs the job in a temporary folder and returns the name of the output object.
async fn run_job(store: &ObjectStore, python: &str, job: &JobRequest) -> Result<String> {
    let folder = tempfile::tempdir()?;
    let module = get(store, &job.module).await?;
    tokio::fs::write(folder.path().join("job_module.py"), module).await?;

    let mut paths = Vec::new();
    for (index, name) in job.inputs.iter().enumerate() {
        let path = folder.path().join(format!("input-{index}"));
        tokio::fs::write(&path, get(store, name).await?).await?;
        paths.push(path);
    }

    let result = Command::new(python)
        .args(["-c", RUNNER])
        .args(paths)
        .current_dir(folder.path())
        .kill_on_drop(true)
        .output()
        .await?;
    if !result.status.success() {
        bail!(
            "{}\n{}",
            result.status,
            String::from_utf8_lossy(&result.stderr).trim()
        );
    }

    let name = format!("{}/output", job.job_id);
    let output = tokio::fs::read(folder.path().join("output")).await?;
    put(store, &name, &output).await?;
    Ok(name)
}

/// The end of a traceback is the useful part.
fn last_chars(text: &str, count: usize) -> String {
    let skip = text.chars().count().saturating_sub(count);
    text.chars().skip(skip).collect()
}
