//! Runs the Python code of a job in its own process.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use alloy_core::protocol::FailReason;
use anyhow::{Context, Result};
use tokio::process::{Child, Command};

/// Keeps error messages well below the NATS message limit.
const MAX_ERROR_CHARS: usize = 8_000;

/// Runs inside the job folder, so `job_module` is the file sent by the user.
///
/// The worker holds the other end of stdin. It closes when the worker dies, for
/// any reason, and the job must not outlive it.
const RUNNER: &str = "
import os, sys, threading

def exit_with_worker():
    os.read(0, 1)
    if hasattr(os, 'killpg'):
        os.killpg(0, 9)
    os._exit(1)

threading.Thread(target=exit_with_worker, daemon=True).start()

from job_module import run
output = run(sys.argv[1:])
with open('output', 'wb') as file:
    file.write(output)
";

/// Why the code of the job did not finish.
pub struct Failure {
    pub reason: FailReason,
    pub error: String,
}

/// Runs `job_module.py` in `folder`. The output goes to the file `output`.
///
/// The outer error means that this machine could not run the job at all.
pub async fn run(
    python: &Path,
    folder: &Path,
    inputs: &[PathBuf],
    timeout: Duration,
) -> Result<Result<(), Failure>> {
    let log_path = folder.join("log");
    let log = File::create(&log_path)?;
    let mut command = Command::new(python);
    command
        .args(["-c", RUNNER])
        .args(inputs)
        .current_dir(folder)
        .stdin(Stdio::piped())
        .stdout(log.try_clone()?)
        .stderr(log)
        .kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);

    let mut child = command
        .spawn()
        .with_context(|| format!("could not start {}", python.display()))?;
    // `wait` would close it, and the runner takes that as the worker dying.
    let _stdin = child.stdin.take();

    let status = tokio::select! {
        status = child.wait() => status?,
        _ = tokio::time::sleep(timeout) => {
            kill(&mut child).await?;
            return Ok(Err(Failure {
                reason: FailReason::Timeout,
                error: format!("ran for more than {timeout:?}"),
            }));
        }
    };
    if status.success() {
        return Ok(Ok(()));
    }
    let log = tokio::fs::read(&log_path).await?;
    let log = String::from_utf8_lossy(&log);
    Ok(Err(Failure {
        reason: FailReason::Exception,
        error: format!("{status}\n{}", last_chars(log.trim(), MAX_ERROR_CHARS)),
    }))
}

/// Kills the process and, on Unix, everything it started.
async fn kill(child: &mut Child) -> Result<()> {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: plain system call. The child leads its own process group.
        unsafe { libc::killpg(pid as i32, libc::SIGKILL) };
    }
    child.kill().await?;
    Ok(())
}

/// The end of a traceback is the useful part.
pub fn last_chars(text: &str, count: usize) -> String {
    let skip = text.chars().count().saturating_sub(count);
    text.chars().skip(skip).collect()
}
