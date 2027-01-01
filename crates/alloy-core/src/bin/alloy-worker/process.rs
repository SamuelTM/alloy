//! Runs the Python code of a job in its own process.

use std::fs::File;
use std::io::{ErrorKind, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use alloy_core::protocol::{FailReason, JobRequest};
use anyhow::{Context, Result};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::process::Command;

use crate::config::Priority;
#[cfg(target_os = "linux")]
use crate::gpu;
use crate::monitor::{self, Monitor};

/// Keeps error messages well below the NATS message limit.
pub const MAX_ERROR_CHARS: usize = 8_000;
/// How much of a log is read, which has that many characters of any kind.
const MAX_LOG_BYTES: u64 = 4 * MAX_ERROR_CHARS as u64;

/// Common numeric libraries read their thread count from these.
const THREAD_VARIABLES: [&str; 5] = [
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "NUMEXPR_NUM_THREADS",
];

/// CUDA and ROCm only show the GPUs listed here, and -1 is none of them.
const GPU_VARIABLES: [&str; 2] = ["CUDA_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES"];

/// Runs inside the job folder, so `job_module` is the file sent by the user.
///
/// The worker holds the other end of stdin. It closes when the worker dies, for
/// any reason, and the job must not outlive it. The pipe moves away from stdin
/// because on Windows some libraries, like numpy, hang if another thread is
/// reading stdin.
const RUNNER: &str = "
import os, sys, threading

worker = os.dup(0)
os.dup2(os.open(os.devnull, os.O_RDONLY), 0)

def exit_with_worker():
    while os.read(worker, 1):
        pass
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
    job: &JobRequest,
    priority: Priority,
    monitor: &Monitor,
) -> Result<Result<(), Failure>> {
    let log_path = folder.join("log");
    let log = File::create(&log_path)?;
    let mut command = Command::new(python);
    // NVIDIA reports other process ids to a container, so the job first finds its own.
    #[cfg(target_os = "linux")]
    let channel = if job.resources.vram_mb > 0 && gpu::can_identify() {
        let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
        command.args(["-c", include_str!("identify.py")]);
        Some((ours, std::os::fd::OwnedFd::from(theirs)))
    } else {
        None
    };
    command
        .args(["-c", RUNNER])
        .args(inputs)
        .current_dir(folder)
        .stdin(Stdio::piped())
        .stdout(log.try_clone()?)
        .stderr(log)
        .envs(THREAD_VARIABLES.map(|name| (name, job.resources.threads.to_string())))
        .kill_on_drop(true);
    #[cfg(target_os = "linux")]
    let channel = channel.map(|(ours, theirs)| {
        command.stdin(theirs);
        ours
    });
    // Libraries use any GPU they find, even one that the owner did not give.
    // shortcut: Apple GPUs stay visible, since there is no variable to hide them.
    if job.resources.vram_mb == 0 {
        command.envs(GPU_VARIABLES.map(|name| (name, "-1")));
    }
    #[cfg(unix)]
    {
        command.process_group(0);
        if priority == Priority::Low {
            lower_priority(&mut command);
        }
    }
    #[cfg(windows)]
    command.creation_flags(windows::flags(priority));

    let mut child = command
        .spawn()
        .with_context(|| format!("could not start {}", python.display()))?;
    #[cfg(windows)]
    let _processes = windows::JobObject::hold(&child)?;
    let pid = child.id().context("the job has no process id")?;
    #[cfg(unix)]
    let _processes = Group(pid);
    // `wait` would close it, and the runner takes that as the worker dying.
    let _stdin = child.stdin.take();
    // It has the other end of the channel, which must close if the job dies.
    drop(command);

    #[cfg(not(target_os = "linux"))]
    let gpu_id = None;
    #[cfg(target_os = "linux")]
    let gpu_id = match &channel {
        None => None,
        Some(channel) => {
            let channel = channel.try_clone()?;
            let found = tokio::task::spawn_blocking(|| gpu::identify(channel)).await?;
            if let Err(error) = &found {
                alloy_core::log::log(format!(
                    "{} runs without a limit of GPU memory: {error:#}",
                    job.job_id
                ));
            }
            found.ok()
        }
    };

    let timeout = Duration::from_millis(job.timeout_ms);
    let status = tokio::select! {
        status = child.wait() => status?,
        error = monitor.exceeds(pid, gpu_id, &job.resources) => {
            child.kill().await?;
            return Ok(Err(Failure {
                reason: FailReason::ResourceLimitExceeded,
                error,
            }));
        }
        _ = tokio::time::sleep(timeout) => {
            child.kill().await?;
            return Ok(Err(Failure {
                reason: FailReason::Timeout,
                error: format!("ran for more than {timeout:?}"),
            }));
        }
    };
    if status.success() {
        return Ok(Ok(()));
    }
    let log = end_of(&log_path).await?;
    let error = format!("{status}\n{}", last_chars(log.trim(), MAX_ERROR_CHARS));
    // What the job used is free again. If that is still less than what it declared,
    // the machine could not have given it. Otherwise the job asked for too much.
    let ram_mb = job.resources.ram_mb;
    if lacked_memory(status, &log) && monitor::available_mb()? < ram_mb {
        return Err(out_of_memory(ram_mb, &error));
    }
    Ok(Err(Failure {
        reason: FailReason::Exception,
        error,
    }))
}

/// The end of a log, which may be much bigger than what the worker should have in memory.
async fn end_of(log: &Path) -> Result<String> {
    let mut file = tokio::fs::File::open(log).await?;
    let size = file.metadata().await?.len();
    let start = size.saturating_sub(MAX_LOG_BYTES);
    file.seek(SeekFrom::Start(start)).await?;
    let mut end = Vec::new();
    file.take(MAX_LOG_BYTES).read_to_end(&mut end).await?;
    Ok(String::from_utf8_lossy(&end).into_owned())
}

/// Whether the process ended like one that did not get memory.
fn lacked_memory(status: ExitStatus, log: &str) -> bool {
    // Linux kills a process when the memory of the machine ends.
    #[cfg(unix)]
    if std::os::unix::process::ExitStatusExt::signal(&status) == Some(libc::SIGKILL) {
        return true;
    }
    #[cfg(not(unix))]
    let _ = status;
    let last_line = log.trim_end().lines().next_back();
    last_line.is_some_and(|line| line.contains("MemoryError"))
}

/// The machine is to blame, and not the job. It may have the memory later.
pub fn out_of_memory(ram_mb: u64, error: &str) -> anyhow::Error {
    let error = format!("this machine did not give the job its {ram_mb} MB of RAM: {error}");
    std::io::Error::new(ErrorKind::OutOfMemory, error).into()
}

#[cfg(unix)]
fn lower_priority(command: &mut Command) {
    // SAFETY: the closure only makes a system call, which is allowed after a fork.
    unsafe {
        command.pre_exec(|| {
            // Failing only means that the job runs with normal priority.
            libc::setpriority(libc::PRIO_PROCESS, 0, 19);
            Ok(())
        });
    }
}

/// Kills the job and everything it started when this is dropped, however the job
/// ended. On Windows, the `JobObject` does it.
#[cfg(unix)]
struct Group(u32);

#[cfg(unix)]
impl Drop for Group {
    fn drop(&mut self) {
        // SAFETY: plain system call. The job leads its own process group.
        unsafe { libc::killpg(self.0 as i32, libc::SIGKILL) };
    }
}

/// The end of a traceback is the useful part.
pub fn last_chars(text: &str, count: usize) -> String {
    let skip = text.chars().count().saturating_sub(count);
    text.chars().skip(skip).collect()
}

#[cfg(windows)]
mod windows {
    use std::ptr::null;

    use anyhow::{Context, Result, ensure};
    use tokio::process::Child;
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::{
        BELOW_NORMAL_PRIORITY_CLASS, CREATE_NEW_PROCESS_GROUP,
    };

    use crate::config::Priority;

    /// How to start a job. In a group of its own, it does not get the Ctrl+C of the
    /// worker, which would look like a failure of the job.
    pub fn flags(priority: Priority) -> u32 {
        match priority {
            Priority::Low => CREATE_NEW_PROCESS_GROUP | BELOW_NORMAL_PRIORITY_CLASS,
            Priority::Normal => CREATE_NEW_PROCESS_GROUP,
        }
    }

    /// Holds a process and everything it starts. Windows kills them all when this
    /// is dropped, or when the worker dies.
    pub struct JobObject(HANDLE);

    // SAFETY: Windows lets any thread use and close the handle.
    unsafe impl Send for JobObject {}

    impl JobObject {
        // shortcut: a process that the job starts before this call would stay out.
        // Python takes much longer to start than this takes to be called.
        pub fn hold(child: &Child) -> Result<Self> {
            let process = child.raw_handle().context("the job has no process")?;
            // SAFETY: the struct only has numbers, and all pointers are valid.
            unsafe {
                let job = Self(CreateJobObjectW(null(), null()));
                let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                let held = !job.0.is_null()
                    && SetInformationJobObject(
                        job.0,
                        JobObjectExtendedLimitInformation,
                        (&raw const limits).cast(),
                        size_of_val(&limits) as u32,
                    ) != 0
                    && AssignProcessToJobObject(job.0, process as HANDLE) != 0;
                let error = std::io::Error::last_os_error();
                ensure!(held, "could not hold the processes of the job: {error}");
                Ok(job)
            }
        }
    }

    impl Drop for JobObject {
        fn drop(&mut self) {
            // SAFETY: the handle is closed once. Closing a null one only fails.
            unsafe { CloseHandle(self.0) };
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use alloy_core::protocol::{Engine, PROTOCOL, Resources};

    use super::*;

    /// Runs Python code that declared `ram_mb`.
    async fn run_code(code: &str, ram_mb: u64) -> Result<Result<(), Failure>> {
        let folder = tempfile::tempdir().unwrap();
        let module = format!("def run(inputs):\n    {code}\n");
        std::fs::write(folder.path().join("job_module.py"), module).unwrap();
        let job = JobRequest {
            protocol: PROTOCOL,
            job_id: "job".into(),
            attempt: 1,
            engine: Engine::Native,
            module: "module".into(),
            environment: None,
            inputs: Vec::new(),
            inline_input: None,
            resources: Resources {
                threads: 1,
                ram_mb,
                vram_mb: 0,
                disk_mb: 0,
            },
            declared_mb: None,
            timeout_ms: 60_000,
            lease_ms: 30_000,
        };
        let monitor = Monitor::start(false).unwrap();
        let python = Path::new("python3");
        let priority = Priority::Normal;
        run(python, folder.path(), &[], &job, priority, &monitor).await
    }

    /// Runs Python code that declared `ram_mb`, and returns how it failed.
    async fn fail(code: &str, ram_mb: u64) -> Result<Failure> {
        let result = run_code(code, ram_mb).await;
        result.map(|result| result.expect_err("the job must fail"))
    }

    #[tokio::test]
    async fn processes_of_a_job_die_when_the_worker_drops_it() {
        let folder = tempfile::tempdir().unwrap();
        let pid_file = folder.path().join("pid");
        // The job never lets its other thread run, which would also kill them.
        let code = format!(
            "import os, subprocess, sys
    sys.setswitchinterval(1000)
    child = subprocess.Popen(['sleep', '60'])
    with open('pid', 'w') as file: file.write(str(child.pid))
    os.rename('pid', {pid_file:?})
    while True: pass"
        );
        let started = async {
            while !pid_file.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            _ = run_code(&code, 500) => panic!("the job must not end"),
            _ = started => {}
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("the job did not start"),
        }
        let pid: i32 = std::fs::read_to_string(&pid_file).unwrap().parse().unwrap();
        for _ in 0..100 {
            // SAFETY: plain system call, which only asks if the process exists.
            if unsafe { libc::kill(pid, 0) } != 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("a process of the job still runs");
    }

    #[tokio::test]
    async fn only_the_end_of_a_log_is_read() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("log");
        std::fs::write(&path, "short").unwrap();
        assert_eq!(end_of(&path).await.unwrap(), "short");

        let mut log = File::create(&path).unwrap();
        log.set_len(1 << 30).unwrap();
        std::io::Seek::seek(&mut log, SeekFrom::End(0)).unwrap();
        std::io::Write::write_all(&mut log, b"ValueError: the end").unwrap();
        let end = end_of(&path).await.unwrap();
        assert_eq!(end.len() as u64, MAX_LOG_BYTES);
        assert!(end.ends_with("ValueError: the end"));
    }

    #[tokio::test]
    async fn lack_of_memory_is_a_failure_of_the_job_only_if_the_machine_has_it() {
        // No machine has the second amount.
        let (some, too_much) = (500, 1 << 40);
        for code in ["bytearray(1 << 60)", "import os; os.kill(os.getpid(), 9)"] {
            let failure = fail(code, some).await.unwrap();
            assert_eq!(failure.reason, FailReason::Exception, "{code}");
            let error = fail(code, too_much).await.err().unwrap();
            let kind = error.downcast_ref().map(std::io::Error::kind);
            assert_eq!(kind, Some(ErrorKind::OutOfMemory), "{error:#}");
        }
        // Other errors belong to the job even then.
        let failure = fail("raise ValueError", too_much).await;
        assert!(failure.unwrap().error.contains("ValueError"));
    }
}
