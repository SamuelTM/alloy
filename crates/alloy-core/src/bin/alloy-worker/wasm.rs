//! Runs the WebAssembly code of a job inside the worker, in a sandbox.
//!
//! The module exports `memory`, `alloc(len: u32) -> u32` and
//! `run(address: u32, len: u32) -> u64`, and imports nothing, so it cannot reach
//! files, the network or the clock. The worker asks `alloc` for space, puts the
//! input there and calls `run`. The answer says where the output is: its address
//! in the high 32 bits, and its length in the low ones.

use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use alloy_core::protocol::FailReason;
use anyhow::{Context, Result};
use tokio::sync::oneshot;
use wasmtime::{Config, Engine, Instance, Module, ResourceLimiter, Store, UpdateDeadline};

use crate::config::Priority;
use crate::process::{Failure, MAX_ERROR_CHARS, last_chars, out_of_memory};

/// How often a running module checks whether it must stop.
const TICK: Duration = Duration::from_millis(100);
const MAX_MODULES: usize = 32;
/// Tables live outside of the memory that the limit counts.
const MAX_TABLE_ELEMENTS: usize = 1_000_000;

pub struct Wasm {
    engine: Engine,
    /// Compiled modules of the latest batches, by object name.
    modules: Mutex<HashMap<String, Module>>,
}

/// One execution of a module.
pub struct Run {
    /// Object name of the module, and its bytes.
    pub name: String,
    pub module: Arc<Vec<u8>>,
    pub input: PathBuf,
    pub output: PathBuf,
    pub ram_mb: u64,
    pub timeout: Duration,
    pub priority: Priority,
}

/// Keeps the memory of a module within what the job declared.
struct Limits {
    max_bytes: usize,
    exceeded: bool,
    /// Whether the job and the module allow the growth that is being tried.
    allowed: bool,
    /// Whether the system did not give memory that they allow.
    refused: bool,
}

impl ResourceLimiter for Limits {
    fn memory_growing(
        &mut self,
        _: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let fits = desired <= self.max_bytes;
        self.exceeded |= !fits;
        self.allowed = fits && maximum.is_none_or(|maximum| desired <= maximum);
        Ok(fits)
    }

    fn memory_grow_failed(&mut self, _: wasmtime::Error) -> wasmtime::Result<()> {
        // A growth past what any module can have comes here without being tried.
        self.refused |= std::mem::take(&mut self.allowed);
        Ok(())
    }

    fn table_growing(
        &mut self,
        _: usize,
        desired: usize,
        _: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= MAX_TABLE_ELEMENTS)
    }

    // Each memory has the whole limit, so there can only be one.
    fn memories(&self) -> usize {
        1
    }
}

/// Tells the thread of a module to stop when the job is dropped.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Wasm {
    pub fn start() -> Result<Arc<Self>> {
        let engine = Engine::new(Config::new().epoch_interruption(true))?;
        let ticking = engine.weak();
        std::thread::spawn(move || {
            while let Some(engine) = ticking.upgrade() {
                engine.increment_epoch();
                std::thread::sleep(TICK);
            }
        });
        Ok(Arc::new(Self {
            engine,
            modules: Mutex::default(),
        }))
    }

    /// Runs a module with the input file, and writes the output file. Returns the
    /// most RAM that the module had, in MB.
    ///
    /// The outer error means that this machine could not run the job at all.
    pub async fn run(self: &Arc<Self>, run: Run) -> Result<Result<u64, Failure>> {
        let stopped = Arc::new(AtomicBool::new(false));
        // Dropping this future does not stop the thread by itself.
        let _stop = StopOnDrop(stopped.clone());
        let (sender, receiver) = oneshot::channel();
        let wasm = self.clone();
        // The thread ends with the job, and so does its priority.
        std::thread::spawn(move || {
            if run.priority == Priority::Low {
                lower_priority();
            }
            let _ = sender.send(wasm.run_here(&run, stopped));
        });
        receiver.await.context("the module crashed the thread")?
    }

    fn run_here(&self, run: &Run, stopped: Arc<AtomicBool>) -> Result<Result<u64, Failure>> {
        let fail = |reason, error: String| {
            let error = last_chars(&error, MAX_ERROR_CHARS);
            Ok(Err(Failure { reason, error }))
        };
        let module = match self.module(&run.name, &run.module) {
            Ok(module) => module,
            Err(error) => return fail(FailReason::Exception, format!("invalid module: {error:#}")),
        };

        let limits = Limits {
            max_bytes: usize::try_from(run.ram_mb << 20).unwrap_or(usize::MAX),
            exceeded: false,
            allowed: false,
            refused: false,
        };
        let mut store = Store::new(&self.engine, limits);
        store.limiter(|limits| limits);
        let deadline = Instant::now() + run.timeout;
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(move |_| {
            if stopped.load(Ordering::Relaxed) || Instant::now() >= deadline {
                wasmtime::bail!("stopped");
            }
            Ok(UpdateDeadline::Continue(1))
        });

        let error = match execute(&mut store, &module, &run.input, &run.output) {
            Ok(used_mb) => return Ok(Ok(used_mb)),
            Err(error) => error,
        };
        // Errors of the disk are problems of this node. The others come from the module.
        if error.is::<std::io::Error>() {
            return Err(error);
        }
        if store.data().exceeded {
            let error = format!("needed more than the {} MB of RAM that it had", run.ram_mb);
            fail(FailReason::ResourceLimitExceeded, error)
        } else if Instant::now() >= deadline {
            fail(
                FailReason::Timeout,
                format!("ran for more than {:?}", run.timeout),
            )
        } else if store.data().refused {
            Err(out_of_memory(run.ram_mb, &format!("{error:#}")))
        } else {
            fail(FailReason::Exception, format!("{error:#}"))
        }
    }

    /// Compiles the module of a batch for its first job only.
    fn module(&self, name: &str, bytes: &[u8]) -> Result<Module> {
        // Held while compiling, so that the next jobs of the batch wait for the
        // result instead of compiling again.
        let mut modules = self.modules.lock().unwrap();
        if let Some(module) = modules.get(name) {
            return Ok(module.clone());
        }
        let module = Module::new(&self.engine, bytes)?;
        // Old batches are not coming back.
        if modules.len() >= MAX_MODULES {
            modules.clear();
        }
        modules.insert(name.into(), module.clone());
        Ok(module)
    }
}

fn execute(store: &mut Store<Limits>, module: &Module, input: &Path, output: &Path) -> Result<u64> {
    let mut file = File::open(input)?;
    let len = file.metadata()?.len();
    let len = u32::try_from(len)
        .ok()
        .context("the input is too big for a module")?;

    let instance = Instance::new(&mut *store, module, &[])?;
    let memory = instance.get_memory(&mut *store, "memory");
    let memory = memory.context("the module does not export `memory`")?;
    let alloc = instance.get_typed_func::<u32, u32>(&mut *store, "alloc")?;
    let run = instance.get_typed_func::<(u32, u32), u64>(&mut *store, "run")?;

    let address = alloc.call(&mut *store, len)?;
    // Straight from the disk, so that a big input is not in memory twice.
    let space = part(memory.data_mut(&mut *store), address, len);
    file.read_exact(space.context("`alloc` returned an address outside of the memory")?)?;
    let answer = run.call(&mut *store, (address, len))?;
    let data = part(
        memory.data_mut(&mut *store),
        (answer >> 32) as u32,
        answer as u32,
    );
    std::fs::write(
        output,
        data.context("`run` returned an output outside of the memory")?,
    )?;
    // The memory of a module never shrinks.
    Ok((memory.data_size(&store) as u64).div_ceil(1 << 20))
}

fn part(memory: &mut [u8], address: u32, len: u32) -> Option<&mut [u8]> {
    memory.get_mut(address as usize..)?.get_mut(..len as usize)
}

/// Makes the current thread give way to the programs of the owner. Failing only
/// means that the job runs with normal priority.
fn lower_priority() {
    // SAFETY: plain system calls, which only change the calling thread.
    unsafe {
        // Linux applies this to one thread, unlike other systems.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        libc::setpriority(libc::PRIO_PROCESS, 0, 19);
        #[cfg(target_os = "macos")]
        libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0);
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Threading::{
                GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_BELOW_NORMAL,
            };
            SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_BELOW_NORMAL);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A module that returns its input, after running `body`. Also returns the MB
    /// that it had.
    async fn run(body: &str, ram_mb: u64, timeout: Duration) -> Result<(Vec<u8>, u64), Failure> {
        let wasm = Wasm::start().unwrap();
        run_on(wasm, body, ram_mb, timeout).await.unwrap()
    }

    async fn run_on(
        wasm: Arc<Wasm>,
        body: &str,
        ram_mb: u64,
        timeout: Duration,
    ) -> Result<Result<(Vec<u8>, u64), Failure>> {
        let text = format!(
            r#"(module
                {body}
                (func (export "alloc") (param i32) (result i32) (i32.const 1024))
                (func (export "run") (param $address i32) (param $len i32) (result i64)
                    (call $body)
                    (i64.or
                        (i64.shl (i64.extend_i32_u (local.get $address)) (i64.const 32))
                        (i64.extend_i32_u (local.get $len)))))"#
        );
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("input"), b"hello").unwrap();
        let run = Run {
            name: "module".into(),
            module: Arc::new(wat::parse_str(text).unwrap()),
            input: folder.path().join("input"),
            output: folder.path().join("output"),
            ram_mb,
            timeout,
            priority: Priority::Low,
        };
        let result = wasm.run(run).await?;
        Ok(result.map(|used_mb| {
            (
                std::fs::read(folder.path().join("output")).unwrap(),
                used_mb,
            )
        }))
    }

    const MEMORY: &str = r#"(memory (export "memory") 1)"#;
    const LONG: Duration = Duration::from_secs(60);

    #[tokio::test]
    async fn gives_the_input_and_takes_the_output() {
        let body = format!("{MEMORY} (func $body)");
        let (output, used_mb) = run(&body, 1, LONG).await.ok().unwrap();
        assert_eq!((&output[..], used_mb), (&b"hello"[..], 1));
    }

    #[tokio::test]
    async fn trap_is_a_failure_of_the_job() {
        let body = format!("{MEMORY} (func $body (unreachable))");
        let failure = run(&body, 1, LONG).await.err().unwrap();
        assert_eq!(failure.reason, FailReason::Exception);
        assert!(failure.error.contains("unreachable"), "{}", failure.error);
    }

    #[tokio::test]
    async fn module_cannot_import_anything() {
        let body = format!(r#"(import "env" "open" (func)) {MEMORY} (func $body)"#);
        let failure = run(&body, 1, LONG).await.err().unwrap();
        assert_eq!(failure.reason, FailReason::Exception);
    }

    #[tokio::test]
    async fn memory_stays_within_what_the_job_declared() {
        // Asks for 64 MB more, and stops if it does not get them.
        let grow =
            "(if (i32.eq (memory.grow (i32.const 1024)) (i32.const -1)) (then (unreachable)))";
        let body = format!("{MEMORY} (func $body {grow})");
        assert_eq!(run(&body, 100, LONG).await.ok().unwrap().1, 65);
        let failure = run(&body, 10, LONG).await.err().unwrap();
        assert_eq!(failure.reason, FailReason::ResourceLimitExceeded);
        // The first 64 KB already count.
        let failure = run(&format!("{MEMORY} (func $body)"), 0, LONG)
            .await
            .err()
            .unwrap();
        assert_eq!(failure.reason, FailReason::ResourceLimitExceeded);
    }

    #[tokio::test]
    async fn memory_that_the_machine_refuses_is_not_a_failure_of_the_job() {
        // This engine has 1 MB for each memory, like a machine without more.
        let mut config = Config::new();
        config.epoch_interruption(true);
        config.memory_may_move(false).memory_reservation(1 << 20);
        config.memory_reservation_for_growth(0);
        let engine = Engine::new(&config).unwrap();
        let wasm = Arc::new(Wasm {
            engine,
            modules: Mutex::default(),
        });
        let grow =
            "(if (i32.eq (memory.grow (i32.const 100)) (i32.const -1)) (then (unreachable)))";
        let body = format!("{MEMORY} (func $body {grow})");
        let error = run_on(wasm, &body, 100, LONG).await.err().unwrap();
        let kind = error.downcast_ref().map(std::io::Error::kind);
        assert_eq!(kind, Some(std::io::ErrorKind::OutOfMemory), "{error:#}");

        // Here the module itself does not allow more than 2 pages.
        let body = format!(r#"(memory (export "memory") 1 2) (func $body {grow})"#);
        let failure = run(&body, 100, LONG).await.err().unwrap();
        assert_eq!(failure.reason, FailReason::Exception);
    }

    #[tokio::test]
    async fn endless_module_stops_at_its_timeout() {
        let body = format!("{MEMORY} (func $body (loop (br 0)))");
        let start = Instant::now();
        let failure = run(&body, 1, Duration::from_millis(300))
            .await
            .err()
            .unwrap();
        assert_eq!(failure.reason, FailReason::Timeout);
        assert!(start.elapsed() < Duration::from_secs(10));
    }

    #[tokio::test]
    async fn endless_module_stops_when_the_job_is_dropped() {
        let wasm = Wasm::start().unwrap();
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("input"), b"").unwrap();
        let text = format!(
            r#"(module {MEMORY}
                (func (export "alloc") (param i32) (result i32) (i32.const 0))
                (func (export "run") (param i32 i32) (result i64) (loop (br 0)) (i64.const 0)))"#
        );
        let run = Run {
            name: "module".into(),
            module: Arc::new(wat::parse_str(text).unwrap()),
            input: folder.path().join("input"),
            output: folder.path().join("output"),
            ram_mb: 1,
            timeout: LONG,
            priority: Priority::Normal,
        };
        let job = wasm.run(run);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), job)
                .await
                .is_err()
        );
        // The thread of the module holds the other reference until it ends.
        let start = Instant::now();
        while Arc::strong_count(&wasm) > 1 {
            assert!(start.elapsed() < Duration::from_secs(10), "still running");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
