//! Python bindings for the alloy master.

use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use alloy_core::JobOptions;
use alloy_core::environment::Environment;
use alloy_core::protocol::Resources;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::runtime::Runtime;

static RUNTIME: LazyLock<Runtime> =
    LazyLock::new(|| Runtime::new().expect("could not start the async runtime"));

/// Waits for `future` without holding the GIL, and lets Ctrl-C interrupt it.
fn wait<T: Send>(py: Python<'_>, future: impl Future<Output = T> + Send) -> PyResult<T> {
    let mut future = Box::pin(future);
    loop {
        let result = py.detach(|| {
            RUNTIME.block_on(async {
                tokio::time::timeout(Duration::from_millis(100), &mut future).await
            })
        });
        match result {
            Ok(value) => return Ok(value),
            Err(_) => py.check_signals()?,
        }
    }
}

#[pyclass(frozen)]
struct Cluster(Arc<alloy_core::Cluster>);

#[pymethods]
impl Cluster {
    /// Runs `module` once per input, on any worker. It is a Python file that
    /// defines `run`, or a WebAssembly module, which gets no `env` or `vram_mb`.
    ///
    /// Returns an iterator over the outputs, in the same order as the inputs.
    /// `env` is the `pyproject.toml` of a uv project. Nodes install the packages of
    /// its `uv.lock` in an isolated environment.
    /// `threads`, `ram_mb` and `disk_mb` are what each job needs. It only goes to
    /// nodes with that much to spare, and fails if it uses more memory.
    /// `vram_mb` is GPU memory. Jobs that do not ask for it do not see the GPU.
    /// A job that fails or loses its worker for `lease_s` is tried again, up to 3
    /// times in total. One that takes longer than `timeout_s` fails at once.
    /// With `resume`, outputs are kept for a week, and jobs with the same module,
    /// packages and input are not run again. Use it to continue after a crash.
    #[pyo3(signature = (module, inputs, *, env = None, threads = 1, ram_mb = 512, vram_mb = 0, disk_mb = 100, timeout_s = 3600.0, lease_s = 30.0, resume = false))]
    #[allow(clippy::too_many_arguments)]
    fn map(
        &self,
        py: Python<'_>,
        module: PathBuf,
        inputs: Vec<Vec<u8>>,
        env: Option<PathBuf>,
        threads: u32,
        ram_mb: u64,
        vram_mb: u64,
        disk_mb: u64,
        timeout_s: f64,
        lease_s: f64,
        resume: bool,
    ) -> PyResult<Batch> {
        if threads == 0 {
            return Err(PyValueError::new_err("threads must be at least 1"));
        }
        let environment = match env {
            Some(path) => Some(wait(py, Environment::load(&path))??),
            None => None,
        };
        let options = JobOptions {
            resume,
            environment,
            resources: Resources {
                threads,
                ram_mb,
                vram_mb,
                disk_mb,
            },
            timeout: seconds("timeout_s", timeout_s)?,
            lease: seconds("lease_s", lease_s)?,
        };
        let module = std::fs::read(module)?;
        let batch = wait(py, self.0.map(&module, &inputs, &options))??;
        Ok(Batch(batch))
    }
}

fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    match Duration::try_from_secs_f64(value) {
        Ok(duration) if duration >= Duration::from_millis(1) => Ok(duration),
        _ => Err(PyValueError::new_err(format!("{name} must be positive"))),
    }
}

#[pyclass]
struct Batch(alloy_core::Batch);

#[pymethods]
impl Batch {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        match wait(py, self.0.next())? {
            Some(output) => Ok(Some(PyBytes::new(py, &output?))),
            None => Ok(None),
        }
    }

    /// Name of the node that ran the job of the result returned last. `None` if
    /// an earlier run saved that result, with `resume`.
    #[getter]
    fn worker(&self) -> Option<&str> {
        self.0.worker()
    }
}

/// Connects to a cluster, with the folder `master` that `alloy-setup` created.
#[pyfunction]
#[pyo3(signature = (folder = PathBuf::from("cluster/master")))]
fn connect(py: Python<'_>, folder: PathBuf) -> PyResult<Cluster> {
    Ok(Cluster(wait(py, alloy_core::Cluster::connect(&folder))??))
}

#[pymodule]
fn alloy(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(connect, module)?)?;
    module.add_class::<Cluster>()?;
    module.add_class::<Batch>()
}
