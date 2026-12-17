//! Python bindings for the alloy master.

use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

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
    /// Runs the Python file `module` once per input, on any worker.
    ///
    /// Returns an iterator over the outputs, in the same order as the inputs.
    fn map(&self, py: Python<'_>, module: PathBuf, inputs: Vec<Vec<u8>>) -> PyResult<Batch> {
        let module = std::fs::read(module)?;
        Ok(Batch(wait(py, self.0.map(&module, &inputs))??))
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
}

/// Connects to the NATS server of the cluster.
#[pyfunction]
#[pyo3(signature = (url = "nats://127.0.0.1:4222"))]
fn connect(py: Python<'_>, url: &str) -> PyResult<Cluster> {
    Ok(Cluster(wait(py, alloy_core::Cluster::connect(url))??))
}

#[pymodule]
fn alloy(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(connect, module)?)?;
    module.add_class::<Cluster>()?;
    module.add_class::<Batch>()
}
