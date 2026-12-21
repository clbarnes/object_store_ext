use std::sync::{Arc, Mutex as SyncMutex};

use bytes::{Bytes, BytesMut};
use futures::lock::Mutex;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use pyo3::{exceptions::PyStopAsyncIteration, prelude::*, types::PyDict};
use pyo3_async_runtimes::tokio::future_into_py;
use pyo3_bytes::PyBytes;

pub(crate) type Stream<T> = Arc<Mutex<BoxStream<'static, PyResult<T>>>>;
pub(crate) type Iter<T> = SyncMutex<Box<dyn Iterator<Item = PyResult<T>> + Send>>;
pub(crate) type Batch = Vec<Py<PyDict>>;

pub(crate) fn iter<T>(items: impl Iterator<Item = PyResult<T>> + Send + 'static) -> Iter<T> {
    SyncMutex::new(Box::new(items.fuse()))
}

pub(crate) fn stream<T>(
    items: impl futures::Stream<Item = PyResult<T>> + Send + 'static,
) -> Stream<T> {
    Arc::new(Mutex::new(items.fuse().boxed()))
}

fn next_async<'py, T>(py: Python<'py>, stream: &Stream<T>) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    let stream = stream.clone();
    future_into_py(py, async move {
        stream
            .lock()
            .await
            .try_next()
            .await?
            .ok_or_else(|| PyStopAsyncIteration::new_err(()))
    })
}

/// Iteration and buffering consume the same response body.
#[pyclass(frozen)]
pub struct Download {
    #[pyo3(get)]
    pub meta: Py<PyDict>,
    #[pyo3(get)]
    pub attributes: Py<PyDict>,
    #[pyo3(get)]
    pub range: (u64, u64),
    pub(crate) body: Iter<PyBytes>,
}

impl Download {
    /// Wrap a synchronous byte iterator and its obspec response metadata.
    pub fn new(
        meta: Py<PyDict>,
        range: (u64, u64),
        attributes: Py<PyDict>,
        chunks: impl Iterator<Item = PyResult<Bytes>> + Send + 'static,
    ) -> Self {
        Self {
            meta,
            range,
            attributes,
            body: iter(chunks.map(|chunk| chunk.map(PyBytes::from))),
        }
    }
}

/// Asynchronous iteration and buffering consume the same response body.
#[pyclass(frozen)]
pub struct DownloadAsync {
    #[pyo3(get)]
    pub meta: Py<PyDict>,
    #[pyo3(get)]
    pub attributes: Py<PyDict>,
    #[pyo3(get)]
    pub range: (u64, u64),
    pub(crate) body: Stream<PyBytes>,
}

impl DownloadAsync {
    /// Wrap a byte stream and its obspec response metadata.
    pub fn new(
        meta: Py<PyDict>,
        range: (u64, u64),
        attributes: Py<PyDict>,
        chunks: impl futures::Stream<Item = PyResult<Bytes>> + Send + 'static,
    ) -> Self {
        Self {
            meta,
            range,
            attributes,
            body: stream(chunks.map_ok(PyBytes::from)),
        }
    }
}

fn collect_iter(iter: &Iter<PyBytes>) -> PyResult<PyBytes> {
    let mut iter = iter.lock().unwrap();
    let Some(first) = iter.next().transpose()? else {
        return Ok(PyBytes::default());
    };
    let Some(second) = iter.next().transpose()? else {
        return Ok(first);
    };
    let mut bytes = join(first, second);
    for chunk in iter.by_ref() {
        bytes.extend_from_slice(chunk?.as_slice());
    }
    Ok(bytes.into())
}

fn join(first: PyBytes, second: PyBytes) -> BytesMut {
    let mut bytes = BytesMut::with_capacity(first.as_slice().len() + second.as_slice().len());
    bytes.extend_from_slice(first.as_slice());
    bytes.extend_from_slice(second.as_slice());
    bytes
}

async fn collect(stream: Stream<PyBytes>) -> PyResult<PyBytes> {
    let mut stream = stream.lock().await;
    let Some(first) = stream.try_next().await? else {
        return Ok(PyBytes::default());
    };
    let Some(second) = stream.try_next().await? else {
        return Ok(first);
    };
    let mut bytes = join(first, second);
    while let Some(chunk) = stream.try_next().await? {
        bytes.extend_from_slice(chunk.as_slice());
    }
    Ok(bytes.into())
}

#[pymethods]
impl Download {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<PyBytes>> {
        py.detach(|| self.body.lock().unwrap().next().transpose())
    }

    fn buffer(&self, py: Python<'_>) -> PyResult<PyBytes> {
        py.detach(|| collect_iter(&self.body))
    }
}

#[pymethods]
impl DownloadAsync {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        next_async(py, &self.body)
    }

    fn buffer_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        future_into_py(py, collect(self.body.clone()))
    }
}

#[test]
fn download_preserves_chunk_allocations() -> PyResult<()> {
    use pyo3::buffer::PyBuffer;

    Python::initialize();
    Python::attach(|py| {
        let download = |chunks: Vec<Bytes>| {
            let size = chunks.iter().map(|b| b.len() as u64).sum();
            let stream = chunks.into_iter().map(Ok);
            let meta = PyDict::new(py).unbind();
            let attrs = PyDict::new(py).unbind();
            Bound::new(py, Download::new(meta, (0, size), attrs, stream))
        };
        for method in ["__next__", "buffer"] {
            let chunk = Bytes::from(vec![1, 2, 3, 4]).slice(1..);
            let ptr = chunk.as_ptr();
            let result = download(vec![chunk])?;
            let view = PyBuffer::<u8>::get(&result.call_method0(method)?)?;
            assert!(view.readonly());
            assert_eq!(view.buf_ptr().cast_const().cast::<u8>(), ptr);
            let empty = result.call_method0("buffer")?;
            assert_eq!(empty.len()?, 0);
            drop(result);
            assert_eq!(view.to_vec(py)?, [2, 3, 4]);
        }
        let result = download(vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cd")])?;
        let view = PyBuffer::<u8>::get(&result.call_method0("buffer")?)?;
        assert_eq!(view.to_vec(py)?, b"abcd");

        let chunk = Bytes::from(vec![1, 2, 3]);
        let ptr = chunk.as_ptr();
        let parts = crate::python::box_iterator(crate::GetResult {
            meta: Default::default(),
            range: 0..3,
            attributes: Default::default(),
            body: std::iter::once(Ok(chunk)),
        });
        let result = Bound::new(py, crate::python::download(py, parts)?)?;
        let view = PyBuffer::<u8>::get(&result.call_method0("buffer")?)?;
        drop(result);
        assert_eq!(view.buf_ptr().cast_const().cast::<u8>(), ptr);
        assert_eq!(view.to_vec(py)?, [1, 2, 3]);
        Ok(())
    })
}

#[pyclass(frozen)]
pub struct Listing(pub(crate) Iter<Batch>);

#[pymethods]
impl Listing {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Batch>> {
        py.detach(|| self.0.lock().unwrap().next().transpose())
    }
}

#[pyclass(frozen)]
pub struct ListingAsync(pub(crate) Stream<Batch>);

#[pymethods]
impl ListingAsync {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        next_async(py, &self.0)
    }
}
