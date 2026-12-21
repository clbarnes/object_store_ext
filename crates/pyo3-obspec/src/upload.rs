use bytes::Bytes;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use pyo3::{
    exceptions::{PyStopAsyncIteration, PyValueError},
    prelude::*,
    types::{PyBytes, PyMemoryView},
};

fn buffer(value: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if let Ok(buffer) = value.cast::<pyo3_bytes::PyBytes>() {
        return Ok(buffer.get().clone().into_inner());
    }
    if value.is_instance_of::<PyBytes>() {
        return Ok(value.extract()?);
    }
    Ok(PyMemoryView::from(value)?
        .call_method0("tobytes")?
        .extract()?)
}

type Chunks = Box<dyn Iterator<Item = PyResult<Bytes>> + Send>;

enum Input {
    Sync(Chunks),
    Async(BoxStream<'static, PyResult<Bytes>>),
}

/// Convert an obspec upload source to a stream on the caller's loop.
pub fn upload_stream(
    file: &Bound<'_, PyAny>,
    chunk_size: usize,
    allow_async: bool,
) -> PyResult<BoxStream<'static, PyResult<Bytes>>> {
    Ok(match input(file, chunk_size, allow_async)? {
        Input::Sync(iter) => stream::iter(iter).boxed(),
        Input::Async(stream) => stream,
    })
}

pub(crate) fn upload_iterator(
    file: &Bound<'_, PyAny>,
    chunk_size: usize,
    allow_async: bool,
) -> PyResult<Chunks> {
    Ok(match input(file, chunk_size, allow_async)? {
        Input::Sync(iter) => iter,
        // Only derived put_async can reach this branch, on a worker thread.
        Input::Async(stream) => Box::new(futures::executor::block_on_stream(stream)),
    })
}

fn input(file: &Bound<'_, PyAny>, chunk_size: usize, allow_async: bool) -> PyResult<Input> {
    if chunk_size == 0 {
        return Err(PyValueError::new_err("chunk_size must be positive"));
    }
    let py = file.py();
    if let Ok(data) = buffer(file) {
        return Ok(Input::Sync(Box::new(std::iter::once(Ok(data)))));
    }
    if allow_async && file.hasattr("__aiter__")? {
        // Even creating the awaitable may require a running loop (e.g. DownloadAsync).
        // Defer __anext__ until the coroutine is running on the caller's loop.
        static NEXT: pyo3::sync::PyOnceLock<Py<PyAny>> = pyo3::sync::PyOnceLock::new();
        let advance = NEXT.get_or_try_init(py, || -> PyResult<_> {
            let module = PyModule::from_code(
                py,
                c"async def advance(it): return await it.__anext__()",
                c"<pyo3-obspec>",
                c"_pyo3_obspec_upload",
            )?;
            Ok(module.getattr("advance")?.unbind())
        })?;
        let iter = file.call_method0("__aiter__")?.unbind();
        let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
        return Ok(Input::Async(
            stream::try_unfold((iter, locals), move |(iter, locals)| async move {
                let next = Python::attach(|py| {
                    pyo3_async_runtimes::into_future_with_locals(
                        &locals,
                        advance.bind(py).call1((iter.bind(py),))?,
                    )
                })?;
                match next.await {
                    Ok(item) => Ok(Some((
                        Python::attach(|py| buffer(item.bind(py)))?,
                        (iter, locals),
                    ))),
                    Err(e) if Python::attach(|py| e.is_instance_of::<PyStopAsyncIteration>(py)) => {
                        Ok(None)
                    }
                    Err(e) => Err(e),
                }
            })
            .boxed(),
        ));
    }
    if file.hasattr("read")? || file.hasattr("__fspath__")? {
        let reader = if file.hasattr("read")? {
            file.clone()
        } else {
            py.import("builtins")?.call_method1("open", (file, "rb"))?
        }
        .unbind();
        return Ok(Input::Sync(Box::new(std::iter::from_fn(move || {
            let data =
                Python::attach(|py| buffer(&reader.bind(py).call_method1("read", (chunk_size,))?));
            data.map(|data| (!data.is_empty()).then_some(data))
                .transpose()
        }))));
    }
    let iter = file.try_iter()?.unbind();
    Ok(Input::Sync(Box::new(std::iter::from_fn(move || {
        Python::attach(|py| iter.bind(py).clone().next().map(|item| buffer(&item?)))
    }))))
}
