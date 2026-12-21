//! Python conversions shared by generated wrappers.
mod adapters;
mod ranges;
pub use adapters::{
    download_from_async, download_from_sync, listing_from_async, listing_from_sync,
};
pub use pyo3_bytes::PyBytes;
pub use ranges::{bounds, ranges};

use crate::{
    Bytes, Download, DownloadAsync, GetOptions, GetRangeSpec, GetResult, ListResult, Listing,
    ListingAsync, ObjectMeta, PutMode, PutOptions, PutResult, Stream,
    streams::{self, Batch},
};
use futures::{StreamExt, TryStreamExt};
use jiff::Timestamp;
use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyDateTime, PyDelta, PyDeltaAccess, PyDict, PyTzInfo},
};

// PyO3's native jiff conversion targets 0.2, not 1. Use integer timedelta
// arithmetic to preserve microseconds and dates before the Unix epoch.
pub fn timestamp(value: &Bound<'_, PyAny>) -> PyResult<Timestamp> {
    let epoch = datetime(value.py(), Timestamp::UNIX_EPOCH)?;
    let delta = value
        .cast::<PyDateTime>()?
        .sub(epoch)?
        .cast_into::<PyDelta>()?;
    let seconds = i64::from(delta.get_days()) * 86400 + i64::from(delta.get_seconds());
    Timestamp::new(seconds, delta.get_microseconds() * 1000)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

fn datetime(py: Python<'_>, ts: Timestamp) -> PyResult<Bound<'_, PyDateTime>> {
    let dt = jiff::tz::Offset::UTC.to_datetime(ts);
    let utc = PyTzInfo::utc(py)?;
    PyDateTime::new(
        py,
        i32::from(dt.year()),
        dt.month() as u8,
        dt.day() as u8,
        dt.hour() as u8,
        dt.minute() as u8,
        dt.second() as u8,
        dt.subsec_nanosecond() as u32 / 1000,
        Some(&utc),
    )
}

fn optional_timestamp(value: &Bound<'_, PyAny>) -> PyResult<Option<Timestamp>> {
    (!value.is_none()).then(|| timestamp(value)).transpose()
}

#[test]
fn python_timestamp_roundtrip() -> PyResult<()> {
    Python::initialize();
    Python::attach(|py| {
        let ts = Timestamp::new(0, -123_456_000).unwrap();
        let dt = datetime(py, ts)?;
        assert_eq!(timestamp(&dt)?, ts);
        let offset = py
            .import("datetime")?
            .getattr("datetime")?
            .call_method1("fromisoformat", ("1970-01-01T00:59:59.876544+01:00",))?;
        assert_eq!(timestamp(&offset)?, ts);
        Ok(())
    })
}

fn exception(err: crate::Error) -> PyErr {
    let err = match err.downcast::<PyErr>() {
        Ok(original) => return *original,
        Err(err) => err,
    };
    #[cfg(feature = "object_store")]
    let err = match err.downcast::<object_store::Error>() {
        Ok(original) => return Python::attach(|py| crate::error(py, *original)),
        Err(err) => err,
    };
    PyRuntimeError::new_err(err.to_string())
}

pub fn sync<T: Send, R>(
    py: Python<'_>,
    call: impl FnOnce() -> crate::Result<T> + Send,
    convert: fn(Python<'_>, T) -> PyResult<R>,
) -> PyResult<R> {
    convert(py, py.detach(call).map_err(exception)?)
}

pub fn sync_from_async<T: Send, R>(
    py: Python<'_>,
    future: impl Future<Output = crate::Result<T>> + Send,
    convert: fn(Python<'_>, T) -> PyResult<R>,
) -> PyResult<R> {
    sync(
        py,
        || pyo3_async_runtimes::tokio::get_runtime().block_on(future),
        convert,
    )
}

pub fn to_thread<T, R>(
    py: Python<'_>,
    call: impl FnOnce() -> crate::Result<T> + Send + 'static,
    convert: fn(Python<'_>, T) -> PyResult<R>,
) -> PyResult<Bound<'_, PyAny>>
where
    T: Send + 'static,
    R: for<'a> IntoPyObject<'a> + 'static,
{
    // Python callables are reusable, but a call can own a single-use upload stream.
    let call = std::sync::Mutex::new(Some(call));
    let worker = pyo3::types::PyCFunction::new_closure(py, None, None, move |args, _| {
        use pyo3::IntoPyObjectExt;
        let call = call.lock().unwrap().take().ok_or_else(|| {
            PyRuntimeError::new_err("storage operation has already been consumed")
        })?;
        sync(args.py(), call, convert)?.into_py_any(args.py())
    })?;
    py.import("asyncio")?.call_method1("to_thread", (worker,))
}

pub fn schedule<T, R>(
    py: Python<'_>,
    future: impl Future<Output = crate::Result<T>> + Send + 'static,
    convert: fn(Python<'_>, T) -> PyResult<R>,
) -> PyResult<Bound<'_, PyAny>>
where
    T: Send + 'static,
    R: for<'a> IntoPyObject<'a> + Send + 'static,
{
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let value = future.await.map_err(exception)?;
        Python::attach(|py| convert(py, value))
    })
}

pub fn buffer(_: Python<'_>, bytes: crate::Bytes) -> PyResult<PyBytes> {
    Ok(bytes.into())
}

pub fn buffers(_: Python<'_>, bytes: Vec<crate::Bytes>) -> PyResult<Vec<PyBytes>> {
    Ok(bytes.into_iter().map(PyBytes::from).collect())
}

pub fn identity<T>(_: Python<'_>, value: T) -> PyResult<T> {
    Ok(value)
}

pub fn meta(py: Python<'_>, m: ObjectMeta) -> PyResult<Py<PyDict>> {
    let d = PyDict::new(py);
    d.set_item("path", m.path)?;
    d.set_item("last_modified", datetime(py, m.last_modified)?)?;
    d.set_item("size", m.size)?;
    d.set_item("e_tag", m.e_tag)?;
    d.set_item("version", m.version)?;
    Ok(d.unbind())
}

const BATCH_SIZE: usize = 1000;

fn batch(items: Vec<ObjectMeta>) -> PyResult<Batch> {
    Python::attach(|py| items.into_iter().map(|m| meta(py, m)).collect())
}

fn batches(
    mut files: impl Iterator<Item = crate::Result<ObjectMeta>>,
) -> impl Iterator<Item = PyResult<Batch>> {
    std::iter::from_fn(move || {
        match files
            .by_ref()
            .take(BATCH_SIZE)
            .collect::<crate::Result<Vec<_>>>()
        {
            Ok(items) if items.is_empty() => None,
            Ok(items) => Some(batch(items)),
            Err(err) => Some(Err(exception(err))),
        }
    })
}

fn stream_batches(
    files: impl Stream<Item = crate::Result<ObjectMeta>> + Send + 'static,
) -> impl Stream<Item = PyResult<Batch>> + Send + 'static {
    files
        .try_chunks(BATCH_SIZE)
        .map(|items| batch(items.map_err(|e| exception(e.1))?))
}

pub fn listing(
    _: Python<'_>,
    files: impl Iterator<Item = crate::Result<ObjectMeta>> + Send + 'static,
) -> PyResult<Listing> {
    Ok(Listing(streams::iter(batches(files))))
}

pub fn listing_async(
    _: Python<'_>,
    files: impl Stream<Item = crate::Result<ObjectMeta>> + Send + 'static,
) -> PyResult<ListingAsync> {
    Ok(ListingAsync(streams::stream(stream_batches(files))))
}

pub fn box_listing(
    files: impl Iterator<Item = crate::Result<ObjectMeta>> + Send + 'static,
) -> crate::MetaIterator {
    Box::new(files)
}

pub fn delimiter(py: Python<'_>, listing: ListResult) -> PyResult<Py<PyDict>> {
    let d = PyDict::new(py);
    d.set_item("common_prefixes", listing.common_prefixes)?;
    d.set_item(
        "objects",
        listing
            .objects
            .into_iter()
            .map(|m| meta(py, m))
            .collect::<PyResult<Vec<_>>>()?,
    )?;
    Ok(d.unbind())
}

pub type SyncParts = GetResult<streams::Iter<PyBytes>>;
pub type AsyncParts = crate::GetResultAsync<streams::Stream<PyBytes>>;

pub fn box_iterator(
    result: GetResult<impl Iterator<Item = crate::Result<Bytes>> + Send + 'static>,
) -> SyncParts {
    result
        .map_body(|iter| streams::iter(iter.map(|item| item.map(PyBytes::from).map_err(exception))))
}

pub fn box_stream(
    result: crate::GetResultAsync<impl Stream<Item = crate::Result<Bytes>> + Send + 'static>,
) -> AsyncParts {
    result.map_body(|stream| streams::stream(stream.map_ok(PyBytes::from).map_err(exception)))
}

pub fn download(py: Python<'_>, result: SyncParts) -> PyResult<Download> {
    Ok(Download {
        meta: meta(py, result.meta)?,
        range: (result.range.start, result.range.end),
        attributes: result.attributes.into_pyobject(py)?.unbind(),
        body: result.body,
    })
}

pub fn download_async(py: Python<'_>, result: AsyncParts) -> PyResult<DownloadAsync> {
    Ok(DownloadAsync {
        meta: meta(py, result.meta)?,
        range: (result.range.start, result.range.end),
        attributes: result.attributes.into_pyobject(py)?.unbind(),
        body: result.body,
    })
}

pub fn parse_options(options: Option<&Bound<'_, PyDict>>) -> PyResult<GetOptions> {
    let mut opts = GetOptions::default();
    let Some(options) = options else {
        return Ok(opts);
    };
    for (key, value) in options.iter() {
        match key.extract::<&str>()? {
            "if_match" => opts.if_match = value.extract()?,
            "if_none_match" => opts.if_none_match = value.extract()?,
            "if_modified_since" => opts.if_modified_since = optional_timestamp(&value)?,
            "if_unmodified_since" => opts.if_unmodified_since = optional_timestamp(&value)?,
            "version" => opts.version = value.extract()?,
            "head" => opts.head = value.extract()?,
            "range" => opts.range = Some(parse_range(&value)?),
            _ => return Err(PyValueError::new_err("unknown get option")),
        }
    }
    Ok(opts)
}

fn parse_range(value: &Bound<'_, PyAny>) -> PyResult<GetRangeSpec> {
    if let Ok(d) = value.cast::<PyDict>() {
        if d.len() == 1 {
            if let Some(offset) = d.get_item("offset")? {
                return Ok(GetRangeSpec::Offset(offset.extract()?));
            }
            if let Some(suffix) = d.get_item("suffix")? {
                return Ok(GetRangeSpec::Suffix(suffix.extract()?));
            }
        }
        return Err(PyValueError::new_err("expected offset or suffix"));
    }
    let [start, end] = value.extract::<[u64; 2]>()?;
    Ok(GetRangeSpec::Bounded(start..end))
}

pub fn paths(input: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    if let Ok(path) = input.extract::<String>() {
        return Ok(vec![path]);
    }
    input.try_iter()?.map(|p| p?.extract()).collect()
}

pub fn uploaded(py: Python<'_>, result: PutResult) -> PyResult<Py<PyDict>> {
    let d = PyDict::new(py);
    d.set_item("e_tag", result.e_tag)?;
    d.set_item("version", result.version)?;
    Ok(d.unbind())
}

pub fn upload_iterator(
    file: &Bound<'_, PyAny>,
    chunk_size: usize,
    allow_async: bool,
) -> PyResult<impl Iterator<Item = crate::Result<Bytes>> + Send + use<>> {
    Ok(
        crate::upload::upload_iterator(file, chunk_size, allow_async)?
            .map(|item| item.map_err(Into::into)),
    )
}

pub fn upload_stream(
    file: &Bound<'_, PyAny>,
    chunk_size: usize,
    allow_async: bool,
) -> PyResult<impl Stream<Item = crate::Result<Bytes>> + Send + use<>> {
    Ok(crate::upload_stream(file, chunk_size, allow_async)?.map_err(Into::into))
}

pub fn put_options(
    attributes: Option<crate::Attributes>,
    tags: Option<crate::Attributes>,
    mode: Option<&Bound<'_, PyAny>>,
    use_multipart: Option<bool>,
    chunk_size: usize,
    max_concurrency: usize,
) -> PyResult<PutOptions> {
    if max_concurrency == 0 {
        return Err(PyValueError::new_err("max_concurrency must be positive"));
    }
    let mode = match mode {
        None => PutMode::Overwrite,
        Some(m) if m.is_instance_of::<PyDict>() => PutMode::Update(PutResult {
            e_tag: m.call_method1("get", ("e_tag",))?.extract()?,
            version: m.call_method1("get", ("version",))?.extract()?,
        }),
        Some(m) => match m.extract::<&str>()? {
            "overwrite" => PutMode::Overwrite,
            "create" => PutMode::Create,
            _ => {
                return Err(PyValueError::new_err(
                    "expected create, overwrite or an update version",
                ));
            }
        },
    };
    Ok(PutOptions {
        attributes: attributes.unwrap_or_default(),
        tags: tags.unwrap_or_default(),
        mode,
        use_multipart,
        chunk_size,
        max_concurrency,
    })
}
