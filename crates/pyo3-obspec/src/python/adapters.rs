//! Execution bridges used only by the from_sync and from_async bindings.
use futures::{Stream, StreamExt, TryStreamExt, stream};
use pyo3::{exceptions::PyRuntimeError, prelude::*};
use pyo3_async_runtimes::tokio::get_runtime;

use super::{AsyncParts, SyncParts, batches, exception, stream_batches};
use crate::{Bytes, GetResult, Listing, ListingAsync, MetaIterator, ObjectMeta, streams};

// Advance only on demand. The iterator moves into the worker and back, so it
// needs neither Sync nor a lock. Never occupy a worker between requests.
fn from_sync<T: Send + 'static>(
    items: impl Iterator<Item = PyResult<T>> + Send + 'static,
) -> impl Stream<Item = PyResult<T>> + Send + 'static {
    stream::unfold(Some(items), |state| async move {
        let mut items = state?;
        let task = get_runtime().spawn_blocking(move || (items.next(), items));
        match task.await {
            Ok((item, items)) => Some((item?, Some(items))),
            Err(err) => Some((Err(PyRuntimeError::new_err(err.to_string())), None)),
        }
    })
}

// Called by __next__ or buffer with the GIL released.
fn from_async<T>(items: impl Stream<Item = T>) -> impl Iterator<Item = T> {
    let mut items = Box::pin(items);
    std::iter::from_fn(move || get_runtime().block_on(items.next()))
}

pub fn download_from_sync(
    result: GetResult<impl Iterator<Item = crate::Result<Bytes>> + Send + 'static>,
) -> AsyncParts {
    result.map_body(|items| {
        let chunks = items.map(|item| item.map(Into::into).map_err(exception));
        streams::stream(from_sync(chunks))
    })
}

pub fn download_from_async(
    result: crate::GetResultAsync<impl Stream<Item = crate::Result<Bytes>> + Send + 'static>,
) -> SyncParts {
    result.map_body(|items| streams::iter(from_async(items.map_ok(Into::into).map_err(exception))))
}

pub fn listing_from_async(
    _: Python<'_>,
    files: impl Stream<Item = crate::Result<ObjectMeta>> + Send + 'static,
) -> PyResult<Listing> {
    Ok(Listing(streams::iter(from_async(stream_batches(files)))))
}

pub fn listing_from_sync(
    open: impl FnOnce() -> crate::Result<MetaIterator> + Send + 'static,
) -> ListingAsync {
    // Defer opening until the first worker request, then advance one batch at a time.
    let mut open = Some(open);
    let mut iter = None;
    let items = std::iter::from_fn(move || {
        if let Some(open) = open.take() {
            match open() {
                Ok(files) => iter = Some(batches(files)),
                Err(err) => return Some(Err(exception(err))),
            }
        }
        iter.as_mut()?.next()
    });
    ListingAsync(streams::stream(from_sync(items)))
}
