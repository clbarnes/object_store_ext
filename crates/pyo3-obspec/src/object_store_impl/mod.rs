//! Opt-in obspec implementations for `object_store` backends.

#[doc(hidden)]
pub mod read;
#[doc(hidden)]
pub mod write;

use object_store::{Error, path::Path};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3_async_runtimes::tokio::future_into_py;

/// Implement asynchronous protocol traits using an existing [`object_store::ObjectStore`] implementation;
/// either directly on the `ObjectStore` type,
/// or by delegating to a field which implements `ObjectStore`.
///
/// ```
/// # use pyo3_obspec::object_store;
/// struct Store(object_store::memory::InMemory);
///
/// pyo3_obspec::impl_protocol_traits_for_object_store!(Store, 0, [HeadAsync]);
/// ```
#[macro_export]
macro_rules! impl_protocol_traits_for_object_store {
    ($ty:ty, $protocols:tt $(,)?) => {
        $crate::__expand_protocols!(impl_protocol_traits_for_object_store (($ty)) $protocols);
    };
    ($ty:ty, $field:tt, $protocols:tt $(,)?) => {
        $crate::__expand_protocols!(impl_protocol_traits_for_object_store (($ty, $field)) $protocols);
    };

    (@ $t:tt HeadAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t HeadAsync head_async(path: &str) -> $crate::ObjectMeta => read::head);
    };
    (@ $t:tt GetAsync) => {
    $crate::impl_protocol_traits_for_object_store!(@async $t GetAsync get_async(path: &str, options: $crate::GetOptions) -> $crate::GetResultAsync<impl $crate::Stream<Item = $crate::Result<$crate::Bytes>> + Send + 'static> => read::get);
    };
    (@ $t:tt GetRangeAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t GetRangeAsync get_range_async(path: &str, range: ::std::ops::Range<u64>) -> $crate::Bytes => read::get_range);
    };
    (@ $t:tt GetRangesAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t GetRangesAsync get_ranges_async(path: &str, ranges: &[::std::ops::Range<u64>]) -> Vec<$crate::Bytes> => read::get_ranges);
    };
    (@ $t:tt ListWithDelimiterAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t ListWithDelimiterAsync list_with_delimiter_async(prefix: Option<&str>) -> $crate::ListResult => read::delimiter);
    };
    (@ $t:tt PutAsync) => {
    $crate::impl_protocol_traits_for_object_store!(@async $t PutAsync put_async(path: &str, body: impl $crate::Stream<Item = $crate::Result<$crate::Bytes>> + Send + 'static, options: $crate::PutOptions) -> $crate::PutResult => write::put);
    };
    (@ $t:tt DeleteAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t DeleteAsync delete_async(paths: Vec<String>) -> () => write::delete);
    };
    (@ $t:tt CopyAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t CopyAsync copy_async(from: &str, to: &str, overwrite: bool) -> () => write::copy);
    };
    (@ $t:tt RenameAsync) => {
        $crate::impl_protocol_traits_for_object_store!(@async $t RenameAsync rename_async(from: &str, to: &str, overwrite: bool) -> () => write::rename);
    };
    (@ ($ty:ty $(, $field:tt)?) ListAsync) => {
        impl $crate::ListAsync for $ty {
            fn list_async(&self, prefix: Option<&str>, offset: Option<&str>) -> $crate::Result<impl $crate::Stream<Item = $crate::Result<$crate::ObjectMeta>> + Send + 'static> {
                let store = $crate::impl_protocol_traits_for_object_store!(@store self $(, $field)?);
                $crate::object_store_impl::read::list(store, prefix, offset)
            }
        }
    };
    (@ ($ty:ty $(, $field:tt)?) $invalid:ident) => {
        compile_error!(concat!("expected an Async protocol or group, got ", stringify!($invalid), "; use impl_obspec_protocols_from_async! for blocking methods"));
    };
    (@store $this:ident) => { $this };
    (@store $this:ident, $field:tt) => { &$this.$field };
    (@async ($ty:ty $(, $field:tt)?) $protocol:ident $method:ident($($arg:ident: $param:ty),*) -> $ret:ty => $module:ident::$helper:ident) => {
        impl $crate::$protocol for $ty {
            async fn $method(&self, $($arg: $param),*) -> $crate::Result<$ret> {
                let store = $crate::impl_protocol_traits_for_object_store!(@store self $(, $field)?);
                $crate::object_store_impl::$module::$helper(store, $($arg),*).await
            }
        }
    };
}

/// Convert a store failure into the corresponding `obspec.exceptions` class.
#[cfg(feature = "pyo3")]
pub fn error(py: Python<'_>, err: Error) -> PyErr {
    let name = match err {
        Error::NotFound { .. } => "NotFoundError",
        Error::AlreadyExists { .. } => "AlreadyExistsError",
        Error::InvalidPath { .. } => "InvalidPathError",
        Error::NotSupported { .. } => "NotSupportedError",
        Error::Precondition { .. } => "PreconditionError",
        Error::NotModified { .. } => "NotModifiedError",
        Error::PermissionDenied { .. } => "PermissionDeniedError",
        Error::Unauthenticated { .. } => "UnauthenticatedError",
        Error::NotImplemented { .. } => "NotImplementedError",
        _ => "BaseError",
    };
    match py
        .import("obspec.exceptions")
        .and_then(|m| m.getattr(name))
        .and_then(|exc| exc.call1((err.to_string(),)))
    {
        Ok(exc) => PyErr::from_value(exc),
        Err(e) => e,
    }
}

fn parse_path(value: &str) -> object_store::Result<Path> {
    Path::parse(value).map_err(Error::from)
}

/// Wait for a store operation without holding the GIL.
#[cfg(feature = "pyo3")]
pub fn run<T: Send>(
    py: Python<'_>,
    future: impl Future<Output = object_store::Result<T>> + Send,
) -> PyResult<T> {
    py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(future))
        .map_err(|e| error(py, e))
}

/// Schedule an operation on Tokio and return an asyncio awaitable.
#[cfg(feature = "pyo3")]
pub fn run_async<T>(
    py: Python<'_>,
    future: impl Future<Output = object_store::Result<T>> + Send + 'static,
) -> PyResult<Bound<'_, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    future_into_py(py, async move {
        future.await.map_err(|e| Python::attach(|py| error(py, e)))
    })
}
