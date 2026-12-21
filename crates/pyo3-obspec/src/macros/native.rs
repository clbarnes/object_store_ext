/// Add Python methods matching Rust protocol traits to an existing
/// `#[pyo3::prelude::pyclass(frozen)]` type,
/// by delegating to a field which implements the corresponding protocol traits from `pyo3_obspec`.
///
/// `impl_obspec_protocols!(MyStore, 0, [Read, WriteAsync]);` uses tuple field `0`.
/// For a named field, use `impl_obspec_protocols!(MyStore, inner, [Head]);`.
#[macro_export]
macro_rules! impl_obspec_protocols {
    ($c:ident, $f:tt, [$($p:tt)*] $(,)?) => {
        $crate::__expand_protocols!(impl_obspec_protocols ($c $f) [$($p)*]);
    };

    (@ $c:ident $f:tt Head) => {
        $crate::__obspec_method!($c head(path) (path: String) -> ::pyo3::Py<::pyo3::types::PyDict> |slf, py| {
            $crate::python::sync(py, || $crate::Head::head(&slf.get().$f, &path), $crate::python::meta)
        });
    };
    (@ $c:ident $f:tt HeadAsync) => {
        $crate::__obspec_method!($c head_async(path) (path: String) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::schedule(py, async move { $crate::HeadAsync::head_async(&slf.get().$f, &path).await }, $crate::python::meta)
        });
    };
    (@ $c:ident $f:tt Get) => {
        $crate::__obspec_method!($c get(path, *, options=None)
            (path: String, options: Option<&::pyo3::Bound<'_, ::pyo3::types::PyDict>>) -> $crate::Download |slf, py| {
            let opts = $crate::python::parse_options(options)?;
            $crate::python::sync(py, || $crate::Get::get(&slf.get().$f, &path, opts).map($crate::python::box_iterator), $crate::python::download)
        });
    };
    (@ $c:ident $f:tt GetAsync) => {
        $crate::__obspec_method!($c get_async(path, *, options=None)
            (path: String, options: Option<&::pyo3::Bound<'_, ::pyo3::types::PyDict>>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let opts = $crate::python::parse_options(options)?;
            $crate::python::schedule(py, async move {
                $crate::GetAsync::get_async(&slf.get().$f, &path, opts).await.map($crate::python::box_stream)
            }, $crate::python::download_async)
        });
    };
    (@ $c:ident $f:tt GetRange) => {
        $crate::__obspec_method!($c get_range(path, *, start, end=None, length=None)
            (path: String, start: u64, end: Option<u64>, length: Option<u64>) -> $crate::python::PyBytes |slf, py| {
            let range = $crate::python::bounds(start, end, length)?;
            $crate::python::sync(py, || $crate::GetRange::get_range(&slf.get().$f, &path, range), $crate::python::buffer)
        });
    };
    (@ $c:ident $f:tt GetRangeAsync) => {
        $crate::__obspec_method!($c get_range_async(path, *, start, end=None, length=None)
            (path: String, start: u64, end: Option<u64>, length: Option<u64>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let range = $crate::python::bounds(start, end, length)?;
            $crate::python::schedule(py, async move { $crate::GetRangeAsync::get_range_async(&slf.get().$f, &path, range).await }, $crate::python::buffer)
        });
    };
    (@ $c:ident $f:tt GetRanges) => {
        $crate::__obspec_method!($c get_ranges(path, *, starts, ends=None, lengths=None)
            (path: String, starts: Vec<u64>, ends: Option<Vec<u64>>, lengths: Option<Vec<u64>>) -> Vec<$crate::python::PyBytes> |slf, py| {
            let ranges = $crate::python::ranges(starts, ends, lengths)?;
            $crate::python::sync(py, || $crate::GetRanges::get_ranges(&slf.get().$f, &path, &ranges), $crate::python::buffers)
        });
    };
    (@ $c:ident $f:tt GetRangesAsync) => {
        $crate::__obspec_method!($c get_ranges_async(path, *, starts, ends=None, lengths=None)
            (path: String, starts: Vec<u64>, ends: Option<Vec<u64>>, lengths: Option<Vec<u64>>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let ranges = $crate::python::ranges(starts, ends, lengths)?;
            $crate::python::schedule(py, async move { $crate::GetRangesAsync::get_ranges_async(&slf.get().$f, &path, &ranges).await }, $crate::python::buffers)
        });
    };
    // Both listing traits return an iterable directly, never an awaitable.
    (@ $c:ident $f:tt List) => {
        $crate::__obspec_method!($c list(prefix=None, *, offset=None)
            (prefix: Option<String>, offset: Option<String>) -> $crate::Listing |slf, py| {
            $crate::python::sync(py, || $crate::List::list(&slf.get().$f, prefix.as_deref(), offset.as_deref()), $crate::python::listing)
        });
    };
    (@ $c:ident $f:tt ListAsync) => {
        $crate::__obspec_method!($c list_async(prefix=None, *, offset=None)
            (prefix: Option<String>, offset: Option<String>) -> $crate::ListingAsync |slf, py| {
            $crate::python::sync(py, || $crate::ListAsync::list_async(&slf.get().$f, prefix.as_deref(), offset.as_deref()), $crate::python::listing_async)
        });
    };
    (@ $c:ident $f:tt ListWithDelimiter) => {
        $crate::__obspec_method!($c list_with_delimiter(prefix=None)
            (prefix: Option<String>) -> ::pyo3::Py<::pyo3::types::PyDict> |slf, py| {
            $crate::python::sync(py, || $crate::ListWithDelimiter::list_with_delimiter(&slf.get().$f, prefix.as_deref()), $crate::python::delimiter)
        });
    };
    (@ $c:ident $f:tt ListWithDelimiterAsync) => {
        $crate::__obspec_method!($c list_with_delimiter_async(prefix=None)
            (prefix: Option<String>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::schedule(py, async move { $crate::ListWithDelimiterAsync::list_with_delimiter_async(&slf.get().$f, prefix.as_deref()).await }, $crate::python::delimiter)
        });
    };
    (@ $c:ident $f:tt Put) => {
        $crate::__obspec_method!($c put(path, file, *, attributes=None, tags=None, mode=None, use_multipart=None, chunk_size=5242880, max_concurrency=8)
            (path: String, file: &::pyo3::Bound<'_, ::pyo3::PyAny>, attributes: Option<$crate::Attributes>, tags: Option<$crate::Attributes>,
             mode: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, use_multipart: Option<bool>, chunk_size: usize, max_concurrency: usize)
            -> ::pyo3::Py<::pyo3::types::PyDict> |slf, py| {
            let opts = $crate::python::put_options(attributes, tags, mode, use_multipart, chunk_size, max_concurrency)?;
            let body = $crate::python::upload_iterator(file, chunk_size, false)?;
            $crate::python::sync(py, || $crate::Put::put(&slf.get().$f, &path, body, opts), $crate::python::uploaded)
        });
    };
    (@ $c:ident $f:tt PutAsync) => {
        $crate::__obspec_method!($c put_async(path, file, *, attributes=None, tags=None, mode=None, use_multipart=None, chunk_size=5242880, max_concurrency=8)
            (path: String, file: &::pyo3::Bound<'_, ::pyo3::PyAny>, attributes: Option<$crate::Attributes>, tags: Option<$crate::Attributes>,
             mode: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, use_multipart: Option<bool>, chunk_size: usize, max_concurrency: usize)
            -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let opts = $crate::python::put_options(attributes, tags, mode, use_multipart, chunk_size, max_concurrency)?;
            let body = $crate::python::upload_stream(file, chunk_size, true)?;
            $crate::python::schedule(py, async move { $crate::PutAsync::put_async(&slf.get().$f, &path, body, opts).await }, $crate::python::uploaded)
        });
    };
    (@ $c:ident $f:tt Delete) => {
        $crate::__obspec_method!($c delete(paths) (paths: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> () |slf, py| {
            let paths = $crate::python::paths(paths)?;
            $crate::python::sync(py, || $crate::Delete::delete(&slf.get().$f, paths), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt DeleteAsync) => {
        $crate::__obspec_method!($c delete_async(paths) (paths: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let paths = $crate::python::paths(paths)?;
            $crate::python::schedule(py, async move { $crate::DeleteAsync::delete_async(&slf.get().$f, paths).await }, $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt Copy) => {
        $crate::__obspec_method!($c copy(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> () |slf, py| {
            $crate::python::sync(py, || $crate::Copy::copy(&slf.get().$f, &from_, &to, overwrite), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt CopyAsync) => {
        $crate::__obspec_method!($c copy_async(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::schedule(py, async move { $crate::CopyAsync::copy_async(&slf.get().$f, &from_, &to, overwrite).await }, $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt Rename) => {
        $crate::__obspec_method!($c rename(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> () |slf, py| {
            $crate::python::sync(py, || $crate::Rename::rename(&slf.get().$f, &from_, &to, overwrite), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt RenameAsync) => {
        $crate::__obspec_method!($c rename_async(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::schedule(py, async move { $crate::RenameAsync::rename_async(&slf.get().$f, &from_, &to, overwrite).await }, $crate::python::identity)
        });
    };
}
