/// Expose synchronous Python methods backed by async Rust traits.
/// `impl_obspec_protocols_from_async!(Store, inner, [Read]);` requires a field
/// name or tuple index. Listing returns an iterator directly.
#[macro_export]
macro_rules! impl_obspec_protocols_from_async {
    ($c:ident, $f:tt, [$($p:tt)*] $(,)?) => {
        $crate::__expand_protocols!(impl_obspec_protocols_from_async ($c $f) [$($p)*]);
    };
    (@ $c:ident $f:tt Head) => {
        $crate::__obspec_method!($c head(path) (path: String) -> ::pyo3::Py<::pyo3::types::PyDict> |slf, py| {
            $crate::python::sync_from_async(py, $crate::HeadAsync::head_async(&slf.get().$f, &path), $crate::python::meta)
        });
    };
    (@ $c:ident $f:tt Get) => {
        $crate::__obspec_method!($c get(path, *, options=None)
            (path: String, options: Option<&::pyo3::Bound<'_, ::pyo3::types::PyDict>>) -> $crate::Download |slf, py| {
            let opts = $crate::python::parse_options(options)?;
            $crate::python::sync_from_async(py, async {
                $crate::GetAsync::get_async(&slf.get().$f, &path, opts).await.map($crate::python::download_from_async)
            }, $crate::python::download)
        });
    };
    (@ $c:ident $f:tt GetRange) => {
        $crate::__obspec_method!($c get_range(path, *, start, end=None, length=None)
            (path: String, start: u64, end: Option<u64>, length: Option<u64>) -> $crate::python::PyBytes |slf, py| {
            let range = $crate::python::bounds(start, end, length)?;
            $crate::python::sync_from_async(py, $crate::GetRangeAsync::get_range_async(&slf.get().$f, &path, range), $crate::python::buffer)
        });
    };
    (@ $c:ident $f:tt GetRanges) => {
        $crate::__obspec_method!($c get_ranges(path, *, starts, ends=None, lengths=None)
            (path: String, starts: Vec<u64>, ends: Option<Vec<u64>>, lengths: Option<Vec<u64>>) -> Vec<$crate::python::PyBytes> |slf, py| {
            let ranges = $crate::python::ranges(starts, ends, lengths)?;
            $crate::python::sync_from_async(py, $crate::GetRangesAsync::get_ranges_async(&slf.get().$f, &path, &ranges), $crate::python::buffers)
        });
    };
    (@ $c:ident $f:tt List) => {
        $crate::__obspec_method!($c list(prefix=None, *, offset=None)
            (prefix: Option<String>, offset: Option<String>) -> $crate::Listing |slf, py| {
            $crate::python::sync(py, || $crate::ListAsync::list_async(&slf.get().$f, prefix.as_deref(), offset.as_deref()), $crate::python::listing_from_async)
        });
    };
    (@ $c:ident $f:tt ListWithDelimiter) => {
        $crate::__obspec_method!($c list_with_delimiter(prefix=None)
            (prefix: Option<String>) -> ::pyo3::Py<::pyo3::types::PyDict> |slf, py| {
            $crate::python::sync_from_async(py, $crate::ListWithDelimiterAsync::list_with_delimiter_async(&slf.get().$f, prefix.as_deref()), $crate::python::delimiter)
        });
    };
    (@ $c:ident $f:tt Put) => {
        $crate::__obspec_method!($c put(path, file, *, attributes=None, tags=None, mode=None, use_multipart=None, chunk_size=5242880, max_concurrency=8)
            (path: String, file: &::pyo3::Bound<'_, ::pyo3::PyAny>, attributes: Option<$crate::Attributes>, tags: Option<$crate::Attributes>,
             mode: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, use_multipart: Option<bool>, chunk_size: usize, max_concurrency: usize)
            -> ::pyo3::Py<::pyo3::types::PyDict> |slf, py| {
            let opts = $crate::python::put_options(attributes, tags, mode, use_multipart, chunk_size, max_concurrency)?;
            let body = $crate::python::upload_stream(file, chunk_size, false)?;
            $crate::python::sync_from_async(py, $crate::PutAsync::put_async(&slf.get().$f, &path, body, opts), $crate::python::uploaded)
        });
    };
    (@ $c:ident $f:tt Delete) => {
        $crate::__obspec_method!($c delete(paths) (paths: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> () |slf, py| {
            let paths = $crate::python::paths(paths)?;
            $crate::python::sync_from_async(py, $crate::DeleteAsync::delete_async(&slf.get().$f, paths), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt Copy) => {
        $crate::__obspec_method!($c copy(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> () |slf, py| {
            $crate::python::sync_from_async(py, $crate::CopyAsync::copy_async(&slf.get().$f, &from_, &to, overwrite), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt Rename) => {
        $crate::__obspec_method!($c rename(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> () |slf, py| {
            $crate::python::sync_from_async(py, $crate::RenameAsync::rename_async(&slf.get().$f, &from_, &to, overwrite), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt $invalid:ident) => {
        compile_error!(concat!("expected a synchronous target protocol or group, got ", stringify!($invalid)));
    };
}
