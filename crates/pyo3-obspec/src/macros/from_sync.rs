/// Expose async Python methods backed by synchronous Rust traits.
/// `impl_obspec_protocols_from_sync!(Store, inner, [ReadAsync]);` requires a field
/// name or tuple index. Listing returns an iterator directly.
#[macro_export]
macro_rules! impl_obspec_protocols_from_sync {
    ($c:ident, $f:tt, [$($p:tt)*] $(,)?) => {
        $crate::__expand_protocols!(impl_obspec_protocols_from_sync ($c $f) [$($p)*]);
    };
    (@ $c:ident $f:tt HeadAsync) => {
        $crate::__obspec_method!($c head_async(path) (path: String) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::to_thread(py, move || $crate::Head::head(&slf.get().$f, &path), $crate::python::meta)
        });
    };
    (@ $c:ident $f:tt GetAsync) => {
        $crate::__obspec_method!($c get_async(path, *, options=None)
            (path: String, options: Option<&::pyo3::Bound<'_, ::pyo3::types::PyDict>>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let opts = $crate::python::parse_options(options)?;
            $crate::python::to_thread(py, move || {
                $crate::Get::get(&slf.get().$f, &path, opts).map($crate::python::download_from_sync)
            }, $crate::python::download_async)
        });
    };
    (@ $c:ident $f:tt GetRangeAsync) => {
        $crate::__obspec_method!($c get_range_async(path, *, start, end=None, length=None)
            (path: String, start: u64, end: Option<u64>, length: Option<u64>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let range = $crate::python::bounds(start, end, length)?;
            $crate::python::to_thread(py, move || $crate::GetRange::get_range(&slf.get().$f, &path, range), $crate::python::buffer)
        });
    };
    (@ $c:ident $f:tt GetRangesAsync) => {
        $crate::__obspec_method!($c get_ranges_async(path, *, starts, ends=None, lengths=None)
            (path: String, starts: Vec<u64>, ends: Option<Vec<u64>>, lengths: Option<Vec<u64>>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let ranges = $crate::python::ranges(starts, ends, lengths)?;
            $crate::python::to_thread(py, move || $crate::GetRanges::get_ranges(&slf.get().$f, &path, &ranges), $crate::python::buffers)
        });
    };
    (@ $c:ident $f:tt ListAsync) => {
        $crate::__obspec_method!($c list_async(prefix=None, *, offset=None)
            (prefix: Option<String>, offset: Option<String>) -> $crate::ListingAsync |slf, _py| {
            Ok($crate::python::listing_from_sync(move || {
                $crate::List::list(&slf.get().$f, prefix.as_deref(), offset.as_deref())
                    .map($crate::python::box_listing)
            }))
        });
    };
    (@ $c:ident $f:tt ListWithDelimiterAsync) => {
        $crate::__obspec_method!($c list_with_delimiter_async(prefix=None)
            (prefix: Option<String>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::to_thread(py, move || $crate::ListWithDelimiter::list_with_delimiter(&slf.get().$f, prefix.as_deref()), $crate::python::delimiter)
        });
    };
    (@ $c:ident $f:tt PutAsync) => {
        $crate::__obspec_method!($c put_async(path, file, *, attributes=None, tags=None, mode=None, use_multipart=None, chunk_size=5242880, max_concurrency=8)
            (path: String, file: &::pyo3::Bound<'_, ::pyo3::PyAny>, attributes: Option<$crate::Attributes>, tags: Option<$crate::Attributes>,
             mode: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, use_multipart: Option<bool>, chunk_size: usize, max_concurrency: usize)
            -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let opts = $crate::python::put_options(attributes, tags, mode, use_multipart, chunk_size, max_concurrency)?;
            let body = $crate::python::upload_iterator(file, chunk_size, true)?;
            $crate::python::to_thread(py, move || $crate::Put::put(&slf.get().$f, &path, body, opts), $crate::python::uploaded)
        });
    };
    (@ $c:ident $f:tt DeleteAsync) => {
        $crate::__obspec_method!($c delete_async(paths) (paths: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            let paths = $crate::python::paths(paths)?;
            $crate::python::to_thread(py, move || $crate::Delete::delete(&slf.get().$f, paths), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt CopyAsync) => {
        $crate::__obspec_method!($c copy_async(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::to_thread(py, move || $crate::Copy::copy(&slf.get().$f, &from_, &to, overwrite), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt RenameAsync) => {
        $crate::__obspec_method!($c rename_async(from_, to, *, overwrite=true) (from_: String, to: String, overwrite: bool) -> ::pyo3::Bound<'py, ::pyo3::PyAny> |slf, py| {
            $crate::python::to_thread(py, move || $crate::Rename::rename(&slf.get().$f, &from_, &to, overwrite), $crate::python::identity)
        });
    };
    (@ $c:ident $f:tt $invalid:ident) => {
        compile_error!(concat!("expected an Async target protocol or group, got ", stringify!($invalid)));
    };
}
