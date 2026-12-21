//! Python bindings for read-only ZIP archives in object storage.

use object_store_zip::ZipStore;
use pyo3::prelude::*;
use pyo3_object_store::{AnyObjectStore, PyPath};
use pyo3_obspec::{
    impl_obspec_protocols, impl_obspec_protocols_from_async, impl_protocol_traits_for_object_store,
    python::timestamp, run,
};

struct Archive(ZipStore);
impl_protocol_traits_for_object_store!(Archive, 0, [ReadAsync]);

/// Read files in a ZIP archive without downloading the entire archive.
///
/// `store` is the underlying object store and `location` is the archive's path
/// within it. Construction performs no I/O. The first read or listing prepares
/// the archive automatically.
///
/// Use `etag` to require a matching archive ETag (`"*"` matches any ETag).
/// `modified_since` requires a later modification time; `unmodified_since`
/// requires a modification time at or before the given time. Both must be
/// timezone-aware. If `etag` is set, `unmodified_since` is ignored.
#[pyclass(frozen, name = "ZipStore", module = "obstore_zip")]
struct PyZipStore(Archive);

impl_obspec_protocols!(PyZipStore, 0, [ReadAsync]);
impl_obspec_protocols_from_async!(PyZipStore, 0, [Read]);

#[pymethods]
impl PyZipStore {
    /// Create a lazy ZIP store. Archive conditions are checked during preparation.
    #[new]
    #[pyo3(signature = (store, location, *, etag=None, modified_since=None, unmodified_since=None))]
    fn new(
        store: AnyObjectStore,
        location: PyPath,
        etag: Option<String>,
        modified_since: Option<&Bound<'_, PyAny>>,
        unmodified_since: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let mut builder = ZipStore::builder(store.into_dyn(), location.into_inner());
        if let Some(tag) = etag {
            builder = builder.with_etag(tag);
        }
        if let Some(dt) = modified_since {
            builder = builder.with_modified_since(timestamp(dt)?);
        }
        if let Some(dt) = unmodified_since {
            builder = builder.with_unmodified_since(timestamp(dt)?);
        }
        Ok(Self(Archive(builder.build())))
    }

    /// Check the archive conditions and cache the central directory.
    /// Repeated calls after successful preparation perform no I/O.
    fn prepare(&self, py: Python<'_>) -> PyResult<()> {
        let Archive(store) = &self.0;
        run(py, store.prepare())
    }

    /// Asynchronously check the archive conditions and cache the central directory.
    /// Shares the cached result with `prepare()` and concurrent callers.
    fn prepare_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let Archive(store) = &self.0;
        let store = store.clone();
        pyo3_obspec::run_async(py, async move { store.prepare().await })
    }

    /// Whether the archive's central directory has been successfully cached.
    #[getter]
    fn is_prepared(&self) -> bool {
        let Archive(store) = &self.0;
        store.is_prepared()
    }

    /// Return the size of the ZIP file in bytes, not the sum of its entries' sizes.
    /// Returns `None` before preparation without triggering I/O.
    fn archive_size(&self) -> Option<u64> {
        let Archive(store) = &self.0;
        store.archive_meta().map(|meta| meta.size)
    }

    /// Return the archive comment, or an empty string if the archive has no comment.
    /// Returns `None` before preparation without triggering I/O.
    fn archive_comment(&self) -> Option<&str> {
        let Archive(store) = &self.0;
        store.archive_comment()
    }
}

#[pymodule]
fn obstore_zip(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyZipStore>()
}
