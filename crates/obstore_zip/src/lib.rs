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

/// Read a ZIP archive lazily. Time conditions require aware datetimes.
/// An etag takes precedence over unmodified_since.
#[pyclass(frozen, name = "ZipStore", module = "obstore_zip")]
struct PyZipStore(Archive);

impl_obspec_protocols!(PyZipStore, 0, [ReadAsync]);
impl_obspec_protocols_from_async!(PyZipStore, 0, [Read]);

#[pymethods]
impl PyZipStore {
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

    fn prepare(&self, py: Python<'_>) -> PyResult<()> {
        let Archive(store) = &self.0;
        run(py, store.prepare())
    }

    fn prepare_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let Archive(store) = &self.0;
        let store = store.clone();
        pyo3_obspec::run_async(py, async move { store.prepare().await })
    }

    #[getter]
    fn is_prepared(&self) -> bool {
        let Archive(store) = &self.0;
        store.is_prepared()
    }
}

#[pymodule]
fn obstore_zip(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyZipStore>()
}
