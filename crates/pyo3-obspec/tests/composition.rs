use pyo3_obspec::{Delete, Head, HeadAsync, ObjectMeta, Result};

struct Backend;

#[cfg(feature = "object_store")]
#[test]
fn selective_store_delegation() -> Result<()> {
    use pyo3_obspec::{ListAsync, impl_protocol_traits_for_object_store};

    struct Partial(object_store::memory::InMemory);
    // Separate invocations must not generate conflicting backend impls.
    impl_protocol_traits_for_object_store!(Partial, 0, [HeadAsync]);
    impl_protocol_traits_for_object_store!(Partial, 0, [ListAsync]);

    // Async delegation leaves the synchronous trait available for custom logic.
    impl Head for Partial {
        fn head(&self, path: &str) -> Result<ObjectMeta> {
            Backend.head(path)
        }
    }

    let store = Partial(object_store::memory::InMemory::new());
    assert!(futures::executor::block_on(store.head_async("missing")).is_err());
    assert_eq!(store.head("custom")?.path, "custom");
    drop(store.list_async(None, None)?);
    Ok(())
}

impl Head for Backend {
    fn head(&self, path: &str) -> Result<ObjectMeta> {
        Ok(ObjectMeta {
            path: path.to_owned(),
            ..Default::default()
        })
    }
}

impl HeadAsync for Backend {
    async fn head_async(&self, path: &str) -> Result<ObjectMeta> {
        self.head(path)
    }
}

impl Delete for Backend {
    fn delete(&self, paths: Vec<String>) -> Result<()> {
        assert_eq!(paths, ["example"]);
        Ok(())
    }
}

#[test]
fn native_protocols() -> Result<()> {
    assert_eq!(Backend.head("example")?.path, "example");
    assert_eq!(
        futures::executor::block_on(Backend.head_async("async"))?.path,
        "async"
    );
    Backend.delete(vec!["example".into()])
}

#[cfg(feature = "pyo3")]
#[test]
fn only_selected_protocols_are_visible() -> pyo3::PyResult<()> {
    use pyo3::prelude::*;
    use pyo3_obspec::impl_obspec_protocols;

    #[pyclass(frozen)]
    struct Selected(Backend);
    impl_obspec_protocols!(Selected, 0, [Head, Delete]);

    #[pyclass(frozen)]
    struct MetadataOnly(Backend);
    impl_obspec_protocols!(MetadataOnly, 0, [Head, HeadAsync]);

    Python::initialize();
    Python::attach(|py| {
        let store = Bound::new(py, Selected(Backend))?;
        let meta = store.call_method1("head", ("example",))?;
        assert_eq!(meta.get_item("path")?.extract::<&str>()?, "example");
        store.call_method1("delete", ("example",))?;
        for name in ["head_async", "delete_async", "get", "put"] {
            assert!(!store.hasattr(name)?);
        }
        let other = Bound::new(py, MetadataOnly(Backend))?;
        assert!(other.hasattr("head")?);
        assert!(other.hasattr("head_async")?);
        assert!(!other.hasattr("delete")?);
        Ok(())
    })
}
