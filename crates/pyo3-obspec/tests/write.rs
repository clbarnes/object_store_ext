#![cfg(all(feature = "object_store", feature = "pyo3"))]

use std::sync::Arc;

use object_store::memory::InMemory;
use pyo3::{ffi::c_str, prelude::*, types::PyDict};
use pyo3_obspec::{
    impl_obspec_protocols, impl_obspec_protocols_from_async, impl_protocol_traits_for_object_store,
};

struct Backend(Arc<dyn object_store::ObjectStore>);
impl_protocol_traits_for_object_store!(Backend, 0, [AllAsync]);

#[pyclass(frozen)]
struct Store {
    inner: Backend,
}

impl_obspec_protocols!(Store, inner, [AllAsync]);
impl_obspec_protocols_from_async!(Store, inner, [All]);

#[test]
fn bindings_match_obspec_signatures() -> PyResult<()> {
    Python::initialize();
    Python::attach(|py| {
        if py
            .import("importlib.util")?
            .call_method1("find_spec", ("obspec",))?
            .is_none()
        {
            return Ok(());
        }
        let globals = PyDict::new(py);
        globals.set_item("native", py.get_type::<Store>())?;
        py.run(
            c"
import inspect
import obspec
methods = {name for name in vars(native) if not name.startswith('_')}
assert len(methods) == 20
for name in methods:
    protocol = ''.join(part.capitalize() for part in name.split('_'))
    method = getattr(getattr(obspec, protocol), name)
    assert inspect.iscoroutinefunction(method) == (name.endswith('_async') and name != 'list_async')
    def parameters(fn):
        args = list(inspect.signature(fn).parameters.values())[1:]
        return [(p.name, p.kind, p.default is p.empty) for p in args]
    actual = getattr(native, name)
    assert parameters(method) == parameters(actual), (name, parameters(method), parameters(actual))
",
            Some(&globals),
            None,
        )
    })
}

#[test]
fn aliases_keep_sync_and_async_separate() -> PyResult<()> {
    #[pyclass(frozen)]
    struct SyncOnly(Backend);
    impl_obspec_protocols_from_async!(SyncOnly, 0, [All]);

    #[pyclass(frozen)]
    struct AsyncOnly(Backend);
    impl_obspec_protocols!(AsyncOnly, 0, [AllAsync]);

    Python::initialize();
    Python::attach(|py| {
        let sync = py.get_type::<SyncOnly>();
        let asynchronous = py.get_type::<AsyncOnly>();
        for name in [
            "get",
            "head",
            "get_range",
            "get_ranges",
            "list",
            "list_with_delimiter",
            "put",
            "copy",
            "rename",
            "delete",
        ] {
            let async_name = format!("{name}_async");
            assert!(sync.hasattr(name)?);
            assert!(!sync.hasattr(async_name.as_str())?);
            assert!(!asynchronous.hasattr(name)?);
            assert!(asynchronous.hasattr(async_name.as_str())?);
            assert!(
                sync.getattr(name)?
                    .getattr("__text_signature__")?
                    .eq(asynchronous
                        .getattr(async_name.as_str())?
                        .getattr("__text_signature__")?)?
            );
        }
        Ok(())
    })
}

#[test]
fn writable_protocols() -> PyResult<()> {
    Python::initialize();
    Python::attach(|py| {
        let globals = PyDict::new(py);
        let store = Store {
            inner: Backend(Arc::new(InMemory::new())),
        };
        globals.set_item("store", Py::new(py, store)?)?;
        py.run(
            c_str!(
                r#"
import asyncio
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

def expect(exc, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except exc:
        return
    raise AssertionError(f'expected {exc}')

attrs = {'Content-Type': 'text/plain', 'source': 'test'}
version = store.put('a', b'first', mode='create', attributes=attrs, tags={'a': 'b'})
assert set(version) == {'e_tag', 'version'}
assert store.get('a').attributes == attrs
store.put('a', BytesIO(b'second'), mode=version, use_multipart=True, chunk_size=2)
assert bytes(store.get('a').buffer()) == b'second'
store.copy('a', 'b', overwrite=False)
from importlib.util import find_spec
if find_spec('obspec'):
    from obspec.exceptions import AlreadyExistsError, PreconditionError
    expect(AlreadyExistsError, store.put, 'a', b'', mode='create', use_multipart=True)
    expect(PreconditionError, store.put, 'a', b'', mode=version)
    expect(AlreadyExistsError, store.copy, 'a', 'b', overwrite=False)
    expect(AlreadyExistsError, store.rename, 'a', 'b', overwrite=False)
    assert bytes(store.get('a').buffer()) == b'second'
store.copy('a', 'b')
store.rename('b', 'c', overwrite=False)
assert bytes(store.get('c').buffer()) == b'second'
store.delete(['a', 'c'])
assert not list(store.list())
with TemporaryDirectory() as d:
    path = Path(d) / 'input'
    path.write_bytes(b'file')
    store.put('a', path, use_multipart=False)
    assert bytes(store.get('a').buffer()) == b'file'
store.delete('a')
store.put('a', [memoryview(b'ab'), bytearray(b'cdefg')], chunk_size=2, max_concurrency=1)
def broken():
    yield b'part'
    raise RuntimeError('input failed')
expect(RuntimeError, store.put, 'a', broken(), chunk_size=2)
result = store.get('a')
assert not hasattr(result, '__aiter__') and not hasattr(result, 'buffer_async')
assert bytes(result.buffer()) == b'abcdefg'
assert not hasattr(store.list(), '__aiter__')
expect(ValueError, store.put, 'a', b'', chunk_size=0)
expect(ValueError, store.put, 'a', b'', max_concurrency=0)

async def chunks():
    yield b'abc'
    await asyncio.sleep(0)
    yield memoryview(b'defg')

async def check():
    await store.put_async('b', chunks(), chunk_size=2, use_multipart=True)
    await store.copy_async('b', 'c', overwrite=False)
    await store.rename_async('c', 'a')
    result = await store.get_async('a')
    assert not hasattr(result, '__iter__') and not hasattr(result, 'buffer')
    assert bytes(await result.buffer_async()) == b'abcdefg'
    assert not hasattr(store.list_async(), '__iter__')
    await store.delete_async(('a', 'b'))
    assert not list(store.list())

asyncio.run(check())
"#
            ),
            Some(&globals),
            None,
        )
    })
}
