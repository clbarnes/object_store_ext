#![cfg(feature = "pyo3")]

use std::ops::Range;
use std::thread::{self, ThreadId};

use pyo3::{prelude::*, types::PyDict};
use pyo3_obspec::*;

struct Blocking(ThreadId);

impl Head for Blocking {
    fn head(&self, path: &str) -> Result<ObjectMeta> {
        assert_ne!(thread::current().id(), self.0);
        Ok(ObjectMeta {
            path: path.into(),
            ..Default::default()
        })
    }
}

impl Get for Blocking {
    fn get(
        &self,
        path: &str,
        options: GetOptions,
    ) -> Result<GetResult<impl Iterator<Item = Result<Bytes>> + Send + 'static>> {
        let caller = self.0;
        let sync = options.version.is_none();
        assert_eq!(thread::current().id() == caller, sync);
        Ok(GetResult {
            meta: ObjectMeta {
                path: path.into(),
                ..Default::default()
            },
            range: 0..3,
            attributes: Attributes::new(),
            body: std::iter::once_with(move || {
                assert_eq!(thread::current().id() == caller, sync);
                Ok(Bytes::from_static(b"abc"))
            }),
        })
    }
}

impl GetRange for Blocking {
    fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        assert_eq!(path, "file");
        Ok(Bytes::from_static(b"abc").slice(range.start as usize..range.end as usize))
    }
}

impl GetRanges for Blocking {
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        ranges
            .iter()
            .map(|r| self.get_range(path, r.clone()))
            .collect()
    }
}

impl List for Blocking {
    fn list(
        &self,
        prefix: Option<&str>,
        offset: Option<&str>,
    ) -> Result<impl Iterator<Item = Result<ObjectMeta>> + Send + 'static> {
        let caller = self.0;
        let sync = prefix.is_none();
        assert_eq!(thread::current().id() == caller, sync);
        assert_eq!(offset, prefix.map(|_| "dir/a"));
        let fail = prefix == Some("fail");
        Ok((0..1001).map(move |_| {
            assert_eq!(thread::current().id() == caller, sync);
            if fail {
                return Err("listing failed".into());
            }
            Ok(ObjectMeta::default())
        }))
    }
}

impl ListWithDelimiter for Blocking {
    fn list_with_delimiter(&self, prefix: Option<&str>) -> Result<ListResult> {
        assert_eq!(prefix, Some("dir"));
        Ok(ListResult::default())
    }
}

impl Put for Blocking {
    fn put(
        &self,
        path: &str,
        body: impl Iterator<Item = Result<Bytes>> + Send + 'static,
        options: PutOptions,
    ) -> Result<PutResult> {
        assert_eq!(path, "file");
        assert_eq!(options.chunk_size, 42);
        let chunks = body.collect::<Result<Vec<_>>>()?;
        assert_eq!(chunks, [Bytes::from_static(b"abc")]);
        Ok(PutResult::default())
    }
}

impl Delete for Blocking {
    fn delete(&self, paths: Vec<String>) -> Result<()> {
        assert_eq!(paths, ["file"]);
        Err("delete failed".into())
    }
}

impl Copy for Blocking {
    fn copy(&self, from: &str, to: &str, overwrite: bool) -> Result<()> {
        assert_eq!((from, to, overwrite), ("a", "b", true));
        Ok(())
    }
}

impl Rename for Blocking {
    fn rename(&self, from: &str, to: &str, overwrite: bool) -> Result<()> {
        assert_eq!((from, to, overwrite), ("b", "c", false));
        Ok(())
    }
}

#[pyclass(frozen)]
struct AsyncOnly(Blocking);
impl_obspec_protocols_from_sync!(AsyncOnly, 0, [AllAsync]);

#[test]
fn derived_signatures_match_native_methods() -> PyResult<()> {
    #[pyclass(frozen)]
    struct Store {
        inner: Blocking,
    }
    impl_obspec_protocols!(Store, inner, [All]);
    impl_obspec_protocols_from_sync!(Store, inner, [AllAsync]);

    Python::initialize();
    Python::attach(|py| {
        let globals = PyDict::new(py);
        globals.set_item("Store", py.get_type::<Store>())?;
        let store = Store {
            inner: Blocking(thread::current().id()),
        };
        globals.set_item("store", Py::new(py, store)?)?;
        py.run(
            c"
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
result = store.get('file')
assert not hasattr(result, '__aiter__') and not hasattr(result, 'buffer_async')
assert bytes(next(result)) == b'abc'
assert bytes(result.buffer()) == b''
listing = store.list()
assert not hasattr(listing, '__aiter__')
assert [len(batch) for batch in listing] == [1000, 1]
assert list(listing) == []
with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'data'
    path.write_bytes(b'abc')
    for source in (path, BytesIO(b'abc'), b'abc', iter([b'abc'])):
        store.put('file', source, chunk_size=42)
from inspect import signature
for name in ('get', 'head', 'get_range', 'get_ranges', 'list', 'list_with_delimiter',
             'put', 'delete', 'copy', 'rename'):
    assert signature(getattr(Store, name)) == signature(getattr(Store, name + '_async')), name
",
            Some(&globals),
            None,
        )
    })
}

#[pyclass(frozen)]
struct Mixed((), Blocking);

impl_obspec_protocols!(Mixed, 1, [Copy, HeadAsync]);
impl_obspec_protocols_from_sync!(Mixed, 1, [CopyAsync]);
impl_obspec_protocols_from_async!(Mixed, 1, [Head]);

#[test]
fn blocking_backend() -> PyResult<()> {
    Python::initialize();
    Python::attach(|py| {
        let globals = PyDict::new(py);
        let id = thread::current().id();
        globals.set_item("store", Py::new(py, AsyncOnly(Blocking(id)))?)?;
        globals.set_item("mixed", Py::new(py, Mixed((), Blocking(id)))?)?;
        py.run(
            c"
import asyncio
assert not hasattr(store, 'head')
assert mixed.head('file')['path'] == 'file'
mixed.copy('a', 'b')

async def main():
    await mixed.copy_async('a', 'b')
    assert (await mixed.head_async('file'))['path'] == 'file'
    assert (await store.head_async('file'))['path'] == 'file'
    result = await store.get_async('file', options={'version': 'v1'})
    await store.put_async('file', result, chunk_size=42)
    async def chunks():
        await asyncio.sleep(0)
        yield b'abc'
    await store.put_async('file', chunks(), chunk_size=42)
    assert await store.get_range_async('file', start=0, end=2) == b'ab'
    assert await store.get_ranges_async('file', starts=[1,2], ends=[2,3]) == [b'b', b'c']
    listing = store.list_async('dir', offset='dir/a')
    assert not hasattr(listing, '__iter__')
    assert [len(x) async for x in listing] == [1000, 1]
    assert [x async for x in listing] == []
    try:
        await anext(store.list_async('fail', offset='dir/a'))
    except RuntimeError as e:
        assert str(e) == 'listing failed'
    else:
        raise AssertionError('expected listing failure')
    result = await store.get_async('file', options={'version': 'v1'})
    assert bytes(await anext(result)) == b'abc'
    assert not hasattr(result, '__iter__') and not hasattr(result, 'buffer')
    assert bytes(await result.buffer_async()) == b''
    result = await store.get_async('file', options={'version': 'v1'})
    assert bytes(await result.buffer_async()) == b'abc'
    await store.list_with_delimiter_async('dir')
    await store.copy_async('a', 'b')
    await store.rename_async('b', 'c', overwrite=False)
    try:
        await store.delete_async('file')
    except RuntimeError as e:
        assert str(e) == 'delete failed'
    else:
        raise AssertionError('expected delete failure')

asyncio.run(main())
",
            Some(&globals),
            None,
        )
    })
}

impl HeadAsync for Blocking {
    async fn head_async(&self, path: &str) -> Result<ObjectMeta> {
        Ok(ObjectMeta {
            path: path.into(),
            ..Default::default()
        })
    }
}
