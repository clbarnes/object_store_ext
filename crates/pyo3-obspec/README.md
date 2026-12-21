# pyo3-obspec

Rust utilities for interoperating with [obspec](https://github.com/developmentseed/obspec).

`pyo3-obspec` defines a rust trait for each `obspec` protocol,
using rust types as close as possible to the python API.
By default, it exposes a macro `impl_obspec_protocols!` which implements the protocols from `obspec` by implementing `#[pymethods]` which delegate to these trait methods.
Optionally, `impl_protocol_traits_for_object_store!` delegates async protocols to an `object_store::ObjectStore`.

## Relationship with other projects

`object_store` is a rust crate which abstracts over a handful of object storage backends
using a single, fairly simple `ObjectStore` trait, and methods based on it in the `ObjectStoreExt` trait.
Some stores which are not capable of every `ObjectStore` operation simply return `Unsupported` errors.

`obstore` is a python package which exposes the `ObjectStore(Ext)` methods to python for the stores defined in the `object_store` crate.
Due to rust not having a stable ABI, it is difficult to extend `obstore` directly:
you either compile every store you need into one package,
or every store lives in a different python package.
Ensuring a conssitent API using superclasses which are not defined in python (e.g. in a rust crate) can be tricky.

`obspec` is a python package defining a set of `typing.Protocol`s describing an `obstore`-like interface.
This means that you can get the benefits of a consistent API without needing to directly subclass some abstract interface.
Notably, different capabilities are split into different protocols so that your type annotations can require _only_ e.g. Read/ Head and not List/ Write,
and the type system can fit much more closely to the capability of the store.

`pyo3-obspec` closes the loop by defining idiomatic rust traits which map very easily into the `obspec` protocols, as well as macros which do that mapping.
Your type doesn't need to additionally implement `object_store::ObjectStore`,
but if it does, all of the `object_store` -> `obspec` mapping can be handled by a couple of macro invocations.
This is more or less an abstraction of the glue code in `obstore`.
The idea is that rust implementors of object stores can `obspec`-compatible python bindings with very little code.

## Usage

### Wrapping your custom storage implementation

```rust
pub struct MyStore;

impl pyo3_obspec::Head for MyStore {
    fn head(&self, path: &str) -> pyo3_obspec::Result<pyo3_obspec::ObjectMeta> {
        Ok(pyo3_obspec::ObjectMeta { path: path.into(), ..Default::default() })
    }
}
```

### Wrapping your `object_store::ObjectStore` implementation

Enable `object_store` for async delegation.

As `ObjectStore` methods are all async, only the `*Async` protocol traits are supported.
Use `impl_obspec_protocols_from_async!` to expose synchronous Python methods as well.

```rust
use object_store::memory::InMemory;

pub struct MyObjectStore(InMemory);

// Only list the async protocols your store actually supports.
pyo3_obspec::impl_protocol_traits_for_object_store!(MyObjectStore, 0, [ReadAsync]);

#[pyo3::prelude::pyclass(frozen)]
pub struct PyObjectStore(MyObjectStore);

pyo3_obspec::impl_obspec_protocols!(PyObjectStore, 0, [ReadAsync]);
pyo3_obspec::impl_obspec_protocols_from_async!(PyObjectStore, 0, [Read]);
```

Omit the field selector (`0`) if the local type implements `ObjectStore` directly.

### Exposing your store to python

```rust
use pyo3::prelude::*;

#[pyclass(frozen, name = "MyStore", module = "mystorelib")]
pub struct PyStore(MyStore);

pyo3_obspec::impl_obspec_protocols!(PyStore, 0, [Head]);
pyo3_obspec::impl_obspec_protocols_from_sync!(PyStore, 0, [HeadAsync]);

#[pymethods]
impl PyStore {
    #[new]
    fn new(
        greeting: String,
    ) -> PyResult<Self> {
        println!("{greeting}");

        Ok(Self(MyStore))
    }
}
```

### Usage from python

```python
from mystorelib import MyStore
from typing import Protocol
from obspec import Head, HeadAsync

class StoreProtocol(Head, HeadAsync, Protocol):
    ...


async def my_fn(store: StoreProtocol):
    print(store.head("path/to/object.meta"))
    print(await store.head_async("path/to/object.meta"))


if __name__ == "__main__":
    import asyncio
    store = MyStore("Hello, world!")
    asyncio.run(my_fn(store))
```

### Converting between sync and async

For an existing frozen tuple wrapper around a backend implementing `Read` and `WriteAsync`:

```rust
pyo3_obspec::impl_obspec_protocols!(MyType, 0, [Read, WriteAsync]);

// Convert asynchronous rust into synchronous python
pyo3_obspec::impl_obspec_protocols_from_async!(MyType, 0, [Write]);

// Convert synchronous rust into asynchronous python
pyo3_obspec::impl_obspec_protocols_from_sync!(MyType, 0, [ReadAsync]);
```

- `impl_obspec_protocols_from_sync!` uses `asyncio.to_thread` without cloning the backend. Cancellation
    does not stop running work. Async upload sources stream on the caller's loop.
- `impl_obspec_protocols_from_async!` releases the GIL and blocks on the shared Tokio runtime.
- `List` returns an `impl Iterator`; `ListAsync` returns an `impl Stream` directly, without blocking.
    Python `list()` returns a synchronous `Listing`, while `list_async()` returns a `ListingAsync`
    for use directly in `async for`. When adapting a synchronous backend, the first batch opens
    the listing. Each listing batch or download chunk runs on Tokio's blocking pool on demand,
    so it doesn't need a free asyncio worker when an upload consumes a download.

`GetResult` defaults to `ByteIterator` for `Get`. `GetResultAsync` is an alias with
`ByteStream` as its default for `GetAsync`. Both accept unboxed bodies. `Put` and `PutAsync`
consume iterators and streams respectively. The Python macros box returned bodies and listings
through helpers; native implementations need not box them. `ByteIterator`, `MetaIterator`,
`ByteStream` and `MetaStream` are optional boxed aliases.

## Python type stubs

For the exposed rust `pyclass` to pass python-side type checking,
you will need to provide a `.pyi` file for your extension.
Inheriting directly from the `obspec` protocols will make type checkers infer that the class is abstract.
Instead, use method aliases like `get_range = obspec.GetRange.get_range`.

```python
import datetime
import obspec

class MyRustyReadOnlyStore:
    head = obspec.Head.head
    head_async = obspec.HeadAsync.head_async
    get = obspec.Get.get
    get_async = obspec.GetAsync.get_async
    get_range = obspec.GetRange.get_range
    get_range_async = obspec.GetRangeAsync.get_range_async
    get_ranges = obspec.GetRanges.get_ranges
    get_ranges_async = obspec.GetRangesAsync.get_ranges_async
    list_with_delimiter = obspec.ListWithDelimiter.list_with_delimiter
    list_with_delimiter_async = obspec.ListWithDelimiterAsync.list_with_delimiter_async
    list = obspec.List.list
    list_async = obspec.ListAsync.list_async
```

Don't forget any additional methods you defined, especially any constructors!

## Features

### `pyo3` (default)

Utilities for exposing trait protocols as python methods.

### `object_store`

Utilities for interoperability with `object_store::ObjectStore` implementations.

## Use outside of python

It is recommended that you use `object_store::ObjectStore` directly instead of the protocol traits from `pyo3-obspec` in rust.
In rust, async traits are not dyn-compatible and traits cannot be easily composed for dynamic usage (e.g. `Box<dyn Read + Write>`),
so composing protocols is not a useful pattern.

## Protocol aliases

- `Read`: `Get`, `Head`, `GetRange`, `GetRanges`, `List`, `ListWithDelimiter`.
- `Write`: `Put`, `Copy`, `Rename`, `Delete`.
- `ReadAsync` and `WriteAsync`: the corresponding `Async` traits
- `All`: `Read` and `Write`
- `AllAsync`: `ReadAsync` and `WriteAsync`
