# object_store_plugin

Build an [`object_store`](https://crates.io/crates/object_store) `ObjectStore` from a URL and options, like `object_store::parse_url_opts`, but extensible.

Store implementations each provide a `StoreFactory`.
Applications collect the factories they want into a `Registry`, which tries each in priority order.
There is no global registration.

## Features

Each enables a built-in factory for the corresponding `object_store` backend:
`memory`, `fs` (both default), `aws`, `gcp`, `azure`, `http`; or `all`.

## Implementing a factory

A factory returns:

- `Ok(None)` if it does not handle the URL;
- `Ok(Some((store, path)))` on success;
- `Err(_)` if it handles the URL but failed.

The calling `Registry` is passed in, so wrapper stores can build their inner store.

```rust
use std::sync::Arc;
use object_store::{memory::InMemory, path::Path};
use object_store_plugin::{FactoryResult, Options, Registry, StoreFactory, Url};

fn my_store(url: &Url, options: &Options, _registry: &Registry) -> FactoryResult {
    if url.scheme() != "mystore" {
        return Ok(None);
    }
    for (key, value) in options {
        // configure from options...
    }
    let path = Path::from_url_path(url.path())?;
    Ok(Some((Arc::new(InMemory::new()), path)))
}

/// Higher priority factories are tried first (default 0).
pub const FACTORY: StoreFactory = StoreFactory::new("mystore", my_store).with_priority(10);
```

## Using a registry

```rust
use object_store_plugin::{RegistryBuilder, Url};
# mod my_crate {
#     use std::sync::Arc;
#     use object_store_plugin::*;
#     fn f(url: &Url, _: &Options, _: &Registry) -> FactoryResult {
#         let path = object_store::path::Path::from_url_path(url.path())?;
#         Ok(Some((Arc::new(object_store::memory::InMemory::new()), path)))
#     }
#     pub const FACTORY: StoreFactory = StoreFactory::new("mystore", f);
# }

// Built-in factories enabled by cargo features, plus any others.
let registry = RegistryBuilder::builtin()
    .with(my_crate::FACTORY)
    .build();

let url = Url::parse("mystore:///some/prefix").unwrap();
let (store, path) = registry.build(&url, [("key", "value")]).unwrap();
assert_eq!(path.as_ref(), "some/prefix");
```

## Extending another crate's registry

`RegistryBuilder::from` copies the factories from a borrowed registry. The
original registry stays immutable. To override a built-in for selected URLs,
use a higher priority and return `Ok(None)` for URLs the override should skip.

```rust
use object_store_plugin::{Registry, RegistryBuilder, StoreFactory};

fn extend(base: &Registry, custom: StoreFactory) -> Registry {
    RegistryBuilder::from(base).with(custom.with_priority(10)).build()
}
```
