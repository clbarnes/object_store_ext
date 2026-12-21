# object_store_zip

An read-only [`object_store::ObjectStore`](https://crates.io/crates/object_store) implementation for a single zip archive on any kind of storage.

The [ZipStore] wraps any other `object_store` implementation to handle IO.

Uses [`rc-zip`](https://crates.io/crates/rc-zip)'s sans-io abstraction.

## Usage

Wrap the store which holds the archive, giving the archive's location within it.
Paths are then resolved relative to the root of the archive.

```rust
use std::sync::Arc;

use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use object_store_zip::ZipStore;
use futures::TryStreamExt;

# async fn example() -> object_store::Result<()> {
// Any store will do: S3, GCS, HTTP, local files...
let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

// No IO happens until the first operation.
let zip = ZipStore::new(inner, Path::from("data/archive.zip"));

// List the archive's contents.
let entries: Vec<_> = zip.list(Some(&Path::from("dir"))).try_collect().await?;

// Read a whole file...
let bytes = zip.get(&Path::from("dir/file.txt")).await?.bytes().await?;

// ...or part of one.
let head = zip.get_range(&Path::from("dir/file.txt"), 0..100).await?;
# Ok(())
# }
# fn main() {}
```

To make sure the archive doesn't change between requests, pin it to a known
version with the builder:

```rust
# use std::sync::Arc;
# use object_store::{ObjectStore, memory::InMemory, path::Path};
use object_store_zip::{ZipStore, jiff::Timestamp};

# fn example(inner: Arc<dyn ObjectStore>) {
let zip = ZipStore::builder(inner, Path::from("data/archive.zip"))
    .with_etag("\"abc123\"")
    .with_unmodified_since("2026-01-01T00:00:00Z".parse::<Timestamp>().unwrap())
    .build();
# }
# fn main() {}
```

Archive metadata is available once the store is prepared. Use `head` for
individual files without additional I/O:

```rust
# use object_store_zip::ZipStore;
# use object_store::ObjectStoreExt;
# async fn example(zip: ZipStore) -> object_store::Result<()> {
zip.prepare().await?;
println!("Archive size: {} bytes", zip.archive_meta().unwrap().size);
println!("Comment: {}", zip.archive_comment().unwrap());
let file = zip.head(&"dir/file.txt".into()).await?;
println!("{} ({} bytes)", file.location, file.size);
# Ok(())
# }
# fn main() {}
```

### With `object_store_plugin`

With the `plugin` feature (enabled by default), add `object_store_zip::plugin::FACTORY` to an
[`object_store_plugin`](https://crates.io/crates/object_store_plugin) registry
to build a `ZipStore` from a URL.
URLs ending in `.zip`, or with a `zip+` scheme prefix (for any extension), are handled.

```rust
# #[cfg(feature = "plugin")]
# fn example() -> Result<(), object_store_plugin::Error> {
use object_store_plugin::{RegistryBuilder, Url};

let registry = RegistryBuilder::builtin()
    .with(object_store_zip::plugin::FACTORY)
    .build();

let url = Url::parse("s3://bucket/data/archive.zip").unwrap();
let (zip, root) = registry.build(&url, [("aws_region", "eu-west-2")])?;

let url = Url::parse("zip+https://example.com/archive.weirdextension").unwrap();
let (zip, root) = registry.build(&url, std::iter::empty::<(&str, &str)>())?;
# Ok(())
# }
# fn main() {}
```

## Usage notes

If files inside the archive are compressed, partial reads must still read from the front of the file, decompressing as they go.

Reading the zip archive's central directory record (file manifest) is deferred until the first IO operation, then cached.
Details from each entry's local header are also cached.

## AI disclaimer

Claude Code was used heavily in the development of this crate.
