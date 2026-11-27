# object_store_zip

An read-only [`object_store`](https://crates.io/crates/object_store) implementation for a single zip archive on any kind of storage.

The [ZipStore] wraps any other `object_store` implementation to handle IO.

Uses [`rc-zip`](https://crates.io/crates/rc-zip)'s sans-io abstraction.

## Usage notes

If files inside the archive are compressed, partial reads must still read from the front of the file, decompressing as they go.

Reading the zip archive's central directory record (file manifest) is deferred until the first IO operation, then cached.
Details from each entry's local header are also cached.

## AI disclaimer

Claude Code was used heavily in the development of this crate.
