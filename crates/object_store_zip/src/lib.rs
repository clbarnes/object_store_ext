#![doc = include_str!("../README.md")]
mod info;
#[cfg(feature = "plugin")]
pub mod plugin;
mod reader;
mod store;
mod time;

pub use info::{ArchiveInfo, Compression, Encoding, EntryInfo, EntryKind};
pub use jiff;
pub use object_store;
pub use store::{ZipStore, ZipStoreBuilder};
