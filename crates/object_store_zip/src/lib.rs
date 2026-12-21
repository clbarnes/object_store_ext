#![doc = include_str!("../README.md")]
#[cfg(feature = "plugin")]
pub mod plugin;
mod reader;
mod store;

pub use jiff;
pub use object_store;
pub use store::{ZipStore, ZipStoreBuilder};
