//! Rust obspec protocols. Enable `pyo3` for `impl_obspec_protocols!` wrappers.

#[cfg(any(feature = "pyo3", feature = "object_store"))]
mod macros;
mod protocols;
pub use bytes::Bytes;
pub use jiff;
pub use protocols::*;
#[cfg(feature = "pyo3")]
#[doc(hidden)]
pub mod python;
#[cfg(feature = "pyo3")]
mod streams;
#[cfg(feature = "pyo3")]
mod upload;
#[cfg(feature = "pyo3")]
pub use streams::{Download, DownloadAsync, Listing, ListingAsync};
#[cfg(feature = "pyo3")]
pub use upload::upload_stream;

#[cfg(feature = "object_store")]
pub use object_store;
#[cfg(all(feature = "pyo3", feature = "object_store"))]
pub use object_store_impl::{error, run, run_async};
#[cfg(feature = "object_store")]
pub mod object_store_impl;
