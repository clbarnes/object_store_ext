//! [`object_store_plugin`] integration.
//!
//! Provides [`FACTORY`], which callers add to their own
//! [`Registry`]. It handles:
//! - any URL whose path ends with `.zip` (case-insensitive),
//!   e.g. `s3://bucket/dir/archive.zip`;
//! - any URL whose scheme starts with `zip+`, regardless of extension,
//!   e.g. `zip+https://example.com/archive.weirdextension`.
//!
//! The archive's own store is built from the URL's parent (the final path
//! segment trimmed, and any `zip+` prefix removed) using the same registry
//! which invoked the zip factory, and the [`ZipStore`] is rooted at the
//! archive, so the returned path is empty. Options are passed through to the
//! inner store.
//!
//! Zip-within-zip is not supported: the zip factory is excluded when
//! building the inner store.
//!
//! ```
//! use object_store_plugin::RegistryBuilder;
//!
//! let registry = RegistryBuilder::builtin()
//!     .with(object_store_zip::plugin::FACTORY)
//!     .build();
//! ```

use std::sync::Arc;

use object_store::path::Path;
use object_store_plugin::{FactoryResult, Options, Registry, StoreFactory, Url};

use crate::ZipStore;

/// Name of the factory.
pub const NAME: &str = "zip";

/// Priority of the factory: higher than the default, so that it is tried
/// before generic stores (e.g. HTTP) which would otherwise claim `.zip` URLs.
pub const PRIORITY: i32 = 100;

/// The zip store factory, for adding to a [`Registry`].
pub const FACTORY: StoreFactory = StoreFactory::new(NAME, factory).with_priority(PRIORITY);

const SCHEME_PREFIX: &str = "zip+";

/// Strip a `zip+` scheme prefix, or return the URL unchanged if its path ends in `.zip`.
fn archive_url(url: &Url) -> object_store::Result<Option<Url>> {
    if let Some(rest) = url.as_str().strip_prefix(SCHEME_PREFIX) {
        let inner = Url::parse(rest).map_err(|e| generic(format!("invalid URL {rest:?}: {e}")))?;
        return Ok(Some(inner));
    }
    let is_zip = url
        .path_segments()
        .and_then(|mut s| s.next_back())
        .is_some_and(|last| last.to_ascii_lowercase().ends_with(".zip"));
    Ok(is_zip.then(|| url.clone()))
}

fn generic(msg: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "ZipStore",
        source: msg.into(),
    }
}

/// Build a [`ZipStore`] for the archive at `url`; see the [module docs](self).
pub fn factory(url: &Url, options: &Options, registry: &Registry) -> FactoryResult {
    let Some(mut parent) = archive_url(url)? else {
        return Ok(None);
    };
    let file_name = parent
        .path_segments()
        .and_then(|mut s| s.next_back())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| generic(format!("no archive file name in {url}")))?;
    parent
        .path_segments_mut()
        .map_err(|_| generic(format!("cannot-be-a-base URL {url}")))?
        .pop();

    let registry: Registry = registry
        .factories()
        .iter()
        .filter(|f| f.name != NAME)
        .copied()
        .collect();
    let (store, dir) = registry.build(
        &parent,
        options.iter().map(|(k, v)| (k.as_str(), v.clone())),
    )?;

    let name = Path::from_url_path(&file_name)?;
    let location: Path = dir.parts().chain(name.parts()).collect();
    tracing::debug!(%url, %location, "building ZipStore");

    Ok(Some((
        Arc::new(ZipStore::new(store, location)),
        Path::default(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn recognises() {
        let au = |s| archive_url(&url(s)).unwrap().map(|u| u.to_string());
        assert_eq!(au("s3://b/a/x.zip").as_deref(), Some("s3://b/a/x.zip"));
        assert_eq!(au("s3://b/a/x.ZIP").as_deref(), Some("s3://b/a/x.ZIP"));
        assert_eq!(
            au("zip+https://example.com/a.weird").as_deref(),
            Some("https://example.com/a.weird")
        );
        assert_eq!(au("s3://b/a/x.zip.tmp"), None);
        assert_eq!(au("s3://b/a.zip/x"), None);
    }

    #[test]
    fn ignores_other_urls() {
        assert!(
            factory(&url("memory:///a/b.tar"), &[], &Registry::default())
                .unwrap()
                .is_none()
        );
    }
}
