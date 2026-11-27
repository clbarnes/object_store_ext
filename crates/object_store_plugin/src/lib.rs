//! A registry of [`ObjectStore`] factories.
//!
//! Crates providing an object store expose a [`StoreFactory`]; applications
//! collect the factories they want into a [`Registry`] and call
//! [`Registry::build`] to construct whichever store accepts a given URL and
//! configuration, like an extensible [`object_store::parse_url_opts`].
//!
//! There is no global registration: the application decides exactly which
//! factories are available.
//!
//! ```
//! use std::sync::Arc;
//! use object_store::{memory::InMemory, path::Path};
//! use object_store_plugin::{FactoryResult, Options, Registry, RegistryBuilder, StoreFactory, Url};
//!
//! fn memory(url: &Url, _opts: &Options, _reg: &Registry) -> FactoryResult {
//!     if url.scheme() != "doctest-memory" {
//!         return Ok(None);
//!     }
//!     let path = Path::from_url_path(url.path())?;
//!     Ok(Some((Arc::new(InMemory::new()), path)))
//! }
//!
//! let registry = RegistryBuilder::builtin()
//!     .with(StoreFactory::new("doctest-memory", memory))
//!     .build();
//!
//! let url = Url::parse("doctest-memory:///some/prefix").unwrap();
//! let (store, path) = registry.build(&url, [("some_key", "some_value")]).unwrap();
//! assert_eq!(path.as_ref(), "some/prefix");
//! ```

use std::{fmt, sync::Arc};

pub mod builtin;

use object_store::{ObjectStore, path::Path};

pub use url::Url;

/// Key-value configuration passed to factories.
pub type Options = [(String, String)];

/// Signature of a factory function.
///
/// Return:
/// - `Ok(None)` if the factory does not handle this URL (e.g. wrong scheme),
///   so that other factories are tried;
/// - `Ok(Some((store, path)))` on success, where `path` is the location
///   within `store` which the URL refers to (as in
///   [`object_store::parse_url_opts`]);
/// - `Err(e)` if the factory handles this URL but could not build a store.
///
/// The [`Registry`] which is invoking the factory is passed in, so that
/// wrapping stores (e.g. archives) can build their inner store from it.
pub type FactoryFn = fn(&Url, &Options, &Registry) -> FactoryResult;

/// Return type of a [`FactoryFn`].
pub type FactoryResult = object_store::Result<Option<(Arc<dyn ObjectStore>, Path)>>;

/// A named store factory.
#[derive(Clone, Copy)]
pub struct StoreFactory {
    /// Human-readable name, used in errors and logs.
    pub name: &'static str,
    /// Factories with higher priority are tried first.
    /// Ties are broken by name, so ordering is deterministic.
    pub priority: i32,
    /// The factory function.
    pub build: FactoryFn,
}

impl StoreFactory {
    pub const fn new(name: &'static str, build: FactoryFn) -> Self {
        Self {
            name,
            priority: 0,
            build,
        }
    }

    pub const fn with_priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }
}

impl fmt::Debug for StoreFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreFactory")
            .field("name", &self.name)
            .field("priority", &self.priority)
            .finish_non_exhaustive()
    }
}

/// Error returned when no store could be built.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// No factory accepted the URL.
    #[error("no registered store factory accepts {url}")]
    NoFactory { url: Url },
    /// At least one factory accepted the URL, but all of them failed.
    #[error("failed to build store for {url}{}", fmt_errors(errors))]
    Failed {
        url: Url,
        errors: Vec<(&'static str, object_store::Error)>,
    },
}

fn fmt_errors(errors: &[(&'static str, object_store::Error)]) -> String {
    errors
        .iter()
        .map(|(name, e)| format!("; {name}: {e}"))
        .collect()
}

impl From<Error> for object_store::Error {
    fn from(e: Error) -> Self {
        Self::Generic {
            store: "object_store_plugin",
            source: Box::new(e),
        }
    }
}

/// Collects [`StoreFactory`]s to build a [`Registry`].
///
/// Factories are kept in insertion order until [`build`](Self::build),
/// which sorts them once.
#[derive(Debug, Clone, Default)]
pub struct RegistryBuilder {
    factories: Vec<StoreFactory>,
}

impl RegistryBuilder {
    /// A builder containing the feature-enabled [`builtin`] factories.
    pub fn builtin() -> Self {
        Self {
            factories: builtin::BUILTIN_FACTORIES.to_vec(),
        }
    }

    /// Add a factory.
    pub fn add(&mut self, factory: StoreFactory) -> &mut Self {
        self.factories.push(factory);
        self
    }

    /// Add a factory, by value, for chaining.
    pub fn with(mut self, factory: StoreFactory) -> Self {
        self.factories.push(factory);
        self
    }

    /// Sort the factories by priority (highest first, ties broken by name)
    /// and build the [`Registry`].
    pub fn build(mut self) -> Registry {
        self.factories
            .sort_by(|a, b| b.priority.cmp(&a.priority).then(a.name.cmp(b.name)));
        Registry {
            factories: self.factories,
        }
    }
}

impl Extend<StoreFactory> for RegistryBuilder {
    fn extend<T: IntoIterator<Item = StoreFactory>>(&mut self, iter: T) {
        self.factories.extend(iter);
    }
}

impl FromIterator<StoreFactory> for RegistryBuilder {
    fn from_iter<T: IntoIterator<Item = StoreFactory>>(iter: T) -> Self {
        Self {
            factories: iter.into_iter().collect(),
        }
    }
}

/// An immutable collection of factories, ordered by priority.
///
/// Create one with a [`RegistryBuilder`] (see [`Registry::builder`] and
/// [`RegistryBuilder::builtin`]). The default registry is empty.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    factories: Vec<StoreFactory>,
}

impl Registry {
    /// An empty [`RegistryBuilder`].
    pub fn builder() -> RegistryBuilder {
        RegistryBuilder::default()
    }

    /// The factories, in the order they are tried.
    pub fn factories(&self) -> &[StoreFactory] {
        &self.factories
    }

    /// A builder containing this registry's factories, to extend it.
    pub fn to_builder(&self) -> RegistryBuilder {
        RegistryBuilder {
            factories: self.factories.clone(),
        }
    }

    /// Try each factory in priority order, returning the first store built
    /// and the path within it which the URL refers to.
    ///
    /// Factories which return an error are logged and skipped; if none
    /// succeed, all their errors are returned.
    pub fn build<I, K, V>(
        &self,
        url: &Url,
        options: I,
    ) -> Result<(Arc<dyn ObjectStore>, Path), Error>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let options: Vec<(String, String)> = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.into()))
            .collect();
        let mut errors = Vec::new();
        for factory in &self.factories {
            match (factory.build)(url, &options, self) {
                Ok(Some(found)) => {
                    tracing::debug!(factory = factory.name, %url, "built object store");
                    return Ok(found);
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::debug!(factory = factory.name, %url, error = %e, "store factory failed");
                    errors.push((factory.name, e));
                }
            }
        }
        if errors.is_empty() {
            Err(Error::NoFactory { url: url.clone() })
        } else {
            Err(Error::Failed {
                url: url.clone(),
                errors,
            })
        }
    }
}

impl FromIterator<StoreFactory> for Registry {
    fn from_iter<T: IntoIterator<Item = StoreFactory>>(iter: T) -> Self {
        iter.into_iter().collect::<RegistryBuilder>().build()
    }
}

impl From<RegistryBuilder> for Registry {
    fn from(b: RegistryBuilder) -> Self {
        b.build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    type R = FactoryResult;

    fn found(url: &Url) -> R {
        Ok(Some((
            Arc::new(InMemory::new()),
            Path::from_url_path(url.path())?,
        )))
    }

    fn mem(url: &Url, _: &Options, _: &Registry) -> R {
        if url.scheme() != "test-mem" {
            return Ok(None);
        }
        found(url)
    }

    fn needs_key(url: &Url, opts: &Options, _: &Registry) -> R {
        if url.scheme() != "test-keyed" {
            return Ok(None);
        }
        if !opts.iter().any(|(k, _)| k == "key") {
            return Err(object_store::Error::Generic {
                store: "keyed",
                source: "missing key".into(),
            });
        }
        found(url)
    }

    fn fail_all(_: &Url, _: &Options, _: &Registry) -> R {
        Err(object_store::Error::Generic {
            store: "broken",
            source: "always fails".into(),
        })
    }

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn build() {
        let reg: Registry = [
            StoreFactory::new("test-mem", mem),
            StoreFactory::new("test-keyed", needs_key),
        ]
        .into_iter()
        .collect();
        let none = std::iter::empty::<(&str, &str)>;
        let (_, path) = reg.build(&url("test-mem:///a/b"), [("k", "v")]).unwrap();
        assert_eq!(path.as_ref(), "a/b");
        reg.build(&url("test-keyed:///a"), [("key", "v")]).unwrap();
        assert!(matches!(
            reg.build(&url("test-keyed:///a"), [("other", "v")]),
            Err(Error::Failed { errors, .. }) if errors.len() == 1
        ));
        assert!(matches!(
            reg.build(&url("nope:///a"), none()),
            Err(Error::NoFactory { .. })
        ));
    }

    #[test]
    fn priority_and_fallthrough() {
        // A higher-priority factory that errors should not prevent a later one succeeding.
        let reg: Registry = [
            StoreFactory::new("mem", mem),
            StoreFactory::new("broken", fail_all).with_priority(10),
        ]
        .into_iter()
        .collect();
        assert_eq!(reg.factories()[0].name, "broken");
        reg.build(&url("test-mem:///"), [("a", "b")]).unwrap();
    }
}
