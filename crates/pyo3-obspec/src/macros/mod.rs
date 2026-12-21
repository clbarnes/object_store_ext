mod groups;

#[cfg(feature = "pyo3")]
mod from_async;
#[cfg(feature = "pyo3")]
mod from_sync;
#[cfg(feature = "pyo3")]
mod native;

#[cfg(feature = "pyo3")]
#[doc(hidden)]
#[macro_export]
macro_rules! __obspec_method {
    ($class:ident $name:ident $sig:tt ($($arg:ident: $ty:ty),*) -> $ret:ty |$slf:ident, $py:ident| $body:block) => {
        #[::pyo3::pymethods]
        impl $class {
            #[allow(clippy::too_many_arguments)]
            #[pyo3(signature = $sig)]
            fn $name<'py>($slf: ::pyo3::Py<Self>, $py: ::pyo3::Python<'py>, $($arg: $ty),*) -> ::pyo3::PyResult<$ret> $body
        }
    };
}
