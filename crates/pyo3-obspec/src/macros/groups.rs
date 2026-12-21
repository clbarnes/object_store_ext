/// Expand aliases, passing each concrete protocol to the caller's `@` arm.
/// Keep the callback arguments together as one token tree during repetition.
#[doc(hidden)]
#[macro_export]
macro_rules! __expand_protocols {
    ($emit:ident $args:tt [$($p:ident),* $(,)?]) => {
        $($crate::__expand_protocols!($emit $args $p);)*
    };
    ($emit:ident $args:tt All) => {
        $crate::__expand_protocols!($emit $args [Read, Write]);
    };
    ($emit:ident $args:tt AllAsync) => {
        $crate::__expand_protocols!($emit $args [ReadAsync, WriteAsync]);
    };
    ($emit:ident $args:tt Read) => {
        $crate::__expand_protocols!($emit $args [Get, Head, GetRange, GetRanges, List, ListWithDelimiter]);
    };
    ($emit:ident $args:tt ReadAsync) => {
        $crate::__expand_protocols!($emit $args [GetAsync, HeadAsync, GetRangeAsync, GetRangesAsync, ListAsync, ListWithDelimiterAsync]);
    };
    ($emit:ident $args:tt Write) => {
        $crate::__expand_protocols!($emit $args [Put, Delete, Copy, Rename]);
    };
    ($emit:ident $args:tt WriteAsync) => {
        $crate::__expand_protocols!($emit $args [PutAsync, DeleteAsync, CopyAsync, RenameAsync]);
    };
    ($emit:ident ($($args:tt)*) $p:ident) => {
        $crate::$emit!(@ $($args)* $p);
    };
}
