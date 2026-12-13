//! Bundled Velr query parser and pinned Rust standard library.

include!(concat!(env!("OUT_DIR"), "/libraries.rs"));

/// Shared libraries in dependency order, with the original loader names.
pub fn libraries() -> &'static [(&'static str, &'static [u8])] {
    LIBRARIES
}
