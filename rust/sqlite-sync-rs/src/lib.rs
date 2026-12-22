//! Core synchronization primitives for `sqlite-sync-core` in pure Rust.
//!
//! Wire formats, canonical JSON ordering, UUIDv7 layout, HLC packing, and
//! SHA-256 bundle content hashing match the Python `sqlite_sync` package
//! byte-for-byte.

pub mod ed25519;
pub mod ffi;
pub mod hlc;
pub mod lww;
pub mod ordering;
pub mod sha256;
pub mod uuid7;
pub mod vector_clock;

pub use ed25519::{ed25519_public_key, ed25519_sign, ed25519_verify};
pub use hlc::{HLClock, Hlc};
pub use lww::{resolve_lww_field, resolve_lww_row, LwwOp, OpType};
pub use ordering::{compare_operations, sort_operations_deterministically, OperationMeta};
pub use sha256::{bytes_to_hex, hex_to_bytes, sha256_bytes, sha256_hex, sha256_operations};
pub use uuid7::generate_uuid_v7;
pub use vector_clock::VectorClock;
