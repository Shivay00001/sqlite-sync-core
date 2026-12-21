//! Time-ordered UUID v7 generation matching `sqlite_sync.utils.uuid7`.
//!
//! Layout:
//! - Bytes 0..6: 48-bit Unix timestamp in milliseconds (big-endian)
//! - Byte 6 high nibble: version `0b0111` (7)
//! - Byte 8 top 2 bits: RFC variant `0b10`

use std::fs::File;
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn generate_uuid_v7() -> [u8; 16] {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut rand_bytes = [0u8; 10];
    fill_random_bytes(&mut rand_bytes);
    build_uuid_v7(millis, rand_bytes)
}

pub fn build_uuid_v7(timestamp_ms: u64, mut rand_bytes: [u8; 10]) -> [u8; 16] {
    let ts_bytes = timestamp_ms.to_be_bytes();
    let mut out = [0u8; 16];
    out[0..6].copy_from_slice(&ts_bytes[2..8]);
    rand_bytes[0] = (rand_bytes[0] & 0x0f) | 0x70;
    rand_bytes[2] = (rand_bytes[2] & 0x3f) | 0x80;
    out[6..16].copy_from_slice(&rand_bytes);
    out
}

fn fill_random_bytes(buf: &mut [u8]) {
    if let Ok(mut f) = File::open("/dev/urandom") {
        if f.read_exact(buf).is_ok() {
            return;
        }
    }
    // Fallback for environments without /dev/urandom
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let mut seed = RandomState::new().build_hasher().finish();
    for chunk in buf.chunks_mut(8) {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let bytes = seed.to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_uuid_v7_version_and_variant() {
        let u = generate_uuid_v7();
        assert_eq!(u.len(), 16);
        assert_eq!(u[6] >> 4, 7);
        assert_eq!(u[8] >> 6, 0b10);
    }

    #[test]
    fn test_uuid_v7_monotonic_timestamp_prefix() {
        let u1 = build_uuid_v7(1_700_000_000_000, [0u8; 10]);
        let u2 = build_uuid_v7(1_700_000_000_001, [0u8; 10]);
        assert!(u1 < u2);
    }
}
