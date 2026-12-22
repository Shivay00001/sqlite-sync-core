//! C-ABI FFI exports for embedding `sqlite-sync-rs` in-process from Python
//! (`ctypes`), Kotlin/Android (JNA/JNI), Swift/iOS, Go (cgo), or Node.js.
//!
//! All functions validate pointers against null, avoid panicking across FFI
//! boundaries, and require callers to release returned strings via
//! `ssrs_free_string`.

use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::slice;

use crate::{
    ed25519_public_key, ed25519_sign, ed25519_verify, generate_uuid_v7, sha256_operations,
    VectorClock,
};

/// Write a 16-byte time-ordered UUIDv7 into `out_16`.
/// Returns `0` on success, `-1` if `out_16` is null.
#[no_mangle]
pub extern "C" fn ssrs_uuid_v7(out_16: *mut u8) -> i32 {
    if out_16.is_null() {
        return -1;
    }
    let id = generate_uuid_v7();
    unsafe {
        std::ptr::copy_nonoverlapping(id.as_ptr(), out_16, 16);
    }
    0
}

/// Compute canonical SHA-256 over `count` packed 16-byte operation IDs.
/// IDs are sorted lexicographically inside Rust to match `bundle/validate.py`.
/// Writes 32-byte digest into `out_32`. Returns `0` on success, `-1` on error.
#[no_mangle]
pub extern "C" fn ssrs_sha256_ops(ids_ptr: *const u8, count: usize, out_32: *mut u8) -> i32 {
    if out_32.is_null() || (count > 0 && ids_ptr.is_null()) {
        return -1;
    }
    let mut ids = Vec::with_capacity(count);
    if count > 0 {
        let total = match count.checked_mul(16) {
            Some(n) => n,
            None => return -1,
        };
        let raw = unsafe { slice::from_raw_parts(ids_ptr, total) };
        for chunk in raw.chunks_exact(16) {
            let mut arr = [0u8; 16];
            arr.copy_from_slice(chunk);
            ids.push(arr);
        }
    }
    let digest = sha256_operations(&ids);
    unsafe {
        std::ptr::copy_nonoverlapping(digest.as_ptr(), out_32, 32);
    }
    0
}

/// Merge two canonical vector clock JSON strings.
/// Returns a heap-allocated NUL-terminated JSON string (free with `ssrs_free_string`),
/// or NULL on invalid input.
#[no_mangle]
pub extern "C" fn ssrs_vc_merge(
    vc1_json: *const c_char,
    vc2_json: *const c_char,
) -> *mut c_char {
    if vc1_json.is_null() || vc2_json.is_null() {
        return std::ptr::null_mut();
    }
    let s1 = match unsafe { CStr::from_ptr(vc1_json) }.to_str() {
        Ok(s) => s,
        Err(_) => return std::ptr::null_mut(),
    };
    let s2 = match unsafe { CStr::from_ptr(vc2_json) }.to_str() {
        Ok(s) => s,
        Err(_) => return std::ptr::null_mut(),
    };
    let vc1 = match VectorClock::from_json(s1) {
        Ok(v) => v,
        Err(_) => return std::ptr::null_mut(),
    };
    let vc2 = match VectorClock::from_json(s2) {
        Ok(v) => v,
        Err(_) => return std::ptr::null_mut(),
    };
    match CString::new(vc1.merge(&vc2).to_json()) {
        Ok(cs) => cs.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Compare two vector clock JSON strings:
/// - `0`: equal
/// - `1`: vc1 dominates vc2
/// - `2`: vc2 dominates vc1
/// - `3`: concurrent (conflict)
/// - `-1`: invalid input
#[no_mangle]
pub extern "C" fn ssrs_vc_compare(vc1_json: *const c_char, vc2_json: *const c_char) -> i32 {
    if vc1_json.is_null() || vc2_json.is_null() {
        return -1;
    }
    let s1 = match unsafe { CStr::from_ptr(vc1_json) }.to_str() {
        Ok(s) => s,
        Err(_) => return -1,
    };
    let s2 = match unsafe { CStr::from_ptr(vc2_json) }.to_str() {
        Ok(s) => s,
        Err(_) => return -1,
    };
    let vc1 = match VectorClock::from_json(s1) {
        Ok(v) => v,
        Err(_) => return -1,
    };
    let vc2 = match VectorClock::from_json(s2) {
        Ok(v) => v,
        Err(_) => return -1,
    };
    if vc1 == vc2 {
        0
    } else if vc1.dominates(&vc2) {
        1
    } else if vc2.dominates(&vc1) {
        2
    } else {
        3
    }
}

/// Derive the 32-byte compressed Ed25519 public key from a 32-byte private seed.
/// Returns `0` on success, `-1` if either pointer is null.
#[no_mangle]
pub extern "C" fn ssrs_ed25519_pubkey(seed_32: *const u8, out_pub_32: *mut u8) -> i32 {
    if seed_32.is_null() || out_pub_32.is_null() {
        return -1;
    }
    let mut seed = [0u8; 32];
    unsafe {
        std::ptr::copy_nonoverlapping(seed_32, seed.as_mut_ptr(), 32);
    }
    let pk = ed25519_public_key(&seed);
    unsafe {
        std::ptr::copy_nonoverlapping(pk.as_ptr(), out_pub_32, 32);
    }
    0
}

/// Sign `msg_len` bytes using RFC 8032 Ed25519 with a 32-byte private seed.
/// Writes 64-byte signature into `out_sig_64`. Returns `0` on success, `-1` on error.
#[no_mangle]
pub extern "C" fn ssrs_ed25519_sign(
    seed_32: *const u8,
    msg_ptr: *const u8,
    msg_len: usize,
    out_sig_64: *mut u8,
) -> i32 {
    if seed_32.is_null() || out_sig_64.is_null() || (msg_len > 0 && msg_ptr.is_null()) {
        return -1;
    }
    let mut seed = [0u8; 32];
    unsafe {
        std::ptr::copy_nonoverlapping(seed_32, seed.as_mut_ptr(), 32);
    }
    let msg = if msg_len == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(msg_ptr, msg_len) }
    };
    let sig = ed25519_sign(&seed, msg);
    unsafe {
        std::ptr::copy_nonoverlapping(sig.as_ptr(), out_sig_64, 64);
    }
    0
}

/// Strictly verify an RFC 8032 Ed25519 signature.
/// Returns `0` if valid, `1` if invalid signature/encoding, `-1` on null pointers.
#[no_mangle]
pub extern "C" fn ssrs_ed25519_verify(
    pub_32: *const u8,
    msg_ptr: *const u8,
    msg_len: usize,
    sig_64: *const u8,
) -> i32 {
    if pub_32.is_null() || sig_64.is_null() || (msg_len > 0 && msg_ptr.is_null()) {
        return -1;
    }
    let mut pk = [0u8; 32];
    let mut sig = [0u8; 64];
    unsafe {
        std::ptr::copy_nonoverlapping(pub_32, pk.as_mut_ptr(), 32);
        std::ptr::copy_nonoverlapping(sig_64, sig.as_mut_ptr(), 64);
    }
    let msg = if msg_len == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(msg_ptr, msg_len) }
    };
    if ed25519_verify(&pk, msg, &sig) {
        0
    } else {
        1
    }
}

/// Release a string returned by `ssrs_vc_merge`. Safe to call with NULL.
#[no_mangle]
pub extern "C" fn ssrs_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        unsafe {
            let _ = CString::from_raw(ptr);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ffi_roundtrip() {
        let mut id1 = [0u8; 16];
        let mut id2 = [0u8; 16];
        assert_eq!(ssrs_uuid_v7(id1.as_mut_ptr()), 0);
        assert_eq!(ssrs_uuid_v7(id2.as_mut_ptr()), 0);
        assert_eq!(id1[6] >> 4, 7);
        assert_eq!(id1[8] >> 6, 0b10);

        let mut packed_ab = [0u8; 32];
        packed_ab[..16].copy_from_slice(&id1);
        packed_ab[16..].copy_from_slice(&id2);
        let mut packed_ba = [0u8; 32];
        packed_ba[..16].copy_from_slice(&id2);
        packed_ba[16..].copy_from_slice(&id1);

        let mut d1 = [0u8; 32];
        let mut d2 = [0u8; 32];
        assert_eq!(ssrs_sha256_ops(packed_ab.as_ptr(), 2, d1.as_mut_ptr()), 0);
        assert_eq!(ssrs_sha256_ops(packed_ba.as_ptr(), 2, d2.as_mut_ptr()), 0);
        assert_eq!(d1, d2);

        let vc1 = CString::new("{\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\": 2}").unwrap();
        let vc2 = CString::new("{\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\": 1}").unwrap();
        assert_eq!(ssrs_vc_compare(vc1.as_ptr(), vc2.as_ptr()), 3);

        let merged_ptr = ssrs_vc_merge(vc1.as_ptr(), vc2.as_ptr());
        assert!(!merged_ptr.is_null());
        let merged = unsafe { CStr::from_ptr(merged_ptr) }.to_str().unwrap().to_string();
        ssrs_free_string(merged_ptr);
        assert_eq!(
            merged,
            "{\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\": 2, \"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\": 1}"
        );

        let seed = [0x42u8; 32];
        let mut pk = [0u8; 32];
        let mut sig = [0u8; 64];
        let msg = b"audit-head-hash";
        assert_eq!(ssrs_ed25519_pubkey(seed.as_ptr(), pk.as_mut_ptr()), 0);
        assert_eq!(
            ssrs_ed25519_sign(seed.as_ptr(), msg.as_ptr(), msg.len(), sig.as_mut_ptr()),
            0
        );
        assert_eq!(
            ssrs_ed25519_verify(pk.as_ptr(), msg.as_ptr(), msg.len(), sig.as_ptr()),
            0
        );
        sig[10] ^= 0x01;
        assert_eq!(
            ssrs_ed25519_verify(pk.as_ptr(), msg.as_ptr(), msg.len(), sig.as_ptr()),
            1
        );
    }
}
