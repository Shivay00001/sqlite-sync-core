#ifndef SQLITE_SYNC_RS_H
#define SQLITE_SYNC_RS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Write a 16-byte time-ordered UUIDv7 into `out_16`.
 * Returns 0 on success, -1 if `out_16` is NULL.
 */
int32_t ssrs_uuid_v7(uint8_t *out_16);

/**
 * Compute canonical SHA-256 over `count` packed 16-byte operation IDs.
 * IDs are sorted lexicographically inside Rust to match `bundle/validate.py`.
 * Writes 32-byte digest into `out_32`. Returns 0 on success, -1 on error.
 */
int32_t ssrs_sha256_ops(const uint8_t *ids_ptr, size_t count, uint8_t *out_32);

/**
 * Merge two canonical vector clock JSON strings.
 * Returns a heap-allocated NUL-terminated JSON string that MUST be freed with
 * `ssrs_free_string()`, or NULL on invalid input.
 */
char *ssrs_vc_merge(const char *vc1_json, const char *vc2_json);

/**
 * Compare two vector clock JSON strings:
 *   0 = equal, 1 = vc1 dominates vc2, 2 = vc2 dominates vc1,
 *   3 = concurrent (conflict), -1 = invalid input.
 */
int32_t ssrs_vc_compare(const char *vc1_json, const char *vc2_json);

/**
 * Free a string returned by `ssrs_vc_merge()`. Safe to call with NULL.
 */
void ssrs_free_string(char *ptr);

#ifdef __cplusplus
}
#endif

#endif /* SQLITE_SYNC_RS_H */
