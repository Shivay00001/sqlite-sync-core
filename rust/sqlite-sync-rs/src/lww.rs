//! Row-level and field-level Last-Write-Wins (LWW) conflict resolution.
//!
//! Matches `sqlite_sync.resolution.strategies.LWWResolver`, including DELETE handling.

use std::collections::{BTreeMap, BTreeSet};

use crate::hlc::Hlc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpType {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LwwOp {
    pub op_type: OpType,
    pub hlc: Hlc,
    pub old_values: BTreeMap<String, String>,
    pub new_values: BTreeMap<String, String>,
}

/// Row-level LWW: winner (higher HLC) takes the entire row state.
pub fn resolve_lww_row(local: &LwwOp, remote: &LwwOp) -> BTreeMap<String, String> {
    if remote.hlc > local.hlc {
        remote.new_values.clone()
    } else {
        local.new_values.clone()
    }
}

/// Field-level LWW merge:
/// - If either op is DELETE, higher HLC wins the row (empty map = deleted).
/// - Otherwise, fields changed only by remote are applied, fields changed only
///   by local are kept, and fields changed by both resolve via HLC.
pub fn resolve_lww_field(local: &LwwOp, remote: &LwwOp) -> BTreeMap<String, String> {
    let remote_wins = remote.hlc > local.hlc;

    if local.op_type == OpType::Delete || remote.op_type == OpType::Delete {
        return if remote_wins {
            remote.new_values.clone()
        } else {
            local.new_values.clone()
        };
    }

    let l_changes = changed_keys(&local.new_values, &local.old_values);
    let r_changes = changed_keys(&remote.new_values, &remote.old_values);

    let mut merged = local.new_values.clone();
    let all_keys: BTreeSet<&String> = local
        .new_values
        .keys()
        .chain(remote.new_values.keys())
        .collect();

    for key in all_keys {
        if !merged.contains_key(key) {
            if let Some(val) = remote.new_values.get(key) {
                merged.insert(key.clone(), val.clone());
            }
        }
        if r_changes.contains(key) {
            if !l_changes.contains(key) {
                if let Some(val) = remote.new_values.get(key) {
                    merged.insert(key.clone(), val.clone());
                }
            } else if remote_wins {
                if let Some(val) = remote.new_values.get(key) {
                    merged.insert(key.clone(), val.clone());
                }
            }
        }
    }

    merged
}

fn changed_keys(
    new_vals: &BTreeMap<String, String>,
    old_vals: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    let mut changed = BTreeSet::new();
    for (k, v) in new_vals {
        match old_vals.get(k) {
            Some(old_v) if old_v == v => {}
            _ => {
                changed.insert(k.clone());
            }
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn test_field_level_merge_disjoint_fields() {
        let local = LwwOp {
            op_type: OpType::Update,
            hlc: Hlc::new(1000, 0, "a"),
            old_values: map(&[("id", "1"), ("name", "Initial"), ("city", "London")]),
            new_values: map(&[("id", "1"), ("name", "Alice-A"), ("city", "London")]),
        };
        let remote = LwwOp {
            op_type: OpType::Update,
            hlc: Hlc::new(1001, 0, "b"),
            old_values: map(&[("id", "1"), ("name", "Initial"), ("city", "London")]),
            new_values: map(&[("id", "1"), ("name", "Initial"), ("city", "Paris")]),
        };
        let merged = resolve_lww_field(&local, &remote);
        assert_eq!(merged.get("name").unwrap(), "Alice-A");
        assert_eq!(merged.get("city").unwrap(), "Paris");
    }

    #[test]
    fn test_delete_wins_with_newer_hlc() {
        let local = LwwOp {
            op_type: OpType::Update,
            hlc: Hlc::new(1000, 0, "a"),
            old_values: map(&[("id", "1"), ("name", "Old")]),
            new_values: map(&[("id", "1"), ("name", "New")]),
        };
        let remote = LwwOp {
            op_type: OpType::Delete,
            hlc: Hlc::new(2000, 0, "b"),
            old_values: map(&[("id", "1"), ("name", "Old")]),
            new_values: BTreeMap::new(),
        };
        assert!(resolve_lww_field(&local, &remote).is_empty());
    }
}
