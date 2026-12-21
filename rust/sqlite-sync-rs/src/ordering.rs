//! Deterministic total ordering matching `sqlite_sync.import_apply.ordering`.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use crate::vector_clock::VectorClock;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationMeta {
    pub op_id: [u8; 16],
    pub vector_clock: VectorClock,
}

pub fn compare_operations(a: &OperationMeta, b: &OperationMeta) -> Ordering {
    a.vector_clock
        .to_sort_key()
        .cmp(&b.vector_clock.to_sort_key())
        .then_with(|| a.op_id.cmp(&b.op_id))
}

/// Returns operations sorted deterministically by `(vc_sort_key, op_id)`.
/// Rejects duplicate `op_id` values to uphold `Invariants::DETERMINISTIC_ORDERING`.
pub fn sort_operations_deterministically(
    ops: &[OperationMeta],
) -> Result<Vec<OperationMeta>, String> {
    let mut seen = BTreeSet::new();
    for op in ops {
        if !seen.insert(op.op_id) {
            return Err("Duplicate operation ID detected".to_string());
        }
    }
    let mut sorted = ops.to_vec();
    sorted.sort_by(compare_operations);
    Ok(sorted)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEV_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const DEV_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    #[test]
    fn test_order_is_independent_of_input_order() {
        let mut vc1 = VectorClock::new();
        vc1.increment(DEV_A).unwrap();
        let mut vc2 = VectorClock::new();
        vc2.increment(DEV_B).unwrap();
        let mut vc3 = vc1.merge(&vc2);
        vc3.increment(DEV_A).unwrap();

        let o1 = OperationMeta { op_id: [1u8; 16], vector_clock: vc1 };
        let o2 = OperationMeta { op_id: [2u8; 16], vector_clock: vc2 };
        let o3 = OperationMeta { op_id: [3u8; 16], vector_clock: vc3 };

        let s1 = sort_operations_deterministically(&[o1.clone(), o2.clone(), o3.clone()]).unwrap();
        let s2 = sort_operations_deterministically(&[o3.clone(), o1.clone(), o2.clone()]).unwrap();
        let s3 = sort_operations_deterministically(&[o2, o3, o1]).unwrap();
        assert_eq!(s1, s2);
        assert_eq!(s2, s3);
    }

    #[test]
    fn test_duplicate_op_id_rejected() {
        let op = OperationMeta { op_id: [7u8; 16], vector_clock: VectorClock::new() };
        assert!(sort_operations_deterministically(&[op.clone(), op]).is_err());
    }
}
