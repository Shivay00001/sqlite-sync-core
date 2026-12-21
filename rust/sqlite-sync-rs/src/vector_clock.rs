//! Canonical Vector Clock implementation matching `sqlite_sync.log.vector_clock`.
//!
//! Uses `BTreeMap<String, u64>` so serialized JSON always has sorted keys.
//! Device IDs must be 32-character lowercase/valid hex strings (16-byte UUIDs).

use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VectorClock {
    entries: BTreeMap<String, u64>,
}

impl VectorClock {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn from_entries(entries: BTreeMap<String, u64>) -> Result<Self, String> {
        for device_id in entries.keys() {
            validate_device_id(device_id)?;
        }
        Ok(Self { entries })
    }

    pub fn get(&self, device_id: &str) -> u64 {
        self.entries.get(device_id).copied().unwrap_or(0)
    }

    pub fn entries(&self) -> &BTreeMap<String, u64> {
        &self.entries
    }

    pub fn increment(&mut self, device_id: &str) -> Result<u64, String> {
        validate_device_id(device_id)?;
        let next = self.get(device_id) + 1;
        self.entries.insert(device_id.to_string(), next);
        Ok(next)
    }

    pub fn merge(&self, other: &Self) -> Self {
        let mut merged = BTreeMap::new();
        let all_keys: BTreeSet<&String> = self.entries.keys().chain(other.entries.keys()).collect();
        for key in all_keys {
            merged.insert(key.clone(), self.get(key).max(other.get(key)));
        }
        Self { entries: merged }
    }

    /// Returns true if `self >= other` for every device ID.
    pub fn dominates(&self, other: &Self) -> bool {
        other
            .entries
            .iter()
            .all(|(device, &count)| self.get(device) >= count)
    }

    /// Returns true if neither clock dominates the other (concurrent / conflict).
    pub fn are_concurrent(&self, other: &Self) -> bool {
        !self.dominates(other) && !other.dominates(self)
    }

    /// Deterministic sort key matching Python `vector_clock_to_sort_key`.
    pub fn to_sort_key(&self) -> Vec<u64> {
        self.entries.values().copied().collect()
    }

    /// Canonical sorted JSON string matching `json.dumps(vc, sort_keys=True)`.
    pub fn to_json(&self) -> String {
        let mut out = String::from("{");
        for (i, (k, v)) in self.entries.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push('"');
            out.push_str(k);
            out.push_str("\": ");
            out.push_str(&v.to_string());
        }
        out.push('}');
        out
    }

    /// Parses a flat JSON object mapping 32-hex device IDs to non-negative integers.
    pub fn from_json(input: &str) -> Result<Self, String> {
        let trimmed = input.trim();
        if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
            return Err("Vector clock JSON must be an object".to_string());
        }
        let inner = trimmed[1..trimmed.len() - 1].trim();
        let mut entries = BTreeMap::new();
        if inner.is_empty() {
            return Ok(Self { entries });
        }
        for pair in inner.split(',') {
            let pair = pair.trim();
            let (raw_key, raw_val) = pair
                .split_once(':')
                .ok_or_else(|| format!("Invalid vector clock entry: '{pair}'"))?;
            let key = raw_key.trim();
            if !(key.starts_with('"') && key.ends_with('"') && key.len() >= 2) {
                return Err(format!("Device ID key must be a JSON string: '{key}'"));
            }
            let device_id = &key[1..key.len() - 1];
            validate_device_id(device_id)?;

            let val_str = raw_val.trim();
            let count = val_str
                .parse::<u64>()
                .map_err(|e| format!("Invalid counter '{val_str}' for {device_id}: {e}"))?;
            entries.insert(device_id.to_string(), count);
        }
        Ok(Self { entries })
    }
}

fn validate_device_id(device_id: &str) -> Result<(), String> {
    if device_id.len() != 32 {
        return Err(format!(
            "Device ID must be 32 hex chars, got {}",
            device_id.len()
        ));
    }
    if !device_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("Device ID must be valid hex: '{device_id}'"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEV_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const DEV_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    #[test]
    fn test_increment_merge_and_canonical_json() {
        let mut vc_a = VectorClock::new();
        vc_a.increment(DEV_A).unwrap();
        vc_a.increment(DEV_A).unwrap();

        let mut vc_b = VectorClock::new();
        vc_b.increment(DEV_B).unwrap();

        assert!(vc_a.are_concurrent(&vc_b));

        let merged = vc_a.merge(&vc_b);
        assert!(merged.dominates(&vc_a));
        assert!(merged.dominates(&vc_b));
        assert!(!merged.are_concurrent(&vc_a));
        assert_eq!(merged.to_json(), format!("{{\"{DEV_A}\": 2, \"{DEV_B}\": 1}}"));
        assert_eq!(VectorClock::from_json(&merged.to_json()).unwrap(), merged);
    }

    #[test]
    fn test_invalid_device_id_rejected() {
        assert!(VectorClock::from_json("{\"short\": 1}").is_err());
        assert!(VectorClock::from_json(&format!("{{\"{DEV_A}\": -1}}")).is_err());
    }
}
