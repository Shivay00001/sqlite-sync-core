//! Hybrid Logical Clock (HLC) matching `sqlite_sync.hlc`.
//!
//! Serialized wire format: `{wall_time}:{counter}:{node_id}`.

use std::fmt;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hlc {
    pub wall_time: u64,
    pub counter: u64,
    pub node_id: String,
}

impl Hlc {
    pub fn new(wall_time: u64, counter: u64, node_id: impl Into<String>) -> Self {
        Self {
            wall_time,
            counter,
            node_id: node_id.into(),
        }
    }

    pub fn pack(&self) -> String {
        format!("{}:{}:{}", self.wall_time, self.counter, self.node_id)
    }

    pub fn unpack(s: &str) -> Result<Self, String> {
        let mut parts = s.splitn(3, ':');
        let wall_str = parts
            .next()
            .ok_or_else(|| format!("Invalid HLC string: '{s}'"))?;
        let counter_str = parts
            .next()
            .ok_or_else(|| format!("Invalid HLC string: '{s}'"))?;
        let node_id = parts
            .next()
            .ok_or_else(|| format!("Invalid HLC string: '{s}'"))?;

        let wall_time = wall_str
            .parse::<u64>()
            .map_err(|e| format!("Invalid HLC wall_time '{wall_str}': {e}"))?;
        let counter = counter_str
            .parse::<u64>()
            .map_err(|e| format!("Invalid HLC counter '{counter_str}': {e}"))?;

        Ok(Self {
            wall_time,
            counter,
            node_id: node_id.to_string(),
        })
    }
}

impl fmt::Display for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.pack())
    }
}

pub struct HLClock {
    node_id: String,
    last: Mutex<Hlc>,
}

impl HLClock {
    pub fn new(node_id: impl Into<String>) -> Self {
        let id = node_id.into();
        let initial = Hlc::new(0, 0, id.clone());
        Self {
            node_id: id,
            last: Mutex::new(initial),
        }
    }

    fn physical_now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    pub fn now(&self) -> Hlc {
        self.now_with_wall(Self::physical_now_ms())
    }

    pub fn now_with_wall(&self, physical_now: u64) -> Hlc {
        let mut last = self.last.lock().expect("HLC mutex poisoned");
        let next = if physical_now > last.wall_time {
            Hlc::new(physical_now, 0, self.node_id.clone())
        } else {
            Hlc::new(last.wall_time, last.counter + 1, self.node_id.clone())
        };
        *last = next.clone();
        next
    }

    pub fn update(&self, remote: &Hlc) -> Hlc {
        self.update_with_wall(remote, Self::physical_now_ms())
    }

    pub fn update_with_wall(&self, remote: &Hlc, physical_now: u64) -> Hlc {
        let mut last = self.last.lock().expect("HLC mutex poisoned");
        let new_wall = physical_now.max(last.wall_time).max(remote.wall_time);
        let new_counter = if new_wall == last.wall_time && new_wall == remote.wall_time {
            last.counter.max(remote.counter) + 1
        } else if new_wall == last.wall_time {
            last.counter + 1
        } else if new_wall == remote.wall_time {
            remote.counter + 1
        } else {
            0
        };
        let next = Hlc::new(new_wall, new_counter, self.node_id.clone());
        *last = next.clone();
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hlc_pack_unpack_roundtrip() {
        let h = Hlc::new(1_700_000_000_123, 7, "abcdef");
        let packed = h.pack();
        assert_eq!(packed, "1700000000123:7:abcdef");
        assert_eq!(Hlc::unpack(&packed).unwrap(), h);
    }

    #[test]
    fn test_hlc_monotonic_and_merge() {
        let clock = HLClock::new("node-a");
        let a1 = clock.now_with_wall(1000);
        let a2 = clock.now_with_wall(1000);
        assert!(a2 > a1);
        assert_eq!(a2.counter, 1);

        let remote_ahead = Hlc::new(5000, 4, "node-b");
        let merged = clock.update_with_wall(&remote_ahead, 1001);
        assert_eq!(merged.wall_time, 5000);
        assert_eq!(merged.counter, 5);
        assert_eq!(merged.node_id, "node-a");
    }
}
