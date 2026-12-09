use std::collections::BTreeMap;

use crate::security::zeroize_vec;

/// Explicit lifecycle state machine for a `MemTable`.
///
/// Valid transitions:
/// - `Active` -> `Flushing`
/// - `Flushing` -> `Flushed`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemTableState {
    Active,
    Flushing,
    Flushed,
}

impl MemTableState {
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (MemTableState::Active, MemTableState::Flushing)
                | (MemTableState::Flushing, MemTableState::Flushed)
        )
    }

    pub fn transition_to(self, next: Self) -> Result<Self, (Self, Self)> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err((self, next))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValueEntry {
    Value(Vec<u8>),
    Tombstone, // Marker for deleted keys
}

pub struct MemTable {
    map: BTreeMap<Vec<u8>, ValueEntry>,
    size_bytes: usize,
    state: MemTableState,
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}

impl MemTable {
    pub fn new() -> Self {
        Self {
            map: BTreeMap::new(),
            size_bytes: 0,
            state: MemTableState::Active,
        }
    }

    pub fn state(&self) -> MemTableState {
        self.state
    }

    pub fn transition_to(
        &mut self,
        next: MemTableState,
    ) -> Result<(), (MemTableState, MemTableState)> {
        self.state = self.state.transition_to(next)?;
        Ok(())
    }

    pub fn try_insert(&mut self, mut key: Vec<u8>, mut value: Vec<u8>) -> Result<(), MemTableState> {
        if self.state != MemTableState::Active {
            zeroize_vec(&mut key);
            zeroize_vec(&mut value);
            return Err(self.state);
        }

        let key_len = key.len();
        let val_len = value.len();
        match self.map.insert(key, ValueEntry::Value(value)) {
            None => {
                self.size_bytes = self
                    .size_bytes
                    .saturating_add(key_len)
                    .saturating_add(val_len);
            }
            Some(ValueEntry::Value(mut old_val)) => {
                let old_len = old_val.len();
                zeroize_vec(&mut old_val);
                self.size_bytes = self
                    .size_bytes
                    .saturating_sub(old_len)
                    .saturating_add(val_len);
            }
            Some(ValueEntry::Tombstone) => {
                self.size_bytes = self.size_bytes.saturating_add(val_len);
            }
        }
        Ok(())
    }

    pub fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) {
        debug_assert_eq!(
            self.state,
            MemTableState::Active,
            "attempted insert on non-Active MemTable"
        );
        let _ = self.try_insert(key, value);
    }

    pub fn try_delete(&mut self, mut key: Vec<u8>) -> Result<(), MemTableState> {
        if self.state != MemTableState::Active {
            zeroize_vec(&mut key);
            return Err(self.state);
        }

        let key_len = key.len();
        match self.map.insert(key, ValueEntry::Tombstone) {
            None => {
                self.size_bytes = self.size_bytes.saturating_add(key_len);
            }
            Some(ValueEntry::Value(mut old_val)) => {
                let old_len = old_val.len();
                zeroize_vec(&mut old_val);
                self.size_bytes = self.size_bytes.saturating_sub(old_len);
            }
            Some(ValueEntry::Tombstone) => {}
        }
        Ok(())
    }

    pub fn delete(&mut self, key: Vec<u8>) {
        debug_assert_eq!(
            self.state,
            MemTableState::Active,
            "attempted delete on non-Active MemTable"
        );
        let _ = self.try_delete(key);
    }

    pub fn get(&self, key: &[u8]) -> Option<&ValueEntry> {
        self.map.get(key)
    }

    pub fn size_bytes(&self) -> usize {
        self.size_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn iter(&self) -> std::collections::btree_map::Iter<'_, Vec<u8>, ValueEntry> {
        self.map.iter()
    }

    pub fn drain_all(mut self) -> BTreeMap<Vec<u8>, ValueEntry> {
        self.size_bytes = 0;
        std::mem::take(&mut self.map)
    }
}

impl Drop for MemTable {
    fn drop(&mut self) {
        let entries = std::mem::take(&mut self.map);
        for (mut key, mut val) in entries {
            zeroize_vec(&mut key);
            if let ValueEntry::Value(ref mut bytes) = val {
                zeroize_vec(bytes);
            }
        }
        self.size_bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounts_exact_size_across_overwrites_and_deletes() {
        let mut mem = MemTable::new();
        mem.insert(b"k1".to_vec(), b"12345".to_vec());
        assert_eq!(mem.size_bytes(), 7);

        // Overwrite with smaller value
        mem.insert(b"k1".to_vec(), b"ab".to_vec());
        assert_eq!(mem.size_bytes(), 4);

        // Delete existing key
        mem.delete(b"k1".to_vec());
        assert_eq!(mem.size_bytes(), 2);

        // Duplicate delete does not inflate size
        mem.delete(b"k1".to_vec());
        assert_eq!(mem.size_bytes(), 2);

        // Re-insert over tombstone
        mem.insert(b"k1".to_vec(), b"xyz".to_vec());
        assert_eq!(mem.size_bytes(), 5);
    }

    #[test]
    fn enforces_memtable_state_transitions() {
        let mut mem = MemTable::new();
        assert_eq!(mem.state(), MemTableState::Active);
        assert!(mem.transition_to(MemTableState::Flushed).is_err());

        assert!(mem.transition_to(MemTableState::Flushing).is_ok());
        assert_eq!(mem.state(), MemTableState::Flushing);
        assert!(mem.try_insert(b"a".to_vec(), b"b".to_vec()).is_err());
        assert!(mem.try_delete(b"a".to_vec()).is_err());

        assert!(mem.transition_to(MemTableState::Flushed).is_ok());
        assert!(mem.transition_to(MemTableState::Active).is_err());
    }
}
