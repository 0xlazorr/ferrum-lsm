use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValueEntry {
    Value(Vec<u8>),
    Tombstone, // Marker for deleted keys
}

pub struct MemTable {
    map: BTreeMap<Vec<u8>, ValueEntry>,
    size_bytes: usize,
}

impl MemTable {
    pub fn new() -> Self {
        Self {
            map: BTreeMap::new(),
            size_bytes: 0,
        }
    }

    pub fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) {
        let entry_size = key.len() + value.len();
        self.map.insert(key, ValueEntry::Value(value));
        self.size_bytes += entry_size;
    }

    pub fn delete(&mut self, key: Vec<u8>) {
        let entry_size = key.len();
        self.map.insert(key, ValueEntry::Tombstone);
        self.size_bytes += entry_size;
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

    pub fn iter(&self) -> std::collections::btree_map::Iter<Vec<u8>, ValueEntry> {
        self.map.iter()
    }

    pub fn drain_all(self) -> BTreeMap<Vec<u8>, ValueEntry> {
        self.map
    }
}
