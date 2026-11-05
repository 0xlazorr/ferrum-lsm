use std::hash::{Hash, Hasher};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub struct BloomFilter {
    bits: Vec<bool>,
    num_hashes: usize,
}

impl BloomFilter {
    pub fn new(expected_elements: usize, false_positive_rate: f64) -> Self {
        let n = expected_elements.max(64) as f64;
        let ln2_sq = std::f64::consts::LN_2 * std::f64::consts::LN_2;
        let m = ((-n * false_positive_rate.ln()) / ln2_sq).ceil() as usize;
        let k = ((m as f64 / n) * std::f64::consts::LN_2).round() as usize;

        Self {
            bits: vec![false; m.max(64)],
            num_hashes: k.clamp(1, 16),
        }
    }

    pub fn insert(&mut self, key: &[u8]) {
        for i in 0..self.num_hashes {
            let idx = self.hash_index(key, i);
            self.bits[idx] = true;
        }
    }

    pub fn might_contain(&self, key: &[u8]) -> bool {
        for i in 0..self.num_hashes {
            let idx = self.hash_index(key, i);
            if !self.bits[idx] {
                return false;
            }
        }
        true
    }

    fn hash_index(&self, key: &[u8], seed: usize) -> usize {
        let mut hasher = crc32fast::Hasher::new_with_initial(seed as u32);
        hasher.update(key);
        (hasher.finalize() as usize) % self.bits.len()
    }
}
