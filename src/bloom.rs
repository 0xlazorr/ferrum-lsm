use serde::{Deserialize, Serialize};

pub const MIN_BLOOM_BITS: usize = 64;
pub const MAX_BLOOM_BITS: usize = 16 * 1024 * 1024;
pub const MAX_BLOOM_HASHES: usize = 16;

#[derive(Clone, Serialize, Deserialize)]
pub struct BloomFilter {
    bits: Vec<bool>,
    num_hashes: usize,
}

impl BloomFilter {
    pub fn new(expected_elements: usize, false_positive_rate: f64) -> Self {
        let fp = if false_positive_rate.is_finite() {
            false_positive_rate.clamp(1e-6, 0.99)
        } else {
            0.01
        };
        let n = expected_elements.max(MIN_BLOOM_BITS) as f64;
        let ln2_sq = std::f64::consts::LN_2 * std::f64::consts::LN_2;
        let raw_m = ((-n * fp.ln()) / ln2_sq).ceil();
        let m = if raw_m.is_finite() && raw_m >= MIN_BLOOM_BITS as f64 {
            if raw_m >= MAX_BLOOM_BITS as f64 {
                MAX_BLOOM_BITS
            } else {
                raw_m as usize
            }
        } else {
            MIN_BLOOM_BITS
        };

        let raw_k = ((m as f64 / n) * std::f64::consts::LN_2).round();
        let k = if raw_k.is_finite() && raw_k >= 1.0 {
            if raw_k >= MAX_BLOOM_HASHES as f64 {
                MAX_BLOOM_HASHES
            } else {
                raw_k as usize
            }
        } else {
            1
        };

        Self {
            bits: vec![false; m],
            num_hashes: k.clamp(1, MAX_BLOOM_HASHES),
        }
    }

    /// Validates invariants on a deserialized Bloom filter to prevent
    /// division-by-zero panics and CPU/memory DoS on untrusted SSTables.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.bits.is_empty() {
            return Err("bloom filter bit array must not be empty");
        }
        if self.bits.len() > MAX_BLOOM_BITS {
            return Err("bloom filter bit array exceeds maximum allowed size");
        }
        if self.num_hashes == 0 || self.num_hashes > MAX_BLOOM_HASHES {
            return Err("bloom filter hash count is out of valid bounds");
        }
        Ok(())
    }

    pub fn insert(&mut self, key: &[u8]) {
        let len = self.bits.len();
        if len == 0 {
            return;
        }
        let hashes = self.num_hashes.min(MAX_BLOOM_HASHES);
        let (h1, h2) = Self::hash_pair(key);
        for i in 0..hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let idx = (combined % (len as u64)) as usize;
            self.bits[idx] = true;
        }
    }

    pub fn might_contain(&self, key: &[u8]) -> bool {
        let len = self.bits.len();
        if len == 0 {
            return true;
        }
        let hashes = self.num_hashes.min(MAX_BLOOM_HASHES);
        let (h1, h2) = Self::hash_pair(key);
        for i in 0..hashes {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let idx = (combined % (len as u64)) as usize;
            if !self.bits[idx] {
                return false;
            }
        }
        true
    }

    /// Computes two independent, deterministic 64-bit hashes for Kirsch-Mitzenmacher
    /// double hashing, avoiding the GF(2) linearity of seeded CRC32.
    fn hash_pair(key: &[u8]) -> (u64, u64) {
        let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in key {
            h1 ^= b as u64;
            h1 = h1.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h1 = Self::splitmix64(h1 ^ (key.len() as u64));

        let mut crc = crc32fast::Hasher::new();
        crc.update(key);
        let crc_val = crc.finalize() as u64;

        let mut h2: u64 = 0x8422_2325_cbf2_9ce4 ^ crc_val;
        for &b in key.iter().rev() {
            h2 ^= b as u64;
            h2 = h2.wrapping_mul(0x0000_0100_0000_01b3);
        }
        // Ensure an odd stride so probes spread across the bit vector.
        h2 = Self::splitmix64(h2 ^ (crc_val << 32)) | 1;

        (h1, h2)
    }

    #[inline]
    fn splitmix64(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_invalid_false_positive_rates_safely() {
        for &rate in &[0.0, -1.0, 1.0, 2.5, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut bf = BloomFilter::new(100, rate);
            assert!(bf.validate().is_ok());
            bf.insert(b"alpha");
            assert!(bf.might_contain(b"alpha"));
        }
    }

    #[test]
    fn rejects_deserialized_malformed_filter_without_panicking() {
        let empty: BloomFilter = serde_json::from_str(r#"{"bits":[],"num_hashes":3}"#).unwrap();
        assert!(empty.validate().is_err());
        assert!(empty.might_contain(b"key"));

        let huge_hashes: BloomFilter =
            serde_json::from_str(r#"{"bits":[false,true],"num_hashes":999999999}"#).unwrap();
        assert!(huge_hashes.validate().is_err());
        let _ = huge_hashes.might_contain(b"key");
    }
}
