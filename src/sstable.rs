use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use serde::{Deserialize, Serialize};
use crate::bloom::BloomFilter;
use crate::memtable::ValueEntry;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SparseIndexEntry {
    pub key: Vec<u8>,
    pub offset: u64,
}

#[derive(Serialize, Deserialize)]
pub struct SSTableMetadata {
    pub bloom_filter: BloomFilter,
    pub sparse_index: Vec<SparseIndexEntry>,
    pub entry_count: usize,
}

pub struct SSTableWriter;

impl SSTableWriter {
    pub fn write_table<P: AsRef<Path>>(
        path: P,
        entries: &[(Vec<u8>, ValueEntry)],
        fp_rate: f64,
    ) -> io::Result<()> {
        let mut file = File::create(path)?;
        let mut bloom = BloomFilter::new(entries.len(), fp_rate);
        let mut sparse_index = Vec::new();

        let mut current_offset = 0u64;
        let index_interval = 16; // Sparse index every 16 entries

        for (idx, (key, value)) in entries.iter().enumerate() {
            bloom.insert(key);

            if idx % index_interval == 0 {
                sparse_index.push(SparseIndexEntry {
                    key: key.clone(),
                    offset: current_offset,
                });
            }

            let is_tombstone = matches!(value, ValueEntry::Tombstone);
            let val_bytes = match value {
                ValueEntry::Value(v) => v.as_slice(),
                ValueEntry::Tombstone => &[],
            };

            let mut record = Vec::new();
            record.push(if is_tombstone { 1u8 } else { 0u8 });
            record.extend_from_slice(&(key.len() as u32).to_be_bytes());
            record.extend_from_slice(key);
            record.extend_from_slice(&(val_bytes.len() as u32).to_be_bytes());
            record.extend_from_slice(val_bytes);

            file.write_all(&record)?;
            current_offset += record.len() as u64;
        }

        // Write metadata block at end of SSTable
        let metadata = SSTableMetadata {
            bloom_filter: bloom,
            sparse_index,
            entry_count: entries.len(),
        };
        let meta_bytes = serde_json::to_vec(&metadata)?;
        let meta_offset = current_offset;

        file.write_all(&meta_bytes)?;
        file.write_all(&(meta_offset).to_be_bytes())?;
        file.flush()?;

        Ok(())
    }
}

pub struct SSTableReader {
    path: PathBuf,
    metadata: SSTableMetadata,
    data_length: u64,
}

impl SSTableReader {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let p = path.as_ref().to_path_buf();
        let mut file = File::open(&p)?;
        let file_len = file.metadata()?.len();
        if file_len < 8 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "SSTable file too small"));
        }

        file.seek(SeekFrom::End(-8))?;
        let mut offset_buf = [0u8; 8];
        file.read_exact(&mut offset_buf)?;
        let meta_offset = u64::from_be_bytes(offset_buf);

        let meta_len = (file_len - 8 - meta_offset) as usize;
        file.seek(SeekFrom::Start(meta_offset))?;
        let mut meta_bytes = vec![0u8; meta_len];
        file.read_exact(&mut meta_bytes)?;

        let metadata: SSTableMetadata = serde_json::from_slice(&meta_bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        Ok(Self {
            path: p,
            metadata,
            data_length: meta_offset,
        })
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<ValueEntry>> {
        // Fast path: Bloom filter check
        if !self.metadata.bloom_filter.might_contain(key) {
            return Ok(None);
        }

        let mut file = File::open(&self.path)?;
        // Find segment using sparse index
        let mut start_offset = 0u64;
        for entry in &self.metadata.sparse_index {
            if entry.key.as_slice() <= key {
                start_offset = entry.offset;
            } else {
                break;
            }
        }

        file.seek(SeekFrom::Start(start_offset))?;
        let mut cur_offset = start_offset;

        let mut len_buf = [0u8; 4];
        let mut marker = [0u8; 1];

        while cur_offset < self.data_length {
            file.read_exact(&mut marker)?;
            let is_tombstone = marker[0] == 1;

            file.read_exact(&mut len_buf)?;
            let klen = u32::from_be_bytes(len_buf) as usize;
            let mut k = vec![0u8; klen];
            file.read_exact(&mut k)?;

            file.read_exact(&mut len_buf)?;
            let vlen = u32::from_be_bytes(len_buf) as usize;
            let mut v = vec![0u8; vlen];
            file.read_exact(&mut v)?;

            cur_offset += 1 + 4 + klen as u64 + 4 + vlen as u64;

            if k.as_slice() == key {
                if is_tombstone {
                    return Ok(Some(ValueEntry::Tombstone));
                } else {
                    return Ok(Some(ValueEntry::Value(v)));
                }
            } else if k.as_slice() > key {
                break; // Keys are sorted; stop scan
            }
        }

        Ok(None)
    }
}
