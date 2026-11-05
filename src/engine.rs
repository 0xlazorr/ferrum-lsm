use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use parking_lot::RwLock;
use thiserror::Error;

use crate::compaction::Compactor;
use crate::memtable::{MemTable, ValueEntry};
use crate::sstable::{SSTableReader, SSTableWriter};
use crate::wal::{WalEntry, WalRecordType, WalWriter};

#[derive(Error, Debug)]
pub enum DBError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("WAL error: {0}")]
    Wal(#[from] crate::wal::WalError),
}

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    pub memtable_limit: usize,
    pub bloom_false_positive_rate: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./ferrum_data"),
            memtable_limit: 2 * 1024 * 1024, // 2 MB
            bloom_false_positive_rate: 0.01,
        }
    }
}

pub struct FerrumDB {
    config: Config,
    memtable: Arc<RwLock<MemTable>>,
    wal: Arc<RwLock<WalWriter>>,
    sstables: Arc<RwLock<Vec<PathBuf>>>,
    next_sst_id: AtomicU64,
}

impl FerrumDB {
    pub fn open(config: Config) -> Result<Self, DBError> {
        fs::create_dir_all(&config.data_dir)?;
        let wal_path = config.data_dir.join("wal.log");

        let recovered = WalWriter::recover(&wal_path)?;
        let mut mem = MemTable::new();
        for entry in recovered {
            match entry.record_type {
                WalRecordType::Put => mem.insert(entry.key, entry.value),
                WalRecordType::Delete => mem.delete(entry.key),
            }
        }

        let wal = WalWriter::open(&wal_path)?;

        // Scan existing SSTables
        let mut ssts = Vec::new();
        let mut max_id = 0u64;
        for entry in fs::read_dir(&config.data_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("sst") {
                if let Some(file_stem) = path.file_stem().and_then(|s| s.to_str()) {
                    if let Ok(id) = file_stem.trim_start_matches("table_").parse::<u64>() {
                        max_id = max_id.max(id);
                    }
                }
                ssts.push(path);
            }
        }
        ssts.sort();

        Ok(Self {
            config,
            memtable: Arc::new(RwLock::new(mem)),
            wal: Arc::new(RwLock::new(wal)),
            sstables: Arc::new(RwLock::new(ssts)),
            next_sst_id: AtomicU64::new(max_id + 1),
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<(), DBError> {
        self.wal.write().append(WalRecordType::Put, key, value)?;
        {
            let mut mem = self.memtable.write();
            mem.insert(key.to_vec(), value.to_vec());
            if mem.size_bytes() < self.config.memtable_limit {
                return Ok(());
            }
        }
        self.flush()?;
        Ok(())
    }

    pub fn delete(&self, key: &[u8]) -> Result<(), DBError> {
        self.wal.write().append(WalRecordType::Delete, key, &[])?;
        {
            let mut mem = self.memtable.write();
            mem.delete(key.to_vec());
            if mem.size_bytes() < self.config.memtable_limit {
                return Ok(());
            }
        }
        self.flush()?;
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DBError> {
        // 1. Check active MemTable
        if let Some(entry) = self.memtable.read().get(key) {
            return match entry {
                ValueEntry::Value(v) => Ok(Some(v.clone())),
                ValueEntry::Tombstone => Ok(None),
            };
        }

        // 2. Check SSTables from newest to oldest
        let ssts = self.sstables.read().clone();
        for sst_path in ssts.iter().rev() {
            if let Ok(reader) = SSTableReader::open(sst_path) {
                if let Some(entry) = reader.get(key)? {
                    return match entry {
                        ValueEntry::Value(v) => Ok(Some(v)),
                        ValueEntry::Tombstone => Ok(None),
                    };
                }
            }
        }

        Ok(None)
    }

    pub fn flush(&self) -> Result<(), DBError> {
        let mut mem_guard = self.memtable.write();
        if mem_guard.is_empty() {
            return Ok(());
        }

        let old_mem = std::mem::replace(&mut *mem_guard, MemTable::new());
        drop(mem_guard);

        let entries: Vec<(Vec<u8>, ValueEntry)> = old_mem.drain_all().into_iter().collect();
        let sst_id = self.next_sst_id.fetch_add(1, Ordering::SeqCst);
        let sst_path = self.config.data_dir.join(format!("table_{:06}.sst", sst_id));

        SSTableWriter::write_table(&sst_path, &entries, self.config.bloom_false_positive_rate)?;
        self.sstables.write().push(sst_path);

        // Reset WAL
        let wal_path = self.config.data_dir.join("wal.log");
        let _ = fs::remove_file(&wal_path);
        *self.wal.write() = WalWriter::open(&wal_path)?;

        // Auto trigger compaction if tables exceed threshold
        if self.sstables.read().len() >= 4 {
            let _ = self.trigger_compaction();
        }

        Ok(())
    }

    pub fn trigger_compaction(&self) -> Result<(), DBError> {
        let mut ssts_guard = self.sstables.write();
        if ssts_guard.len() < 2 {
            return Ok(());
        }

        let to_compact = ssts_guard.clone();
        let new_id = self.next_sst_id.fetch_add(1, Ordering::SeqCst);
        let compacted_path = self.config.data_dir.join(format!("table_{:06}.sst", new_id));

        Compactor::compact(&to_compact, &compacted_path, true)?;
        *ssts_guard = vec![compacted_path];
        Ok(())
    }
}
