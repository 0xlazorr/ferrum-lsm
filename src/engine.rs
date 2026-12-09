use std::collections::HashSet;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::compaction::Compactor;
pub use crate::memtable::MemTableState;
use crate::memtable::{MemTable, ValueEntry};
use crate::security::{
    create_private_dir, create_unique_temp_file, is_safe_single_filename, open_regular_read,
    reject_symlink, sync_parent_dir, zeroize_vec, MAX_KEY_SIZE, MAX_MANIFEST_SIZE, MAX_VALUE_SIZE,
};
use crate::sstable::{SSTableReader, SSTableWriter};
use crate::wal::{WalRecordType, WalWriter};

const MANIFEST_FILE: &str = "manifest.json";
const WAL_ACTIVE_FILE: &str = "wal.log";
const WAL_FLUSHING_FILE: &str = "wal.flushing.log";

/// Explicit lifecycle state machine for background/triggered compaction.
///
/// Valid transitions:
/// - `Idle` -> `Compacting`
/// - `Compacting` -> `Complete`
/// - `Compacting` -> `Idle` (abort / rollback on error)
/// - `Complete` -> `Idle`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionState {
    Idle,
    Compacting,
    Complete,
}

impl CompactionState {
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (CompactionState::Idle, CompactionState::Compacting)
                | (CompactionState::Compacting, CompactionState::Complete)
                | (CompactionState::Compacting, CompactionState::Idle)
                | (CompactionState::Complete, CompactionState::Idle)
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

/// RAII scope guard guaranteeing `CompactionState` can never remain stuck in
/// `Compacting` on early return, error, or panic.
struct CompactionStateGuard<'a> {
    state: Option<&'a RwLock<CompactionState>>,
}

impl<'a> CompactionStateGuard<'a> {
    fn enter(state: &'a RwLock<CompactionState>) -> Result<Self, DBError> {
        let mut guard = state.write();
        *guard = guard
            .transition_to(CompactionState::Compacting)
            .map_err(|(from, to)| DBError::InvalidStateTransition {
                machine: "CompactionState",
                from: format!("{:?}", from),
                to: format!("{:?}", to),
            })?;
        Ok(Self { state: Some(state) })
    }

    fn finish(mut self) -> Result<(), DBError> {
        if let Some(state) = self.state.take() {
            let mut guard = state.write();
            *guard = guard
                .transition_to(CompactionState::Complete)
                .map_err(|(from, to)| DBError::InvalidStateTransition {
                    machine: "CompactionState",
                    from: format!("{:?}", from),
                    to: format!("{:?}", to),
                })?;
            *guard = guard
                .transition_to(CompactionState::Idle)
                .map_err(|(from, to)| DBError::InvalidStateTransition {
                    machine: "CompactionState",
                    from: format!("{:?}", from),
                    to: format!("{:?}", to),
                })?;
        }
        Ok(())
    }
}

impl Drop for CompactionStateGuard<'_> {
    fn drop(&mut self) {
        if let Some(state) = self.state.take() {
            let mut guard = state.write();
            if let Ok(next) = guard.transition_to(CompactionState::Idle) {
                *guard = next;
            }
        }
    }
}

#[derive(Error, Debug)]
pub enum DBError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("WAL error: {0}")]
    Wal(#[from] crate::wal::WalError),
    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("Invalid {machine} state transition from {from} to {to}")]
    InvalidStateTransition {
        machine: &'static str,
        from: String,
        to: String,
    },
    #[error("Record size {actual} exceeds maximum allowed {max}")]
    RecordTooLarge { actual: usize, max: usize },
    #[error("SSTable ID space exhausted")]
    SstIdExhausted,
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

#[derive(Serialize, Deserialize)]
struct Manifest {
    sstables: Vec<String>,
    next_sst_id: u64,
}

/// Core LSM-Tree storage engine facade.
///
/// Global lock hierarchy (strictly ascending acquisition order to guarantee deadlock freedom):
/// 1. `flush_lock`
/// 2. `compaction_lock`
/// 3. `wal`
/// 4. `memtable`
/// 5. `imm_memtable`
/// 6. `sstables`
/// 7. `compaction_state`
pub struct FerrumDB {
    config: Config,
    flush_lock: Mutex<()>,
    compaction_lock: Mutex<()>,
    wal: Arc<RwLock<WalWriter>>,
    memtable: Arc<RwLock<MemTable>>,
    imm_memtable: Arc<RwLock<Option<Arc<MemTable>>>>,
    sstables: Arc<RwLock<Vec<Arc<SSTableReader>>>>,
    next_sst_id: AtomicU64,
    compaction_state: Arc<RwLock<CompactionState>>,
}

impl FerrumDB {
    pub fn open(config: Config) -> Result<Self, DBError> {
        if !config.bloom_false_positive_rate.is_finite()
            || config.bloom_false_positive_rate <= 0.0
            || config.bloom_false_positive_rate >= 1.0
        {
            return Err(DBError::InvalidConfig(
                "bloom_false_positive_rate must be finite and strictly between 0.0 and 1.0"
                    .to_string(),
            ));
        }

        create_private_dir(&config.data_dir)?;

        // Scan data directory for SSTables and clean up stale temporary files from crashed writes.
        let mut disk_ssts: Vec<(u64, String, PathBuf)> = Vec::new();
        let mut max_disk_id = 0u64;
        for entry in fs::read_dir(&config.data_dir)? {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_symlink() || !file_type.is_file() {
                continue;
            }
            if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
                if name.starts_with('.') && name.ends_with(".tmp") {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                if let Some(id) = parse_sst_id_from_filename(name) {
                    max_disk_id = max_disk_id.max(id);
                    disk_ssts.push((id, name.to_string(), path));
                }
            }
        }

        // Load active SSTables from MANIFEST when present; fall back to numeric ID order otherwise.
        let mut sst_readers: Vec<Arc<SSTableReader>> = Vec::new();
        let mut next_id: u64;

        if let Some(manifest) = read_manifest(&config.data_dir)? {
            let mut active_names: HashSet<String> = HashSet::with_capacity(manifest.sstables.len());
            let mut max_seen_id = max_disk_id;

            for name in &manifest.sstables {
                if let Some(id) = parse_sst_id_from_filename(name) {
                    max_seen_id = max_seen_id.max(id);
                }
                let path = config.data_dir.join(name);
                let reader = SSTableReader::open(&path)?;
                sst_readers.push(Arc::new(reader));
                active_names.insert(name.clone());
            }

            // Remove orphan SSTables not referenced by the committed MANIFEST.
            for (_, name, path) in &disk_ssts {
                if !active_names.contains(name) {
                    let _ = fs::remove_file(path);
                }
            }

            let min_next = max_seen_id.checked_add(1).ok_or(DBError::SstIdExhausted)?;
            next_id = manifest.next_sst_id.max(min_next);
        } else {
            disk_ssts.sort_by_key(|(id, _, _)| *id);
            for (_, _, path) in &disk_ssts {
                let reader = SSTableReader::open(path)?;
                sst_readers.push(Arc::new(reader));
            }
            next_id = max_disk_id.checked_add(1).ok_or(DBError::SstIdExhausted)?;
        }

        // Recover WALs in chronological order: frozen flushing WAL (if any), then active WAL.
        let wal_flushing_path = config.data_dir.join(WAL_FLUSHING_FILE);
        let wal_path = config.data_dir.join(WAL_ACTIVE_FILE);

        let wal_flushing_exists = match fs::symlink_metadata(&wal_flushing_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(DBError::Wal(crate::wal::WalError::UnsafePath(
                        "flushing WAL path must be a regular file".to_string(),
                    )));
                }
                true
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(DBError::Io(e)),
        };

        let mut mem = MemTable::new();
        if wal_flushing_exists {
            for mut entry in WalWriter::recover(&wal_flushing_path)? {
                match entry.record_type {
                    WalRecordType::Put => mem.insert(entry.key, entry.value),
                    WalRecordType::Delete => {
                        zeroize_vec(&mut entry.value);
                        mem.delete(entry.key);
                    }
                }
            }
        }
        for mut entry in WalWriter::recover(&wal_path)? {
            match entry.record_type {
                WalRecordType::Put => mem.insert(entry.key, entry.value),
                WalRecordType::Delete => {
                    zeroize_vec(&mut entry.value);
                    mem.delete(entry.key);
                }
            }
        }

        // If a prior flush crashed mid-flight, durably commit the recovered WAL entries into a
        // fresh SSTable + MANIFEST before clearing both WAL files.
        if wal_flushing_exists {
            if !mem.is_empty() {
                let sst_id = next_id;
                next_id = next_id.checked_add(1).ok_or(DBError::SstIdExhausted)?;
                let sst_path = config.data_dir.join(format!("table_{:06}.sst", sst_id));

                let mut entries: Vec<(Vec<u8>, ValueEntry)> =
                    mem.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                let write_res = SSTableWriter::write_table(
                    &sst_path,
                    &entries,
                    config.bloom_false_positive_rate,
                );
                for (mut k, mut v) in entries.drain(..) {
                    zeroize_vec(&mut k);
                    if let ValueEntry::Value(ref mut bytes) = v {
                        zeroize_vec(bytes);
                    }
                }
                write_res?;

                let reader = Arc::new(SSTableReader::open(&sst_path)?);
                sst_readers.push(reader);
                write_manifest_atomic(&config.data_dir, &sst_readers, next_id)?;
                mem = MemTable::new();
            }

            let _ = fs::remove_file(&wal_flushing_path);
            if wal_path.exists() {
                let _ = fs::remove_file(&wal_path);
            }
            let _ = sync_parent_dir(&wal_path);
        }

        let wal = WalWriter::open(&wal_path)?;

        Ok(Self {
            config,
            flush_lock: Mutex::new(()),
            compaction_lock: Mutex::new(()),
            wal: Arc::new(RwLock::new(wal)),
            memtable: Arc::new(RwLock::new(mem)),
            imm_memtable: Arc::new(RwLock::new(None)),
            sstables: Arc::new(RwLock::new(sst_readers)),
            next_sst_id: AtomicU64::new(next_id),
            compaction_state: Arc::new(RwLock::new(CompactionState::Idle)),
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<(), DBError> {
        if key.len() > MAX_KEY_SIZE {
            return Err(DBError::RecordTooLarge {
                actual: key.len(),
                max: MAX_KEY_SIZE,
            });
        }
        if value.len() > MAX_VALUE_SIZE {
            return Err(DBError::RecordTooLarge {
                actual: value.len(),
                max: MAX_VALUE_SIZE,
            });
        }

        let needs_flush = {
            // Lock order: (3) wal -> (4) memtable. Holding both ensures WAL append order
            // strictly matches MemTable mutation order.
            let mut wal = self.wal.write();
            let mut mem = self.memtable.write();
            if mem.state() != MemTableState::Active {
                return Err(DBError::InvalidStateTransition {
                    machine: "MemTableState",
                    from: format!("{:?}", mem.state()),
                    to: "Active".to_string(),
                });
            }
            wal.append(WalRecordType::Put, key, value)?;
            mem.try_insert(key.to_vec(), value.to_vec())
                .map_err(|state| DBError::InvalidStateTransition {
                    machine: "MemTableState",
                    from: format!("{:?}", state),
                    to: "Active".to_string(),
                })?;
            mem.size_bytes() >= self.config.memtable_limit
        };

        if needs_flush {
            self.flush()?;
        }
        Ok(())
    }

    pub fn delete(&self, key: &[u8]) -> Result<(), DBError> {
        if key.len() > MAX_KEY_SIZE {
            return Err(DBError::RecordTooLarge {
                actual: key.len(),
                max: MAX_KEY_SIZE,
            });
        }

        let needs_flush = {
            // Lock order: (3) wal -> (4) memtable.
            let mut wal = self.wal.write();
            let mut mem = self.memtable.write();
            if mem.state() != MemTableState::Active {
                return Err(DBError::InvalidStateTransition {
                    machine: "MemTableState",
                    from: format!("{:?}", mem.state()),
                    to: "Active".to_string(),
                });
            }
            wal.append(WalRecordType::Delete, key, &[])?;
            mem.try_delete(key.to_vec())
                .map_err(|state| DBError::InvalidStateTransition {
                    machine: "MemTableState",
                    from: format!("{:?}", state),
                    to: "Active".to_string(),
                })?;
            mem.size_bytes() >= self.config.memtable_limit
        };

        if needs_flush {
            self.flush()?;
        }
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DBError> {
        if key.len() > MAX_KEY_SIZE {
            return Err(DBError::RecordTooLarge {
                actual: key.len(),
                max: MAX_KEY_SIZE,
            });
        }

        // 1. Check active MemTable
        if let Some(entry) = self.memtable.read().get(key) {
            return match entry {
                ValueEntry::Value(v) => Ok(Some(v.clone())),
                ValueEntry::Tombstone => Ok(None),
            };
        }

        // 2. Check immutable MemTable currently flushing
        if let Some(imm) = self.imm_memtable.read().as_ref() {
            if let Some(entry) = imm.get(key) {
                return match entry {
                    ValueEntry::Value(v) => Ok(Some(v.clone())),
                    ValueEntry::Tombstone => Ok(None),
                };
            }
        }

        // 3. Check cached SSTables from newest to oldest under shared read lock so
        //    compaction cannot unlink an active table mid-read and I/O errors propagate.
        let ssts = self.sstables.read();
        for reader in ssts.iter().rev() {
            if let Some(entry) = reader.get(key)? {
                return match entry {
                    ValueEntry::Value(v) => Ok(Some(v)),
                    ValueEntry::Tombstone => Ok(None),
                };
            }
        }

        Ok(None)
    }

    pub fn flush(&self) -> Result<(), DBError> {
        let should_compact = {
            // Lock order: (1) flush_lock serializes flushes so `imm_memtable` is never
            // overwritten and SSTables are appended in strict chronological order.
            let _flush_lock = self.flush_lock.lock();

            // Complete any pending immutable MemTable left by a previous failed flush.
            let pending_imm = self.imm_memtable.read().clone();
            if let Some(imm) = pending_imm {
                self.flush_imm_to_sstable(imm)?;
            }

            // Atomically rotate active WAL -> flushing WAL and active MemTable -> imm_memtable.
            // Lock order: (3) wal -> (4) memtable -> (5) imm_memtable.
            let rotated_imm = {
                let mut wal_guard = self.wal.write();
                let mut mem_guard = self.memtable.write();
                if mem_guard.is_empty() {
                    None
                } else {
                    let mut imm_guard = self.imm_memtable.write();
                    if !mem_guard.state().can_transition_to(MemTableState::Flushing) {
                        return Err(DBError::InvalidStateTransition {
                            machine: "MemTableState",
                            from: format!("{:?}", mem_guard.state()),
                            to: "Flushing".to_string(),
                        });
                    }

                    let wal_path = self.config.data_dir.join(WAL_ACTIVE_FILE);
                    let wal_flushing_path = self.config.data_dir.join(WAL_FLUSHING_FILE);

                    reject_symlink(&wal_path)?;
                    reject_symlink(&wal_flushing_path)?;

                    // Remove any leftover committed flushing WAL before rename (for Windows portability)
                    if wal_flushing_path.exists() {
                        fs::remove_file(&wal_flushing_path)?;
                    }

                    wal_guard.close()?;

                    if let Err(e) = fs::rename(&wal_path, &wal_flushing_path) {
                        if let Ok(reopened) = WalWriter::open(&wal_path) {
                            *wal_guard = reopened;
                        }
                        return Err(DBError::Io(e));
                    }

                    let new_wal = match WalWriter::open(&wal_path) {
                        Ok(w) => w,
                        Err(e) => {
                            let _ = fs::rename(&wal_flushing_path, &wal_path);
                            if let Ok(reopened) = WalWriter::open(&wal_path) {
                                *wal_guard = reopened;
                            }
                            return Err(DBError::Wal(e));
                        }
                    };
                    let _ = sync_parent_dir(&wal_path);
                    *wal_guard = new_wal;

                    let mut old_mem = std::mem::replace(&mut *mem_guard, MemTable::new());
                    old_mem
                        .transition_to(MemTableState::Flushing)
                        .map_err(|(from, to)| DBError::InvalidStateTransition {
                            machine: "MemTableState",
                            from: format!("{:?}", from),
                            to: format!("{:?}", to),
                        })?;
                    let arc_old = Arc::new(old_mem);
                    *imm_guard = Some(Arc::clone(&arc_old));
                    Some(arc_old)
                }
            };

            if let Some(imm) = rotated_imm {
                self.flush_imm_to_sstable(imm)?;
            }

            self.sstables.read().len() >= 4
        };

        // Auto trigger compaction outside flush_lock if SSTables exceed threshold.
        if should_compact {
            if let Err(e) = self.trigger_compaction() {
                tracing::warn!(error = %e, "auto-compaction failed after flush");
            }
        }

        Ok(())
    }

    fn flush_imm_to_sstable(&self, imm: Arc<MemTable>) -> Result<(), DBError> {
        let mut entries: Vec<(Vec<u8>, ValueEntry)> =
            imm.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        // Release local Arc clone so `self.imm_memtable` holds the sole reference at commit time.
        drop(imm);

        let sst_id = self.allocate_sst_id()?;
        let sst_path = self.config.data_dir.join(format!("table_{:06}.sst", sst_id));

        let write_res =
            SSTableWriter::write_table(&sst_path, &entries, self.config.bloom_false_positive_rate);

        for (mut k, mut v) in entries.drain(..) {
            zeroize_vec(&mut k);
            if let ValueEntry::Value(ref mut bytes) = v {
                zeroize_vec(bytes);
            }
        }
        write_res?;

        let reader = match SSTableReader::open(&sst_path) {
            Ok(r) => Arc::new(r),
            Err(e) => {
                let _ = fs::remove_file(&sst_path);
                return Err(DBError::Io(e));
            }
        };

        // Atomically install the new SSTable in MANIFEST + memory and clear `imm_memtable`.
        // Lock order: (5) imm_memtable -> (6) sstables.
        let removed_imm = {
            let mut imm_guard = self.imm_memtable.write();
            let mut ssts_guard = self.sstables.write();

            let mut candidate_ssts = ssts_guard.clone();
            candidate_ssts.push(Arc::clone(&reader));
            let next_id = self.next_sst_id.load(Ordering::SeqCst);

            if let Err(e) = write_manifest_atomic(&self.config.data_dir, &candidate_ssts, next_id) {
                let _ = fs::remove_file(&sst_path);
                return Err(DBError::Io(e));
            }

            *ssts_guard = candidate_ssts;
            imm_guard.take()
        };

        // Transition immutable MemTable: Flushing -> Flushed, then drop (zeroizing its memory).
        if let Some(arc_mem) = removed_imm {
            if let Ok(mut mem) = Arc::try_unwrap(arc_mem) {
                let _ = mem.transition_to(MemTableState::Flushed);
            }
        }

        // Remove the frozen WAL now that the SSTable and MANIFEST are durably committed.
        let wal_flushing_path = self.config.data_dir.join(WAL_FLUSHING_FILE);
        if wal_flushing_path.exists() {
            let _ = fs::remove_file(&wal_flushing_path);
            let _ = sync_parent_dir(&wal_flushing_path);
        }

        Ok(())
    }

    pub fn memtable_state(&self) -> MemTableState {
        self.memtable.read().state()
    }

    pub fn compaction_state(&self) -> CompactionState {
        *self.compaction_state.read()
    }

    pub fn trigger_compaction(&self) -> Result<(), DBError> {
        // Lock order: (2) compaction_lock serializes compactions.
        let _compaction_lock = self.compaction_lock.lock();

        let to_compact: Vec<Arc<SSTableReader>> = {
            let ssts_guard = self.sstables.read();
            if ssts_guard.len() < 2 {
                return Ok(());
            }
            ssts_guard.clone()
        };

        // Lock order: (2) compaction_lock -> (7) compaction_state.
        let state_guard = CompactionStateGuard::enter(&self.compaction_state)?;

        let input_paths: Vec<PathBuf> = to_compact
            .iter()
            .map(|r| r.path().to_path_buf())
            .collect();
        let new_id = self.allocate_sst_id()?;
        let compacted_path = self.config.data_dir.join(format!("table_{:06}.sst", new_id));

        if let Err(e) = Compactor::compact_to_table(
            &input_paths,
            &compacted_path,
            true,
            self.config.bloom_false_positive_rate,
        ) {
            let _ = fs::remove_file(&compacted_path);
            return Err(DBError::Io(e));
        }

        let compacted_reader = match SSTableReader::open(&compacted_path) {
            Ok(reader) => Arc::new(reader),
            Err(e) => {
                let _ = fs::remove_file(&compacted_path);
                return Err(DBError::Io(e));
            }
        };

        // Atomically commit the compacted prefix in MANIFEST + memory while preserving any
        // newly flushed SSTables appended during compaction. Holding `sstables.write()`
        // guarantees no concurrent reader is accessing the superseded files during unlink.
        {
            let mut ssts_guard = self.sstables.write();
            let compacted_count = to_compact.len();
            let prefix_matches = ssts_guard.len() >= compacted_count
                && ssts_guard
                    .iter()
                    .take(compacted_count)
                    .zip(to_compact.iter())
                    .all(|(cur, old)| Arc::ptr_eq(cur, old));

            if !prefix_matches {
                let _ = fs::remove_file(&compacted_path);
                return Err(DBError::InvalidStateTransition {
                    machine: "SSTableSet",
                    from: "Diverged".to_string(),
                    to: "Compacted".to_string(),
                });
            }

            let mut updated = Vec::with_capacity(1 + ssts_guard.len() - compacted_count);
            updated.push(compacted_reader);
            updated.extend(ssts_guard.iter().skip(compacted_count).cloned());

            let next_id = self.next_sst_id.load(Ordering::SeqCst);
            if let Err(e) = write_manifest_atomic(&self.config.data_dir, &updated, next_id) {
                let _ = fs::remove_file(&compacted_path);
                return Err(DBError::Io(e));
            }

            *ssts_guard = updated;

            for path in &input_paths {
                if path != &compacted_path {
                    let _ = fs::remove_file(path);
                }
            }
            let _ = sync_parent_dir(&compacted_path);
        }

        state_guard.finish()?;
        Ok(())
    }

    fn allocate_sst_id(&self) -> Result<u64, DBError> {
        self.next_sst_id
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |cur| cur.checked_add(1))
            .map_err(|_| DBError::SstIdExhausted)
    }
}

fn parse_sst_id_from_filename(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".sst")?;
    let num = stem.strip_prefix("table_")?;
    if num.is_empty() {
        return None;
    }
    num.parse::<u64>().ok()
}

fn read_manifest(data_dir: &Path) -> Result<Option<Manifest>, DBError> {
    let manifest_path = data_dir.join(MANIFEST_FILE);
    match fs::symlink_metadata(&manifest_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(DBError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "manifest path must be a regular file",
                )));
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(DBError::Io(e)),
    }

    let file = open_regular_read(&manifest_path)?;
    let len = file.metadata()?.len();
    if len > MAX_MANIFEST_SIZE as u64 {
        return Err(DBError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            "manifest exceeds maximum allowed size",
        )));
    }

    let cap = usize::try_from(len).unwrap_or(0);
    let mut bytes = Vec::with_capacity(cap);
    file.take((MAX_MANIFEST_SIZE as u64).saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_MANIFEST_SIZE {
        return Err(DBError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            "manifest exceeds maximum allowed size",
        )));
    }

    let manifest: Manifest = serde_json::from_slice(&bytes)
        .map_err(|e| DBError::Io(io::Error::new(io::ErrorKind::InvalidData, e)))?;

    let mut seen = HashSet::with_capacity(manifest.sstables.len());
    for name in &manifest.sstables {
        if !is_safe_single_filename(name) || parse_sst_id_from_filename(name).is_none() {
            return Err(DBError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest contains invalid SSTable filename",
            )));
        }
        if !seen.insert(name.as_str()) {
            return Err(DBError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest contains duplicate SSTable filename",
            )));
        }
    }

    Ok(Some(manifest))
}

fn write_manifest_atomic(
    data_dir: &Path,
    readers: &[Arc<SSTableReader>],
    next_sst_id: u64,
) -> io::Result<()> {
    let manifest_path = data_dir.join(MANIFEST_FILE);
    reject_symlink(&manifest_path)?;

    let mut sstables = Vec::with_capacity(readers.len());
    for reader in readers {
        let name = reader
            .path()
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid SSTable filename")
            })?;
        if !is_safe_single_filename(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsafe SSTable filename for manifest",
            ));
        }
        sstables.push(name.to_string());
    }

    let manifest = Manifest {
        sstables,
        next_sst_id,
    };
    let bytes = serde_json::to_vec(&manifest)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if bytes.len() > MAX_MANIFEST_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "manifest exceeds maximum allowed size",
        ));
    }

    let (tmp_path, mut file) = create_unique_temp_file(&manifest_path)?;
    let write_res = (|| -> io::Result<()> {
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    drop(file);

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    if let Err(e) = reject_symlink(&manifest_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    if let Err(e) = fs::rename(&tmp_path, &manifest_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    sync_parent_dir(&manifest_path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn validates_compaction_state_machine_transitions() {
        assert!(CompactionState::Idle.can_transition_to(CompactionState::Compacting));
        assert!(!CompactionState::Idle.can_transition_to(CompactionState::Complete));
        assert!(CompactionState::Compacting.can_transition_to(CompactionState::Complete));
        assert!(CompactionState::Compacting.can_transition_to(CompactionState::Idle));
        assert!(CompactionState::Complete.can_transition_to(CompactionState::Idle));
        assert!(!CompactionState::Complete.can_transition_to(CompactionState::Compacting));
    }

    #[test]
    fn rejects_invalid_config_rates() {
        let dir = tempdir().unwrap();
        for &rate in &[0.0, -0.5, 1.0, 2.0, f64::NAN, f64::INFINITY] {
            let cfg = Config {
                data_dir: dir.path().to_path_buf(),
                memtable_limit: 1024,
                bloom_false_positive_rate: rate,
            };
            assert!(matches!(FerrumDB::open(cfg), Err(DBError::InvalidConfig(_))));
        }
    }

    #[test]
    fn persists_across_flush_compaction_and_reopen() {
        let dir = tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            memtable_limit: 64,
            bloom_false_positive_rate: 0.01,
        };

        {
            let db = FerrumDB::open(cfg.clone()).unwrap();
            for i in 0..40u32 {
                let k = format!("key:{:04}", i);
                let v = format!("value:{:04}", i);
                db.put(k.as_bytes(), v.as_bytes()).unwrap();
            }
            db.delete(b"key:0005").unwrap();
            db.put(b"key:0010", b"updated_10").unwrap();
            db.flush().unwrap();
            db.trigger_compaction().unwrap();
            assert_eq!(db.compaction_state(), CompactionState::Idle);
            assert_eq!(db.memtable_state(), MemTableState::Active);
        }

        let reopened = FerrumDB::open(cfg).unwrap();
        assert_eq!(reopened.get(b"key:0005").unwrap(), None);
        assert_eq!(
            reopened.get(b"key:0010").unwrap(),
            Some(b"updated_10".to_vec())
        );
        assert_eq!(
            reopened.get(b"key:0039").unwrap(),
            Some(b"value:0039".to_vec())
        );
    }

    #[test]
    fn rejects_path_traversal_in_manifest() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join(MANIFEST_FILE),
            r#"{"sstables":["../table_000001.sst"],"next_sst_id":2}"#,
        )
        .unwrap();

        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            memtable_limit: 1024,
            bloom_false_positive_rate: 0.01,
        };
        assert!(FerrumDB::open(cfg).is_err());
    }
}
