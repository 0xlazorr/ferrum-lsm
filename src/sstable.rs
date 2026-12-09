use std::cmp::Ordering as CmpOrdering;
use std::fs;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::bloom::BloomFilter;
use crate::memtable::ValueEntry;
use crate::security::{
    create_unique_temp_file, open_regular_read, reject_symlink, sync_parent_dir, zeroize_vec,
    MAX_KEY_SIZE, MAX_SPARSE_INDEX_ENTRIES, MAX_SSTABLE_METADATA_SIZE, MAX_VALUE_SIZE,
};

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
        let target_path = path.as_ref();
        reject_symlink(target_path)?;

        let (tmp_path, file) = create_unique_temp_file(target_path)?;
        let write_result = Self::write_table_to_file(file, entries, fp_rate);

        if let Err(e) = write_result {
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }

        // Re-check symlink before atomic rename
        if let Err(e) = reject_symlink(target_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }

        if let Err(e) = fs::rename(&tmp_path, target_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }

        sync_parent_dir(target_path)?;
        Ok(())
    }

    fn write_table_to_file(
        file: fs::File,
        entries: &[(Vec<u8>, ValueEntry)],
        fp_rate: f64,
    ) -> io::Result<()> {
        let mut writer = BufWriter::new(file);
        let mut bloom = BloomFilter::new(entries.len(), fp_rate);
        let mut sparse_index = Vec::new();

        let mut current_offset = 0u64;
        let index_interval = 16usize; // Sparse index every 16 entries
        let mut prev_key: Option<&[u8]> = None;

        for (idx, (key, value)) in entries.iter().enumerate() {
            if let Some(prev) = prev_key {
                if prev >= key.as_slice() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "SSTable entries must be strictly sorted by key",
                    ));
                }
            }
            prev_key = Some(key.as_slice());

            if key.len() > MAX_KEY_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSTable key exceeds maximum allowed size",
                ));
            }
            let klen_u32 = u32::try_from(key.len()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSTable key length overflows u32",
                )
            })?;

            let is_tombstone = matches!(value, ValueEntry::Tombstone);
            let val_bytes = match value {
                ValueEntry::Value(v) => v.as_slice(),
                ValueEntry::Tombstone => &[],
            };
            if val_bytes.len() > MAX_VALUE_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSTable value exceeds maximum allowed size",
                ));
            }
            let vlen_u32 = u32::try_from(val_bytes.len()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSTable value length overflows u32",
                )
            })?;

            bloom.insert(key);

            if idx % index_interval == 0 {
                if sparse_index.len() >= MAX_SPARSE_INDEX_ENTRIES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "SSTable sparse index exceeds maximum entry count",
                    ));
                }
                sparse_index.push(SparseIndexEntry {
                    key: key.clone(),
                    offset: current_offset,
                });
            }

            let record_len = 1usize
                .checked_add(4)
                .and_then(|n| n.checked_add(key.len()))
                .and_then(|n| n.checked_add(4))
                .and_then(|n| n.checked_add(val_bytes.len()))
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "SSTable record size overflow")
                })?;

            let mut record = Vec::with_capacity(record_len);
            record.push(if is_tombstone { 1u8 } else { 0u8 });
            record.extend_from_slice(&klen_u32.to_be_bytes());
            record.extend_from_slice(key);
            record.extend_from_slice(&vlen_u32.to_be_bytes());
            record.extend_from_slice(val_bytes);

            let res = writer.write_all(&record);
            let written_len = record.len() as u64;
            zeroize_vec(&mut record);
            res?;

            current_offset = current_offset.checked_add(written_len).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "SSTable file offset overflow")
            })?;
        }

        // Write metadata block at end of SSTable
        let metadata = SSTableMetadata {
            bloom_filter: bloom,
            sparse_index,
            entry_count: entries.len(),
        };
        let meta_bytes = serde_json::to_vec(&metadata)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if meta_bytes.len() > MAX_SSTABLE_METADATA_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SSTable metadata exceeds maximum allowed size",
            ));
        }

        let meta_offset = current_offset;
        writer.write_all(&meta_bytes)?;
        writer.write_all(&meta_offset.to_be_bytes())?;
        writer.flush()?;

        let file = writer.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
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
        let mut file = open_regular_read(&p)?;
        let file_len = file.metadata()?.len();
        if file_len < 8 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable file too small",
            ));
        }

        file.seek(SeekFrom::End(-8))?;
        let mut offset_buf = [0u8; 8];
        file.read_exact(&mut offset_buf)?;
        let meta_offset = u64::from_be_bytes(offset_buf);

        let max_meta_offset = file_len - 8;
        let meta_len_u64 = max_meta_offset.checked_sub(meta_offset).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable metadata offset exceeds file bounds",
            )
        })?;
        if meta_len_u64 == 0 || meta_len_u64 > MAX_SSTABLE_METADATA_SIZE as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable metadata length out of valid bounds",
            ));
        }

        let meta_len = usize::try_from(meta_len_u64).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable metadata length overflows usize",
            )
        })?;

        file.seek(SeekFrom::Start(meta_offset))?;
        let mut meta_bytes = vec![0u8; meta_len];
        file.read_exact(&mut meta_bytes)?;

        let metadata_res: Result<SSTableMetadata, serde_json::Error> =
            serde_json::from_slice(&meta_bytes);
        zeroize_vec(&mut meta_bytes);
        let metadata = metadata_res.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        Self::validate_metadata(&metadata, meta_offset)?;

        Ok(Self {
            path: p,
            metadata,
            data_length: meta_offset,
        })
    }

    fn validate_metadata(metadata: &SSTableMetadata, data_length: u64) -> io::Result<()> {
        metadata
            .bloom_filter
            .validate()
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidData, msg))?;

        if metadata.sparse_index.len() > MAX_SPARSE_INDEX_ENTRIES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable sparse index exceeds maximum entry count",
            ));
        }
        if metadata.sparse_index.len() > metadata.entry_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable sparse index larger than entry count",
            ));
        }

        if metadata.entry_count == 0 {
            if data_length != 0 || !metadata.sparse_index.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "empty SSTable has non-empty data section or index",
                ));
            }
        } else {
            // Every record is at least 9 bytes: 1 marker + 4 klen + 4 vlen
            if data_length < 9 || (metadata.entry_count as u64) > data_length / 9 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "SSTable entry count exceeds maximum possible records for data size",
                ));
            }
        }

        let mut prev: Option<&SparseIndexEntry> = None;
        for entry in &metadata.sparse_index {
            if entry.offset >= data_length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "SSTable sparse index offset out of data bounds",
                ));
            }
            if entry.key.len() > MAX_KEY_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "SSTable sparse index key exceeds maximum allowed size",
                ));
            }
            if let Some(prev_entry) = prev {
                if prev_entry.offset >= entry.offset || prev_entry.key >= entry.key {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "SSTable sparse index is not strictly sorted",
                    ));
                }
            }
            prev = Some(entry);
        }

        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn metadata(&self) -> &SSTableMetadata {
        &self.metadata
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<ValueEntry>> {
        if self.data_length == 0 {
            return Ok(None);
        }

        // Fast path: Bloom filter check
        if !self.metadata.bloom_filter.might_contain(key) {
            return Ok(None);
        }

        // Binary search sparse index for the block that could contain `key`
        let (start_offset, end_offset) = if self.metadata.sparse_index.is_empty() {
            (0u64, self.data_length)
        } else {
            let idx = self
                .metadata
                .sparse_index
                .partition_point(|entry| entry.key.as_slice() <= key);
            if idx == 0 {
                if self.metadata.sparse_index[0].offset == 0 {
                    return Ok(None);
                }
                (0u64, self.metadata.sparse_index[0].offset)
            } else {
                let start = self.metadata.sparse_index[idx - 1].offset;
                let end = if idx < self.metadata.sparse_index.len() {
                    self.metadata.sparse_index[idx].offset
                } else {
                    self.data_length
                };
                (start, end)
            }
        };

        let file = open_regular_read(&self.path)?;
        let mut reader = BufReader::new(file);
        reader.seek(SeekFrom::Start(start_offset))?;
        let mut cur_offset = start_offset;

        while cur_offset < end_offset {
            let (mut k, mut entry) = read_next_record(&mut reader, &mut cur_offset, end_offset)?;

            match k.as_slice().cmp(key) {
                CmpOrdering::Equal => {
                    zeroize_vec(&mut k);
                    return Ok(Some(entry));
                }
                CmpOrdering::Greater => {
                    zeroize_vec(&mut k);
                    if let ValueEntry::Value(ref mut v) = entry {
                        zeroize_vec(v);
                    }
                    break; // Keys are sorted; stop scan
                }
                CmpOrdering::Less => {
                    zeroize_vec(&mut k);
                    if let ValueEntry::Value(ref mut v) = entry {
                        zeroize_vec(v);
                    }
                }
            }
        }

        Ok(None)
    }

    /// Reads and validates all records in this SSTable in sorted key order.
    pub fn read_all(&self) -> io::Result<Vec<(Vec<u8>, ValueEntry)>> {
        if self.data_length == 0 {
            return Ok(Vec::new());
        }

        let file = open_regular_read(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut cur_offset = 0u64;
        let mut entries: Vec<(Vec<u8>, ValueEntry)> =
            Vec::with_capacity(self.metadata.entry_count.min(65_536));

        while cur_offset < self.data_length {
            let (mut k, mut entry) =
                match read_next_record(&mut reader, &mut cur_offset, self.data_length) {
                    Ok(pair) => pair,
                    Err(e) => {
                        zeroize_entries(&mut entries);
                        return Err(e);
                    }
                };

            let out_of_order = entries
                .last()
                .map(|(prev_k, _)| prev_k.as_slice() >= k.as_slice())
                .unwrap_or(false);
            if out_of_order {
                zeroize_vec(&mut k);
                if let ValueEntry::Value(ref mut v) = entry {
                    zeroize_vec(v);
                }
                zeroize_entries(&mut entries);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "SSTable keys are not strictly sorted",
                ));
            }

            entries.push((k, entry));
        }

        if entries.len() != self.metadata.entry_count {
            zeroize_entries(&mut entries);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSTable entry count mismatch with metadata",
            ));
        }

        Ok(entries)
    }
}

fn read_next_record<R: Read>(
    reader: &mut R,
    cur_offset: &mut u64,
    limit_offset: u64,
) -> io::Result<(Vec<u8>, ValueEntry)> {
    let remaining = limit_offset.checked_sub(*cur_offset).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "SSTable offset out of bounds")
    })?;
    if remaining < 9 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated SSTable record header",
        ));
    }

    let mut marker = [0u8; 1];
    reader.read_exact(&mut marker)?;
    let is_tombstone = match marker[0] {
        0 => false,
        1 => true,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid SSTable record marker",
            ));
        }
    };

    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf)?;
    let klen_u32 = u32::from_be_bytes(len_buf);
    let klen = usize::try_from(klen_u32).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable key length overflows usize",
        )
    })?;
    if klen > MAX_KEY_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable key length exceeds maximum allowed size",
        ));
    }

    let after_key_header = 1u64
        .checked_add(4)
        .and_then(|n| n.checked_add(klen_u32 as u64))
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "SSTable record size overflow")
        })?;
    if after_key_header > remaining {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable key length exceeds data section bounds",
        ));
    }

    let mut key = vec![0u8; klen];
    if let Err(e) = reader.read_exact(&mut key) {
        zeroize_vec(&mut key);
        return Err(e);
    }

    if let Err(e) = reader.read_exact(&mut len_buf) {
        zeroize_vec(&mut key);
        return Err(e);
    }
    let vlen_u32 = u32::from_be_bytes(len_buf);
    let vlen = usize::try_from(vlen_u32).map_err(|_| {
        zeroize_vec(&mut key);
        io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable value length overflows usize",
        )
    })?;
    if vlen > MAX_VALUE_SIZE {
        zeroize_vec(&mut key);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable value length exceeds maximum allowed size",
        ));
    }
    if is_tombstone && vlen != 0 {
        zeroize_vec(&mut key);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable tombstone record has non-zero value length",
        ));
    }

    let total_record_len = after_key_header
        .checked_add(vlen_u32 as u64)
        .ok_or_else(|| {
            zeroize_vec(&mut key);
            io::Error::new(io::ErrorKind::InvalidData, "SSTable record size overflow")
        })?;
    if total_record_len > remaining {
        zeroize_vec(&mut key);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SSTable value length exceeds data section bounds",
        ));
    }

    let mut val = vec![0u8; vlen];
    if let Err(e) = reader.read_exact(&mut val) {
        zeroize_vec(&mut key);
        zeroize_vec(&mut val);
        return Err(e);
    }

    *cur_offset = cur_offset.checked_add(total_record_len).ok_or_else(|| {
        zeroize_vec(&mut key);
        zeroize_vec(&mut val);
        io::Error::new(io::ErrorKind::InvalidData, "SSTable offset overflow")
    })?;

    let entry = if is_tombstone {
        ValueEntry::Tombstone
    } else {
        ValueEntry::Value(val)
    };

    Ok((key, entry))
}

fn zeroize_entries(entries: &mut Vec<(Vec<u8>, ValueEntry)>) {
    for (k, v) in entries.iter_mut() {
        zeroize_vec(k);
        if let ValueEntry::Value(ref mut bytes) = v {
            zeroize_vec(bytes);
        }
    }
    entries.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn rejects_underflowing_meta_offset_without_panic() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad_footer.sst");
        // 16-byte file whose 8-byte footer claims meta_offset = u64::MAX
        let mut bytes = vec![0u8; 8];
        bytes.extend_from_slice(&u64::MAX.to_be_bytes());
        fs::write(&path, bytes).unwrap();

        match SSTableReader::open(&path) {
            Err(err) => assert_eq!(err.kind(), io::ErrorKind::InvalidData),
            Ok(_) => panic!("expected InvalidData error for malformed SSTable footer"),
        }
    }

    #[test]
    fn handles_empty_and_sorted_tables_via_binary_search() {
        let dir = tempdir().unwrap();
        let empty_path = dir.path().join("empty.sst");
        SSTableWriter::write_table(&empty_path, &[], 0.01).unwrap();
        let empty_reader = SSTableReader::open(&empty_path).unwrap();
        assert_eq!(empty_reader.get(b"missing").unwrap(), None);
        assert!(empty_reader.read_all().unwrap().is_empty());

        let path = dir.path().join("populated.sst");
        let entries: Vec<(Vec<u8>, ValueEntry)> = (0..50u32)
            .map(|i| {
                let k = format!("key:{:04}", i).into_bytes();
                let v = if i % 5 == 0 {
                    ValueEntry::Tombstone
                } else {
                    ValueEntry::Value(format!("val:{}", i).into_bytes())
                };
                (k, v)
            })
            .collect();

        SSTableWriter::write_table(&path, &entries, 0.01).unwrap();
        let reader = SSTableReader::open(&path).unwrap();

        assert_eq!(reader.get(b"aaa").unwrap(), None);
        assert_eq!(reader.get(b"zzz").unwrap(), None);
        assert_eq!(reader.get(b"key:0000").unwrap(), Some(ValueEntry::Tombstone));
        assert_eq!(
            reader.get(b"key:0037").unwrap(),
            Some(ValueEntry::Value(b"val:37".to_vec()))
        );
        assert_eq!(reader.read_all().unwrap(), entries);
    }
}
