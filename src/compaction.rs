use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::memtable::ValueEntry;
use crate::security::{sync_parent_dir, zeroize_vec};
use crate::sstable::{SSTableReader, SSTableWriter};

pub struct Compactor;

impl Compactor {
    /// Merges multiple SSTables into a single compacted SSTable, pruning tombstones
    /// at the bottom level, and deletes the superseded input SSTables after the output
    /// table has been durably written.
    pub fn compact<P: AsRef<Path>>(
        sstable_paths: &[PathBuf],
        output_path: P,
        is_bottom_level: bool,
    ) -> io::Result<()> {
        let out = output_path.as_ref();
        Self::compact_to_table(sstable_paths, out, is_bottom_level, 0.01)?;

        // Remove superseded SSTables, never deleting the newly created output table itself.
        let out_canon = fs::canonicalize(out).ok();
        for path in sstable_paths {
            let is_output = path.as_path() == out
                || out_canon
                    .as_ref()
                    .and_then(|oc| fs::canonicalize(path).ok().map(|pc| pc == *oc))
                    .unwrap_or(false);
            if !is_output {
                let _ = fs::remove_file(path);
            }
        }
        let _ = sync_parent_dir(out);

        Ok(())
    }

    /// Merges multiple SSTables into a single compacted SSTable without removing input files.
    ///
    /// Propagates any read or corruption error rather than silently dropping input tables.
    pub fn compact_to_table<P: AsRef<Path>>(
        sstable_paths: &[PathBuf],
        output_path: P,
        is_bottom_level: bool,
        fp_rate: f64,
    ) -> io::Result<()> {
        let mut merged_map: BTreeMap<Vec<u8>, ValueEntry> = BTreeMap::new();

        // Read oldest to newest so newer versions and tombstones override older versions.
        for path in sstable_paths {
            let reader = match SSTableReader::open(path) {
                Ok(r) => r,
                Err(e) => {
                    zeroize_map(&mut merged_map);
                    return Err(e);
                }
            };
            let entries = match reader.read_all() {
                Ok(e) => e,
                Err(e) => {
                    zeroize_map(&mut merged_map);
                    return Err(e);
                }
            };
            for (k, v) in entries {
                if let Some(ValueEntry::Value(mut old_val)) = merged_map.insert(k, v) {
                    zeroize_vec(&mut old_val);
                }
            }
        }

        // If bottom level, purge tombstones completely and scrub discarded key buffers.
        let mut final_entries: Vec<(Vec<u8>, ValueEntry)> = Vec::with_capacity(merged_map.len());
        for (mut k, v) in merged_map {
            if is_bottom_level && matches!(v, ValueEntry::Tombstone) {
                zeroize_vec(&mut k);
                continue;
            }
            final_entries.push((k, v));
        }

        let write_result = SSTableWriter::write_table(&output_path, &final_entries, fp_rate);

        for (mut k, mut v) in final_entries {
            zeroize_vec(&mut k);
            if let ValueEntry::Value(ref mut bytes) = v {
                zeroize_vec(bytes);
            }
        }

        write_result
    }
}

fn zeroize_map(map: &mut BTreeMap<Vec<u8>, ValueEntry>) {
    let drained = std::mem::take(map);
    for (mut k, mut v) in drained {
        zeroize_vec(&mut k);
        if let ValueEntry::Value(ref mut bytes) = v {
            zeroize_vec(bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn merges_newest_first_and_prunes_bottom_level_tombstones() {
        let dir = tempdir().unwrap();
        let t1 = dir.path().join("table_000001.sst");
        let t2 = dir.path().join("table_000002.sst");
        let out = dir.path().join("table_000003.sst");

        SSTableWriter::write_table(
            &t1,
            &[
                (b"a".to_vec(), ValueEntry::Value(b"old_a".to_vec())),
                (b"b".to_vec(), ValueEntry::Value(b"val_b".to_vec())),
            ],
            0.01,
        )
        .unwrap();
        SSTableWriter::write_table(
            &t2,
            &[
                (b"a".to_vec(), ValueEntry::Value(b"new_a".to_vec())),
                (b"b".to_vec(), ValueEntry::Tombstone),
            ],
            0.01,
        )
        .unwrap();

        Compactor::compact(&[t1.clone(), t2.clone()], &out, true).unwrap();

        assert!(!t1.exists());
        assert!(!t2.exists());
        let reader = SSTableReader::open(&out).unwrap();
        assert_eq!(
            reader.read_all().unwrap(),
            vec![(b"a".to_vec(), ValueEntry::Value(b"new_a".to_vec()))]
        );
    }

    #[test]
    fn fails_without_deleting_inputs_when_an_input_sstable_is_corrupted() {
        let dir = tempdir().unwrap();
        let valid = dir.path().join("table_000001.sst");
        let corrupt = dir.path().join("table_000002.sst");
        let out = dir.path().join("table_000003.sst");

        SSTableWriter::write_table(
            &valid,
            &[(b"k".to_vec(), ValueEntry::Value(b"v".to_vec()))],
            0.01,
        )
        .unwrap();
        fs::write(&corrupt, b"corrupted").unwrap();

        assert!(Compactor::compact(&[valid.clone(), corrupt.clone()], &out, true).is_err());
        assert!(valid.exists());
        assert!(corrupt.exists());
        assert!(!out.exists());
    }
}
