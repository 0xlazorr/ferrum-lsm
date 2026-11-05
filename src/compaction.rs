use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use crate::memtable::ValueEntry;
use crate::sstable::{SSTableReader, SSTableWriter};

pub struct Compactor;

impl Compactor {
    /// Merges multiple SSTables into a single compacted SSTable, pruning tombstones.
    pub fn compact<P: AsRef<Path>>(
        sstable_paths: &[PathBuf],
        output_path: P,
        is_bottom_level: bool,
    ) -> io::Result<()> {
        let mut merged_map: BTreeMap<Vec<u8>, ValueEntry> = BTreeMap::new();

        // Read oldest to newest so newest keys override older versions
        for path in sstable_paths {
            if let Ok(reader) = SSTableReader::open(path) {
                // Read and merge
                let mut file = std::fs::File::open(path)?;
                let file_len = file.metadata()?.len();
                if file_len < 8 { continue; }
                
                use std::io::{Read, Seek, SeekFrom};
                file.seek(SeekFrom::End(-8))?;
                let mut buf = [0u8; 8];
                file.read_exact(&mut buf)?;
                let data_len = u64::from_be_bytes(buf);

                file.seek(SeekFrom::Start(0))?;
                let mut cur = 0u64;
                let mut marker = [0u8; 1];
                let mut len_buf = [0u8; 4];

                while cur < data_len {
                    file.read_exact(&mut marker)?;
                    file.read_exact(&mut len_buf)?;
                    let klen = u32::from_be_bytes(len_buf) as usize;
                    let mut k = vec![0u8; klen];
                    file.read_exact(&mut k)?;

                    file.read_exact(&mut len_buf)?;
                    let vlen = u32::from_be_bytes(len_buf) as usize;
                    let mut v = vec![0u8; vlen];
                    file.read_exact(&mut v)?;

                    cur += 1 + 4 + klen as u64 + 4 + vlen as u64;

                    if marker[0] == 1 {
                        merged_map.insert(k, ValueEntry::Tombstone);
                    } else {
                        merged_map.insert(k, ValueEntry::Value(v));
                    }
                }
            }
        }

        // If bottom level, purge tombstones completely
        let final_entries: Vec<(Vec<u8>, ValueEntry)> = merged_map
            .into_iter()
            .filter(|(_, val)| !(is_bottom_level && matches!(val, ValueEntry::Tombstone)))
            .collect();

        SSTableWriter::write_table(&output_path, &final_entries, 0.01)?;

        // Remove old SSTables
        for path in sstable_paths {
            let _ = fs::remove_file(path);
        }

        Ok(())
    }
}
