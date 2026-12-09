use std::fs::{self, File};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};

use crc32fast::Hasher;
use thiserror::Error;

use crate::security::{
    open_private_append, open_regular_read, zeroize_vec, MAX_KEY_SIZE, MAX_VALUE_SIZE,
};

/// Explicit lifecycle state machine for `WalWriter`.
///
/// Valid transitions:
/// - `Open` -> `Closed`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalState {
    Open,
    Closed,
}

impl WalState {
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!((self, next), (WalState::Open, WalState::Closed))
    }

    pub fn transition_to(self, next: Self) -> Result<Self, WalError> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(WalError::InvalidState {
                from: self,
                to: next,
            })
        }
    }
}

#[derive(Error, Debug)]
pub enum WalError {
    #[error("IO failure in WAL: {0}")]
    Io(#[from] io::Error),
    #[error("Corrupted WAL record: CRC mismatch")]
    ChecksumMismatch,
    #[error("Unexpected EOF while parsing WAL")]
    UnexpectedEof,
    #[error("WAL record size {actual} exceeds maximum allowed {max}")]
    RecordTooLarge { actual: usize, max: usize },
    #[error("Invalid WAL state transition or operation from {from:?} to {to:?}")]
    InvalidState { from: WalState, to: WalState },
    #[error("Unsafe WAL path: {0}")]
    UnsafePath(String),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum WalRecordType {
    Put = 1,
    Delete = 2,
}

#[derive(Debug, Clone)]
pub struct WalEntry {
    pub record_type: WalRecordType,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

pub struct WalWriter {
    file: Option<File>,
    path: PathBuf,
    state: WalState,
}

impl WalWriter {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, WalError> {
        let p = path.as_ref().to_path_buf();
        if let Ok(meta) = fs::symlink_metadata(&p) {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(WalError::UnsafePath(
                    "WAL path must be a regular file, not a symlink or directory".to_string(),
                ));
            }
        }
        let file = open_private_append(&p)?;
        Ok(Self {
            file: Some(file),
            path: p,
            state: WalState::Open,
        })
    }

    pub fn state(&self) -> WalState {
        self.state
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn sync(&self) -> Result<(), WalError> {
        if self.state != WalState::Open {
            return Err(WalError::InvalidState {
                from: self.state,
                to: WalState::Open,
            });
        }
        let file = self.file.as_ref().ok_or(WalError::InvalidState {
            from: self.state,
            to: WalState::Open,
        })?;
        file.sync_data()?;
        Ok(())
    }

    pub fn close(&mut self) -> Result<(), WalError> {
        let next = self.state.transition_to(WalState::Closed)?;
        if let Some(ref file) = self.file {
            file.sync_all()?;
        }
        self.file = None;
        self.state = next;
        Ok(())
    }

    pub fn append(
        &mut self,
        record_type: WalRecordType,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), WalError> {
        if self.state != WalState::Open {
            return Err(WalError::InvalidState {
                from: self.state,
                to: WalState::Open,
            });
        }

        if key.len() > MAX_KEY_SIZE {
            return Err(WalError::RecordTooLarge {
                actual: key.len(),
                max: MAX_KEY_SIZE,
            });
        }
        if value.len() > MAX_VALUE_SIZE {
            return Err(WalError::RecordTooLarge {
                actual: value.len(),
                max: MAX_VALUE_SIZE,
            });
        }

        let klen_u32 = u32::try_from(key.len()).map_err(|_| WalError::RecordTooLarge {
            actual: key.len(),
            max: MAX_KEY_SIZE,
        })?;
        let vlen_u32 = u32::try_from(value.len()).map_err(|_| WalError::RecordTooLarge {
            actual: value.len(),
            max: MAX_VALUE_SIZE,
        })?;

        let total_len = 1usize
            .checked_add(4)
            .and_then(|n| n.checked_add(key.len()))
            .and_then(|n| n.checked_add(4))
            .and_then(|n| n.checked_add(value.len()))
            .and_then(|n| n.checked_add(4))
            .ok_or(WalError::RecordTooLarge {
                actual: usize::MAX,
                max: MAX_VALUE_SIZE,
            })?;

        let mut hasher = Hasher::new();
        hasher.update(&[record_type as u8]);
        hasher.update(&klen_u32.to_be_bytes());
        hasher.update(key);
        hasher.update(&vlen_u32.to_be_bytes());
        hasher.update(value);
        let crc = hasher.finalize();

        let mut buf = Vec::with_capacity(total_len);
        buf.push(record_type as u8);
        buf.extend_from_slice(&klen_u32.to_be_bytes());
        buf.extend_from_slice(key);
        buf.extend_from_slice(&vlen_u32.to_be_bytes());
        buf.extend_from_slice(value);
        buf.extend_from_slice(&crc.to_be_bytes());

        let file = self.file.as_mut().ok_or(WalError::InvalidState {
            from: self.state,
            to: WalState::Open,
        })?;

        let write_res = (|| -> io::Result<()> {
            file.write_all(&buf)?;
            file.flush()?;
            file.sync_data()?;
            Ok(())
        })();

        zeroize_vec(&mut buf);
        write_res?;
        Ok(())
    }

    pub fn recover<P: AsRef<Path>>(path: P) -> Result<Vec<WalEntry>, WalError> {
        let p = path.as_ref();
        match fs::symlink_metadata(p) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(WalError::UnsafePath(
                        "WAL path must be a regular file, not a symlink or directory".to_string(),
                    ));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(WalError::Io(e)),
        }

        let file = open_regular_read(p)?;
        let file_len = file.metadata()?.len();
        let mut reader = BufReader::new(file);
        let mut pos: u64 = 0;
        let mut entries = Vec::new();
        let mut byte_buf = [0u8; 4];

        while pos < file_len {
            let remaining = file_len - pos;
            // Minimum valid WAL record: 1 (type) + 4 (klen) + 4 (vlen) + 4 (crc) = 13 bytes
            if remaining < 13 {
                zeroize_wal_entries(&mut entries);
                return Err(WalError::UnexpectedEof);
            }

            let mut type_buf = [0u8; 1];
            if let Err(e) = read_exact_wal(&mut reader, &mut type_buf) {
                zeroize_wal_entries(&mut entries);
                return Err(e);
            }

            let r_type = match type_buf[0] {
                1 => WalRecordType::Put,
                2 => WalRecordType::Delete,
                _ => {
                    zeroize_wal_entries(&mut entries);
                    return Err(WalError::ChecksumMismatch);
                }
            };

            if let Err(e) = read_exact_wal(&mut reader, &mut byte_buf) {
                zeroize_wal_entries(&mut entries);
                return Err(e);
            }
            let klen_u32 = u32::from_be_bytes(byte_buf);
            let klen = usize::try_from(klen_u32).unwrap_or(usize::MAX);
            if klen > MAX_KEY_SIZE {
                zeroize_wal_entries(&mut entries);
                return Err(WalError::RecordTooLarge {
                    actual: klen,
                    max: MAX_KEY_SIZE,
                });
            }

            let needed_before_val = match 1u64
                .checked_add(4)
                .and_then(|n| n.checked_add(klen_u32 as u64))
                .and_then(|n| n.checked_add(4))
                .and_then(|n| n.checked_add(4))
            {
                Some(v) => v,
                None => {
                    zeroize_wal_entries(&mut entries);
                    return Err(WalError::UnexpectedEof);
                }
            };
            if needed_before_val > remaining {
                zeroize_wal_entries(&mut entries);
                return Err(WalError::UnexpectedEof);
            }

            let mut key = vec![0u8; klen];
            if let Err(e) = read_exact_wal(&mut reader, &mut key) {
                zeroize_vec(&mut key);
                zeroize_wal_entries(&mut entries);
                return Err(e);
            }

            if let Err(e) = read_exact_wal(&mut reader, &mut byte_buf) {
                zeroize_vec(&mut key);
                zeroize_wal_entries(&mut entries);
                return Err(e);
            }
            let vlen_u32 = u32::from_be_bytes(byte_buf);
            let vlen = usize::try_from(vlen_u32).unwrap_or(usize::MAX);
            if vlen > MAX_VALUE_SIZE {
                zeroize_vec(&mut key);
                zeroize_wal_entries(&mut entries);
                return Err(WalError::RecordTooLarge {
                    actual: vlen,
                    max: MAX_VALUE_SIZE,
                });
            }

            let total_record_len = match needed_before_val.checked_add(vlen_u32 as u64) {
                Some(v) => v,
                None => {
                    zeroize_vec(&mut key);
                    zeroize_wal_entries(&mut entries);
                    return Err(WalError::UnexpectedEof);
                }
            };
            if total_record_len > remaining {
                zeroize_vec(&mut key);
                zeroize_wal_entries(&mut entries);
                return Err(WalError::UnexpectedEof);
            }

            let mut value = vec![0u8; vlen];
            if let Err(e) = read_exact_wal(&mut reader, &mut value) {
                zeroize_vec(&mut key);
                zeroize_vec(&mut value);
                zeroize_wal_entries(&mut entries);
                return Err(e);
            }

            if let Err(e) = read_exact_wal(&mut reader, &mut byte_buf) {
                zeroize_vec(&mut key);
                zeroize_vec(&mut value);
                zeroize_wal_entries(&mut entries);
                return Err(e);
            }
            let expected_crc = u32::from_be_bytes(byte_buf);

            let mut hasher = Hasher::new();
            hasher.update(&[r_type as u8]);
            hasher.update(&klen_u32.to_be_bytes());
            hasher.update(&key);
            hasher.update(&vlen_u32.to_be_bytes());
            hasher.update(&value);
            if hasher.finalize() != expected_crc {
                zeroize_vec(&mut key);
                zeroize_vec(&mut value);
                zeroize_wal_entries(&mut entries);
                return Err(WalError::ChecksumMismatch);
            }

            pos = match pos.checked_add(total_record_len) {
                Some(v) => v,
                None => {
                    zeroize_vec(&mut key);
                    zeroize_vec(&mut value);
                    zeroize_wal_entries(&mut entries);
                    return Err(WalError::UnexpectedEof);
                }
            };

            entries.push(WalEntry {
                record_type: r_type,
                key,
                value,
            });
        }

        Ok(entries)
    }
}

fn read_exact_wal<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<(), WalError> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(WalError::UnexpectedEof),
        Err(e) => Err(WalError::Io(e)),
    }
}

fn zeroize_wal_entries(entries: &mut Vec<WalEntry>) {
    for entry in entries.iter_mut() {
        zeroize_vec(&mut entry.key);
        zeroize_vec(&mut entry.value);
    }
    entries.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn rejects_crafted_length_prefix_without_oom() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("crafted.wal");
        // RecordType::Put (1), klen = u32::MAX, followed by junk
        let mut crafted = vec![1u8];
        crafted.extend_from_slice(&u32::MAX.to_be_bytes());
        crafted.extend_from_slice(&[0u8; 16]);
        fs::write(&wal_path, crafted).unwrap();

        let res = WalWriter::recover(&wal_path);
        assert!(matches!(res, Err(WalError::RecordTooLarge { .. })));
    }

    #[test]
    fn returns_unexpected_eof_on_truncated_record() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("truncated.wal");
        fs::write(&wal_path, [1u8, 0, 0, 0, 4]).unwrap();

        let res = WalWriter::recover(&wal_path);
        assert!(matches!(res, Err(WalError::UnexpectedEof)));
    }

    #[test]
    fn enforces_wal_state_machine() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("fsm.wal");
        let mut wal = WalWriter::open(&wal_path).unwrap();
        assert_eq!(wal.state(), WalState::Open);
        wal.append(WalRecordType::Put, b"k", b"v").unwrap();
        wal.close().unwrap();
        assert_eq!(wal.state(), WalState::Closed);
        assert!(matches!(
            wal.append(WalRecordType::Put, b"k2", b"v2"),
            Err(WalError::InvalidState { .. })
        ));
    }
}
