use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use crc32fast::Hasher;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum WalError {
    #[error("IO failure in WAL: {0}")]
    Io(#[from] io::Error),
    #[error("Corrupted WAL record: CRC mismatch")]
    ChecksumMismatch,
    #[error("Unexpected EOF while parsing WAL")]
    UnexpectedEof,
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
    file: File,
    path: PathBuf,
}

impl WalWriter {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, WalError> {
        let p = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&p)?;
        Ok(Self { file, path: p })
    }

    pub fn append(&mut self, record_type: WalRecordType, key: &[u8], value: &[u8]) -> Result<(), WalError> {
        let mut hasher = Hasher::new();
        hasher.update(&[record_type as u8]);
        hasher.update(&(key.len() as u32).to_be_bytes());
        hasher.update(key);
        hasher.update(&(value.len() as u32).to_be_bytes());
        hasher.update(value);
        let crc = hasher.finalize();

        let mut buf = Vec::with_capacity(1 + 4 + key.len() + 4 + value.len() + 4);
        buf.push(record_type as u8);
        buf.extend_from_slice(&(key.len() as u32).to_be_bytes());
        buf.extend_from_slice(key);
        buf.extend_from_slice(&(value.len() as u32).to_be_bytes());
        buf.extend_from_slice(value);
        buf.extend_from_slice(&crc.to_be_bytes());

        self.file.write_all(&buf)?;
        self.file.flush()?;
        Ok(())
    }

    pub fn recover<P: AsRef<Path>>(path: P) -> Result<Vec<WalEntry>, WalError> {
        let p = path.as_ref();
        if !p.exists() {
            return Ok(Vec::new());
        }

        let mut file = File::open(p)?;
        let mut entries = Vec::new();
        let mut byte_buf = [0u8; 4];

        loop {
            let mut type_buf = [0u8; 1];
            match file.read_exact(&mut type_buf) {
                Ok(_) => {},
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(WalError::Io(e)),
            }

            let r_type = match type_buf[0] {
                1 => WalRecordType::Put,
                2 => WalRecordType::Delete,
                _ => return Err(WalError::ChecksumMismatch),
            };

            file.read_exact(&mut byte_buf)?;
            let klen = u32::from_be_bytes(byte_buf) as usize;
            let mut key = vec![0u8; klen];
            file.read_exact(&mut key)?;

            file.read_exact(&mut byte_buf)?;
            let vlen = u32::from_be_bytes(byte_buf) as usize;
            let mut value = vec![0u8; vlen];
            file.read_exact(&mut value)?;

            file.read_exact(&mut byte_buf)?;
            let expected_crc = u32::from_be_bytes(byte_buf);

            let mut hasher = Hasher::new();
            hasher.update(&[r_type as u8]);
            hasher.update(&(klen as u32).to_be_bytes());
            hasher.update(&key);
            hasher.update(&(vlen as u32).to_be_bytes());
            hasher.update(&value);
            if hasher.finalize() != expected_crc {
                return Err(WalError::ChecksumMismatch);
            }

            entries.push(WalEntry {
                record_type: r_type,
                key,
                value,
            });
        }

        Ok(entries)
    }
}
