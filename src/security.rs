use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Maximum permitted key length in bytes (1 MiB) to prevent memory-exhaustion DoS.
pub const MAX_KEY_SIZE: usize = 1024 * 1024;

/// Maximum permitted value length in bytes (64 MiB) to prevent memory-exhaustion DoS.
pub const MAX_VALUE_SIZE: usize = 64 * 1024 * 1024;

/// Maximum permitted serialized SSTable metadata length in bytes (64 MiB).
pub(crate) const MAX_SSTABLE_METADATA_SIZE: usize = 64 * 1024 * 1024;

/// Maximum permitted sparse index entries in a single SSTable.
pub(crate) const MAX_SPARSE_INDEX_ENTRIES: usize = 1_000_000;

/// Maximum permitted MANIFEST file size in bytes (16 MiB).
pub(crate) const MAX_MANIFEST_SIZE: usize = 16 * 1024 * 1024;

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Overwrites a byte slice with zeros using volatile writes so the compiler
/// cannot elide the scrub before memory is freed.
#[inline]
pub(crate) fn zeroize_slice(bytes: &mut [u8]) {
    for byte in bytes.iter_mut() {
        // SAFETY: `byte` is a valid, aligned, exclusively borrowed `&mut u8`.
        unsafe {
            std::ptr::write_volatile(byte, 0);
        }
    }
    std::sync::atomic::compiler_fence(Ordering::SeqCst);
}

/// Zeroizes all active bytes in a `Vec<u8>` and clears its length.
#[inline]
pub(crate) fn zeroize_vec(buf: &mut Vec<u8>) {
    zeroize_slice(buf.as_mut_slice());
    buf.clear();
}

/// Rejects symbolic links and non-regular files at `path` if the path exists.
pub(crate) fn reject_symlink(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "refusing to operate on symbolic link",
                ));
            }
            if !meta.file_type().is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "target path is not a regular file",
                ));
            }
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Creates the database directory (if needed) and applies owner-only permissions on Unix.
pub(crate) fn create_private_dir(dir: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Opens (or creates) a regular file in append mode with owner-only permissions (0600 on Unix).
pub(crate) fn open_private_append(path: &Path) -> io::Result<File> {
    reject_symlink(path)?;
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "opened path is not a regular file",
        ));
    }
    Ok(file)
}

/// Creates a unique sibling temporary file using `O_CREAT | O_EXCL` semantics and 0600 permissions.
pub(crate) fn create_unique_temp_file(target_path: &Path) -> io::Result<(PathBuf, File)> {
    let file_name = target_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "target path has invalid file name",
            )
        })?;
    let parent = target_path.parent();
    let pid = std::process::id();

    for _ in 0..16 {
        let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".{}.{}.{}.tmp", file_name, pid, seq);
        let tmp_path = match parent {
            Some(p) if !p.as_os_str().is_empty() => p.join(&tmp_name),
            _ => PathBuf::from(&tmp_name),
        };

        let mut opts = OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }

        match opts.open(&tmp_path) {
            Ok(file) => return Ok((tmp_path, file)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }

    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "failed to allocate unique temporary file name",
    ))
}

/// Opens an existing regular file for reading, rejecting symlinks and non-regular files.
pub(crate) fn open_regular_read(path: &Path) -> io::Result<File> {
    reject_symlink(path)?;
    let file = File::open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "opened path is not a regular file",
        ));
    }
    Ok(file)
}

/// Best-effort fsync of a path's parent directory to persist renames and unlinks.
pub(crate) fn sync_parent_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Validates that `name` is a single plain filename with no path separators or traversal segments.
pub(crate) fn is_safe_single_filename(name: &str) -> bool {
    if name.is_empty() || name.contains('/') || name.contains('\\') || name.contains('\0') {
        return false;
    }
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(_)), None)
    )
}
