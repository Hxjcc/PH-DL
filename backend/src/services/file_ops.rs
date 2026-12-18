//! Verified local file snapshots, deletion, and filesystem disk usage.
//!
//! Ports `file_snapshot` / `delete_verified_source` from
//! `backend/app/services/uploader.py` and adds a `libc::statvfs` disk usage
//! helper used by `/api/overview`.

use std::path::Path;

/// Identity snapshot used to ensure a downloaded source file has not been
/// replaced between verification and cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSnapshot {
    pub st_dev: u64,
    pub st_ino: u64,
    pub st_size: u64,
    pub st_mtime_ns: i128,
    pub st_ctime_ns: i128,
}

/// Take an identity snapshot of a regular, non-symlink file.
pub fn file_snapshot(path: &Path) -> Option<FileSnapshot> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(FileSnapshot {
            st_dev: metadata.dev(),
            st_ino: metadata.ino(),
            st_size: metadata.len(),
            st_mtime_ns: i128::from(metadata.mtime()) * 1_000_000_000
                + i128::from(metadata.mtime_nsec()),
            st_ctime_ns: i128::from(metadata.ctime()) * 1_000_000_000
                + i128::from(metadata.ctime_nsec()),
        })
    }
    #[cfg(not(unix))]
    {
        let modified = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| {
                i128::from(duration.as_secs()) * 1_000_000_000 + i128::from(duration.subsec_nanos())
            })
            .unwrap_or(0);
        Some(FileSnapshot {
            st_dev: 0,
            st_ino: 0,
            st_size: metadata.len(),
            st_mtime_ns: modified,
            st_ctime_ns: modified,
        })
    }
}

/// Delete `path` only when its current snapshot still matches `snapshot`.
pub fn delete_verified_source(path: &Path, snapshot: Option<FileSnapshot>) -> bool {
    let Some(snapshot) = snapshot else {
        return false;
    };
    if file_snapshot(path) != Some(snapshot) {
        return false;
    }
    std::fs::remove_file(path).is_ok()
}

/// Return `(free_bytes, total_bytes)` for the filesystem containing `path`.
///
/// Uses `statvfs(3)` so available space honors filesystem reservations in the
/// same way as Python's `shutil.disk_usage`.
pub fn disk_usage(path: &Path) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
            return (0, 0);
        };
        // SAFETY: `c_path` is a valid NUL-terminated path and `stats` is zeroed
        // before being passed to statvfs, which only writes into the struct.
        let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stats) };
        if rc != 0 {
            return (0, 0);
        }
        let block_size = stats.f_frsize.max(1);
        let total = stats.f_blocks.saturating_mul(block_size);
        let free = stats.f_bavail.saturating_mul(block_size);
        (free, total)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        (0, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_detects_replacement_and_verifies_unlink() {
        let dir = std::env::temp_dir().join(format!(
            "phdl-file-ops-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("clip.mp4");
        std::fs::write(&path, b"one").unwrap();
        let snapshot = file_snapshot(&path).expect("snapshot");
        assert!(!delete_verified_source(&path, None));
        assert!(delete_verified_source(&path, Some(snapshot)));
        assert!(!path.exists());

        std::fs::write(&path, b"two").unwrap();
        let old = file_snapshot(&path).unwrap();
        std::fs::write(&path, b"replacement").unwrap();
        assert!(!delete_verified_source(&path, Some(old)));
        assert!(path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn disk_usage_returns_positive_totals() {
        let (free, total) = disk_usage(Path::new("/"));
        assert!(total > 0);
        assert!(free <= total);
    }
}
