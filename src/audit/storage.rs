//! Disk headroom for the audit outbox. The file count and payload-byte limit
//! alone cannot account for allocation units or other users of the volume.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) const DEFAULT_RESERVE: u64 = 16 * 1024 * 1024;

pub(super) struct Storage {
    pub reserve: u64,
    pub available: AtomicU64,
    pub unconfirmed: AtomicU64,
    pub rejected_bytes: AtomicU64,
}

impl Storage {
    pub fn new(reserve: u64) -> Self {
        Self {
            reserve,
            available: AtomicU64::new(0),
            unconfirmed: AtomicU64::new(0),
            rejected_bytes: AtomicU64::new(0),
        }
    }

    // Called under the outbox lock on a blocking worker, never from a scrape.
    pub fn fits(&self, path: &Path, bytes: u64) -> anyhow::Result<bool> {
        let (available, block) = disk_space(path).inspect_err(|_| {
            self.available.store(0, Ordering::Relaxed);
        })?;
        self.available.store(available, Ordering::Relaxed);
        // Allow for a temporary usage checkpoint alongside the new row.
        Ok(has_room(available, block, self.reserve, bytes))
    }
}

fn has_room(available: u64, block: u64, reserve: u64, bytes: u64) -> bool {
    let free_blocks = available.saturating_sub(reserve) / block;
    free_blocks > bytes.div_ceil(block)
}

#[cfg(unix)]
fn disk_space(path: &Path) -> anyhow::Result<(u64, u64)> {
    use std::ffi::CString;
    use std::mem::MaybeUninit;
    use std::os::unix::ffi::OsStrExt;

    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is NUL-terminated and the output points at writable
    // storage. Only a successful statvfs initializes the result.
    let stats = unsafe {
        if libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        stats.assume_init()
    };
    // f_bavail excludes blocks reserved for the filesystem administrator.
    #[allow(clippy::unnecessary_cast)]
    let (blocks, size) = (stats.f_bavail as u64, stats.f_frsize as u64);
    anyhow::ensure!(size != 0, "audit volume reported a zero block size");
    Ok((blocks.saturating_mul(size), size))
}

#[cfg(not(unix))]
fn disk_space(_: &Path) -> anyhow::Result<(u64, u64)> {
    anyhow::bail!("audit outbox storage requires a Unix platform")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_accounts_for_allocation_and_atomic_checkpoint() {
        assert!(has_room(16_384, 4096, 8192, 4096));
        assert!(!has_room(16_384, 4096, 8192, 4097));
        assert!(!has_room(16_383, 4096, 8192, 1));
        assert!(!has_room(16_384, 4096, u64::MAX, 1));
        assert!(!has_room(u64::MAX, 4096, 0, u64::MAX));
    }
}
