//! Read-only memory-mapped files for zero-copy scanning of WAL logs, map
//! journals, and snapshots without allocating a duplicate full-file heap buffer.
//!
//! Callers must ensure the underlying file is not truncated or overwritten
//! while mapped (e.g. hold the cross-process file lock and drop the mapping
//! before any `set_len` or atomic replace).

use std::fs::File;
use std::io;
use std::ops::Deref;
use std::path::Path;

#[cfg(unix)]
pub(crate) struct MappedFile {
    ptr: *mut libc::c_void,
    len: usize,
}

#[cfg(unix)]
// SAFETY: `MappedFile` is a read-only private mapping (`PROT_READ | MAP_PRIVATE`)
// whose memory is immutable for the lifetime of the struct.
unsafe impl Send for MappedFile {}
#[cfg(unix)]
unsafe impl Sync for MappedFile {}

#[cfg(unix)]
impl MappedFile {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        Self::from_file(&file)
    }

    pub fn from_file(file: &File) -> io::Result<Self> {
        use std::os::unix::io::AsRawFd;
        let len_u64 = file.metadata()?.len();
        let len = usize::try_from(len_u64)
            .map_err(|_| io::Error::other("file too large to memory-map"))?;
        if len == 0 {
            return Ok(Self {
                ptr: std::ptr::null_mut(),
                len: 0,
            });
        }
        // SAFETY: `file` is a valid open fd; `len > 0`; `PROT_READ | MAP_PRIVATE`
        // maps read-only pages backed by the file.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        // Hint sequential scan so the kernel prefetches and reclaims pages.
        // SAFETY: `ptr..ptr+len` is a valid mapping just returned by `mmap`.
        unsafe {
            let _ = libc::madvise(ptr, len, libc::MADV_SEQUENTIAL);
        }
        Ok(Self { ptr, len })
    }
}

#[cfg(unix)]
impl Deref for MappedFile {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        if self.len == 0 {
            &[]
        } else {
            // SAFETY: `ptr` is valid for `len` immutable bytes until `Drop`.
            unsafe { std::slice::from_raw_parts(self.ptr as *const u8, self.len) }
        }
    }
}

#[cfg(unix)]
impl Drop for MappedFile {
    fn drop(&mut self) {
        if self.len > 0 && !self.ptr.is_null() {
            // SAFETY: `ptr` and `len` came from a successful `mmap` call.
            unsafe {
                let _ = libc::munmap(self.ptr, self.len);
            }
        }
    }
}

#[cfg(not(unix))]
pub(crate) struct MappedFile {
    bytes: Vec<u8>,
}

#[cfg(not(unix))]
impl MappedFile {
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            bytes: std::fs::read(path)?,
        })
    }

    pub fn from_file(file: &File) -> io::Result<Self> {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = file.try_clone()?;
        f.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        f.read_to_end(&mut bytes)?;
        Ok(Self { bytes })
    }
}

#[cfg(not(unix))]
impl Deref for MappedFile {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}
