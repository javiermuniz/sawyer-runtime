//! Host-owned local files only. Container mounts require a confined backend.
//! See A-WIN-NAMESPACE in the runtime spec README for the Windows filesystem
//! assumption. Every failed sync/replace has an unknown outcome; callers fence.
use std::{
    fs::File,
    io,
    path::{Component, Path, PathBuf},
};

/// A host-owned storage hierarchy under a declared durable anchor. Preparing
/// creates missing components but does not certify their names. Acquire the
/// host lease, then sync before returning any durable acknowledgment.
#[derive(Debug)]
pub struct Directory {
    anchor: PathBuf,
    path: PathBuf,
    alias_parents: Vec<PathBuf>,
}
impl Directory {
    pub fn prepare(anchor: &Path, relative: &Path) -> io::Result<Self> {
        if relative
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage path must be relative with normal components only",
            ));
        }
        let anchor = std::fs::canonicalize(anchor)?;
        if !anchor.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                "storage anchor is not a directory",
            ));
        }
        let mut path = anchor.clone();
        let mut alias_parents = Vec::new();
        for component in relative.components() {
            alias_parents.push(path.clone());
            path.push(component.as_os_str());
            match std::fs::create_dir(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            path = std::fs::canonicalize(&path)?;
            if !path.starts_with(&anchor) || !path.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "storage directory leaves its anchor",
                ));
            }
        }
        Ok(Self {
            anchor,
            path,
            alias_parents,
        })
    }
    /// The resolved directory that contains the last name, before following that name.
    /// This can differ from `path().parent()` when the last name is a symlink.
    pub(crate) fn name_parent(&self) -> Option<&Path> {
        self.alias_parents.last().map(PathBuf::as_path)
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Repeat the full owned chain at every open, even if all names already
    /// exist: an earlier mkdir/sync may have had an unknown outcome.
    pub fn sync(&self) -> io::Result<()> {
        self.sync_with(sync_directory)
    }
    pub(crate) fn sync_with(
        &self,
        mut sync: impl FnMut(&Path) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut seen = std::collections::BTreeSet::new();
        for start in std::iter::once(&self.path).chain(&self.alias_parents) {
            let mut directory = start.as_path();
            loop {
                if seen.insert(directory.to_path_buf()) {
                    sync(directory)?;
                }
                if directory == self.anchor {
                    break;
                }
                directory = directory.parent().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "missing storage anchor")
                })?;
            }
        }
        Ok(())
    }
}

/// Trace seam for durable file operations.
/// Production code uses the zero-sized [`NoopTrace`].
pub trait IoTrace: Send + Sync {
    fn on_append(&self, _bytes: usize) {}
    fn on_replace(&self) {}
    fn on_open_image_rename(&self) {}
    fn on_file_flush(&self) {}
    fn on_directory_flush(&self) {}
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopTrace;
impl IoTrace for NoopTrace {}

/// Flush a concrete file and the namespace that locates it. Does not rewrite
/// an existing session, change its ACL or treat a visible filename as evidence
/// of an earlier successful flush. Its parent directory must have been durably
/// provisioned by the host; only that immediate namespace is synced here.
pub fn sync_file_and_name(path: &Path) -> io::Result<()> {
    sync_file_and_name_with_trace(path, &NoopTrace)
}

/// Flush a concrete file and its immediate parent directory while notifying `trace`.
pub fn sync_file_and_name_with_trace(path: &Path, trace: &impl IoTrace) -> io::Result<()> {
    let file = File::options().write(true).open(path)?;
    trace.on_file_flush();
    file.sync_all()?;
    sync_parents_with_trace(path, trace)?;
    Ok(())
}

/// Append on the caller's exclusively leased file, then flush before returning.
/// An error is an unknown outcome: discard the handle and certify on reopen.
pub fn append(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    append_with_trace(file, bytes, &NoopTrace)
}

/// Append and flush a leased file while notifying `trace`.
pub fn append_with_trace(file: &mut File, bytes: &[u8], trace: &impl IoTrace) -> io::Result<()> {
    use std::io::Write;
    trace.on_append(bytes.len());
    file.write_all(bytes)?;
    trace.on_file_flush();
    file.sync_all()
}

/// Commit a complete private checkpoint through an atomic replacement. The
/// supplied temp file must share the destination directory. No in-place fallback.
pub fn replace(temp: tempfile::NamedTempFile, destination: &Path) -> io::Result<()> {
    replace_with_trace(temp, destination, &NoopTrace)
}

/// Atomically replace `destination` with `temp` while notifying `trace`.
pub fn replace_with_trace(
    temp: tempfile::NamedTempFile,
    destination: &Path,
    trace: &impl IoTrace,
) -> io::Result<()> {
    replace_with_sync(temp, destination, trace, |dir| {
        sync_directory_with_trace(dir, trace)
    })
}

fn replace_with_sync(
    temp: tempfile::NamedTempFile,
    destination: &Path,
    trace: &impl IoTrace,
    sync: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    trace.on_replace();
    #[cfg(windows)]
    windows::prepare_temp(temp.path())?;
    // Rust's sync_all already uses F_FULLFSYNC on Apple targets.
    trace.on_file_flush();
    temp.as_file().sync_all()?;
    #[cfg(windows)]
    {
        windows::install(temp.path(), destination, trace)?;
        // The old temporary pathname is now absent. Closing this handle does
        // not unlink the renamed destination.
        drop(temp);
    }
    #[cfg(not(windows))]
    let _installed = temp.persist(destination).map_err(|error| error.error)?;
    sync(parent_of(destination))?;
    Ok(())
}
fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

#[cfg(unix)]
fn sync_parents_with_trace(path: &Path, trace: &impl IoTrace) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_directory_with_trace(parent, trace)
}

/// Certify a removed directory entry where the platform supports it. On
/// Windows this is intentionally the A-WIN-NAMESPACE no-op: a successful
/// unlink can remain durability-unknown and the original name may reappear.
pub(crate) fn sync_removed_name(path: &Path) -> io::Result<()> {
    sync_removed_name_with_trace(path, &NoopTrace)
}

/// Certify a removed directory entry while notifying `trace`.
pub fn sync_removed_name_with_trace(path: &Path, trace: &impl IoTrace) -> io::Result<()> {
    sync_parents_with_trace(path, trace)
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> io::Result<()> {
    sync_directory_with_trace(directory, &NoopTrace)
}

#[cfg(unix)]
fn sync_directory_with_trace(directory: &Path, trace: &impl IoTrace) -> io::Result<()> {
    let file = File::open(directory)?;
    trace.on_directory_flush();
    file.sync_all()
}

#[cfg(windows)]
fn sync_parents_with_trace(_: &Path, trace: &impl IoTrace) -> io::Result<()> {
    sync_directory_with_trace(Path::new("."), trace)
}

#[cfg(windows)]
fn sync_directory(_: &Path) -> io::Result<()> {
    sync_directory_with_trace(Path::new("."), &NoopTrace)
}

#[cfg(windows)]
fn sync_directory_with_trace(_: &Path, _trace: &impl IoTrace) -> io::Result<()> {
    // Windows has no documented unprivileged directory FlushFileBuffers call.
    // Local NTFS uses the file flush contract described in A-WIN-NAMESPACE;
    // replacement of an open image flushes the renamed writable file.
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn sync_parents_with_trace(path: &Path, trace: &impl IoTrace) -> io::Result<()> {
    sync_directory_with_trace(path, trace)
}

#[cfg(not(any(unix, windows)))]
fn sync_directory(path: &Path) -> io::Result<()> {
    sync_directory_with_trace(path, &NoopTrace)
}

#[cfg(not(any(unix, windows)))]
fn sync_directory_with_trace(_: &Path, _trace: &impl IoTrace) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "durable host files are unsupported on this platform",
    ))
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, SetFileAttributesW, FILE_ATTRIBUTE_NORMAL, MOVEFILE_REPLACE_EXISTING,
        MOVEFILE_WRITE_THROUGH,
    };

    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::{
        Foundation::{ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION},
        Storage::FileSystem::{
            FileRenameInfoEx, SetFileInformationByHandle, DELETE, FILE_GENERIC_WRITE,
            FILE_RENAME_INFO,
        },
        System::WindowsProgramming::{
            FILE_RENAME_FLAG_POSIX_SEMANTICS, FILE_RENAME_FLAG_REPLACE_IF_EXISTS,
        },
    };

    fn wide(path: &Path) -> io::Result<Vec<u16>> {
        // Canonicalize the directory, since destination may not exist yet.
        // This also obtains a verbatim Windows path for long filenames.
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let name = path
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing filename"))?;
        let path = std::fs::canonicalize(parent)?.join(name);
        let mut units = path.as_os_str().encode_wide().collect::<Vec<_>>();
        if units.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "NUL in filename",
            ));
        }
        units.push(0);
        Ok(units)
    }
    pub(super) fn prepare_temp(path: &Path) -> io::Result<()> {
        let path = wide(path)?;
        // SAFETY: path is NUL-terminated and remains live for the call. A
        // NamedTempFile starts TEMPORARY; clear that hint before flushing,
        // matching tempfile::persist's consistency requirement.
        if unsafe { SetFileAttributesW(path.as_ptr(), FILE_ATTRIBUTE_NORMAL) } == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
    pub(super) fn install(
        source: &Path,
        destination: &Path,
        trace: &impl IoTrace,
    ) -> io::Result<()> {
        let destination = wide(destination)?;
        match move_through(&wide(source)?, &destination) {
            Err(error)
                if matches!(
                    error.raw_os_error().map(|code| code as u32),
                    Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION)
                ) =>
            {
                trace.on_open_image_rename();
                replace_open_image(source, &destination, trace).map_err(|rename_error| {
                    io::Error::new(rename_error.kind(),
                        format!("MoveFileExW: {error}; replacement through the file handle: {rename_error}"))
                })
            }
            result => result,
        }
    }

    fn replace_open_image(
        source: &Path,
        destination: &[u16],
        trace: &impl IoTrace,
    ) -> io::Result<()> {
        let file = File::options()
            .access_mode(DELETE | FILE_GENERIC_WRITE)
            .open(source)?;
        // FILE_RENAME_INFO ends in a variable-length UTF-16 name. The length
        // field excludes its NUL, while the input buffer includes it.
        let name_bytes = u32::try_from(std::mem::size_of_val(destination))
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        let file_name_length = name_bytes
            .checked_sub(2)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let min_size = u32::try_from(size_of::<FILE_RENAME_INFO>())
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        let size = name_bytes
            .checked_add(std::mem::offset_of!(FILE_RENAME_INFO, FileName) as u32)
            .ok_or(io::ErrorKind::InvalidInput)?
            .max(min_size);
        const {
            assert!(align_of::<usize>() >= align_of::<FILE_RENAME_INFO>());
        }
        let mut storage = vec![0usize; (size as usize).div_ceil(size_of::<usize>())];
        let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFO>();
        // SAFETY: storage is aligned for the header, is at least
        // size_of::<FILE_RENAME_INFO>() bytes, and has space for every name
        // unit. The zeroed RootDirectory means the name is absolute.
        let result = unsafe {
            (*info).Anonymous.Flags =
                FILE_RENAME_FLAG_REPLACE_IF_EXISTS | FILE_RENAME_FLAG_POSIX_SEMANTICS;
            (*info).FileNameLength = file_name_length;
            std::ptr::copy_nonoverlapping(
                destination.as_ptr(),
                (&raw mut (*info).FileName).cast::<u16>(),
                destination.len(),
            );
            SetFileInformationByHandle(file.as_raw_handle(), FileRenameInfoEx, info.cast(), size)
        };
        if result == 0 {
            return Err(io::Error::last_os_error());
        }
        // A-WIN-NAMESPACE: acknowledge the replacement only after the name
        // installed on this handle has crossed the writable file flush.
        trace.on_file_flush();
        file.sync_all()
    }

    fn move_through(source: &[u16], destination: &[u16]) -> io::Result<()> {
        // SAFETY: both vectors are NUL-terminated, live for the call, and the
        // flags request a synchronous same-volume replacement, never deferred.
        let result = unsafe {
            MoveFileExW(
                source.as_ptr(),
                destination.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if result == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

/// Snapshot of durable I/O operations captured by [`CountingTrace`].
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoTraceSnapshot {
    pub replacements: u64,
    pub open_image_renames: u64,
    pub appends: u64,
    pub append_bytes: u64,
    pub file_flushes: u64,
    pub directory_flushes: u64,
}

/// Instance-local [`IoTrace`] counter for tests and benchmarks with no global state.
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct CountingTrace {
    replacements: std::sync::atomic::AtomicU64,
    open_image_renames: std::sync::atomic::AtomicU64,
    appends: std::sync::atomic::AtomicU64,
    append_bytes: std::sync::atomic::AtomicU64,
    file_flushes: std::sync::atomic::AtomicU64,
    directory_flushes: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "test-support"))]
impl CountingTrace {
    pub fn snapshot(&self) -> IoTraceSnapshot {
        use std::sync::atomic::Ordering;
        IoTraceSnapshot {
            replacements: self.replacements.load(Ordering::Relaxed),
            open_image_renames: self.open_image_renames.load(Ordering::Relaxed),
            appends: self.appends.load(Ordering::Relaxed),
            append_bytes: self.append_bytes.load(Ordering::Relaxed),
            file_flushes: self.file_flushes.load(Ordering::Relaxed),
            directory_flushes: self.directory_flushes.load(Ordering::Relaxed),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl IoTrace for CountingTrace {
    fn on_append(&self, bytes: usize) {
        use std::sync::atomic::Ordering;
        self.appends.fetch_add(1, Ordering::Relaxed);
        self.append_bytes
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
    fn on_replace(&self) {
        self.replacements
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn on_open_image_rename(&self) {
        self.open_image_renames
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn on_file_flush(&self) {
        self.file_flushes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn on_directory_flush(&self) {
        self.directory_flushes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(test)]
mod platform_tests {
    use super::*;
    use std::io::{Read, Write};
    #[test]
    fn replace_and_sync_keep_complete_bytes_and_fail_without_fallback() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let nested = directory.path().join("new").join("nested");
        std::fs::create_dir_all(&nested)?;
        let destination = nested.join("checkpoint.json");
        for bytes in [b"first".as_slice(), b"complete replacement".as_slice()] {
            let mut temp = tempfile::NamedTempFile::new_in(&nested)?;
            temp.write_all(bytes)?;
            replace(temp, &destination)?;
            sync_file_and_name(&destination)?;
            assert_eq!(std::fs::read(&destination)?, bytes);
        }
        let mut temp = tempfile::NamedTempFile::new_in(&nested)?;
        temp.write_all(b"must not overwrite directory")?;
        let occupied = nested.join("directory");
        std::fs::create_dir(&occupied)?;
        assert!(replace(temp, &occupied).is_err());
        assert!(occupied.is_dir());
        assert_eq!(std::fs::read(&destination)?, b"complete replacement");
        assert!(sync_file_and_name(&nested.join("missing")).is_err());
        Ok(())
    }
    #[test]
    fn read_only_preview_survives_binding_sync_without_file_replacement() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("session.jsonl");
        std::fs::write(&path, b"existing session")?;
        let mut preview = File::open(&path)?;
        sync_file_and_name(&path)?;
        let mut bytes = vec![];
        preview.read_to_end(&mut bytes)?;
        assert_eq!(bytes, b"existing session");
        Ok(())
    }
    #[test]
    fn a_checkpoint_replacement_syncs_only_its_immediate_directory() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let directory = root.path().join("deep");
        std::fs::create_dir(&directory)?;
        let destination = directory.join("checkpoint.json");
        let mut temp = tempfile::NamedTempFile::new_in(&directory)?;
        temp.write_all(b"complete")?;
        let mut directories = vec![];
        replace_with_sync(temp, &destination, &NoopTrace, |path| {
            directories.push(path.to_owned());
            sync_directory(path)
        })?;
        assert_eq!(directories, vec![directory]);
        Ok(())
    }
    #[test]
    fn directory_provision_refuses_absolute_parent_and_absent_anchors() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        assert!(Directory::prepare(root.path(), root.path()).is_err());
        assert!(Directory::prepare(root.path(), Path::new("../escape")).is_err());
        assert!(Directory::prepare(&root.path().join("missing"), Path::new("child")).is_err());
        assert!(!root.path().join("missing").exists());
        Ok(())
    }
    #[cfg(unix)]
    #[test]
    fn symlinks_cannot_escape_anchor_and_in_anchor_alias_names_are_synced() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        symlink(outside.path(), root.path().join("escape"))?;
        assert!(Directory::prepare(root.path(), Path::new("escape/child")).is_err());
        assert!(!outside.path().join("child").exists());
        std::fs::create_dir(root.path().join("aliases"))?;
        std::fs::create_dir(root.path().join("target"))?;
        symlink(root.path().join("target"), root.path().join("aliases/link"))?;
        let directory = Directory::prepare(root.path(), Path::new("aliases/link/child"))?;
        let mut synced = std::collections::BTreeSet::new();
        directory.sync_with(|path| {
            synced.insert(path.to_owned());
            Ok(())
        })?;
        let root = std::fs::canonicalize(root.path())?;
        assert_eq!(
            synced,
            std::collections::BTreeSet::from([
                root.join("target/child"),
                root.join("target"),
                root.join("aliases"),
                root
            ])
        );
        Ok(())
    }
    #[cfg(windows)]
    #[test]
    fn reader_without_delete_sharing_preserves_old_image_until_closed() -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_READ, FILE_SHARE_WRITE};

        let directory = tempfile::tempdir()?;
        let destination = directory.path().join("session");
        std::fs::write(&destination, b"old")?;
        let install = || {
            let mut temp = tempfile::NamedTempFile::new_in(directory.path())?;
            temp.write_all(b"new")?;
            replace(temp, &destination)
        };
        let reader = File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(&destination)?;
        let Err(error) = install() else {
            panic!("replaced a file whose reader prohibited deletion");
        };
        assert!(error.to_string().contains("MoveFileExW"), "{error}");
        assert!(
            error
                .to_string()
                .contains("replacement through the file handle"),
            "{error}"
        );
        assert_eq!(std::fs::read(&destination)?, b"old");
        drop(reader);
        install()?;
        assert_eq!(std::fs::read(&destination)?, b"new");
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn committed_checkpoint_is_not_marked_temporary() -> io::Result<()> {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_TEMPORARY;
        let root = tempfile::tempdir()?;
        let path = root.path().join("checkpoint.json");
        let mut temp = tempfile::NamedTempFile::new_in(root.path())?;
        temp.write_all(b"complete")?;
        assert_ne!(
            temp.as_file().metadata()?.file_attributes() & FILE_ATTRIBUTE_TEMPORARY,
            0
        );
        replace(temp, &path)?;
        assert_eq!(
            std::fs::metadata(&path)?.file_attributes() & FILE_ATTRIBUTE_TEMPORARY,
            0
        );
        Ok(())
    }
}
