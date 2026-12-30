//! Filesystem boundary for one checkpoint authority and one-time JSONL import.
pub use super::state::ExistingSession;
use super::{
    core::{Backend, Mode, Repository},
    envelope::{self, Header},
    error::{CodecError, RepositoryError},
    file_codec::{self, Position},
    profile::{Format, Profile, SourceCleanup},
    state::State,
};
use crate::{
    durable_file::{self, Directory, IoTrace},
    protocol::Error,
    store::Lease,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    ops::ControlFlow,
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

/// Filesystem operation seam for native storage and session relocation.
/// Production code uses the zero-sized [`NativeFs`]; tests inject fault or trace decorators.
pub trait FsOps: Send + Sync + 'static {
    fn before_certify(&self) -> io::Result<()> {
        Ok(())
    }
    fn append(&self, file: &mut File, bytes: &[u8]) -> io::Result<()>;
    fn replace(&self, temp: tempfile::NamedTempFile, destination: &Path) -> io::Result<()>;
    fn sync_file_and_name(&self, path: &Path) -> io::Result<()>;
    fn sync_removed_name(&self, path: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn record_file_bytes(&self, _bytes: usize) {}
}

/// Zero-sized production filesystem implementation.
#[derive(Clone, Copy, Debug, Default)]
pub struct NativeFs;

impl FsOps for NativeFs {
    fn append(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        durable_file::append(file, bytes)
    }
    fn replace(&self, temp: tempfile::NamedTempFile, destination: &Path) -> io::Result<()> {
        durable_file::replace(temp, destination)
    }
    fn sync_file_and_name(&self, path: &Path) -> io::Result<()> {
        durable_file::sync_file_and_name(path)
    }
    fn sync_removed_name(&self, path: &Path) -> io::Result<()> {
        durable_file::sync_removed_name(path)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }
}

impl<T: FsOps> FsOps for Arc<T> {
    fn before_certify(&self) -> io::Result<()> {
        (**self).before_certify()
    }
    fn append(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        (**self).append(file, bytes)
    }
    fn replace(&self, temp: tempfile::NamedTempFile, destination: &Path) -> io::Result<()> {
        (**self).replace(temp, destination)
    }
    fn sync_file_and_name(&self, path: &Path) -> io::Result<()> {
        (**self).sync_file_and_name(path)
    }
    fn sync_removed_name(&self, path: &Path) -> io::Result<()> {
        (**self).sync_removed_name(path)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        (**self).remove_file(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        (**self).rename(from, to)
    }
    fn record_file_bytes(&self, bytes: usize) {
        (**self).record_file_bytes(bytes)
    }
}

/// [`FsOps`] decorator that forwards durable I/O events to an [`IoTrace`].
pub struct TracingFs<T> {
    pub trace: T,
    file_bytes: std::sync::atomic::AtomicU64,
}

impl<T> TracingFs<T> {
    pub fn new(trace: T) -> Self {
        Self {
            trace,
            file_bytes: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<T: IoTrace + 'static> FsOps for TracingFs<T> {
    fn append(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        durable_file::append_with_trace(file, bytes, &self.trace)
    }
    fn replace(&self, temp: tempfile::NamedTempFile, destination: &Path) -> io::Result<()> {
        durable_file::replace_with_trace(temp, destination, &self.trace)
    }
    fn sync_file_and_name(&self, path: &Path) -> io::Result<()> {
        durable_file::sync_file_and_name_with_trace(path, &self.trace)
    }
    fn sync_removed_name(&self, path: &Path) -> io::Result<()> {
        durable_file::sync_removed_name_with_trace(path, &self.trace)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }
    fn record_file_bytes(&self, bytes: usize) {
        self.file_bytes.fetch_add(
            u64::try_from(bytes).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}
/// Classification only, under the identity lease. A failed path check retains
/// the source without a diagnostic; this is not hostile-path exclusion.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SourceRemoval {
    /// The caller could not establish an owned source location. Import may
    /// proceed, but cleanup has no authority over this file.
    Keep,
    AnyImportedSource,
    WithinSessionsRoot(PathBuf),
}
impl SourceRemoval {
    fn permits(&self, source: &Path) -> bool {
        if matches!(self, Self::Keep) {
            return false;
        }
        let Self::WithinSessionsRoot(root) = self else {
            return true;
        };
        let parent = source
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let Ok(root) = fs::canonicalize(root) else {
            return false;
        };
        let Ok(parent) = fs::canonicalize(parent) else {
            return false;
        };
        let Ok(metadata) = fs::symlink_metadata(source) else {
            return false;
        };
        if !parent.starts_with(&root) || !metadata.file_type().is_file() {
            return false;
        }
        fs::canonicalize(source).is_ok_and(|path| path.starts_with(root))
    }
}
/// A selected source is a volatile input to this open, never image metadata.
pub struct SelectedSource {
    pub path: PathBuf,
    pub removal: SourceRemoval,
    /// Refuse an existing canonical name before decoding/certifying it. Used
    /// when the caller explicitly requests importing this particular source.
    pub require_import: bool,
}

/// Classification made under the identity lease. Refusal releases that lease;
/// callers must never use the observation to authorize a later write.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    #[error("session already exists: {0:?}")]
    Exists(ExistingSession),
    #[error(transparent)]
    Failure(#[from] Error),
}

/// Classified under the same identity lease as the open. An error releases
/// that lease; it is an observation, not authority for a subsequent write.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    #[error(transparent)]
    InvalidImage(Error),
    #[error(transparent)]
    Failure(#[from] Error),
}
impl From<OpenError> for Error {
    fn from(error: OpenError) -> Self {
        match error {
            OpenError::InvalidImage(error) | OpenError::Failure(error) => error,
        }
    }
}

/// Exclusive local identity lease without loading, importing, recovering or
/// cleaning a session. Taking it may provision directories and a lock file.
/// Source observations use borrowed paths; dropping the handle releases it.
/// This is local exclusion, not a transaction across two locations.
pub struct LeasedLocation {
    identity: String,
    sessions: PathBuf,
    image: PathBuf,
    lease: Lease,
}

#[path = "native_move.rs"]
mod relocation;
pub use relocation::{move_locations, move_locations_with_fs, MoveError, MoveOutcome};

impl LeasedLocation {
    pub fn sessions_path(&self) -> &Path {
        &self.sessions
    }

    pub fn image_path(&self) -> &Path {
        &self.image
    }

    /// Consume the existing lease into a create-only repository. Classification
    /// reads the destination without import or cleanup; an existing image or
    /// legacy source refuses. The caller does not reacquire the identity lock.
    /// Source-policy validation happens here, after acquisition has already
    /// provisioned directories and the lock file. Ordinary open/create checks
    /// that policy before acquisition, as before.
    pub fn open_for_create(
        self,
        profile: Arc<dyn Profile>,
        source: Option<SelectedSource>,
    ) -> Result<Repository, CreateError> {
        self.open_for_create_with_fs(profile, source, NativeFs)
    }

    /// Consume the existing lease into a create-only repository backed by `fs`.
    pub fn open_for_create_with_fs<F: FsOps>(
        self,
        profile: Arc<dyn Profile>,
        mut source: Option<SelectedSource>,
        fs: F,
    ) -> Result<Repository, CreateError> {
        if let Some(source) = &mut source {
            source.require_import = false;
        }
        let (state, native) = self.read_for_create(profile.as_ref(), source, fs)?;
        Ok(Repository::open(state, Box::new(native), profile))
    }

    /// Install a complete live prefix without encoding, recovery or cleanup.
    /// The caller's collision path is only an observation, never permission
    /// to remove a source. An existing identity always refuses under this lease.
    /// A lost write reply may leave a complete image while returning an error.
    pub fn install_prefix(
        self,
        profile: Arc<dyn Profile>,
        legacy_collision: Option<PathBuf>,
        bytes: &[u8],
    ) -> Result<(), CreateError> {
        self.install_prefix_with_fs(profile, legacy_collision, bytes, NativeFs)
    }

    /// Install a complete live prefix using `fs`.
    pub fn install_prefix_with_fs<F: FsOps>(
        self,
        profile: Arc<dyn Profile>,
        legacy_collision: Option<PathBuf>,
        bytes: &[u8],
        fs: F,
    ) -> Result<(), CreateError> {
        let decoded = file_codec::decode(bytes, profile.as_ref()).map_err(Error::from)?;
        validate_install(decoded, bytes.len(), &self.identity, profile.as_ref())?;
        let source = legacy_collision.map(|path| SelectedSource {
            path,
            removal: SourceRemoval::Keep,
            require_import: false,
        });
        let (_, mut native) = self.read_for_create(profile.as_ref(), source, fs)?;
        native.commit(bytes).map_err(Error::from)?;
        Ok(())
    }

    /// Install from a staged file without retaining expanded raw bytes. Copy
    /// first, then validate the private destination copy, so a caller changing
    /// its source cannot create a validation/copy gap. No source path is used.
    pub fn install_prefix_file(
        self,
        profile: Arc<dyn Profile>,
        legacy_collision: Option<PathBuf>,
        source: File,
    ) -> Result<(), CreateError> {
        self.install_prefix_file_with_fs(profile, legacy_collision, source, NativeFs)
    }

    /// Install from a staged file using `fs`.
    pub fn install_prefix_file_with_fs<F: FsOps>(
        self,
        profile: Arc<dyn Profile>,
        legacy_collision: Option<PathBuf>,
        mut source: File,
        fs: F,
    ) -> Result<(), CreateError> {
        use std::io::Seek;
        let length = source.metadata().map_err(storage)?.len();
        let expected = usize::try_from(length)
            .map_err(|_| Error::Operation("installation length overflow".into()))?;
        let parent = self
            .image
            .parent()
            .ok_or_else(|| Error::Operation("session path has no parent".into()))?;
        let mut temporary = private_temp(parent, &temp_prefix(&self.identity)).map_err(storage)?;
        source.rewind().map_err(storage)?;
        let copied = io::copy(&mut (&mut source).take(length), &mut temporary).map_err(storage)?;
        if copied != length {
            return Err(Error::Operation("installation source became shorter".into()).into());
        }
        drop(source);
        let decoded = file_codec::decode_reader(temporary.as_file_mut(), profile.as_ref())
            .map_err(Error::from)?;
        validate_install(decoded, expected, &self.identity, profile.as_ref())?;
        let source = legacy_collision.map(|path| SelectedSource {
            path,
            removal: SourceRemoval::Keep,
            require_import: false,
        });
        let (_, native) = self.read_for_create(profile.as_ref(), source, fs)?;
        native.fs.record_file_bytes(expected);
        native
            .fs
            .replace(temporary, &native.image)
            .map_err(|error| RepositoryError::io(&native.image, error))
            .map_err(Error::from)?;
        Ok(())
    }

    fn read_for_create<F: FsOps>(
        self,
        profile: &dyn Profile,
        source: Option<SelectedSource>,
        fs: F,
    ) -> Result<(State, Native<F>), CreateError> {
        let (state, native) = self.read(profile, source, ReadMode::Observe, fs)?;
        if let Some(existing) = state.existing_session()? {
            return Err(CreateError::Exists(existing));
        }
        Ok((state, native))
    }

    fn open_unimported<F: FsOps>(
        self,
        profile: Arc<dyn Profile>,
        source: Option<SelectedSource>,
        fs: F,
    ) -> Result<Repository, Error> {
        let (state, native) = self.read(profile.as_ref(), source, ReadMode::Open, fs)?;
        Ok(Repository::open(state, Box::new(native), profile))
    }

    fn read<F: FsOps>(
        self,
        profile: &dyn Profile,
        source: Option<SelectedSource>,
        mode: ReadMode,
        fs: F,
    ) -> Result<(State, Native<F>), Error> {
        check_source_policy(source.as_ref(), profile)?;
        let Self {
            identity,
            sessions,
            image,
            lease,
        } = self;
        let source = source.unwrap_or_else(|| SelectedSource {
            path: sessions.join(format!("{identity}.jsonl")),
            removal: if profile.source_cleanup() == SourceCleanup::ImportCallOnly {
                SourceRemoval::WithinSessionsRoot(sessions)
            } else {
                SourceRemoval::AnyImportedSource
            },
            require_import: false,
        });
        if source.require_import && image.try_exists().map_err(storage)? {
            return Err(Error::Conflict);
        }
        let require_import = source.require_import;
        let mut native = Native {
            format: profile.format(),
            source_cleanup: profile.source_cleanup(),
            image,
            source: source.path,
            source_removal: source.removal,
            temp_prefix: temp_prefix(&identity),
            _lease: lease,
            position: None,
            append_file: None,
            fs,
        };
        let state = native.read_state(&identity, profile, mode)?;
        if require_import && state.mode == Mode::Absent {
            return Err(Error::Operation(
                "selected legacy source is empty or missing".into(),
            ));
        }
        Ok((state, native))
    }
}

/// Acquire the same nonblocking identity lease used by normal opens, without
/// inspecting session bytes. The caller's anchor must already exist.
pub fn acquire_location(
    anchor: &Path,
    relative: &Path,
    identity: &str,
) -> Result<LeasedLocation, Error> {
    acquire_location_with_sync(anchor, relative, identity, |directory| directory.sync())
}

fn acquire_location_with_sync(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    sync: impl FnOnce(&Directory) -> io::Result<()>,
) -> Result<LeasedLocation, Error> {
    check_identity(identity)?;
    let images = Directory::prepare(anchor, &relative.join(".runtime")).map_err(storage)?;
    let sessions = images
        .name_parent()
        .ok_or_else(|| Error::Storage("missing parent of .runtime".into()))?
        .to_owned();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(images.path().join(format!("{identity}.lock")))
        .map_err(storage)?;
    let lease = Lease::acquire(lock)?;
    // The image chain includes the session directory even when `.runtime` is an alias.
    sync(&images).map_err(storage)?;
    Ok(LeasedLocation {
        identity: identity.into(),
        sessions,
        image: images.path().join(format!("{identity}.session")),
        lease,
    })
}

fn check_source_policy(
    source: Option<&SelectedSource>,
    profile: &dyn Profile,
) -> Result<(), Error> {
    if source.is_some() && profile.source_cleanup() != SourceCleanup::ImportCallOnly {
        return Err(Error::Operation(
            "caller-selected sources require import-call-only cleanup".into(),
        ));
    }
    Ok(())
}

struct Native<F: FsOps = NativeFs> {
    image: PathBuf,
    format: Format,
    source: PathBuf,
    source_cleanup: SourceCleanup,
    source_removal: SourceRemoval,
    temp_prefix: String,
    _lease: Lease,
    position: Option<Position>,
    append_file: Option<File>,
    fs: F,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    /// Classification only: no truncation, certification sync or append
    /// position. Only an Absent observation may become a Repository.
    Observe,
    Open,
    Reload,
}

/// Open/import for use. A read of a transcript does not open an execution Runtime.
pub fn open(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
) -> Result<Repository, Error> {
    open_with_fs(anchor, relative, identity, profile, NativeFs)
}

/// Open/import using an injected [`FsOps`] implementation.
pub fn open_with_fs<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    fs: F,
) -> Result<Repository, Error> {
    finish_open(open_unimported_with_fs(
        anchor, relative, identity, profile, fs,
    )?)
    .map_err(Error::from)
}

/// Set before finish_open so a legacy import uses the deterministic test clock.
#[cfg(any(test, feature = "test-support"))]
pub fn open_with_test_clock(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    clock: Arc<dyn super::Clock>,
) -> Result<Repository, Error> {
    open_with_test_clock_and_fs(anchor, relative, identity, profile, clock, NativeFs)
}

/// Set before finish_open so a legacy import uses the deterministic test clock and `fs`.
#[cfg(any(test, feature = "test-support"))]
pub fn open_with_test_clock_and_fs<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    clock: Arc<dyn super::Clock>,
    fs: F,
) -> Result<Repository, Error> {
    let repo = open_unimported_with_source_and_sync(
        anchor,
        relative,
        identity,
        profile,
        None,
        |directory| directory.sync(),
        fs,
    )?;
    repo.set_test_clock(clock)?;
    finish_open(repo).map_err(Error::from)
}

/// Open a caller-selected legacy input under the canonical identity lease.
/// Required imports refuse an existing image without certifying or changing it.
pub fn open_selected(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    source: SelectedSource,
) -> Result<Repository, OpenError> {
    open_selected_with_fs(anchor, relative, identity, profile, source, NativeFs)
}

/// Open a caller-selected legacy input using an injected [`FsOps`] implementation.
pub fn open_selected_with_fs<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    source: SelectedSource,
    fs: F,
) -> Result<Repository, OpenError> {
    finish_open(open_unimported_with_source_and_sync(
        anchor,
        relative,
        identity,
        profile,
        Some(source),
        |directory| directory.sync(),
        fs,
    )?)
}
fn finish_open(repo: Repository) -> Result<Repository, OpenError> {
    match repo.mode()? {
        Mode::Legacy => repo.import()?,
        Mode::Ready | Mode::Deleted => repo.cleanup_on_open()?,
        Mode::InvalidImage => {
            repo.snapshot().map_err(OpenError::InvalidImage)?;
        }
        Mode::Absent => {}
        Mode::Fenced => return Err(storage("session open fenced").into()),
    }
    Ok(repo)
}
/// Only authenticated explicit Delete uses this entry point. Unreadable history
/// stays unreadable; the repository can install an audit-unavailable tombstone.
pub fn open_for_delete(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
) -> Result<Repository, Error> {
    open_unimported(anchor, relative, identity, profile)
}
/// Open for explicit Delete using an injected [`FsOps`] implementation.
pub fn open_for_delete_with_fs<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    fs: F,
) -> Result<Repository, Error> {
    open_unimported_with_fs(anchor, relative, identity, profile, fs)
}
/// Reserve a new identity without migrating or erasing an existing session. The
/// returned repository keeps the native lease until the caller commits Create.
pub fn open_for_create(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
) -> Result<Repository, Error> {
    open_for_create_with_fs(anchor, relative, identity, profile, NativeFs)
}
/// Reserve a new identity using an injected [`FsOps`] implementation.
pub fn open_for_create_with_fs<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    fs: F,
) -> Result<Repository, Error> {
    reserve_new(anchor, relative, identity, profile, None, fs).map_err(|error| match error {
        CreateError::Exists(_) => Error::Conflict,
        CreateError::Failure(error) => error,
    })
}
/// Reserve an identity while classifying a discovered legacy source under its
/// lease. No import or cleanup occurs. This is a Create request, so
/// `require_import` is ignored: an empty/missing source still permits Create.
/// Discovery must supply the source; this does not search for other filenames.
pub fn open_selected_for_create(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    mut source: SelectedSource,
) -> Result<Repository, CreateError> {
    source.require_import = false;
    reserve_new(anchor, relative, identity, profile, Some(source), NativeFs)
}
fn reserve_new<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    source: Option<SelectedSource>,
    fs: F,
) -> Result<Repository, CreateError> {
    check_source_policy(source.as_ref(), profile.as_ref())?;
    acquire_location(anchor, relative, identity)?.open_for_create_with_fs(profile, source, fs)
}
fn open_unimported(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
) -> Result<Repository, Error> {
    open_unimported_with_fs(anchor, relative, identity, profile, NativeFs)
}
fn open_unimported_with_fs<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    fs: F,
) -> Result<Repository, Error> {
    open_unimported_with_source_and_sync(
        anchor,
        relative,
        identity,
        profile,
        None,
        |directory| directory.sync(),
        fs,
    )
}
#[cfg(test)]
fn open_unimported_with_sync(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    sync: impl FnMut(&Directory) -> io::Result<()>,
) -> Result<Repository, Error> {
    open_unimported_with_source_and_sync(anchor, relative, identity, profile, None, sync, NativeFs)
}
fn open_unimported_with_source_and_sync<F: FsOps>(
    anchor: &Path,
    relative: &Path,
    identity: &str,
    profile: Arc<dyn Profile>,
    source: Option<SelectedSource>,
    sync: impl FnMut(&Directory) -> io::Result<()>,
    fs: F,
) -> Result<Repository, Error> {
    // Retry-at-open is sound only for one fixed source. Check before touching
    // any file, on both ordinary selected opens and selected Create requests.
    check_source_policy(source.as_ref(), profile.as_ref())?;
    acquire_location_with_sync(anchor, relative, identity, sync)?
        .open_unimported(profile, source, fs)
}

impl<F: FsOps> Backend for Native<F> {
    fn reload(&mut self, identity: &str, profile: &dyn Profile) -> Result<State, RepositoryError> {
        self.read_state(identity, profile, ReadMode::Reload)
            .map_err(|error| RepositoryError::Storage(error.to_string()))
    }
    fn commit(&mut self, bytes: &[u8]) -> Result<(), RepositoryError> {
        // A Windows replace cannot retain this handle. A failed rename must
        // never let a later append write through the old inode either.
        self.append_file = None;
        self.position = None;
        let header = envelope::read_header(bytes, &self.format)?;
        replace(&self.fs, &self.image, bytes, &self.temp_prefix)?;
        self.position = Some(Position {
            revision: header.revision,
            snapshot_bytes: bytes.len(),
            valid_bytes: bytes.len(),
        });
        Ok(())
    }
    fn commit_snapshot(
        &mut self,
        image: &envelope::Envelope,
        profile: &dyn Profile,
        count: super::footer::FooterCount,
    ) -> Result<(), file_codec::SnapshotError> {
        use file_codec::SnapshotError;
        let header = file_codec::snapshot_header(image, profile).map_err(SnapshotError::Encode)?;
        let staged = replacement_temp(&self.image, &self.temp_prefix)
            .map_err(SnapshotError::Storage)
            .and_then(|mut tmp| {
                let len =
                    file_codec::stream_snapshot(tmp.as_file_mut(), &header, image, profile, count)
                        .map_err(|error| match error {
                            SnapshotError::Storage(e) => SnapshotError::Storage(
                                RepositoryError::path_message(&self.image, e.to_string()),
                            ),
                            other => other,
                        })?;
                Ok((tmp, len))
            });
        // Keep the certified predecessor only on an encoding error.
        if let Err(error @ SnapshotError::Encode(_)) = staged {
            return Err(error);
        }
        self.append_file = None;
        self.position = None;
        let (tmp, len) = staged?;
        self.fs.record_file_bytes(len);
        self.fs
            .replace(tmp, &self.image)
            .map_err(|e| SnapshotError::Storage(RepositoryError::io(&self.image, e)))?;
        self.position = Some(Position {
            revision: image.revision,
            snapshot_bytes: len,
            valid_bytes: len,
        });
        Ok(())
    }
    fn imported_host(&self, profile: &dyn Profile) -> Option<crate::host_value::HostValue> {
        file_codec::imported_host(File::open(&self.image).ok()?, profile).ok()
    }
    fn position(&self) -> Option<Position> {
        self.position
    }
    fn append(&mut self, expected: Position, bytes: &[u8]) -> Result<(), RepositoryError> {
        let result = self.append_bytes(expected, bytes);
        if result.is_err() {
            self.append_file = None;
            self.position = None;
        }
        result
    }
    fn source_removal_allowed(&self) -> bool {
        self.source_removal.permits(&self.source)
    }
    fn clean_source(&mut self) -> Result<(), RepositoryError> {
        cleanup_source(
            &self.fs,
            &self.source,
            &self.temp_prefix,
            self.source_cleanup,
        )
    }
    fn clean_temps(&mut self) -> Result<(), RepositoryError> {
        // Snapshot before creating empty replacement temporaries; never sweep
        // another identity, or repeatedly visit our own cleanup replacements.
        for path in self.temporary_paths()? {
            empty_then_unlink(&self.fs, &path, &self.temp_prefix)?;
        }
        Ok(())
    }
}
impl<F: FsOps> Native<F> {
    fn read_state(
        &mut self,
        identity: &str,
        profile: &dyn Profile,
        mode: ReadMode,
    ) -> Result<State, Error> {
        self.append_file = None;
        self.position = None;
        let image: Result<Option<envelope::Envelope>, RepositoryError> =
            match File::open(&self.image) {
                Ok(file) => match file_codec::decode_file(&file, profile) {
                    Ok(decoded) => {
                        if mode != ReadMode::Observe {
                            self.certify(
                                file,
                                decoded.position.valid_bytes,
                                decoded.torn,
                                mode == ReadMode::Reload,
                            )
                            .map_err(Error::from)?;
                            // Only a replacement can establish a current-version predecessor.
                            self.position = (!decoded.requires_replace).then_some(decoded.position);
                        }
                        Ok(Some(decoded.image))
                    }
                    Err(error) => Err(RepositoryError::Codec(error)),
                },
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(RepositoryError::io(&self.image, error)),
            };
        let source_exists = self.source.try_exists().map_err(storage)?;
        // A visible image, including an invalid one, always outranks JSONL.
        let legacy = if matches!(image, Ok(None)) {
            match read_optional(&self.source) {
                Ok(Some(bytes)) if !bytes.is_empty() => {
                    Some(profile.decode_owned_legacy_source(bytes, identity))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            }
        } else {
            None
        };
        let temps_exist = !self.temporary_paths().map_err(Error::from)?.is_empty();
        Ok(State::open(
            identity.into(),
            image,
            legacy,
            source_exists,
            temps_exist,
            profile,
        ))
    }
    fn append_bytes(&mut self, expected: Position, bytes: &[u8]) -> Result<(), RepositoryError> {
        if self.position != Some(expected) {
            return Err(RepositoryError::Storage(
                "session append has no certified predecessor".into(),
            ));
        }
        let end = expected
            .valid_bytes
            .checked_add(bytes.len())
            .ok_or_else(|| RepositoryError::Storage("session append length overflow".into()))?;
        let revision = expected
            .revision
            .checked_add(1)
            .ok_or_else(|| RepositoryError::Storage("session revision exhausted".into()))?;
        if self.append_file.is_none() {
            self.append_file = Some(
                OpenOptions::new()
                    .read(true)
                    .append(true)
                    .open(&self.image)
                    .map_err(|e| RepositoryError::io(&self.image, e))?,
            );
        }
        let file = self
            .append_file
            .as_mut()
            .ok_or_else(|| RepositoryError::Storage("session append handle unavailable".into()))?;
        if file
            .metadata()
            .map_err(|e| RepositoryError::io(&self.image, e))?
            .len()
            != expected.valid_bytes as u64
        {
            return Err(RepositoryError::Storage(
                "session file length changed outside its lease".into(),
            ));
        }
        self.fs
            .append(file, bytes)
            .map_err(|e| RepositoryError::io(&self.image, e))?;
        self.fs.record_file_bytes(bytes.len());
        self.position = Some(Position {
            revision,
            valid_bytes: end,
            ..expected
        });
        Ok(())
    }
    fn certify(
        &self,
        source: File,
        valid: usize,
        torn: bool,
        reload: bool,
    ) -> Result<(), RepositoryError> {
        self.fs
            .before_certify()
            .map_err(|e| RepositoryError::io(&self.image, e))?;
        // Existing Unix names need only a file flush and the immediate parent;
        // no second history-sized allocation or temporary file is needed.
        #[cfg(windows)]
        if reload {
            return replace_prefix(&self.fs, source, &self.image, valid, &self.temp_prefix);
        }
        #[cfg(not(windows))]
        let _ = reload;
        drop(source);
        if torn {
            OpenOptions::new()
                .write(true)
                .open(&self.image)
                .and_then(|file| file.set_len(valid as u64))
                .map_err(|e| RepositoryError::io(&self.image, e))?;
        }
        self.fs
            .sync_file_and_name(&self.image)
            .map_err(|e| RepositoryError::io(&self.image, e))
    }
    fn temporary_paths(&self) -> Result<Vec<PathBuf>, RepositoryError> {
        let mut paths = Vec::new();
        // Import-only retirement creates no source-side temporary. In
        // particular an external source directory grants no sweep authority.
        let files = if self.source_cleanup == SourceCleanup::RetryAtOpen {
            vec![&self.source, &self.image]
        } else {
            vec![&self.image]
        };
        for file in files {
            let parent = file
                .parent()
                .ok_or_else(|| RepositoryError::Storage("session path has no parent".into()))?;
            for entry in fs::read_dir(parent).map_err(|e| RepositoryError::io(parent, e))? {
                let entry = entry.map_err(|e| RepositoryError::io(parent, e))?;
                if entry.file_name().to_str().is_some_and(|name| {
                    name.starts_with(&self.temp_prefix) && name.ends_with(".tmp")
                }) {
                    paths.push(entry.path());
                }
            }
        }
        Ok(paths)
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Fault {
    Certification,
    PartialAppend,
    LostAppendAnswer,
    Unlink,
    SourceDirectorySync,
    ImportCommitBefore,
    ImportCommitAfter,
    MoveSecondRename,
    MoveSecondRenameAndRollback,
    MoveCrossDevice,
}

/// Fault-injecting [`FsOps`] decorator for tests. Faults are armed on this
/// instance only with no global or thread-local state.
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct FaultFs {
    next: std::sync::Mutex<Option<Fault>>,
    move_renames: std::sync::atomic::AtomicUsize,
    fail_rollback: std::sync::atomic::AtomicBool,
}

#[cfg(any(test, feature = "test-support"))]
impl FaultFs {
    pub fn new(fault: Fault) -> Self {
        Self {
            next: std::sync::Mutex::new(Some(fault)),
            move_renames: std::sync::atomic::AtomicUsize::new(0),
            fail_rollback: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn armed(fault: Fault) -> Arc<Self> {
        Arc::new(Self::new(fault))
    }

    pub fn arm(&self, fault: Fault) {
        *self.next.lock().unwrap_or_else(|e| e.into_inner()) = Some(fault);
    }

    fn take(&self, expected: Fault) -> bool {
        let mut slot = self.next.lock().unwrap_or_else(|e| e.into_inner());
        if *slot == Some(expected) {
            *slot = None;
            true
        } else {
            false
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl FsOps for FaultFs {
    fn before_certify(&self) -> io::Result<()> {
        if self.take(Fault::Certification) {
            return Err(io::Error::other("injected session certification failure"));
        }
        Ok(())
    }
    fn append(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        if self.take(Fault::PartialAppend) {
            file.write_all(&bytes[..bytes.len() / 2])?;
            return Err(io::Error::other("injected partial append failure"));
        }
        NativeFs.append(file, bytes)?;
        if self.take(Fault::LostAppendAnswer) {
            return Err(io::Error::other("injected lost append answer"));
        }
        Ok(())
    }
    fn replace(&self, temp: tempfile::NamedTempFile, destination: &Path) -> io::Result<()> {
        if self.take(Fault::ImportCommitBefore) {
            return Err(io::Error::other("injected import error before replacement"));
        }
        NativeFs.replace(temp, destination)?;
        if self.take(Fault::ImportCommitAfter) {
            return Err(io::Error::other("injected import error after replacement"));
        }
        Ok(())
    }
    fn sync_file_and_name(&self, path: &Path) -> io::Result<()> {
        NativeFs.sync_file_and_name(path)
    }
    fn sync_removed_name(&self, path: &Path) -> io::Result<()> {
        if self.take(Fault::SourceDirectorySync) {
            return Err(io::Error::other("injected source directory sync failure"));
        }
        NativeFs.sync_removed_name(path)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        if self.take(Fault::Unlink) {
            return Err(io::Error::other("injected unlink failure"));
        }
        NativeFs.remove_file(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        use std::sync::atomic::Ordering;
        if self.fail_rollback.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("injected rollback failure"));
        }
        let step = self.move_renames.fetch_add(1, Ordering::SeqCst);
        if step == 0 && self.take(Fault::MoveCrossDevice) {
            return Err(io::Error::from(io::ErrorKind::CrossesDevices));
        }
        if step == 1 {
            if self.take(Fault::MoveSecondRenameAndRollback) {
                self.fail_rollback.store(true, Ordering::SeqCst);
                return Err(io::Error::other("injected second rename failure"));
            }
            if self.take(Fault::MoveSecondRename) {
                return Err(io::Error::other("injected second rename failure"));
            }
        }
        NativeFs.rename(from, to)
    }
}

fn cleanup_source(
    fs: &impl FsOps,
    path: &Path,
    prefix: &str,
    policy: SourceCleanup,
) -> Result<(), RepositoryError> {
    match policy {
        SourceCleanup::RetryAtOpen => empty_then_unlink(fs, path, prefix),
        SourceCleanup::ImportCallOnly => {
            match fs.remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(RepositoryError::io(path, error)),
            }
            fs.sync_removed_name(path)
                .map_err(|error| RepositoryError::io(path, error))
        }
    }
}
fn empty_then_unlink(fs: &impl FsOps, path: &Path, prefix: &str) -> Result<(), RepositoryError> {
    if path
        .try_exists()
        .map_err(|e| RepositoryError::io(path, e))?
    {
        replace(fs, path, &[], prefix)?;
        // Durable empty bytes already discharged payload erasure. A lost unlink
        // can leave an empty name, which has the same meaning as absence.
        let _ = fs.remove_file(path);
    }
    Ok(())
}

fn validate_install(
    decoded: file_codec::Decoded,
    expected: usize,
    identity: &str,
    profile: &dyn Profile,
) -> Result<(), Error> {
    if decoded.torn || decoded.position.valid_bytes != expected {
        return Err(Error::Operation(
            "installation requires a complete prefix".into(),
        ));
    }
    if decoded.image.identity != identity {
        return Err(Error::Operation(
            "installation identity differs from destination".into(),
        ));
    }
    let envelope::Body::Live(live) = &decoded.image.body else {
        return Err(Error::Operation(
            "installation requires a live image".into(),
        ));
    };
    profile
        .validate_checkpoint(&live.checkpoint, identity)
        .map_err(Error::Operation)?;
    profile
        .validate_commit(None, &live.checkpoint, identity)
        .map_err(Error::Operation)
}

fn private_temp(parent: &Path, prefix: &str) -> io::Result<tempfile::NamedTempFile> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix).suffix(".tmp");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o600));
    }
    builder.tempfile_in(parent)
}

fn replacement_temp(
    destination: &Path,
    prefix: &str,
) -> Result<tempfile::NamedTempFile, RepositoryError> {
    let parent = destination
        .parent()
        .ok_or_else(|| RepositoryError::Storage("session path has no parent".into()))?;
    tempfile::Builder::new()
        .prefix(prefix)
        .suffix(".tmp")
        .tempfile_in(parent)
        .map_err(|e| RepositoryError::io(destination, e))
}

fn replace(
    fs: &impl FsOps,
    destination: &Path,
    bytes: &[u8],
    prefix: &str,
) -> Result<(), RepositoryError> {
    let mut tmp = replacement_temp(destination, prefix)?;
    tmp.write_all(bytes)
        .map_err(|e| RepositoryError::io(destination, e))?;
    fs.record_file_bytes(bytes.len());
    fs.replace(tmp, destination)
        .map_err(|e| RepositoryError::io(destination, e))
}
// Windows reload preserves its existing replacement certification, using the
// same leased handle instead of retaining the complete raw image in memory.
#[cfg(any(windows, test))]
fn replace_prefix(
    fs: &impl FsOps,
    mut source: File,
    destination: &Path,
    valid: usize,
    prefix: &str,
) -> Result<(), RepositoryError> {
    use std::io::Seek;
    let parent = destination
        .parent()
        .ok_or_else(|| RepositoryError::Storage("session path has no parent".into()))?;
    let mut tmp = tempfile::Builder::new()
        .prefix(prefix)
        .suffix(".tmp")
        .tempfile_in(parent)
        .map_err(|e| RepositoryError::io(destination, e))?;
    source
        .rewind()
        .map_err(|e| RepositoryError::io(destination, e))?;
    let length = u64::try_from(valid)
        .map_err(|_| RepositoryError::Storage("certified prefix length overflow".into()))?;
    let copied = io::copy(&mut (&mut source).take(length), &mut tmp)
        .map_err(|e| RepositoryError::io(destination, e))?;
    if copied != length {
        return Err(RepositoryError::Storage(
            "session certification source became shorter".into(),
        ));
    }
    drop(source);
    fs.record_file_bytes(valid);
    fs.replace(tmp, destination)
        .map_err(|e| RepositoryError::io(destination, e))
}
fn path_error(path: &Path, error: impl std::fmt::Display) -> String {
    format!("{}: {error}", path.display())
}
fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, RepositoryError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(RepositoryError::io(path, e)),
    }
}
/// Validate before resolving either checkpoint names or per-session resources.
/// The metadata directory can never be a user session's working/upload directory.
pub fn check_identity(identity: &str) -> Result<(), Error> {
    if identity.is_empty()
        || identity == "."
        || identity == ".."
        || !identity
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(Error::Operation("invalid session storage identity".into()));
    }
    if identity
        .trim_end_matches('.')
        .eq_ignore_ascii_case(".runtime")
    {
        return Err(Error::Operation(
            "session identity names the runtime directory".into(),
        ));
    }
    #[cfg(windows)]
    {
        let upper = identity
            .split('.')
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        let device = matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || ["COM", "LPT"].iter().any(|prefix| {
                upper.strip_prefix(prefix).is_some_and(|suffix| {
                    suffix.len() == 1 && matches!(suffix.as_bytes()[0], b'1'..=b'9')
                })
            });
        if device {
            return Err(Error::Operation(
                "session identity names a Windows device".into(),
            ));
        }
    }
    Ok(())
}

fn temp_prefix(identity: &str) -> String {
    // Fixed length even for a long existing client-minted ID. The stable lock
    // file retains the identity if a first image commit crashes before rename.
    format!(".agent-runtime-{:x}-", Sha256::digest(identity.as_bytes()))
}

/// One bounded canonical observation. A header error still owns its name and
/// shadows legacy files. Neither the header nor the footer validates the body.
#[derive(Debug)]
pub struct ImageObservation {
    pub identity: String,
    pub header: Result<(Header, ListTime), RepositoryError>,
    /// A checked footer hint, still subject to the caller's count-rule check.
    pub count: Option<super::footer::FooterCount>,
    /// Selection uses filesystem time, observed by path after the header read.
    /// This is not an atomic snapshot with the header or its advisory time.
    pub modified: Option<SystemTime>,
}

/// Sorted, unique canonical names, with at most one decoded header alive in
/// this reader. The directory handle is closed before any callback. Break
/// prevents the next header read; name enumeration has already completed.
/// Row errors are observations; a directory-entry error fails the scan.
pub fn visit_images<B>(
    sessions: &Path,
    format: &Format,
    visit: impl FnMut(ImageObservation) -> ControlFlow<B>,
) -> Result<ControlFlow<B>, Error> {
    let entries = match fs::read_dir(sessions.join(".runtime")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ControlFlow::Continue(())),
        Err(e) => return Err(storage(e)),
    };
    let mut names = Vec::new();
    for entry in entries {
        let path = entry.map_err(storage)?.path();
        if path.extension().is_none_or(|ext| ext != "session") {
            continue;
        }
        if let Some(identity) = path.file_stem().and_then(|name| name.to_str()) {
            names.push(identity.to_owned());
        }
    }
    Ok(visit_image_names(sessions, format, names, visit))
}

fn visit_image_names<B>(
    sessions: &Path,
    format: &Format,
    mut names: Vec<String>,
    mut visit: impl FnMut(ImageObservation) -> ControlFlow<B>,
) -> ControlFlow<B> {
    names.sort_unstable();
    names.dedup();
    for identity in names {
        let path = sessions
            .join(".runtime")
            .join(format!("{identity}.session"));
        let header = check_identity(&identity)
            .map_err(|e| RepositoryError::Other(e.to_string()))
            .and_then(|()| read_header_time(&path, &identity, format));
        let (header, count) = match header {
            Ok((header, time, count)) => (Ok((header, time)), count),
            Err(error) => (Err(error), None),
        };
        let modified = fs::metadata(&path).and_then(|m| m.modified()).ok();
        visit(ImageObservation {
            identity,
            header,
            count,
            modified,
        })?;
    }
    ControlFlow::Continue(())
}
fn read_checked_header(
    reader: impl Read,
    identity: &str,
    format: &Format,
) -> Result<Header, CodecError> {
    let header = envelope::read_header(reader, format)?;
    if header.identity != identity {
        return Err(CodecError::Format(
            "session header identity mismatch".into(),
        ));
    }
    Ok(header)
}
fn read_header_time(
    path: &Path,
    identity: &str,
    format: &Format,
) -> Result<(Header, ListTime, Option<super::footer::FooterCount>), RepositoryError> {
    let mut file = File::open(path).map_err(|e| RepositoryError::io(path, e))?;
    let (header, footer) = read_header_footer(&mut file, identity, format)?;
    let time = if let Some(footer) = footer {
        ListTime::Footer(footer.changed_secs)
    } else {
        file.metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(ListTime::Unavailable, |elapsed| {
                ListTime::File(elapsed.as_secs())
            })
    };
    Ok((header, time, footer.map(|footer| footer.count)))
}
// Keep the read/seek observation separate from the same-handle fallback. Tests
// interleave real file writes through a Read+Seek wrapper at these I/O points.
/// Bounded same-handle list/summary observation. Start at byte zero. The
/// footer is advisory and may be absent during an append; this never opens a
/// repository or validates executable content. Provisional until L3 audit.
pub fn read_header_footer(
    file: &mut (impl Read + std::io::Seek),
    identity: &str,
    format: &Format,
) -> Result<(Header, Option<super::footer::Footer>), CodecError> {
    use std::io::SeekFrom;
    let header = read_checked_header(&mut *file, identity, format)?;
    let footer = (|| {
        let offset = file
            .seek(SeekFrom::End(-(super::footer::SIZE as i64)))
            .ok()?;
        let mut bytes = [0; super::footer::SIZE];
        file.read_exact(&mut bytes).ok()?;
        super::footer::decode(
            &bytes,
            &header,
            offset.checked_add(super::footer::SIZE as u64)?,
        )
    })();
    Ok((header, footer))
}
/// Provenance is observable so consumers/tests distinguish fallback from a
/// checked hint. No creation-time policy belongs in this shared reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ListTime {
    Footer(u64),
    File(u64),
    Unavailable,
}
/// One display projection or row error. A tombstone/empty legacy header has
/// no display. Legacy rows have no advisory time; their header is authoritative.
#[derive(Debug)]
pub struct ListObservation {
    pub identity: String,
    pub display: Result<Option<serde_json::Value>, RepositoryError>,
    pub time: Option<ListTime>,
    pub count: Option<super::footer::FooterCount>,
}

/// Fixed-name legacy discovery layered on visit_images. Only canonical names
/// survive callbacks for legacy suppression; no generic header collection does.
/// No body decode or import. An invalid legacy tail is diagnosed on open.
pub fn visit_list<B>(
    sessions: &Path,
    profile: &dyn Profile,
    mut visit: impl FnMut(ListObservation) -> ControlFlow<B>,
) -> Result<ControlFlow<B>, Error> {
    let mut images = BTreeSet::new();
    if let ControlFlow::Break(value) = visit_images(sessions, &profile.format(), |row| {
        images.insert(row.identity.clone());
        let (display, time) = match row.header {
            Ok((header, time)) => (Ok(header.display), Some(time)),
            Err(error) => (Err(error), None),
        };
        visit(ListObservation {
            identity: row.identity,
            display,
            time,
            count: row.count,
        })
    })? {
        return Ok(ControlFlow::Break(value));
    }
    match fs::read_dir(sessions) {
        Ok(entries) => {
            for entry in entries {
                let path = entry.map_err(storage)?.path();
                if path.extension().is_none_or(|ext| ext != "jsonl") {
                    continue;
                }
                let Some(identity) = path.file_stem().and_then(|name| name.to_str()) else {
                    continue;
                };
                if images.contains(identity) {
                    continue;
                }
                let display = check_identity(identity)
                    .map_err(|e| RepositoryError::Other(e.to_string()))
                    .and_then(|()| legacy_header(&path, identity, profile));
                if let ControlFlow::Break(value) = visit(ListObservation {
                    identity: identity.into(),
                    display,
                    time: None,
                    count: None,
                }) {
                    return Ok(ControlFlow::Break(value));
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(storage(e)),
    }
    Ok(ControlFlow::Continue(()))
}
fn legacy_header(
    path: &Path,
    identity: &str,
    profile: &dyn Profile,
) -> Result<Option<serde_json::Value>, RepositoryError> {
    // Read one byte at a time through a small buffer, never buffer the history.
    let reader = io::BufReader::with_capacity(
        1024,
        File::open(path).map_err(|e| RepositoryError::io(path, e))?,
    );
    let mut bytes = Vec::new();
    for byte in reader.take(envelope::HEADER_LIMIT as u64 + 1).bytes() {
        let byte = byte.map_err(|e| RepositoryError::io(path, e))?;
        if byte == b'\n' {
            break;
        }
        bytes.push(byte);
    }
    if bytes.is_empty() {
        return Ok(None);
    }
    if bytes.len() > envelope::HEADER_LIMIT {
        return Err(RepositoryError::Storage(
            "legacy session header exceeds its size limit".into(),
        ));
    }
    profile
        .legacy_list_metadata(&bytes, identity)
        .map(Some)
        .map_err(RepositoryError::Profile)
}
fn storage(error: impl std::fmt::Display) -> Error {
    Error::Storage(error.to_string())
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_replace(destination: &Path, bytes: &[u8], prefix: &str) -> Result<(), RepositoryError> {
    replace(&NativeFs, destination, bytes, prefix)
}
#[cfg(any(test, feature = "test-support"))]
pub fn test_temp_prefix(identity: &str) -> String {
    temp_prefix(identity)
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod platform_tests;

#[cfg(test)]
#[path = "native_location_tests.rs"]
mod platform_location_tests;

#[cfg(test)]
#[path = "native_install_tests.rs"]
mod platform_install_tests;

#[cfg(test)]
#[path = "native_listing_tests.rs"]
mod platform_listing_tests;
