//! Owned session services. A move requires a lease.
//! The native identity lease checks the selection again.
use crate::{
    runtime_archive::{self as archive, TreeMetadata},
    runtime_import::{Header, Settings, HEADER},
    runtime_profile::SawyerProfile,
    session::legacy::header_metadata,
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Error, Id, Limits},
    repository::{
        native::{self, CreateError, ExistingSession, SelectedSource, SourceRemoval},
        Mode, Profile, Repository,
    },
};
use std::{
    fs::File,
    io::BufReader,
    path::{Path, PathBuf},
    sync::Arc,
};
#[path = "owned_legacy.rs"]
mod legacy_placement;
#[path = "owned_message.rs"]
mod owned_message;
#[path = "owned_move.rs"]
mod relocation;
pub use legacy_placement::validate_legacy_payload;
pub use native::MoveOutcome;

#[derive(Clone)]
pub struct Initial {
    pub created_at: String,
    /// Creation provenance, independent of the folder used for lookup.
    pub cwd: String,
    pub name: Option<String>,
    pub parent_id: Option<String>,
    pub parent_session_path: Option<String>,
    pub settings: Settings,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServiceError {
    #[error("session {identity} was not found in {folder}")]
    NotFound { identity: String, folder: PathBuf },
    #[error("session image already exists: {identity}")]
    ImageExists { identity: String },
    #[error("session image is deleted: {identity}")]
    Deleted { identity: String },
    #[error("invalid session image {identity}: {problem}")]
    InvalidImage { identity: String, problem: String },
    #[error("legacy session already exists: {identity}{}", problem.as_ref().map(|p| format!(": {p}")).unwrap_or_default())]
    LegacyExists {
        identity: String,
        problem: Option<String>,
    },
    #[error("{}", already_imported_message(identity, path))]
    AlreadyImported { identity: String, path: PathBuf },
    #[error("cannot read session source {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("selected source has no valid session header: {path}")]
    InvalidSource { path: PathBuf },
    #[error("selected source {path} does not belong to session folder {folder}")]
    SourceFolder { path: PathBuf, folder: PathBuf },
    #[error("invalid session folder layout: {folder}")]
    InvalidFolder { folder: PathBuf },
    #[error("cannot provision session root {root}: {source}")]
    Provision {
        root: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid initial session: {0}")]
    InvalidInitial(String),
    #[error(transparent)]
    Fork(#[from] crate::fork::ForkError),
    #[error(transparent)]
    Move(#[from] native::MoveError),
    #[error(transparent)]
    Runtime(#[from] Error),
}

pub fn already_imported_message(identity: &str, path: &Path) -> String {
    owned_message::message(identity, path, cfg!(windows))
}

fn open_error(identity: &str, error: native::OpenError) -> ServiceError {
    match error {
        native::OpenError::InvalidImage(error) => ServiceError::InvalidImage {
            identity: identity.into(),
            problem: error.to_string(),
        },
        native::OpenError::Failure(error) => ServiceError::Runtime(error),
        other => ServiceError::Runtime(Error::Storage(other.to_string())),
    }
}

fn create_error(identity: &str, error: CreateError) -> ServiceError {
    match error {
        CreateError::Failure(error) => ServiceError::Runtime(error),
        CreateError::Exists(exists) => match exists {
            ExistingSession::LiveImage => ServiceError::ImageExists {
                identity: identity.into(),
            },
            ExistingSession::DeletedImage => ServiceError::Deleted {
                identity: identity.into(),
            },
            ExistingSession::InvalidImage { problem } => ServiceError::InvalidImage {
                identity: identity.into(),
                problem,
            },
            ExistingSession::LegacySource { problem } => ServiceError::LegacyExists {
                identity: identity.into(),
                problem,
            },
            other => ServiceError::Runtime(Error::Operation(format!(
                "session already exists: {other:?}"
            ))),
        },
        other => ServiceError::Runtime(Error::Storage(other.to_string())),
    }
}

/// Root/folder selection is explicit and never inferred from Header.cwd.
/// Returned repositories own the lease, but no execution Runtime is opened.
pub struct SessionService {
    root: PathBuf,
    relative: PathBuf,
    limits: Limits,
    profile: Arc<SawyerProfile>,
}
impl SessionService {
    pub fn new(root: PathBuf, relative: PathBuf, scope: String, limits: Limits) -> Self {
        let profile = Arc::new(SawyerProfile::new(scope, limits.clone()));
        Self {
            root,
            relative,
            limits,
            profile,
        }
    }

    /// Create or import with the versioned scope for the selected identity.
    /// A canonical image keeps its stored scope, including a fork's source scope.
    pub fn native(root: PathBuf, relative: PathBuf, limits: Limits) -> Self {
        let profile = Arc::new(SawyerProfile::native(limits.clone()));
        Self {
            root,
            relative,
            limits,
            profile,
        }
    }

    /// Move, fork or install existing data without a usable creation default.
    pub fn for_transfer(root: PathBuf, relative: PathBuf) -> Self {
        Self::new(root, relative, String::new(), Limits::default())
    }

    /// Install the complete canonical prefix for this identity without import,
    /// recovery or rewriting it. The native boundary validates the bytes and
    /// refuses an existing identity under the destination lease. An unreadable
    /// legacy header refuses too: it might identify this session, and installing
    /// an image would otherwise hide it. Header cwd remains creation provenance.
    pub fn install_prefix(&self, identity: &str, bytes: &[u8]) -> Result<(), ServiceError> {
        self.install_prefix_with_fs(identity, bytes, native::NativeFs)
    }

    pub(crate) fn install_prefix_with_fs<F: native::FsOps>(
        &self,
        identity: &str,
        bytes: &[u8],
        fs: F,
    ) -> Result<(), ServiceError> {
        let (location, collision) = self.install_location(identity)?;
        location
            .install_prefix_with_fs(self.profile.clone(), collision, bytes, fs)
            .map_err(|error| create_error(identity, error))
    }

    /// File form of install_prefix for a completed private receiver stage.
    /// Native validates its private copy before any session replacement.
    pub fn install_prefix_file(&self, identity: &str, source: File) -> Result<(), ServiceError> {
        let (location, collision) = self.install_location(identity)?;
        location
            .install_prefix_file(self.profile.clone(), collision, source)
            .map_err(|error| create_error(identity, error))
    }

    fn install_location(
        &self,
        identity: &str,
    ) -> Result<(native::LeasedLocation, Option<PathBuf>), ServiceError> {
        self.check_folder()?;
        self.provision(identity)?;
        let location = native::acquire_location(&self.root, &self.relative, identity)?;
        let collision = relocation::legacy_inventory(&location, identity)?
            .into_iter()
            .next()
            .map(|name| location.sessions_path().join(name));
        Ok((location, collision))
    }

    fn provision(&self, identity: &str) -> Result<(), ServiceError> {
        native::check_identity(identity)?;
        crate::location::provision_root(&self.root).map_err(|source| ServiceError::Provision {
            root: self.root.clone(),
            source,
        })
    }

    // A discovery source must belong to this service's proven folder. External
    // paths use open_explicit_legacy instead. Check before provisioning/lease;
    // native still rechecks identity and confines the owned path under lease.
    fn check_source_folder(&self, source: Option<&Path>) -> Result<(), ServiceError> {
        self.check_folder()?;
        let Some(path) = source else {
            return Ok(());
        };
        let containing = crate::location::contained_source_folder(&self.root, path);
        let selected =
            containing.and_then(|folder| std::fs::canonicalize(self.root.join(folder)).ok());
        let owned = std::fs::canonicalize(self.root.join(&self.relative)).ok();
        if selected.is_some() && selected == owned {
            return Ok(());
        }
        Err(ServiceError::SourceFolder {
            path: path.into(),
            folder: self.relative.clone(),
        })
    }

    fn check_folder(&self) -> Result<(), ServiceError> {
        if crate::location::is_session_folder(&self.relative) {
            Ok(())
        } else {
            Err(ServiceError::InvalidFolder {
                folder: self.relative.clone(),
            })
        }
    }

    pub fn initial_checkpoint(
        &self,
        identity: &str,
        initial: &Initial,
    ) -> Result<Checkpoint, ServiceError> {
        let header = Header {
            id: identity.into(),
            created_at: initial.created_at.clone(),
            updated_at: initial.created_at.clone(),
            cwd: initial.cwd.clone(),
            name: initial
                .name
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned),
            parent_id: initial.parent_id.clone(),
            parent_session_path: initial.parent_session_path.clone(),
        };
        let mut cp = Checkpoint::new_closed(
            Id(identity.into()),
            self.profile.scope_for(identity).into_owned(),
            vec![],
            self.limits.clone(),
        );
        let encode = |result: Result<serde_json::Value, serde_json::Error>| {
            result.map_err(|e| ServiceError::InvalidInitial(e.to_string()))
        };
        cp.configure_execution_policy(crate::execution_policy::sawyer())
            .map_err(|e| ServiceError::InvalidInitial(e.to_string()))?;
        crate::execution_policy::configure_context(&mut cp)
            .map_err(|e| ServiceError::InvalidInitial(e.to_string()))?;
        *cp.host
            .inline_mut(HEADER)
            .map_err(ServiceError::InvalidInitial)? = encode(serde_json::to_value(header))?;
        *cp.host
            .inline_mut(archive::SETTINGS)
            .map_err(ServiceError::InvalidInitial)? =
            encode(serde_json::to_value(&initial.settings))?;
        *cp.host
            .inline_mut(archive::TREE)
            .map_err(ServiceError::InvalidInitial)? =
            encode(serde_json::to_value(TreeMetadata::default()))?;
        self.profile
            .validate_checkpoint(&cp, identity)
            .map_err(ServiceError::InvalidInitial)?;
        self.profile
            .validate_commit(None, &cp, identity)
            .map_err(ServiceError::InvalidInitial)?;
        Ok(cp)
    }

    fn selected(&self, path: PathBuf, require_import: bool) -> SelectedSource {
        SelectedSource {
            path,
            removal: SourceRemoval::WithinSessionsRoot(self.root.clone()),
            require_import,
        }
    }

    /// Reserve and create exactly this id. A refusal reports what was seen
    /// under the lease; it releases that lease and grants no later authority.
    pub fn create(
        &self,
        identity: &str,
        initial: &Initial,
        source: Option<&Path>,
    ) -> Result<Repository, ServiceError> {
        self.create_with_fs(identity, initial, source, native::NativeFs)
    }

    pub fn create_with_fs<F: native::FsOps>(
        &self,
        identity: &str,
        initial: &Initial,
        source: Option<&Path>,
        fs: F,
    ) -> Result<Repository, ServiceError> {
        self.check_source_folder(source)?;
        let cp = self.initial_checkpoint(identity, initial)?;
        self.provision(identity)?;
        let path = source.map(Path::to_path_buf).unwrap_or_else(|| {
            self.root
                .join(&self.relative)
                .join(format!("{identity}.jsonl"))
        });
        let selected = self.selected(path, false);
        let repo = native::acquire_location(&self.root, &self.relative, identity)?
            .open_for_create_with_fs(self.profile.clone(), Some(selected), fs)
            .map_err(|error| create_error(identity, error))?;
        repo.create(cp)?;
        Ok(repo)
    }

    /// Install a fork of exactly this read-only view. No source lease or
    /// reread, and no import. Creation defaults never enter the copied image.
    /// The destination lease is released before returning, including on error.
    /// The caller supplies a newly generated identity; this method performs no
    /// legacy discovery and checks only the default {identity}.jsonl source.
    pub fn fork(
        &self,
        view: &crate::read_only::CanonicalView,
        identity: &str,
        cancel_id: &str,
        principal: &str,
    ) -> Result<(), ServiceError> {
        self.fork_with_fs(view, identity, cancel_id, principal, native::NativeFs)
    }

    pub(crate) fn fork_with_fs<F: native::FsOps>(
        &self,
        view: &crate::read_only::CanonicalView,
        identity: &str,
        cancel_id: &str,
        principal: &str,
        fs: F,
    ) -> Result<(), ServiceError> {
        self.check_folder()?;
        let cp = crate::fork::checkpoint(
            &view.checkpoint,
            identity,
            Id(cancel_id.into()),
            principal,
            &self.profile,
        )?;
        self.provision(identity)?;
        let repo = native::acquire_location(&self.root, &self.relative, identity)?
            .open_for_create_with_fs(self.profile.clone(), None, fs)
            .map_err(|error| create_error(identity, error))?;
        repo.create(cp)?;
        Ok(())
    }

    /// Resume uses Initial only for an absent identity. Any existing-image or
    /// import failure returns directly; it never falls back to a new identity.
    pub fn resume(
        &self,
        identity: &str,
        initial: &Initial,
        source: Option<&Path>,
    ) -> Result<Repository, ServiceError> {
        self.resume_with_fs(identity, initial, source, native::NativeFs)
    }

    pub fn resume_with_fs<F: native::FsOps>(
        &self,
        identity: &str,
        initial: &Initial,
        source: Option<&Path>,
        fs: F,
    ) -> Result<Repository, ServiceError> {
        let repo = self.open_owned(identity, source, fs)?;
        self.finish_owned(identity, repo, Some(initial))
    }

    /// A previously selected path/prefix/Continue must still exist. Unlike
    /// exact-ID Resume, absence is an error and never authorizes Create.
    pub fn open_existing(
        &self,
        identity: &str,
        source: Option<&Path>,
    ) -> Result<Repository, ServiceError> {
        self.open_existing_with_fs(identity, source, native::NativeFs)
    }

    pub fn open_existing_with_fs<F: native::FsOps>(
        &self,
        identity: &str,
        source: Option<&Path>,
        fs: F,
    ) -> Result<Repository, ServiceError> {
        let repo = self.open_owned(identity, source, fs)?;
        self.finish_owned(identity, repo, None)
    }

    fn open_owned<F: native::FsOps>(
        &self,
        identity: &str,
        source: Option<&Path>,
        fs: F,
    ) -> Result<Repository, ServiceError> {
        self.check_source_folder(source)?;
        self.provision(identity)?;
        let path = source.map(Path::to_path_buf).unwrap_or_else(|| {
            self.root
                .join(&self.relative)
                .join(format!("{identity}.jsonl"))
        });
        let selected = self.selected(path, false);
        let repo = native::open_selected_with_fs(
            &self.root,
            &self.relative,
            identity,
            self.profile.clone(),
            selected,
            fs,
        )
        .map_err(|error| open_error(identity, error))?;
        Ok(repo)
    }
    fn finish_owned(
        &self,
        identity: &str,
        repo: Repository,
        initial: Option<&Initial>,
    ) -> Result<Repository, ServiceError> {
        match repo.mode()? {
            Mode::Absent => match initial {
                Some(initial) => repo.create(self.initial_checkpoint(identity, initial)?)?,
                None => {
                    return Err(ServiceError::NotFound {
                        identity: identity.into(),
                        folder: self.relative.clone(),
                    })
                }
            },
            Mode::Ready => (),
            Mode::Deleted => {
                return Err(ServiceError::Deleted {
                    identity: identity.into(),
                })
            }
            Mode::Legacy | Mode::InvalidImage | Mode::Fenced => {
                return Err(ServiceError::Runtime(Error::Operation(
                    "session did not open ready".into(),
                )))
            }
            _ => {
                return Err(ServiceError::Runtime(Error::Operation(
                    "session did not open ready".into(),
                )))
            }
        }
        Ok(repo)
    }

    /// The pre-lease header selects the id only. Native decode rechecks that id
    /// under the lease. J96 refuses an existing canonical image before import.
    pub fn open_explicit_legacy(&self, path: &Path) -> Result<Repository, ServiceError> {
        self.open_explicit_legacy_with_folder(path)
            .map(|(repository, _)| repository)
    }

    /// Import through the same header and containment checks, returning the
    /// relative folder chosen by this open. An external file is retained and
    /// uses the service folder. The source may be gone when this call returns.
    pub fn open_explicit_legacy_with_folder(
        &self,
        path: &Path,
    ) -> Result<(Repository, PathBuf), ServiceError> {
        self.open_explicit_legacy_with_folder_and_fs(path, native::NativeFs)
    }

    pub fn open_explicit_legacy_with_folder_and_fs<F: native::FsOps>(
        &self,
        path: &Path,
        fs: F,
    ) -> Result<(Repository, PathBuf), ServiceError> {
        self.check_folder()?;
        let read_error = |source| ServiceError::Read {
            path: path.into(),
            source,
        };
        let mut reader = BufReader::with_capacity(1024, File::open(path).map_err(read_error)?);
        let first = crate::read_only::legacy_header_line(&mut reader).map_err(|error| {
            if error.kind() == std::io::ErrorKind::InvalidData {
                ServiceError::InvalidSource { path: path.into() }
            } else {
                read_error(error)
            }
        })?;
        drop(reader);
        let metadata = header_metadata(&first)
            .ok_or_else(|| ServiceError::InvalidSource { path: path.into() })?;
        let contained = crate::location::contained_source_folder(&self.root, path);
        self.provision(&metadata.id)?;
        let mut selected = self.selected(path.into(), true);
        if contained.is_none() {
            selected.removal = SourceRemoval::Keep;
        }
        let folder = contained.unwrap_or_else(|| self.relative.clone());
        let repository = native::open_selected_with_fs(
            &self.root,
            &folder,
            &metadata.id,
            self.profile.clone(),
            selected,
            fs,
        )
        .map_err(|error| match error {
            native::OpenError::Failure(Error::Conflict) => {
                let folder = self.root.join(&folder);
                match std::fs::canonicalize(&folder) {
                    Ok(folder) => ServiceError::AlreadyImported {
                        path: crate::location::image_path(&folder, &metadata.id),
                        identity: metadata.id,
                    },
                    Err(source) => ServiceError::Read {
                        path: folder,
                        source,
                    },
                }
            }
            error => open_error(&metadata.id, error),
        })?;
        Ok((repository, folder))
    }
}

#[cfg(test)]
#[path = "owned_tests.rs"]
mod platform_tests;

/// Receiver errors carry no downloaded strings. Only a local filesystem error
/// retains detail; validators and the existing-image classifier can quote data.
#[derive(Debug)]
#[non_exhaustive]
pub enum InstallError {
    Invalid,
    Exists,
    Busy,
    LocalIo(String),
    Refused,
}
impl ServiceError {
    /// Render only errors of the create-only installation path. Its InvalidImage
    /// means an existing destination; downloaded validation uses Runtime/Operation.
    pub fn for_install(self) -> InstallError {
        use sawyer_runtime::protocol::Error as RuntimeError;
        use InstallError as Safe;
        match self {
            ServiceError::ImageExists { .. }
            | ServiceError::Deleted { .. }
            // In this create-only path InvalidImage comes from classifying an
            // existing destination. Download validation uses Runtime/Operation.
            | ServiceError::InvalidImage { .. }
            | ServiceError::LegacyExists { .. }
            | ServiceError::AlreadyImported { .. } => Safe::Exists,
            ServiceError::Read { source, .. } | ServiceError::Provision { source, .. } => {
                Safe::LocalIo(source.to_string())
            }
            ServiceError::InvalidSource { .. } | ServiceError::InvalidInitial(_) => Safe::Invalid,
            ServiceError::Runtime(error) => match error {
                RuntimeError::Busy => Safe::Busy,
                RuntimeError::Conflict => Safe::Exists,
                RuntimeError::Storage(error) => Safe::LocalIo(error),
                RuntimeError::Schema(_) | RuntimeError::Operation(_) => Safe::Invalid,
                RuntimeError::Admission | RuntimeError::StaleOwner => Safe::Refused,
                _ => Safe::Refused,
            },
            ServiceError::NotFound { .. }
            | ServiceError::SourceFolder { .. }
            | ServiceError::InvalidFolder { .. }
            | ServiceError::Fork(_)
            | ServiceError::Move(_) => Safe::Refused,
        }
    }
}
