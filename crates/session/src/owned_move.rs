//! Same-identity relocation; inventory is owned by both already-held leases.
use super::*;
use sawyer_runtime::durable_file::Directory;
use std::fs;

impl SessionService {
    /// Move this identity to a cwd folder under the same sessions root. Same
    /// canonical location is a no-op. No image is imported or recovered.
    /// On an error no retry/completion is inferred; the native error reports
    /// any partial move/rollback. Creation cwd stays unchanged.
    pub fn move_to(
        &self,
        identity: &str,
        destination: &Path,
    ) -> Result<native::MoveOutcome, ServiceError> {
        self.move_to_with_fs(identity, destination, native::NativeFs)
    }

    pub(crate) fn move_to_with_fs<F: native::FsOps>(
        &self,
        identity: &str,
        destination: &Path,
        fs: F,
    ) -> Result<native::MoveOutcome, ServiceError> {
        let Some((source, target)) = self.move_leases(identity, destination)? else {
            return Ok(native::MoveOutcome::NothingToMove);
        };
        let names = legacy_inventory(&source, identity)?;
        if names.is_empty() {
            match fs::symlink_metadata(source.image_path()) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(native::MoveOutcome::NothingToMove);
                }
                Err(source_error) => {
                    return Err(ServiceError::Read {
                        path: source.image_path().into(),
                        source: source_error,
                    })
                }
                // A dangling link is not absence; native refuses its file kind.
                Ok(_) => {}
            }
        }
        let collision = legacy_inventory(&target, identity)?
            .into_iter()
            .next()
            .map(|name| target.sessions_path().join(name));
        native::move_locations_with_fs(source, target, self.profile.clone(), collision, &names, fs)
            .map_err(ServiceError::Move)
    }

    fn move_leases(
        &self,
        identity: &str,
        destination: &Path,
    ) -> Result<Option<(native::LeasedLocation, native::LeasedLocation)>, ServiceError> {
        self.check_folder()?;
        if !crate::location::is_session_folder(destination) {
            return Err(ServiceError::InvalidFolder {
                folder: destination.into(),
            });
        }
        native::check_identity(identity)?;
        let source_folder = self.root.join(&self.relative);
        match fs::symlink_metadata(&source_folder) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(source) => {
                return Err(ServiceError::Read {
                    path: source_folder,
                    source,
                })
            }
            Ok(_) => {}
        }
        self.provision(identity)?;
        let prepare = |folder: &Path| {
            Directory::prepare(&self.root, folder).map_err(|source| ServiceError::Provision {
                root: self.root.join(folder),
                source,
            })
        };
        let source = prepare(&self.relative)?;
        let target = prepare(destination)?;
        let Some(source_first) = source_first(source.path(), target.path()) else {
            return Ok(None);
        };
        let acquire = |folder: &Path| {
            native::acquire_location(&self.root, folder, identity).map_err(ServiceError::Runtime)
        };
        if source_first {
            let first = acquire(&self.relative)?;
            Ok(Some((first, acquire(destination)?)))
        } else {
            let first = acquire(destination)?;
            Ok(Some((acquire(&self.relative)?, first)))
        }
    }
}

fn source_first(source: &Path, target: &Path) -> Option<bool> {
    match source.cmp(target) {
        std::cmp::Ordering::Equal => None,
        std::cmp::Ordering::Less => Some(true),
        std::cmp::Ordering::Greater => Some(false),
    }
}

pub(super) fn legacy_inventory(
    location: &native::LeasedLocation,
    identity: &str,
) -> Result<Vec<PathBuf>, ServiceError> {
    let directory = location.sessions_path();
    let read_error = |path: PathBuf, source| ServiceError::Read { path, source };
    let mut names = Vec::new();
    for entry in fs::read_dir(directory).map_err(|e| read_error(directory.into(), e))? {
        let entry = entry.map_err(|e| read_error(directory.into(), e))?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "jsonl") {
            continue;
        }
        // Like discovery, open the entry and observe its header (including a
        // link target). Unknown I/O failures refuse; readable nonheaders skip.
        // A selected source link is still refused by native's ordinary-file
        // preflight, so relocation never moves or edits its referent.
        let file = File::open(&path).map_err(|e| read_error(path.clone(), e))?;
        let Some(bytes) =
            crate::read_only::legacy_header_prefix(&mut BufReader::with_capacity(1024, file))
                .map_err(|e| read_error(path.clone(), e))?
        else {
            continue;
        };
        if header_metadata(&bytes).is_some_and(|header| header.id == identity) {
            names.push(PathBuf::from(entry.file_name()));
        }
    }
    names.sort();
    Ok(names)
}

#[cfg(test)]
#[path = "owned_move_tests.rs"]
mod platform_tests;
