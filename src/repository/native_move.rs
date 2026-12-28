//! Local rename under two identity leases; no transfer journal or crash recovery.
use super::*;
use std::{io::BufReader, path::Component};

#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MoveOutcome {
    Moved,
    NothingToMove,
    DestinationExists(ExistingSession),
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MoveError {
    #[error("invalid session move: {0}")]
    Invalid(String),
    #[error(transparent)]
    Storage(#[from] Error),
    #[error("session move failed: {cause}; rollback: {rollback:?}; source: {source_remaining:?}; destination: {destination_remaining:?}; inspection: {inspection_errors:?}")]
    Failed {
        cause: String,
        rollback: Vec<String>,
        source_remaining: Vec<PathBuf>,
        destination_remaining: Vec<PathBuf>,
        inspection_errors: Vec<String>,
    },
}

/// Relocate only this identity's image and caller-selected top-level legacy
/// names. The caller inventories legacy identities while holding both leases,
/// acquired in canonical folder order. No source bytes are changed or decoded;
/// only its bounded header is observed. Invalid headers move as damaged images.
/// A rename/sync error attempts rollback under both leases, reports all failures
/// and remaining operand names, and never retries or copies across filesystems.
/// Locks and unselected temporary files stay put. This is not crash-atomic.
/// Rename (also rollback) can replace a target on Unix/Windows. The checks
/// exclude cooperating writers through both leases; a writer that ignores
/// those leases can still create a target between the check and rename.
pub fn move_locations(
    source: LeasedLocation,
    destination: LeasedLocation,
    profile: Arc<dyn Profile>,
    destination_legacy: Option<PathBuf>,
    legacy_names: &[PathBuf],
) -> Result<MoveOutcome, MoveError> {
    move_locations_with_fs(
        source,
        destination,
        profile,
        destination_legacy,
        legacy_names,
        NativeFs,
    )
}

/// Relocate session files using an injected [`FsOps`] implementation.
pub fn move_locations_with_fs<F: FsOps>(
    source: LeasedLocation,
    destination: LeasedLocation,
    profile: Arc<dyn Profile>,
    destination_legacy: Option<PathBuf>,
    legacy_names: &[PathBuf],
    fs: F,
) -> Result<MoveOutcome, MoveError> {
    if source.identity != destination.identity {
        return Err(MoveError::Invalid("identities differ".into()));
    }
    if source.sessions_path() == destination.sessions_path() {
        return Ok(MoveOutcome::NothingToMove);
    }
    let mut names = std::collections::BTreeSet::new();
    for name in legacy_names {
        let mut components = name.components();
        if !matches!(components.next(), Some(Component::Normal(_)))
            || components.next().is_some()
            || name == Path::new(".runtime")
            || name
                .extension()
                .is_some_and(|ext| ext == "lock" || ext == "tmp")
            || !names.insert(name.clone())
        {
            return Err(MoveError::Invalid(
                "invalid or repeated legacy filename".into(),
            ));
        }
    }
    let mut pairs = Vec::new();
    if ordinary_file(source.image_path())? {
        // The temporary reader is dropped before any rename (also on Windows).
        // A failed header read is damaged authority, not absence.
        let header = File::open(source.image_path())
            .map_err(CodecError::from)
            .and_then(|file| envelope::read_header(BufReader::new(file), &profile.format()));
        if header.is_ok_and(|header| header.identity != source.identity) {
            return Err(MoveError::Invalid(
                "source header identity differs from lease".into(),
            ));
        }
        pairs.push((source.image.clone(), destination.image.clone()));
    }
    for name in names {
        let from = source.sessions_path().join(&name);
        if !ordinary_file(&from)? {
            return Err(MoveError::Invalid(format!(
                "selected legacy source is missing: {}",
                from.display()
            )));
        }
        pairs.push((from, destination.sessions_path().join(name)));
    }
    if pairs.is_empty() {
        return Ok(MoveOutcome::NothingToMove);
    }
    let legacy = destination_legacy.map(|path| SelectedSource {
        path,
        removal: SourceRemoval::Keep,
        require_import: false,
    });
    let (_, destination) = match destination.read_for_create(profile.as_ref(), legacy, NativeFs) {
        Ok(value) => value,
        Err(CreateError::Exists(existing)) => return Ok(MoveOutcome::DestinationExists(existing)),
        Err(CreateError::Failure(error)) => return Err(MoveError::Storage(error)),
    };
    for (_, to) in &pairs {
        match fs::symlink_metadata(to) {
            Ok(_) => {
                return Err(MoveError::Invalid(format!(
                    "destination name exists: {}",
                    to.display()
                )))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(MoveError::Storage(storage(path_error(to, e)))),
        }
    }
    // These owners remain alive through rollback as well as the success path.
    let _leases = (source, destination);
    let mut done = 0;
    let mut failure = None;
    for (from, to) in &pairs {
        if let Err(error) = fs.rename(from, to) {
            failure = Some(format!(
                "rename {} -> {}: {error}",
                from.display(),
                to.display()
            ));
            break;
        }
        done += 1;
        if let Err(error) = sync_move(&fs, from, to) {
            failure = Some(format!(
                "sync {} -> {}: {error}",
                from.display(),
                to.display()
            ));
            break;
        }
    }
    let Some(cause) = failure else {
        return Ok(MoveOutcome::Moved);
    };
    let mut rollback = Vec::new();
    for (from, to) in pairs[..done].iter().rev() {
        if let Err(error) = fs.rename(to, from).and_then(|()| sync_move(&fs, to, from)) {
            rollback.push(format!(
                "rollback {} -> {}: {error}",
                to.display(),
                from.display()
            ));
        }
    }
    let mut inspection_errors = Vec::new();
    let mut source_remaining = Vec::new();
    let mut destination_remaining = Vec::new();
    for (from, to) in &pairs {
        for (path, remaining) in [
            (from, &mut source_remaining),
            (to, &mut destination_remaining),
        ] {
            match fs::symlink_metadata(path) {
                Ok(_) => remaining.push(path.clone()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => inspection_errors.push(path_error(path, e)),
            }
        }
    }
    Err(MoveError::Failed {
        cause,
        rollback,
        source_remaining,
        destination_remaining,
        inspection_errors,
    })
}

fn ordinary_file(path: &Path) -> Result<bool, MoveError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(true),
        Ok(_) => Err(MoveError::Invalid(format!(
            "source is not an ordinary file: {}",
            path.display()
        ))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(MoveError::Storage(storage(path_error(path, e)))),
    }
}
fn sync_move(fs: &impl FsOps, from: &Path, to: &Path) -> io::Result<()> {
    fs.sync_file_and_name(to)?;
    fs.sync_removed_name(from)
}

#[cfg(test)]
#[path = "native_move_tests.rs"]
mod platform_tests;
