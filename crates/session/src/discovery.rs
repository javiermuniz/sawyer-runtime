//! Read-only session discovery. A selection is never a lease or cleanup permit.
use crate::{
    read_only,
    runtime_profile::{ListHeader, SawyerProfile},
    session::legacy::header_metadata,
};
use sawyer_runtime::repository::{
    envelope::Header,
    native::{self, ListTime},
    Profile,
};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, BufReader},
    ops::ControlFlow,
    path::{Path, PathBuf},
    time::SystemTime,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Canonical,
    Legacy,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub identity: String,
    /// Relative to the configured sessions root. Header.cwd never selects it.
    pub folder: PathBuf,
    pub path: PathBuf,
    pub source: Source,
    pub modified: Option<SystemTime>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct ObservationError {
    pub path: PathBuf,
    pub identity: Option<String>,
    pub problem: String,
}
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DiscoveryError {
    #[error("cannot enumerate sessions at {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error(transparent)]
    Runtime(#[from] sawyer_runtime::protocol::Error),
    #[error("no matching session: {0}")]
    NotFound(String),
    #[error("no matching session: {query} ({} discovery errors)", errors.len())]
    Search {
        query: String,
        errors: Vec<ObservationError>,
    },
    #[error("canonical session path is outside its storage layout: {0}")]
    CanonicalPath(PathBuf),
}
#[derive(Debug, PartialEq, Eq)]
pub struct Row {
    pub selection: Selection,
    pub display: ListHeader,
    pub label: String,
    pub activity: Option<ListTime>,
}
#[derive(Debug)]
pub struct Listing {
    pub rows: Vec<Row>,
    pub errors: Vec<ObservationError>,
}

type HeaderObservation = Result<(Header, ListTime), sawyer_runtime::repository::RepositoryError>;

/// A header error is still a canonical candidate. Only legacy enumeration
/// errors are returned here, matching the pre-J147 scan diagnostic contract.
fn visit_candidates(
    root: &Path,
    folder: &Path,
    profile: &SawyerProfile,
    mut visit: impl FnMut(Selection, Option<HeaderObservation>),
) -> Result<Vec<ObservationError>, DiscoveryError> {
    let directory = root.join(folder);
    let mut images = BTreeSet::new();
    let mut errors = Vec::new();
    if let Some(runtime) = runtime_directory(&directory)? {
        let _ = native::visit_images(&directory, &profile.format(), |row| {
            images.insert(row.identity.clone());
            let path = runtime.join(format!("{}.session", row.identity));
            visit(
                Selection {
                    identity: row.identity,
                    folder: folder.into(),
                    path,
                    source: Source::Canonical,
                    modified: row.modified,
                },
                Some(row.header),
            );
            ControlFlow::<()>::Continue(())
        })?;
    }
    let entries = match fs::read_dir(&directory) {
        Ok(v) => v,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(errors),
        Err(source) => {
            return Err(DiscoveryError::Read {
                path: directory,
                source,
            })
        }
    };
    for entry in entries {
        let entry = entry.map_err(|source| DiscoveryError::Read {
            path: directory.clone(),
            source,
        })?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "jsonl") {
            continue;
        }
        let observed = (|| -> Result<Option<Selection>, String> {
            let file = File::open(&path).map_err(|e| e.to_string())?;
            let modified = file.metadata().and_then(|m| m.modified()).ok();
            let bytes = read_only::legacy_header_line(&mut BufReader::with_capacity(1024, file))
                .map_err(|e| e.to_string())?;
            let Some(header) = header_metadata(&bytes) else {
                return Ok(None);
            };
            if images.contains(&header.id) {
                return Ok(None);
            }
            native::check_identity(&header.id).map_err(|e| e.to_string())?;
            Ok(Some(Selection {
                identity: header.id,
                folder: folder.into(),
                path: path.clone(),
                source: Source::Legacy,
                modified,
            }))
        })();
        match observed {
            Ok(Some(selection)) => visit(selection, None),
            Ok(None) => (),
            Err(problem) => errors.push(ObservationError {
                path,
                identity: None,
                problem,
            }),
        }
    }
    Ok(errors)
}

fn canonical_label(display: &ListHeader) -> String {
    match &display.name {
        Some(name) if name.cut => format!("{}…", name.value),
        Some(name) => name.value.clone(),
        None => display.preview.label(),
    }
}

/// Canonical rows read no body. Legacy rows keep the old selected-context label
/// and choose the newest copy that decodes. Neither path imports or repairs.
pub fn list(
    root: &Path,
    folder: &Path,
    profile: &SawyerProfile,
) -> Result<Listing, DiscoveryError> {
    let mut rows = Vec::new();
    let mut legacy = Vec::new();
    let mut projection_errors = Vec::new();
    let mut errors = visit_candidates(root, folder, profile, |selection, header| {
        let Some(header) = header else {
            legacy.push(selection);
            return;
        };
        let value = canonical_projection(profile, &selection.identity, header);
        push_row(selection, value, &mut rows, &mut projection_errors);
    })?;
    legacy.sort_by(|a, b| selection_order(b, a));
    let mut seen = BTreeSet::new();
    for selection in legacy {
        if seen.contains(&selection.identity) {
            continue;
        }
        let value = (|| -> Result<_, String> {
            // This document dies before the next file is read. Only bounded
            // display and the legacy name label survive in the typed row.
            let doc = read_only::read_legacy(&selection.path, &selection.identity)
                .map_err(|e| e.to_string())?;
            let display = ListHeader::legacy(&doc);
            let label = doc
                .entries()
                .iter()
                .rev()
                .find_map(|entry| match entry {
                    crate::session::SessionEntry::SessionInfo {
                        name: Some(name), ..
                    } if !name.trim().is_empty() => Some(name.trim().to_owned()),
                    _ => None,
                })
                .unwrap_or_else(|| display.preview.label());
            Ok(Some((display, label, None)))
        })();
        if matches!(&value, Ok(Some(_))) {
            seen.insert(selection.identity.clone());
        }
        push_row(selection, value, &mut rows, &mut projection_errors);
    }
    // The old list sorted candidates by time/path, then stable-sorted rows by
    // creation time. Preserve both keys even though projection is now earlier.
    rows.sort_unstable_by(|a, b| {
        b.display
            .created_at
            .value
            .cmp(&a.display.created_at.value)
            .then_with(|| selection_order(&b.selection, &a.selection))
    });
    projection_errors.sort_unstable_by(|(a, _), (b, _)| selection_order(b, a));
    errors.extend(
        projection_errors
            .into_iter()
            .map(|(selection, problem)| ObservationError {
                path: selection.path,
                identity: Some(selection.identity),
                problem,
            }),
    );
    Ok(Listing { rows, errors })
}

type ProjectedRow = Result<Option<(ListHeader, String, Option<ListTime>)>, String>;
fn canonical_projection(
    profile: &SawyerProfile,
    identity: &str,
    header: HeaderObservation,
) -> ProjectedRow {
    let (header, time) = header.map_err(|e| e.to_string())?;
    let Some(display) = header.display else {
        return Ok(None);
    };
    profile.validate_metadata(&display, identity)?;
    let display: ListHeader = serde_json::from_value(display).map_err(|e| e.to_string())?;
    let label = canonical_label(&display);
    Ok(Some((display, label, Some(time))))
}

fn push_row(
    selection: Selection,
    value: ProjectedRow,
    rows: &mut Vec<Row>,
    errors: &mut Vec<(Selection, String)>,
) {
    match value {
        Ok(Some((display, label, activity))) => rows.push(Row {
            selection,
            display,
            label,
            activity,
        }),
        Ok(None) => (),
        Err(problem) => errors.push((selection, problem)),
    }
}
fn selection_order(a: &Selection, b: &Selection) -> std::cmp::Ordering {
    (&a.modified, &a.path).cmp(&(&b.modified, &b.path))
}

#[derive(Debug)]
pub struct Selected {
    pub selection: Option<Selection>,
    pub errors: Vec<ObservationError>,
}

/// Prefix and exact lookup use the newest matching observation, without a
/// body decode. This intentionally differs from the picker's successful decode.
pub fn select(
    root: &Path,
    folder: &Path,
    profile: &SawyerProfile,
    id: &str,
    exact: bool,
) -> Result<Selected, DiscoveryError> {
    reduce(root, folder, profile, |selection, _| {
        if exact {
            selection.identity == id
        } else {
            selection.identity.starts_with(id)
        }
    })
}
/// Continue keeps filesystem time; missing mtime and observed tombstones are
/// skipped, while corrupt names stay eligible for the owned error boundary.
pub fn newest(
    root: &Path,
    folder: &Path,
    profile: &SawyerProfile,
) -> Result<Selected, DiscoveryError> {
    reduce(root, folder, profile, |selection, header| {
        selection.modified.is_some()
            && !matches!(header, Some(Ok((header, _))) if header.display.is_none())
    })
}
fn keep_newest(best: &mut Option<Selection>, candidate: Selection) {
    if best
        .as_ref()
        .is_none_or(|old| selection_order(&candidate, old).is_ge())
    {
        *best = Some(candidate);
    }
}
fn reduce(
    root: &Path,
    folder: &Path,
    profile: &SawyerProfile,
    include: impl Fn(&Selection, &Option<HeaderObservation>) -> bool,
) -> Result<Selected, DiscoveryError> {
    let mut selection = None;
    let errors = visit_candidates(root, folder, profile, |candidate, header| {
        if include(&candidate, &header) {
            keep_newest(&mut selection, candidate);
        }
    })?;
    Ok(Selected { selection, errors })
}

#[cfg(test)]
#[path = "discovery_reference.rs"]
mod platform_reference;

#[cfg(test)]
#[path = "discovery_tests.rs"]
mod platform_tests;

#[derive(Debug)]
pub struct Resolution {
    pub selection: Selection,
    /// Legacy explicit paths require import; a prefix uses ordinary canonical
    /// precedence if another importer overtakes the observed source.
    pub explicit_path: bool,
    /// Earlier folder/file errors do not prevent finding a later match.
    pub errors: Vec<ObservationError>,
}

pub fn resolve_spec(
    root: &Path,
    current_folder: &Path,
    cwd: &Path,
    spec: &str,
    profile: &SawyerProfile,
) -> Result<Resolution, DiscoveryError> {
    if spec.contains('/')
        || spec.contains('\\')
        || spec.ends_with(".jsonl")
        || spec.ends_with(".session")
    {
        let path = Path::new(spec);
        let path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            cwd.join(path)
        };
        return Ok(Resolution {
            selection: resolve_path(root, current_folder, &path)?,
            explicit_path: true,
            errors: vec![],
        });
    }
    let mut errors = Vec::new();
    if let Some(selection) = scan_match(root, current_folder, profile, spec, &mut errors) {
        return Ok(Resolution {
            selection,
            explicit_path: false,
            errors,
        });
    }
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(DiscoveryError::NotFound(spec.into()))
        }
        Err(source) => {
            return Err(DiscoveryError::Read {
                path: root.into(),
                source,
            })
        }
    };
    // Native enumeration order is intentionally not a stable global tie rule.
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                errors.push(ObservationError {
                    path: root.into(),
                    identity: None,
                    problem: error.to_string(),
                });
                continue;
            }
        };
        if !entry.path().is_dir() {
            continue;
        }
        let folder = PathBuf::from(entry.file_name());
        if folder == current_folder {
            continue;
        }
        if let Some(selection) = scan_match(root, &folder, profile, spec, &mut errors) {
            return Ok(Resolution {
                selection,
                explicit_path: false,
                errors,
            });
        }
    }
    if errors.is_empty() {
        Err(DiscoveryError::NotFound(spec.into()))
    } else {
        Err(DiscoveryError::Search {
            query: spec.into(),
            errors,
        })
    }
}

fn scan_match(
    root: &Path,
    folder: &Path,
    profile: &SawyerProfile,
    spec: &str,
    errors: &mut Vec<ObservationError>,
) -> Option<Selection> {
    match select(root, folder, profile, spec, false) {
        Ok(observed) => {
            errors.extend(observed.errors);
            observed.selection
        }
        Err(error) => {
            errors.push(ObservationError {
                path: root.join(folder),
                identity: None,
                problem: error.to_string(),
            });
            None
        }
    }
}

// Looking up a child of a regular file can report NotFound on Windows.
// Inspect the store directory itself before treating a missing image as absent.
fn runtime_directory(folder: &Path) -> Result<Option<PathBuf>, DiscoveryError> {
    let path = folder.join(".runtime");
    match fs::metadata(&path) {
        Ok(metadata) if metadata.is_dir() => Ok(Some(path)),
        Ok(_) => Err(DiscoveryError::Read {
            path,
            source: io::ErrorKind::NotADirectory.into(),
        }),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(DiscoveryError::Read { path, source }),
    }
}

/// Test a canonical name without opening the session, creating directories or
/// acquiring a lease. Damaged files, tombstones and dangling file links count.
pub fn image_present(folder: &Path, identity: &str) -> Result<bool, DiscoveryError> {
    // Old JSONL identities may contain characters outside the canonical
    // grammar. Never use an unvalidated identity as a path component.
    let Some(directory) = runtime_directory(folder)? else {
        return Ok(false);
    };
    if native::check_identity(identity).is_err() {
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(source) => {
                return Err(DiscoveryError::Read {
                    path: directory,
                    source,
                })
            }
        };
        let wanted = std::ffi::OsString::from(format!("{identity}.session"));
        for entry in entries {
            if entry
                .map_err(|source| DiscoveryError::Read {
                    path: directory.clone(),
                    source,
                })?
                .file_name()
                == wanted
            {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    name_exists(&crate::location::image_path(folder, identity))
}

fn name_exists(path: &Path) -> Result<bool, DiscoveryError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(DiscoveryError::Read {
            path: path.into(),
            source,
        }),
    }
}

/// Before a legacy writer opens a concrete path, observe whether its actual
/// header identity already has canonical authority. External sources use the
/// current session folder, just as they do on import.
pub fn legacy_path_has_image(
    root: &Path,
    current_folder: &Path,
    path: &Path,
) -> Result<bool, DiscoveryError> {
    // The name itself may be a broken link, or point at unrelated JSONL.
    if path.extension().is_some_and(|ext| ext == "session") {
        if let Some(parent) = path
            .parent()
            .filter(|p| p.file_name().is_some_and(|n| n == ".runtime"))
        {
            if crate::location::contained_source_folder(root, parent).is_some()
                && name_exists(path)?
            {
                return Ok(true);
            }
        }
    }
    // An alias of a canonical file must never be given to the JSONL writer.
    // The ordinary missing-file error remains the writer's when no store exists.
    let target = match fs::canonicalize(path) {
        Ok(target) => Some(target),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(DiscoveryError::Read {
                path: path.into(),
                source,
            })
        }
    };
    if let Some(target) = target
        .as_ref()
        .filter(|p| p.extension().is_some_and(|ext| ext == "session"))
    {
        return resolve_path(root, current_folder, target).map(|_| true);
    }
    let folder_for = |p: &Path| {
        root.join(
            crate::location::contained_source_folder(root, p)
                .as_deref()
                .unwrap_or(current_folder),
        )
    };
    let directory = folder_for(path);
    let target_dir = target
        .as_deref()
        .map(folder_for)
        .filter(|d| d != &directory);
    let mut id = None;
    // A linked JSONL can be selected in one folder and written in another.
    // Read its header once, only if one of the two folders has a runtime store.
    for dir in std::iter::once(directory).chain(target_dir) {
        if !name_exists(&dir.join(".runtime"))? {
            continue;
        }
        let identity = match &id {
            Some(identity) => identity,
            None => id.insert(legacy_identity(path)?.0),
        };
        if image_present(&dir, identity)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Canonical explicit files must already occupy the owned storage layout.
/// External .session files are neither copied nor opened in place.
pub fn resolve_path(
    root: &Path,
    current_folder: &Path,
    path: &Path,
) -> Result<Selection, DiscoveryError> {
    let read_error = |source| DiscoveryError::Read {
        path: path.into(),
        source,
    };
    if path.extension().is_some_and(|ext| ext == "session") {
        let canonical = fs::canonicalize(path).map_err(read_error)?;
        let root = fs::canonicalize(root).map_err(read_error)?;
        let runtime = canonical
            .parent()
            .ok_or_else(|| DiscoveryError::CanonicalPath(path.into()))?;
        if runtime.file_name().is_none_or(|name| name != ".runtime") {
            return Err(DiscoveryError::CanonicalPath(path.into()));
        }
        let folder = runtime
            .parent()
            .and_then(|p| p.strip_prefix(&root).ok())
            .ok_or_else(|| DiscoveryError::CanonicalPath(path.into()))?;
        if !crate::location::is_session_folder(folder) {
            return Err(DiscoveryError::CanonicalPath(path.into()));
        }
        let identity = canonical
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| DiscoveryError::CanonicalPath(path.into()))?;
        native::check_identity(identity)?;
        return Ok(Selection {
            identity: identity.into(),
            folder: folder.into(),
            modified: fs::metadata(&canonical).and_then(|m| m.modified()).ok(),
            path: canonical,
            source: Source::Canonical,
        });
    }
    let (identity, modified) = legacy_identity(path)?;
    native::check_identity(&identity)?;
    let folder = crate::location::contained_source_folder(root, path)
        .unwrap_or_else(|| current_folder.into());
    Ok(Selection {
        identity,
        folder,
        path: path.into(),
        source: Source::Legacy,
        modified,
    })
}

fn legacy_identity(path: &Path) -> Result<(String, Option<SystemTime>), DiscoveryError> {
    let read_error = |source| DiscoveryError::Read {
        path: path.into(),
        source,
    };
    let file = File::open(path).map_err(read_error)?;
    let modified = file.metadata().and_then(|m| m.modified()).ok();
    let bytes = read_only::legacy_header_line(&mut BufReader::with_capacity(1024, file))
        .map_err(read_error)?;
    let header = header_metadata(&bytes)
        .ok_or_else(|| DiscoveryError::NotFound(path.display().to_string()))?;
    Ok((header.id, modified))
}
