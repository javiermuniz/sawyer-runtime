//! Frozen pre-J147 collection/order oracle. Never calls the new visitor.
#![allow(dead_code)]
use crate::{
    read_only,
    runtime_profile::{ListHeader, SawyerProfile},
    session::legacy::header_metadata,
};
use sawyer_runtime::repository::{
    envelope::{self, Header},
    footer,
    native::{self, ListTime},
    Profile,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, BufReader, Read, Seek, SeekFrom},
    path::Path,
};

use super::{DiscoveryError, Listing, ObservationError, Row, Selection, Source};
#[derive(Debug)]
pub struct Scan {
    pub candidates: Vec<Selection>,
    pub errors: Vec<ObservationError>,
    images: ImageListFacts,
}
/// Header observations only. A damaged body remains a candidate, so resolving
/// it cannot quietly pick an older copy instead. Canonical names always win.
pub fn scan(root: &Path, folder: &Path, profile: &SawyerProfile) -> Result<Scan, DiscoveryError> {
    let directory = root.join(folder);
    let images = image_list_facts(&directory, &profile.format())?;
    let mut result = Scan {
        candidates: vec![],
        errors: vec![],
        images,
    };
    for identity in result.images.keys() {
        let path = directory
            .join(".runtime")
            .join(format!("{identity}.session"));
        let modified = fs::metadata(&path).and_then(|m| m.modified()).ok();
        result.candidates.push(Selection {
            identity: identity.clone(),
            folder: folder.into(),
            path,
            source: Source::Canonical,
            modified,
        });
    }
    let entries = match fs::read_dir(&directory) {
        Ok(v) => v,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(result),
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
            if result.images.contains_key(&header.id) {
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
            Ok(Some(selection)) => result.candidates.push(selection),
            Ok(None) => (),
            Err(problem) => result.errors.push(ObservationError {
                path,
                identity: None,
                problem,
            }),
        }
    }
    Ok(result)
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
    let Scan {
        mut candidates,
        mut errors,
        mut images,
    } = scan(root, folder, profile)?;
    candidates.sort_by(|a, b| (&b.modified, &b.path).cmp(&(&a.modified, &a.path)));
    let mut rows = Vec::new();
    let mut seen = BTreeSet::new();
    for selection in candidates {
        if seen.contains(&selection.identity) {
            continue;
        }
        let value = (|| -> Result<Option<(ListHeader, String, Option<ListTime>)>, String> {
            match selection.source {
                Source::Canonical => {
                    let (header, time) = images
                        .remove(&selection.identity)
                        .ok_or("canonical observation missing")??;
                    let Some(display) = header.display else {
                        return Ok(None);
                    };
                    profile.validate_metadata(&display, &selection.identity)?;
                    let display: ListHeader =
                        serde_json::from_value(display).map_err(|e| e.to_string())?;
                    let label = canonical_label(&display);
                    Ok(Some((display, label, Some(time))))
                }
                Source::Legacy => {
                    let doc = read_only::read_legacy(&selection.path, &selection.identity)
                        .map_err(|e| e.to_string())?;
                    let display = ListHeader::legacy(&doc);
                    // Legacy name labels were not truncated. Keep that rule
                    // until import; canonical rows have their bounded header.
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
                }
            }
        })();
        match value {
            Ok(Some((display, label, activity))) => {
                seen.insert(selection.identity.clone());
                rows.push(Row {
                    selection,
                    display,
                    label,
                    activity,
                });
            }
            Ok(None) => (),
            Err(problem) => errors.push(ObservationError {
                path: selection.path,
                identity: Some(selection.identity),
                problem,
            }),
        }
    }
    rows.sort_by(|a, b| b.display.created_at.value.cmp(&a.display.created_at.value));
    Ok(Listing { rows, errors })
}

/// Prefix and exact lookup use the newest matching observation, without a
/// body decode. This intentionally differs from the picker's successful decode.
pub fn select<'a>(candidates: &'a [Selection], id: &str, exact: bool) -> Option<&'a Selection> {
    candidates
        .iter()
        .filter(|s| {
            if exact {
                s.identity == id
            } else {
                s.identity.starts_with(id)
            }
        })
        .max_by(|a, b| (&a.modified, &a.path).cmp(&(&b.modified, &b.path)))
}
/// Continue keeps the filesystem-time rule; the advisory runtime time is not
/// its key. Missing mtime and observed tombstones are skipped. Corrupt images
/// remain candidates so opening them reports damage instead of hiding it.
pub fn newest(scan: &Scan) -> Option<&Selection> {
    scan.candidates
        .iter()
        .filter(|s| s.modified.is_some())
        .filter(|s| !matches!(scan.images.get(&s.identity), Some(Ok((header, _))) if header.display.is_none()))
        .max_by(|a, b| (&a.modified, &a.path).cmp(&(&b.modified, &b.path)))
}

type ImageListFacts = BTreeMap<String, Result<(Header, ListTime), String>>;
fn image_list_facts(
    directory: &Path,
    format: &sawyer_runtime::repository::Format,
) -> Result<ImageListFacts, sawyer_runtime::protocol::Error> {
    let mut result = BTreeMap::new();
    let entries = match fs::read_dir(directory.join(".runtime")) {
        Ok(v) => v,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(result),
        Err(e) => return Err(sawyer_runtime::protocol::Error::Storage(e.to_string())),
    };
    for entry in entries {
        let path = entry
            .map_err(|e| sawyer_runtime::protocol::Error::Storage(e.to_string()))?
            .path();
        if path.extension().is_none_or(|ext| ext != "session") {
            continue;
        }
        let Some(id) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let observed = (|| {
            native::check_identity(id).map_err(|e| e.to_string())?;
            let mut file = File::open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let header = envelope::read_header(&mut file, format).map_err(|e| e.to_string())?;
            if header.identity != id {
                return Err("session header identity mismatch".into());
            }
            let hint = (|| {
                let offset = file.seek(SeekFrom::End(-(footer::SIZE as i64))).ok()?;
                let mut bytes = [0; footer::SIZE];
                file.read_exact(&mut bytes).ok()?;
                footer::decode(&bytes, &header, offset.checked_add(footer::SIZE as u64)?)
            })();
            let time = hint
                .map(|v| ListTime::Footer(v.changed_secs))
                .unwrap_or_else(|| {
                    file.metadata()
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map_or(ListTime::Unavailable, |v| ListTime::File(v.as_secs()))
                });
            Ok((header, time))
        })();
        result.insert(id.into(), observed);
    }
    Ok(result)
}
