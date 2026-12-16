//! Frozen pre-J147 collector. No visitor call.
#![allow(dead_code)]
use super::*;
use std::collections::BTreeMap;
/// Image names shadow legacy names even when their bounded header is invalid.
pub fn headers(
    sessions: &Path,
    format: &Format,
) -> Result<BTreeMap<String, Result<Header, String>>, Error> {
    header_facts(sessions, format, |path, identity, format| {
        let file = File::open(path).map_err(|e| path_error(path, e))?;
        read_checked_header(file, identity, format).map_err(|e| e.to_string())
    })
}

pub type ImageListFacts = BTreeMap<String, Result<(Header, ListTime), String>>;
/// Bounded header and last 96-byte footer observations for canonical names.
/// These are list hints, not body validation. A rejected footer falls back to
/// the same open file handle's modification time; content recovery ignores it.
/// Deleted and corrupt names remain present so consumers can suppress legacy.
pub fn image_list_facts(sessions: &Path, format: &Format) -> Result<ImageListFacts, Error> {
    header_facts(sessions, format, |path, identity, format| {
        read_header_time(path, identity, format)
            .map(|(header, time, _)| (header, time))
            .map_err(|e| e.to_string())
    })
}

type HeaderFacts<T> = BTreeMap<String, Result<T, String>>;
fn header_facts<T>(
    sessions: &Path,
    format: &Format,
    read: impl Fn(&Path, &str, &Format) -> Result<T, String>,
) -> Result<HeaderFacts<T>, Error> {
    let mut result = BTreeMap::new();
    let entries = match fs::read_dir(sessions.join(".runtime")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(result),
        Err(e) => return Err(storage(e)),
    };
    for entry in entries {
        let path = entry.map_err(storage)?.path();
        if path.extension().is_none_or(|ext| ext != "session") {
            continue;
        }
        let Some(identity) = path.file_stem().and_then(|name| name.to_str()) else {
            continue;
        };
        let header = check_identity(identity)
            .map_err(|e| e.to_string())
            .and_then(|()| read(&path, identity, format));
        result.insert(identity.to_owned(), header);
    }
    Ok(result)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListRow {
    pub identity: String,
    pub display: serde_json::Value,
    /// None for a legacy row, whose header remains the consumer's source.
    pub time: Option<ListTime>,
}
#[derive(Debug, Default)]
pub struct Listing {
    pub rows: Vec<ListRow>,
    pub errors: BTreeMap<String, String>,
}
/// No body decode or import. An invalid legacy tail is diagnosed on open.
pub fn list(sessions: &Path, profile: &dyn Profile) -> Result<Listing, Error> {
    let images = image_list_facts(sessions, &profile.format())?;
    let mut listing = Listing::default();
    for (identity, header) in &images {
        match header {
            Ok((
                Header {
                    display: Some(display),
                    ..
                },
                time,
            )) => listing.rows.push(ListRow {
                identity: identity.clone(),
                display: display.clone(),
                time: Some(*time),
            }),
            Ok(_) => {}
            Err(error) => {
                listing.errors.insert(identity.clone(), error.clone());
            }
        }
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
                if images.contains_key(identity) {
                    continue;
                }
                let header = check_identity(identity)
                    .map_err(|e| e.to_string())
                    .and_then(|()| {
                        legacy_header(&path, identity, profile).map_err(|e| e.to_string())
                    });
                match header {
                    Ok(Some(display)) => listing.rows.push(ListRow {
                        identity: identity.into(),
                        display,
                        time: None,
                    }),
                    Ok(None) => {}
                    Err(error) => {
                        listing.errors.insert(identity.into(), error);
                    }
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(storage(e)),
    }
    Ok(listing)
}
