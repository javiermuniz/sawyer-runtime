//! Legacy download placement. No import or canonical-store mutation.
use super::*;
use std::{
    fs,
    io::{self, BufRead, Read, Seek, Write},
    path::Component,
};

/// Validate one portable legacy bundle name and its session header. This is a
/// pure check, not permission to write a path. Placement rechecks it itself.
pub fn validate_legacy_payload(
    identity: &str,
    name: &Path,
    bytes: &[u8],
) -> Result<(), ServiceError> {
    native::check_identity(identity)?;
    let mut components = name.components();
    let ordinary_name = matches!(components.next(), Some(Component::Normal(_)))
        && components.next().is_none()
        && name.to_str().is_some_and(|name| {
            !name.contains(['/', '\\', ':', '\0']) && name.ends_with(&format!("_{identity}.jsonl"))
        });
    if !ordinary_name || !matching_header(identity, bytes) {
        return Err(ServiceError::InvalidSource { path: name.into() });
    }
    Ok(())
}

fn matching_header(identity: &str, bytes: &[u8]) -> bool {
    let first = bytes
        .split_inclusive(|b| *b == b'\n')
        .next()
        .unwrap_or_default();
    let first = first.strip_suffix(b"\n").unwrap_or(first);
    first.len() <= sawyer_runtime::repository::envelope::HEADER_LIMIT
        && header_metadata(first).is_some_and(|header| header.id == identity)
}

impl SessionService {
    /// Place one legacy JSONL for the same identity, replacing only an ordinary
    /// same-id target. Canonical authority and active writers refuse. The daemon
    /// never imports here; the next Sawyer open does. As with the legacy writer,
    /// a failed write can leave a partial target: no atomic/durable write claim.
    pub fn place_legacy(
        &self,
        identity: &str,
        name: &Path,
        bytes: &[u8],
    ) -> Result<(), ServiceError> {
        let (_location, target) = self.legacy_destination(identity, name, bytes)?;
        fs::write(&target, bytes).map_err(|source| ServiceError::Read {
            path: target,
            source,
        })
    }

    /// Stream a completed receiver stage; the checked header bytes themselves
    /// are written, never reread from a possibly changed source. This preserves
    /// legacy placement's existing non-atomic write-failure semantics.
    pub fn place_legacy_file(
        &self,
        identity: &str,
        name: &Path,
        mut input: File,
    ) -> Result<(), ServiceError> {
        let read_error = |source| ServiceError::Read {
            path: name.into(),
            source,
        };
        let length = input.metadata().map_err(read_error)?.len();
        input.rewind().map_err(read_error)?;
        let mut input = BufReader::new(input.take(length));
        let mut header = Vec::new();
        input
            .by_ref()
            .take(sawyer_runtime::repository::envelope::HEADER_LIMIT as u64 + 2)
            .read_until(b'\n', &mut header)
            .map_err(read_error)?;
        let (_location, target) = self.legacy_destination(identity, name, &header)?;
        let write_error = |source| ServiceError::Read {
            path: target.clone(),
            source,
        };
        let mut output = File::create(&target).map_err(write_error)?;
        output.write_all(&header).map_err(write_error)?;
        let copied = io::copy(&mut input, &mut output).map_err(write_error)?;
        if copied + header.len() as u64 != length {
            return Err(write_error(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "legacy stage became shorter",
            )));
        }
        Ok(())
    }

    fn legacy_destination(
        &self,
        identity: &str,
        name: &Path,
        header: &[u8],
    ) -> Result<(native::LeasedLocation, PathBuf), ServiceError> {
        self.check_folder()?;
        validate_legacy_payload(identity, name, header)?;
        self.provision(identity)?;
        let location = native::acquire_location(&self.root, &self.relative, identity)?;
        let read_error = |path: &Path, source| ServiceError::Read {
            path: path.into(),
            source,
        };
        match fs::symlink_metadata(location.image_path()) {
            Ok(_) => {
                return Err(ServiceError::ImageExists {
                    identity: identity.into(),
                })
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(read_error(location.image_path(), error)),
        }
        let target = location.sessions_path().join(name);
        match fs::symlink_metadata(&target) {
            Ok(meta) if meta.file_type().is_file() => {
                let file = File::open(&target).map_err(|e| read_error(&target, e))?;
                let header = crate::read_only::legacy_header_prefix(&mut BufReader::with_capacity(
                    1024, file,
                ))
                .map_err(|e| read_error(&target, e))?;
                if header
                    .as_deref()
                    .is_none_or(|header| !matching_header(identity, header))
                {
                    return Err(ServiceError::InvalidSource { path: target });
                }
            }
            Ok(_) => return Err(ServiceError::InvalidSource { path: target }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(read_error(&target, error)),
        }
        // The lease is held through this write. An actor that ignores it can
        // race the path preflight, as with the existing legacy writer and mover.
        Ok((location, target))
    }
}

#[cfg(test)]
#[path = "owned_legacy_tests.rs"]
mod platform_tests;
