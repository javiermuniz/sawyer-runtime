//! Explicit session locations. Creation cwd is never used to locate a file.
use std::{
    fs,
    path::{Path, PathBuf},
};

/// The legacy CLI's cwd-folder encoding. No environment read or filesystem use.
pub fn cwd_segment(cwd: &Path) -> String {
    let raw = cwd.to_string_lossy();
    // canonicalize() returns a verbatim Windows path. Disk and UNC aliases
    // select the same session folder as their ordinary GetCurrentDirectory form.
    #[cfg(windows)]
    let raw = match cwd.components().next() {
        Some(std::path::Component::Prefix(prefix)) => match prefix.kind() {
            std::path::Prefix::VerbatimDisk(_) => raw.trim_start_matches(r"\\?\"),
            std::path::Prefix::VerbatimUNC(_, _) => raw.trim_start_matches(r"\\?\UNC\"),
            _ => &raw,
        },
        _ => &raw,
    };
    let trimmed = raw.trim_start_matches(['/', '\\']);
    let replaced: String = trimmed
        .chars()
        .map(|ch| {
            if matches!(ch, '/' | '\\' | ':') {
                '-'
            } else {
                ch
            }
        })
        .collect();
    format!("--{replaced}--")
}

/// Canonical image filename in one selected session folder. This is a
/// display/lookup path. It does not acquire a lease or validate an identity.
pub fn image_path(session_folder: &Path, identity: &str) -> PathBuf {
    session_folder
        .join(".runtime")
        .join(format!("{identity}.session"))
}

/// Children of a session opened by identity stay under that session's project,
/// including when the caller launched from another cwd or selected a child.
pub fn child_folder(session_folder: &Path) -> PathBuf {
    if session_folder.ends_with("subagents") && session_folder.components().count() == 2 {
        session_folder.to_owned()
    } else {
        session_folder.join("subagents")
    }
}

/// Layout shared by owned services and explicit canonical-path resolution.
pub(crate) fn is_session_folder(folder: &Path) -> bool {
    use std::path::Component;
    let mut parts = folder.components();
    matches!(parts.next(), Some(Component::Normal(_)))
        && match parts.next() {
            None => true,
            Some(Component::Normal(child)) if child == "subagents" => parts.next().is_none(),
            _ => false,
        }
}

/// Only proven containment in a session layout chooses the source folder. The caller must retain
/// the source when None; this never manufactures cleanup authority.
pub(crate) fn contained_source_folder(root: &Path, path: &Path) -> Option<PathBuf> {
    let root = fs::canonicalize(root).ok()?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = fs::canonicalize(parent).ok()?;
    let relative = parent.strip_prefix(root).ok()?;
    is_session_folder(relative).then(|| relative.to_path_buf())
}

/// Provision only the configured root before entering the identity protocol.
/// Existing links are host-provisioned; prepare/sync operate on their target.
/// The root entry is flushed from its parent on every owned call. Higher
/// components above that parent remain a host durability assumption.
pub(crate) fn provision_root(root: &Path) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};
    // Windows resolves ".." lexically. Check the directory it leaves, so a
    // missing or non-directory component cannot disappear before provisioning.
    #[cfg(windows)]
    {
        let mut parts = root.components();
        while let Some(component) = parts.next_back() {
            if component == std::path::Component::ParentDir
                && !parts.as_path().as_os_str().is_empty()
                && !fs::metadata(parts.as_path())?.is_dir()
            {
                return Err(ErrorKind::NotADirectory.into());
            }
        }
    }
    let root = match fs::canonicalize(root) {
        Ok(path) => path,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if fs::symlink_metadata(root).is_ok() {
                return Err(error);
            }
            root.to_path_buf()
        }
        Err(error) => return Err(error),
    };
    let Some(name) = root.file_name() else {
        if root.has_root() && root.is_dir() {
            return Ok(());
        }
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "session root has no normal final component",
        ));
    };
    let mut missing = vec![name.to_os_string()];
    let mut parent = root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let anchor = loop {
        match fs::canonicalize(&parent) {
            Ok(anchor) => break anchor,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                if fs::symlink_metadata(&parent).is_ok() {
                    return Err(error);
                }
                let name = parent.file_name().ok_or_else(|| {
                    Error::new(
                        ErrorKind::InvalidInput,
                        "missing root path has a non-normal component",
                    )
                })?;
                missing.push(name.to_os_string());
                parent = parent
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf();
            }
            Err(error) => return Err(error),
        }
    };
    let relative: PathBuf = missing.into_iter().rev().collect();
    let directory = sawyer_runtime::durable_file::Directory::prepare(&anchor, &relative)?;
    directory.sync()
}

#[cfg(test)]
mod platform_tests {
    use super::*;
    use proptest::prelude::*;
    #[cfg(windows)]
    #[test]
    fn verbatim_disk_and_share_use_the_existing_session_folder() {
        for (ordinary, verbatim) in [
            (r"C:\work\app", r"\\?\C:\work\app"),
            (r"\\host\share\app", r"\\?\UNC\host\share\app"),
        ] {
            assert_eq!(
                cwd_segment(Path::new(ordinary)),
                cwd_segment(Path::new(verbatim))
            );
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_cwd_segment_matches_original_formula(text in "(?s).{0,150}") {
            let expected=format!("--{}--",text.trim_start_matches(['/', '\\']).replace(['/', '\\', ':'],"-"));
            prop_assert_eq!(cwd_segment(Path::new(&text)),expected);
        }

        #[test]
        fn prop_session_layout_matches_generated_segments(
            parts in proptest::collection::vec(prop_oneof!["[a-z]{1,12}", Just("subagents".to_owned()), Just("..".to_owned())], 0..6),
            absolute in any::<bool>(),
        ) {
            let mut path = if absolute { PathBuf::from(std::path::MAIN_SEPARATOR_STR) } else { PathBuf::new() };
            for part in &parts { path.push(part); }
            let expected = !absolute
                && !parts.iter().any(|part| part == "..")
                && (parts.len() == 1 || (parts.len() == 2 && parts[1] == "subagents"));
            prop_assert_eq!(is_session_folder(&path), expected);
        }
    }
}
