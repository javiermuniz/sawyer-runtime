//! Human-facing explicit-source refusal. The path is substituted last so its
//! literal braces are never treated as placeholders. This renders data only.
//! As with Path::display, a non-Unicode path uses replacement characters; that
//! display is not a reversible shell argument for such a native path.
use std::path::Path;

pub(super) fn message(identity: &str, path: &Path, windows: bool) -> String {
    let path = path.to_string_lossy();
    let rare_windows = windows
        && path
            .chars()
            .any(|c| matches!(c, '%' | '^' | '!' | '$' | '`'));
    let template = if rare_windows {
        include_str!("../prompts/session-already-imported-path.md")
    } else {
        include_str!("../prompts/session-already-imported.md")
    };
    let bare = !path.is_empty()
        && path.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(b, b'.' | b'_' | b'-' | b'/' | b':')
                || (windows && b == b'\\')
        });
    let argument = if rare_windows || bare {
        path.into_owned()
    } else if windows {
        // Windows paths cannot contain double quotes. Expansion-sensitive
        // characters took the non-command form above, for both cmd/PowerShell.
        format!("\"{path}\"")
    } else {
        format!("'{}'", path.replace('\'', "'\\''"))
    };
    template
        .trim_end()
        .replace("{id}", identity)
        .replace("{path}", &argument)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_text_for_both_platforms_and_expansion_sensitive_paths() {
        for (windows, path, argument) in [
            (false, "/root/session.session", "/root/session.session"),
            (true, r"C:\root\session.session", r"C:\root\session.session"),
            (
                true,
                r"\\?\C:\Users\runneradmin\session.session",
                r#""\\?\C:\Users\runneradmin\session.session""#,
            ),
            (false, "/a b/it's.session", "'/a b/it'\\''s.session'"),
            (
                false,
                "/$(`x`)/{id}/{path}\\file",
                "'/$(`x`)/{id}/{path}\\file'",
            ),
            (false, "/~name/file", "'/~name/file'"),
            (
                true,
                r"C:\a b\it's {id} {path}.session",
                "\"C:\\a b\\it's {id} {path}.session\"",
            ),
        ] {
            assert_eq!(
                message("id", Path::new(path), windows),
                format!("Session id is already imported. Use --session {argument} to open it.")
            );
        }
        for special in ['%', '^', '!', '$', '`'] {
            let path = format!(r"C:\a b\{special}{{id}}{{path}}.session");
            assert_eq!(message("id", Path::new(&path), true), format!("Session id is already imported. Its session file is {path}. Open it with --session and that path, quoted for your shell."));
        }
    }
}
