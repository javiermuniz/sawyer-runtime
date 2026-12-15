//! An explicit file map that implements SkillSource without discovery or parsing.
//!
//! The leaf-link check and file read are separate operations. This crate is not a sandbox.
//! Ancestor links and file replacement between the two operations are not excluded.
//! By default, reads run inline on the polling thread. Callers on an async runtime
//! can pass a [`BlockingRunner`] through [`FileSource::with_runner`] to offload reads.
//! Cancellation is checked before starting the read and before returning the document.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::future::BoxFuture;
use sawyer_runtime_interfaces::{
    AbortSignal, SkillDocument, SkillKey, SkillLoadError, SkillSource,
};

/// Blocking executor seam for offloading filesystem reads from async worker threads.
pub trait BlockingRunner: Send + Sync {
    fn run(
        &self,
        work: Box<dyn FnOnce() -> io::Result<String> + Send + 'static>,
    ) -> BoxFuture<'static, io::Result<String>>;
}

impl<F, Fut> BlockingRunner for F
where
    F: Fn(Box<dyn FnOnce() -> io::Result<String> + Send + 'static>) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = io::Result<String>> + Send + 'static,
{
    fn run(
        &self,
        work: Box<dyn FnOnce() -> io::Result<String> + Send + 'static>,
    ) -> BoxFuture<'static, io::Result<String>> {
        Box::pin((self)(work))
    }
}

#[derive(Clone, Debug)]
pub struct FileInput {
    pub path: PathBuf,
    pub fallback_name: String,
    pub display_location: Option<String>,
}

/// Keys are opaque: a requested key is never parsed or joined to a directory.
pub struct FileSource {
    files: BTreeMap<SkillKey, FileInput>,
    runner: Option<Arc<dyn BlockingRunner>>,
}

impl FileSource {
    pub fn new(files: BTreeMap<SkillKey, FileInput>) -> Self {
        Self {
            files,
            runner: None,
        }
    }

    /// Create a file source that offloads blocking file reads through `runner`.
    pub fn with_runner(
        files: BTreeMap<SkillKey, FileInput>,
        runner: Arc<dyn BlockingRunner>,
    ) -> Self {
        Self {
            files,
            runner: Some(runner),
        }
    }
}

/// Preserve the existing leaf-link rejection, returning untrimmed text.
/// Checking the leaf and reading are not atomic; see the crate-level limits.
pub fn read_file(path: &Path) -> io::Result<String> {
    if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "skill file is a symbolic link",
        ));
    }
    std::fs::read_to_string(path)
}

fn complete_read(
    text: io::Result<String>,
    input: &FileInput,
    signal: &AbortSignal,
) -> Result<SkillDocument, SkillLoadError> {
    if signal.aborted() {
        return Err(SkillLoadError::Cancelled);
    }
    Ok(SkillDocument {
        text: text.map_err(|error| SkillLoadError::Source(error.to_string()))?,
        fallback_name: input.fallback_name.clone(),
        display_location: input.display_location.clone(),
    })
}

impl SkillSource for FileSource {
    fn load(
        &self,
        key: SkillKey,
        signal: AbortSignal,
    ) -> BoxFuture<'_, Result<SkillDocument, SkillLoadError>> {
        Box::pin(async move {
            if signal.aborted() {
                return Err(SkillLoadError::Cancelled);
            }
            let input = self
                .files
                .get(&key)
                .ok_or(SkillLoadError::NotFound(key.0))?;
            let text = match &self.runner {
                Some(runner) => {
                    let path = input.path.clone();
                    runner.run(Box::new(move || read_file(&path))).await
                }
                None => read_file(&input.path),
            };
            complete_read(text, input, &signal)
        })
    }
}

#[cfg(test)]
mod platform_tests {
    use super::*;
    use futures::executor::block_on;
    use proptest::prelude::*;

    fn input(path: PathBuf) -> FileInput {
        FileInput {
            path,
            fallback_name: "fallback".into(),
            display_location: Some("display-only".into()),
        }
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn prop_explicit_map_preserves_bytes_and_opaque_key(text in any::<String>(),key in any::<String>()) {
            let dir=tempfile::tempdir().unwrap();
            let path=dir.path().join("fixed.md");std::fs::write(&path,&text).unwrap();
            let source=FileSource::new([(SkillKey(key.clone()),input(path))].into());
            let doc=block_on(source.load(SkillKey(key),AbortSignal::new())).unwrap();
            prop_assert_eq!(doc.text,text);
            prop_assert_eq!(doc.fallback_name,"fallback");
            prop_assert_eq!(doc.display_location,Some("display-only".into()));
        }
    }
    #[test]
    fn unknown_key_cannot_read_a_file_or_display_location() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secret.md");
        std::fs::write(&path, "payload").unwrap();
        let source = FileSource::new([(SkillKey("allowed".into()), input(path.clone()))].into());
        for name in [
            path.to_string_lossy().into_owned(),
            "display-only".into(),
            "../secret.md".into(),
        ] {
            assert!(matches!(
                block_on(source.load(SkillKey(name), AbortSignal::new())),
                Err(SkillLoadError::NotFound(_))
            ));
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), "payload");
    }
    #[test]
    fn missing_directory_and_non_utf8_inputs_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = dir.path().join("bytes");
        std::fs::write(&bytes, [0xff]).unwrap();
        for path in [dir.path().join("missing"), dir.path().to_owned(), bytes] {
            let source = FileSource::new([(SkillKey("key".into()), input(path))].into());
            assert!(matches!(
                block_on(source.load(SkillKey("key".into()), AbortSignal::new())),
                Err(SkillLoadError::Source(_))
            ));
        }
    }
    #[test]
    fn cancellation_refuses_before_read_and_after_read_completion() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("text.md");
        std::fs::write(&path, "payload").unwrap();
        let file = input(path);
        let source = FileSource::new([(SkillKey("key".into()), file.clone())].into());
        let signal = AbortSignal::new();
        let future = source.load(SkillKey("key".into()), signal.clone());
        signal.abort();
        assert_eq!(block_on(future), Err(SkillLoadError::Cancelled));
        // Exercise the post-read decision deterministically, not a timed syscall race.
        let signal = AbortSignal::new();
        let text = read_file(&file.path);
        signal.abort();
        assert_eq!(
            complete_read(text, &file, &signal),
            Err(SkillLoadError::Cancelled)
        );
    }
    #[cfg(unix)]
    #[test]
    fn linked_leaf_is_refused_while_ancestor_link_is_an_explicit_limit() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::write(real.join("text.md"), "payload").unwrap();
        let leaf = dir.path().join("leaf.md");
        std::os::unix::fs::symlink(real.join("text.md"), &leaf).unwrap();
        assert!(read_file(&leaf).is_err());
        let ancestor = dir.path().join("ancestor");
        std::os::unix::fs::symlink(&real, &ancestor).unwrap();
        assert_eq!(read_file(&ancestor.join("text.md")).unwrap(), "payload");
        assert_eq!(
            std::fs::read_to_string(real.join("text.md")).unwrap(),
            "payload"
        );
    }

    #[test]
    fn blocking_runner_seam_offloads_read_and_respects_cancellation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offloaded.md");
        std::fs::write(&path, "offloaded payload").unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let runner: Arc<dyn BlockingRunner> = Arc::new(
            move |work: Box<dyn FnOnce() -> io::Result<String> + Send + 'static>| {
                calls_clone.fetch_add(1, Ordering::SeqCst);
                let handle = std::thread::spawn(work);
                async move {
                    handle
                        .join()
                        .unwrap_or_else(|_| Err(io::Error::other("blocking worker panicked")))
                }
            },
        );
        let source =
            FileSource::with_runner([(SkillKey("key".into()), input(path))].into(), runner);
        let doc = block_on(source.load(SkillKey("key".into()), AbortSignal::new())).unwrap();
        assert_eq!(doc.text, "offloaded payload");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Pre-aborted load must not dispatch work to the blocking runner.
        let aborted = AbortSignal::new();
        aborted.abort();
        assert_eq!(
            block_on(source.load(SkillKey("key".into()), aborted)),
            Err(SkillLoadError::Cancelled)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
