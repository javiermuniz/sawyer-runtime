//! An explicit file map that implements SkillSource without discovery or parsing.
//!
//! The leaf-link check and file read are separate operations. This crate is not a sandbox.
//! Ancestor links and file replacement between the two operations are not excluded.
//! By default, reads run inline on the polling thread. Callers on an async runtime
//! can pass a [`BlockingRunner`] through [`FileSource::with_runner`] to offload reads.
//! Cancellation is checked before starting the read and before returning the document.

use std::collections::{BTreeMap, BTreeSet};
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

enum Files {
    Candidates(BTreeMap<SkillKey, FileInput>),
    // The descriptors own the display locations. Open needs only the sorted keys and paths.
    Selected(Box<[(SkillKey, PathBuf)]>),
}

impl Files {
    fn get(&self, key: &SkillKey) -> Option<(&Path, Option<&FileInput>)> {
        match self {
            Self::Candidates(files) => {
                let input = files.get(key)?;
                Some((&input.path, Some(input)))
            }
            Self::Selected(files) => {
                let i = files.binary_search_by(|(k, _)| k.cmp(key)).ok()?;
                Some((&files[i].1, None))
            }
        }
    }
}

/// Keys are opaque: a requested key is never parsed or joined to a directory.
pub struct FileSource {
    files: Files,
    runner: Option<Arc<dyn BlockingRunner>>,
}

impl FileSource {
    pub fn new(files: BTreeMap<SkillKey, FileInput>) -> Self {
        Self {
            files: Files::Candidates(files),
            runner: None,
        }
    }

    /// Create a file source that offloads blocking file reads through `runner`.
    pub fn with_runner(
        files: BTreeMap<SkillKey, FileInput>,
        runner: Arc<dyn BlockingRunner>,
    ) -> Self {
        Self {
            files: Files::Candidates(files),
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
    input: Option<&FileInput>,
    signal: &AbortSignal,
) -> Result<SkillDocument, SkillLoadError> {
    if signal.aborted() {
        return Err(SkillLoadError::Cancelled);
    }
    Ok(SkillDocument {
        text: text.map_err(|error| SkillLoadError::Source(error.to_string()))?,
        fallback_name: input.map(|i| i.fallback_name.clone()).unwrap_or_default(),
        display_location: input.and_then(|i| i.display_location.clone()),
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
            let (path, input) = self
                .files
                .get(&key)
                .ok_or(SkillLoadError::NotFound(key.0))?;
            let text = match &self.runner {
                Some(runner) => {
                    let path = path.to_owned();
                    runner.run(Box::new(move || read_file(&path))).await
                }
                None => read_file(path),
            };
            complete_read(text, input, &signal)
        })
    }

    fn retain_for_open(&mut self, accepted: &BTreeSet<SkillKey>) {
        if let Files::Candidates(files) = &mut self.files {
            let selected = std::mem::take(files)
                .into_iter()
                .filter(|(key, _)| accepted.contains(key))
                .map(|(key, input)| (key, input.path))
                .collect();
            self.files = Files::Selected(selected);
        }
    }
}

#[cfg(test)]
mod platform_tests {
    use super::*;
    use futures::executor::block_on;
    use proptest::prelude::*;
    use sawyer_runtime_skills::{Access, Catalog, DiagnosticKind};
    use std::sync::atomic::{AtomicUsize, Ordering};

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
            complete_read(text, Some(&file), &signal),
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
    fn catalog_keeps_loader_metadata_and_reads_fresh_text_by_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("first.md");
        let other = dir.path().join("other.md");
        std::fs::write(&path, "---\nname: loaded\ndescription: first\n---\nold").unwrap();
        std::fs::write(&other, "---\ndescription: second\n---\nbody").unwrap();
        let first = SkillKey("z".into());
        let second = SkillKey("a".into());
        let duplicate = SkillKey("b".into());
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let runner = move |work: Box<dyn FnOnce() -> io::Result<String> + Send>| {
            count.fetch_add(1, Ordering::Relaxed);
            async move { work() }
        };
        let files = [
            (first.clone(), input(path.clone())),
            (second.clone(), input(other)),
            (duplicate.clone(), input(path.clone())),
        ];
        let source = FileSource::with_runner(files.into(), Arc::new(runner));
        let (catalog, diagnostics) = block_on(Catalog::load(
            Arc::new(source),
            [first.clone(), duplicate.clone(), second.clone()],
            AbortSignal::new(),
        ))
        .unwrap();
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(
            diagnostics[0].kind,
            DiagnosticKind::DuplicateName("loaded".into())
        );
        let entries = catalog.entries();
        assert_eq!(entries[0].metadata.name, "loaded");
        assert_eq!(entries[0].metadata.description, "first");
        assert_eq!(entries[0].display_location.as_deref(), Some("display-only"));
        assert_eq!(entries[1].metadata.name, "fallback");

        std::fs::write(path, "new").unwrap();
        let open = |key| block_on(catalog.open(key, Access::Model, AbortSignal::new()));
        assert_eq!(open(&first).unwrap().text, "new");
        assert!(open(&second).unwrap().text.ends_with("body"));
        assert!(matches!(open(&duplicate), Err(SkillLoadError::NotFound(_))));
        assert_eq!(calls.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn catalog_does_not_prune_a_shared_file_source() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("valid.md");
        let other = dir.path().join("refused.md");
        std::fs::write(&path, "---\ndescription: useful\n---\n").unwrap();
        std::fs::write(&other, "no description").unwrap();
        let accepted = SkillKey("accepted".into());
        let refused = SkillKey("refused".into());
        let files = [
            (accepted.clone(), input(path)),
            (refused.clone(), input(other)),
        ];
        let source = Arc::new(FileSource::new(files.into()));
        let (catalog, _) = block_on(Catalog::load(
            source.clone(),
            [accepted.clone(), refused.clone()],
            AbortSignal::new(),
        ))
        .unwrap();
        assert_eq!(catalog.entries().len(), 1);
        for key in [accepted, refused] {
            let doc = block_on(source.load(key, AbortSignal::new())).unwrap();
            assert_eq!(doc.fallback_name, "fallback");
            assert_eq!(doc.display_location.as_deref(), Some("display-only"));
        }
    }

    #[test]
    fn blocking_runner_seam_offloads_read_and_respects_cancellation() {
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
