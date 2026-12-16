//! Runtime prompt resources must stay LF-only in every owning crate.

use std::path::Path;

#[test]
fn platform_owned_prompt_files_are_lf_only() {
    fn check_lf_only(dir: &Path, count: &mut usize) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                check_lf_only(&path, count);
            } else if path.extension().is_some_and(|e| e == "md") {
                let bytes = std::fs::read(&path).unwrap();
                assert!(!bytes.contains(&b'\r'), "{} contains CR", path.display());
                *count += 1;
            }
        }
    }

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root_prompts = manifest_dir.join("prompts");
    let mut root_count = 0;
    check_lf_only(&root_prompts, &mut root_count);
    assert!(root_count > 0, "root prompt directory is empty");

    let crates_dir = manifest_dir.join("crates");
    if crates_dir.is_dir() {
        let mut subcrate_count = 0;
        for entry in std::fs::read_dir(&crates_dir).unwrap() {
            let prompt_dir = entry.unwrap().path().join("prompts");
            if prompt_dir.is_dir() {
                let mut crate_count = 0;
                check_lf_only(&prompt_dir, &mut crate_count);
                assert!(
                    crate_count > 0,
                    "prompt directory {} is empty",
                    prompt_dir.display()
                );
                subcrate_count += crate_count;
            }
        }
        assert!(subcrate_count > 0, "subcrate prompt directories are empty");
    }
}
