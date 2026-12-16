//! Measure the live heap that Catalog releases on drop, not peak allocation or RSS.
//! Run `cargo test -p sawyer-runtime-skills-fs --test catalog_retention -- --nocapture`.
//!
//! Linux x86-64, Rust 1.96.1, 128 files of 512 B, 28 B per display path:
//! | Accepted | 8568cd0 | After |
//! | ---: | ---: | ---: |
//! | 128 | 42,328 B | 30,912 B |
//! | 0 | 22,488 B | 0 B |
//! | 64 | 32,408 B | 15,488 B |
//! The controls below account for different path lengths and platform layouts.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::error::Error;
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use sawyer_runtime_interfaces::{AbortSignal, SkillKey};
use sawyer_runtime_skills::{Catalog, DiagnosticKind, ParseError};
use sawyer_runtime_skills_fs::{FileInput, FileSource};

struct Counting;

#[global_allocator]
static ALLOCATOR: Counting = Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

// SAFETY: Forward each pointer and layout to System without changes. The counter
// uses no heap storage. The default realloc uses alloc and dealloc.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.set(LIVE.get().wrapping_add_unsigned(layout.size()));
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.set(LIVE.get().wrapping_sub_unsigned(layout.size()));
    }
}

fn retained(
    dir: &Path,
    candidates: usize,
    accepted: usize,
    display: bool,
) -> Result<isize, Box<dyn Error>> {
    let key = |i| SkillKey(format!("key-{i:03}"));
    let mut files = Vec::with_capacity(candidates);
    for i in 0..candidates {
        let path = dir.join(format!("skill-{i:03}.md"));
        let header = if i < accepted {
            format!("---\nname: skill-{i:03}\ndescription: useful\n---\n")
        } else {
            String::new()
        };
        std::fs::write(&path, format!("{header:x<512}"))?;
        let input = FileInput {
            display_location: display.then(|| path.display().to_string()),
            path,
            fallback_name: "fallback".into(),
        };
        files.push((key(i), input));
    }
    let (catalog, diagnostics) = block_on(Catalog::load(
        Arc::new(FileSource::new(BTreeMap::from_iter(files))),
        (0..candidates).map(key),
        AbortSignal::new(),
    ))?;
    assert_eq!(catalog.entries().len(), accepted);
    assert_eq!(diagnostics.len(), candidates - accepted);
    assert!(diagnostics.iter().all(|d| matches!(
        d.kind,
        DiagnosticKind::Parse(ParseError::MissingDescription)
    )));
    drop(diagnostics);

    // Inline reads and block_on keep all catalog allocations on this thread.
    let before = LIVE.get();
    drop(catalog);
    let bytes = before - LIVE.get();
    eprintln!("candidates={candidates} accepted={accepted} display={display} retained={bytes} B");
    Ok(bytes)
}

#[test]
fn catalog_retains_only_accepted_files_and_one_display_per_entry() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let dir = dir.path();
    let accepted = retained(dir, 128, 128, true)?;
    let refused = retained(dir, 128, 0, true)?;
    let mixed = retained(dir, 128, 64, true)?;
    let half = retained(dir, 64, 64, true)?;
    let no_display = retained(dir, 128, 128, false)?;
    let display_bytes = dir.join("skill-000.md").display().to_string().len();
    assert_eq!(refused, 0);
    assert_eq!(mixed, half);
    assert_eq!(accepted - no_display, (128 * display_bytes) as isize);
    Ok(())
}
