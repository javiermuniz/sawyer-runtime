//! One test per executable keeps other workloads out of the process counters.
use sawyer_runtime::host_value::NamespaceRecord;
use sawyer_runtime_session::{owned::SessionService, runtime_archive::LEGACY};
use serde_json::json;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    fs::{self, File},
    io::Write,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

struct CountingAlloc;
#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn add(size: usize) {
    let live = LIVE.fetch_add(size, Relaxed).wrapping_add(size);
    PEAK.fetch_max(live, Relaxed);
}

// SAFETY: All operations pass the original arguments to System. The counters
// use only requested sizes and do not access the allocated memory.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            add(layout.size());
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            add(layout.size());
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Relaxed);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let ptr = unsafe { System.realloc(ptr, layout, size) };
        if !ptr.is_null() {
            LIVE.fetch_sub(layout.size(), Relaxed);
            add(size);
        }
        ptr
    }
}

#[derive(Debug)]
struct Heap {
    peak: usize,
    retained: usize,
}

fn measure<T>(open: impl FnOnce() -> T) -> (T, Heap) {
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    let repo = open();
    let heap = Heap {
        peak: PEAK.load(Relaxed) - base,
        retained: LIVE.load(Relaxed) - base,
    };
    (repo, heap)
}

#[test]
fn first_import_and_owning_reopen() {
    let mut results = Vec::new();
    for (lines, width, bytes) in [
        (640usize, 4096, 2_698_735),
        (1056, 320, 465_662),
        (160, 65536, 10_504_975),
        (512, 65536, 33_616_239),
    ] {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("folder");
        fs::create_dir(&folder).unwrap();
        let path = folder.join("stamp_source.jsonl");
        let mut file = File::create(&path).unwrap();
        let header =
            json!({"type":"session","version":3,"id":"source","timestamp":"then","cwd":"work"});
        writeln!(file, "{header}").unwrap();
        for i in 0..lines {
            let entry = json!({
                "type":"message", "id":format!("m{i}"),
                "parentId":i.checked_sub(1).map(|p|format!("m{p}")), "timestamp":"then",
                "message":{"role":"user","timestamp":0,"content":"x".repeat(width)}
            });
            writeln!(file, "{entry}").unwrap();
        }
        assert_eq!(file.metadata().unwrap().len(), bytes);
        drop(file);
        let service = SessionService::new(
            root.path().into(),
            "folder".into(),
            "scope".into(),
            Default::default(),
        );
        let (repo, import) = measure(|| service.open_explicit_legacy(&path).unwrap());
        let pinned = {
            let cp = repo.read_checkpoint().unwrap().unwrap();
            assert_eq!(cp.messages.len(), lines);
            matches!(&cp.host.as_object().unwrap().records()[LEGACY],
                NamespaceRecord::Pinned(pin) if pin.bytes() as u64 == bytes)
        };
        drop(repo);
        let (repo, reopen) = measure(|| service.open_existing("source", None).unwrap());
        assert_eq!(
            repo.read_checkpoint().unwrap().unwrap().messages.len(),
            lines
        );
        eprintln!(
            "{lines} x {width} bytes={bytes} import={import:?} reopen={reopen:?} ratio={:.3}",
            import.peak as f64 / reopen.peak as f64
        );
        results.push((width, bytes, import, reopen, pinned));
    }
    // Print every row before the limits reject an older revision.
    for (width, bytes, import, reopen, pinned) in results {
        assert!(pinned, "import did not pin {bytes} source bytes");
        // Allow one input buffer during import. Do not retain it after commit.
        assert!(import.peak <= 2 * reopen.peak, "{import:?} {reopen:?}");
        assert!(
            import.retained <= reopen.retained + 64 * 1024,
            "{import:?} {reopen:?}"
        );
        if width == 65536 {
            // A larger reopen must not hide a second copy of the payload.
            assert!(
                import.peak <= import.retained + bytes as usize + 512 * 1024,
                "{import:?}"
            );
        }
    }
}
