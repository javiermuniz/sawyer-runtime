//! One isolated test counts cumulative allocation, not peak memory or elapsed time.
use sawyer_runtime_messages::json_partial::parse_streaming_json;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Counting;
static BYTES: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOCATOR: Counting = Counting;

// SAFETY: System receives the original pointer and layout. The counter only
// observes allocation sizes. The default realloc also calls alloc.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[test]
fn long_unfinished_key_has_linear_allocation() {
    for size in [4096, 65536] {
        let input = format!(r#"{{"kept":123,"{}"#, "a".repeat(size));
        let before = BYTES.load(Ordering::Relaxed);
        let value = parse_streaming_json(Some(&input));
        let allocated = BYTES.load(Ordering::Relaxed) - before;
        assert_eq!(value, serde_json::json!({"kept":123}));
        assert!(
            allocated < 16 * size + 16_384,
            "{allocated} bytes for {size} characters"
        );
    }
}
