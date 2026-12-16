//! Per-thread allocation counts for synchronous executor fixtures. Other test
//! threads are excluded. No production allocator or dependency changes.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};
thread_local! {
    static CALLS: Cell<Option<usize>> = const { Cell::new(None) };
    static MEMORY: Cell<Option<Memory>> = const { Cell::new(None) };
}
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Memory {
    pub live: i64,
    pub peak: i64,
}
fn changed(bytes: i64) {
    let _ = MEMORY.try_with(|counter| {
        if let Some(mut value) = counter.get() {
            value.live += bytes;
            value.peak = value.peak.max(value.live);
            counter.set(Some(value));
        }
    });
}
struct Counting;
#[global_allocator]
static ALLOCATOR: Counting = Counting;
fn allocated() {
    let _ = CALLS.try_with(|counter| {
        if let Some(n) = counter.get() {
            counter.set(Some(n + 1));
        }
    });
}
// SAFETY: pointer, size and alignment are forwarded unchanged to System. The
// thread-local counter inspects no allocated memory and requires no allocation.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            allocated();
            changed(layout.size() as i64);
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            allocated();
            changed(layout.size() as i64);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        changed(-(layout.size() as i64));
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let pointer = unsafe { System.realloc(pointer, layout, size) };
        if !pointer.is_null() {
            allocated();
            changed(size as i64 - layout.size() as i64);
        }
        pointer
    }
}
pub(crate) fn count<T>(work: impl FnOnce() -> T) -> (T, usize) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CALLS.with(|c| c.set(None));
        }
    }
    CALLS.with(|c| {
        assert!(c.get().is_none(), "nested measurement");
        c.set(Some(0));
    });
    let reset = Reset;
    let result = work();
    let count = CALLS.with(|c| c.get().unwrap_or(0));
    drop(reset);
    (result, count)
}

/// Net live bytes relative to the beginning of this synchronous window. Keep
/// preexisting fixture values alive until after it; otherwise their free is a
/// negative delta. No claim about RSS, allocator arenas or other threads.
pub(crate) fn memory<T>(work: impl FnOnce() -> T) -> (T, Memory) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            MEMORY.with(|c| c.set(None));
        }
    }
    MEMORY.with(|c| {
        assert!(c.get().is_none(), "nested memory measurement");
        c.set(Some(Memory::default()));
    });
    let reset = Reset;
    let value = work();
    let memory = current_memory();
    drop(reset);
    (value, memory)
}

/// Snapshot inside an active measurement window, without allocating.
pub(crate) fn current_memory() -> Memory {
    MEMORY.with(|c| c.get().unwrap_or_default())
}
