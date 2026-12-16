//! Allocation, not elapsed time, catches the former quadratic fragment copy.
//! This isolated test executable has one test and no network/runtime workers.
use futures::StreamExt;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    io::Cursor,
    sync::atomic::{AtomicUsize, Ordering},
    task::Poll,
};

struct Alloc;
static TOTAL: AtomicUsize = AtomicUsize::new(0);
// SAFETY: every operation forwards its original allocation/layout to System;
// counters observe requested sizes and never inspect or alter the allocations.
unsafe impl GlobalAlloc for Alloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        TOTAL.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        TOTAL.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        TOTAL.fetch_add(size, Ordering::Relaxed);
        unsafe { System.realloc(pointer, layout, size) }
    }
}
#[global_allocator]
static ALLOC: Alloc = Alloc;

#[test]
fn fragmented_mebibyte_line_has_linear_total_allocation() {
    const SIZE: usize = 1024 * 1024;
    const LIMIT: usize = 8 * SIZE + 128 * 1024;
    let mut at = 0;
    let before = TOTAL.load(Ordering::Relaxed);
    let input = futures::stream::poll_fn(move |_| {
        let prefix = b"data: ";
        let total = prefix.len() + SIZE + 2;
        if at == total {
            return Poll::Ready(None);
        }
        let len = 4096.min(total - at);
        let chunk: Vec<u8> = (at..at + len)
            .map(|i| {
                if i < prefix.len() {
                    prefix[i]
                } else if i < prefix.len() + SIZE {
                    b'a'
                } else {
                    b'\n'
                }
            })
            .collect();
        at += len;
        Poll::Ready(Some(Ok::<_, std::io::Error>(Cursor::new(chunk))))
    });
    let mut events = sse_stream::SseStream::from_bytes_stream(input);
    let event = futures::executor::block_on(events.next())
        .expect("event")
        .expect("valid framing");
    assert_eq!(event.data.expect("data").len(), SIZE);
    assert!(futures::executor::block_on(events.next()).is_none());
    let allocated = TOTAL.load(Ordering::Relaxed) - before;
    assert!(
        allocated <= LIMIT,
        "allocated {allocated} B, limit {LIMIT} B"
    );
    eprintln!("allocated={allocated} limit={LIMIT} payload={SIZE} chunk=4096");
}
