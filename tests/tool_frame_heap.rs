//! This binary has one test. Measure live requested bytes, not cumulative allocation or RSS.
#![allow(clippy::unwrap_used)]
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    conformance::{calls::*, canonical},
    protocol::*,
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec, Profile,
    },
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

struct Meter;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
fn add(n: usize) {
    PEAK.fetch_max(LIVE.fetch_add(n, Relaxed) + n, Relaxed);
}
// SAFETY: Forward each request unchanged. Count only successful allocations.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            add(l.size())
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, size: usize) -> *mut u8 {
        let next = unsafe { System.realloc(p, l, size) };
        if !next.is_null() {
            if size >= l.size() {
                add(size - l.size())
            } else {
                LIVE.fetch_sub(l.size() - size, Relaxed);
            }
        }
        next
    }
}
#[global_allocator]
static METER: Meter = Meter;

fn round(args: usize, results: usize, split: bool) -> (usize, usize) {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let owner = cp.claim_owner().unwrap();
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!()
    };
    let profile = canonical::profile(&cp);
    let image = |cp: &Checkpoint, revision| Envelope {
        changed_secs: 1,
        schema: SCHEMA,
        profile: profile.format(),
        identity: "kernel".into(),
        revision,
        body: Body::Live(Box::new(Live {
            checkpoint: cp.clone().into(),
            display: profile.metadata(cp).unwrap(),
        })),
    };
    let mut before = image(&cp, 1);
    let start = file_codec::snapshot(&before, &profile).unwrap().len();
    let mut pos = file_codec::Position {
        revision: 1,
        snapshot_bytes: start,
        valid_bytes: start,
    };
    let mut peak = 0;
    let mut extra = 0;
    let mut frames = [0; 7];
    let mut append = |cp: &Checkpoint| {
        let after = image(cp, before.revision + 1);
        let base = LIVE.load(Relaxed);
        PEAK.store(base, Relaxed);
        let bytes = file_codec::append(&before, &after, pos, &profile).unwrap();
        let high = PEAK.load(Relaxed);
        peak = peak.max(high);
        extra = extra.max(high - base);
        frames[pos.revision as usize - 1] = bytes.len();
        pos.valid_bytes += bytes.len();
        pos.revision += 1;
        before = after;
    };
    model_calls(
        &mut (&mut cp, &owner),
        &operation,
        "answer",
        [call(
            "id",
            "tool",
            serde_json::json!({"x":"a".repeat(args)}),
        )],
    );
    append(&cp);
    let offer = grant(cp.advance(&owner).unwrap(), EffectClass::ReadOnly, false);
    if split {
        append(&cp)
    }
    assert!(cp.authorize(offer).unwrap());
    if split {
        append(&cp)
    }
    let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
        panic!()
    };
    append(&cp);
    assert!(cp
        .tool_result(&dispatch, known("b".repeat(results).into()))
        .unwrap());
    drop(dispatch);
    if split {
        append(&cp)
    }
    assert!(cp.pair_tools(&owner).unwrap());
    append(&cp);
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    append(&cp);
    let total = pos.valid_bytes - start;
    eprintln!("split={split} args={args} results={results} peak={peak} extra={extra} bytes={total} frames={frames:?}");
    (total, extra)
}
#[test]
fn tool_frame_heap() {
    // Print every sample before checking the bounds. The old writer fails both bounds.
    let samples = [false, true].map(|split| {
        let overhead = round(0, 0, split).0;
        [262144, 1048576].map(|size| {
            [(size, 0), (0, size), (size, size)].map(|(args, results)| {
                let (bytes, extra) = round(args, results, split);
                (size, bytes, overhead + args + results, extra)
            })
        })
    });
    for (size, bytes, expected, extra) in samples.into_iter().flatten().flatten() {
        assert_eq!(bytes, expected, "one copy of each body per round");
        // Small buffers can double. Large buffers grow by one eighth.
        let limit = if size < 1048576 {
            2 * size
        } else {
            size + size / 8
        } + 65536;
        assert!(extra <= limit, "peak increase {extra} exceeds {limit}");
    }
}
