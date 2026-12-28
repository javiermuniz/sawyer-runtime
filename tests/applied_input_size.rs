//! Run this binary alone. The counter measures live allocation sizes, not RSS or peak usage.
#![allow(clippy::unwrap_used)]
use sawyer_runtime::{
    checkpoint::Checkpoint,
    conformance::canonical,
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

struct Counter;
#[global_allocator]
static ALLOCATOR: Counter = Counter;
static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: System receives the original layout and pointer. The counter allocates nothing.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

const BYTES: usize = 1024 * 1024;
fn pending(image: bool) -> (Checkpoint, OwnerToken) {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let body = "a".repeat(BYTES);
    let part = if image {
        Content::Image {
            mime: "image/png".into(),
            source: body.into(),
        }
    } else {
        Content::Text(body)
    };
    cp.admit(
        AdmittedControl {
            id: Id("input".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "person".into(),
            kind: ControlKind::Steer(
                Message {
                    id: Id("message".into()),
                    role: Role::User,
                    content: vec![part],
                    metadata: Default::default(),
                }
                .into(),
            ),
        },
        Durability::RestartSafe,
    )
    .unwrap();
    let owner = cp.claim_owner().unwrap();
    (cp, owner)
}

fn envelope(cp: Checkpoint, revision: u64, profile: &dyn Profile) -> Envelope {
    Envelope {
        changed_secs: 1,
        schema: SCHEMA,
        profile: profile.format(),
        identity: "kernel".into(),
        revision,
        body: Body::Live(Box::new(Live {
            display: profile.metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        })),
    }
}

#[test]
fn applied_input_size() {
    let mut largest = 0;
    for image in [false, true] {
        let start = LIVE.load(Relaxed);
        let (mut cp, owner) = pending(image);
        cp.advance(&owner).unwrap();
        drop(owner);
        assert!(cp.controls[0].applied);
        assert_eq!(cp.messages.len(), 1);
        let live = LIVE.load(Relaxed) - start;
        let json = serde_json::to_vec(&cp).unwrap().len();
        let profile = canonical::profile(&cp);
        let after = envelope(cp, 2, &profile);
        let snapshot = after.encode(&profile).unwrap();
        let start = LIVE.load(Relaxed);
        let decoded = file_codec::decode(&snapshot, &profile).unwrap();
        let reopened = LIVE.load(Relaxed) - start;
        assert_eq!(decoded.image, after);
        let before = envelope(pending(image).0, 1, &profile);
        let mut file = before.encode(&profile).unwrap();
        let position = file_codec::decode(&file, &profile).unwrap().position;
        let frame = file_codec::append(&before, &after, position, &profile).unwrap();
        file.extend_from_slice(&frame);
        let start = LIVE.load(Relaxed);
        let replay = file_codec::decode(&file, &profile).unwrap();
        let replayed = LIVE.load(Relaxed) - start;
        assert_eq!(replay.image, after);
        println!(
            "image={image} body={BYTES} live={live} reopened={reopened} replayed={replayed} json={json} snapshot={} frame={}",
            snapshot.len(), frame.len()
        );
        for size in [live, reopened, replayed, snapshot.len(), frame.len()] {
            assert!(size >= BYTES);
            largest = largest.max(size);
        }
    }
    // Allow for allocator and platform differences, but never for a second body.
    assert!(largest < BYTES + 64 * 1024, "largest sample: {largest}");
}
