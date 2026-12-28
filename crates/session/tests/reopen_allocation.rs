//! Run `cargo test --locked --release -p sawyer-runtime-session --test reopen_allocation -- --nocapture --test-threads=1`.
//! Keep this test alone in its process. The allocator counts live requested bytes, not RSS.
#![allow(clippy::unwrap_used)]

use sawyer_runtime::{
    protocol::{AdmittedControl, ControlKind, Durability, Id, Limits},
    repository::{envelope::Body, file_codec},
};
use sawyer_runtime_host::{codec, projection};
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, InputContent, Message, StopReason, TextContent, ToolCall,
    ToolResultMessage, UserContent, UserMessage,
};
use sawyer_runtime_session::{owned::SessionService, runtime_profile::SawyerProfile};
use serde_json::json;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    fs,
    io::{BufWriter, Write},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

struct Counter;
#[global_allocator]
static ALLOCATOR: Counter = Counter;
static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: All requests go to System with the original pointer and layout.
// The default realloc and alloc_zeroed methods use these two methods.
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
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    User,
    Assistant,
    Call,
    Result,
}

impl Kind {
    fn message(self, i: usize, size: usize) -> Message {
        let timestamp = 1_700_000_000_000 + i as i64;
        let text = TextContent {
            text: "x".repeat(size),
            text_signature: None,
        };
        match self {
            Self::User => Message::User(UserMessage {
                content: UserContent::Text(text.text),
                timestamp,
            }),
            Self::Assistant => Message::Assistant(AssistantMessage {
                content: vec![AssistantContent::Text(text)],
                timestamp,
                ..Default::default()
            }),
            Self::Call => Message::Assistant(AssistantMessage {
                content: vec![AssistantContent::ToolCall(ToolCall {
                    id: format!("call{i}"),
                    name: "lookup".into(),
                    arguments: json!({"query":text.text}),
                    thought_signature: None,
                })],
                stop_reason: StopReason::ToolUse,
                timestamp,
                ..Default::default()
            }),
            Self::Result => Message::ToolResult(ToolResultMessage {
                tool_call_id: format!("call{i}"),
                tool_name: "lookup".into(),
                content: vec![InputContent::Text(text)],
                details: None,
                is_error: false,
                timestamp,
            }),
        }
    }
}

struct Sample {
    overhead: usize,
    messages: usize,
}

fn measure(kind: Kind, count: usize, size: usize) -> Sample {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("legacy.jsonl");
    let mut out = BufWriter::new(fs::File::create(&path).unwrap());
    writeln!(
        out,
        "{}",
        json!({"type":"session","version":3,"id":"id","timestamp":"old","cwd":"cwd"})
    )
    .unwrap();
    for i in 0..count {
        let row = json!({"type":"message", "id":format!("m{i}"),
            "parentId":i.checked_sub(1).map(|n| format!("m{n}")),
            "timestamp":"entry", "message":kind.message(i, size)});
        writeln!(out, "{row}").unwrap();
    }
    out.flush().unwrap();
    drop(out);
    let service = SessionService::new(
        root.path().into(),
        "sessions".into(),
        "scope".into(),
        Limits::default(),
    );
    drop(service.open_explicit_legacy(&path).unwrap());
    let before = LIVE.load(Relaxed);
    let repo = service.open_existing("id", None).unwrap();
    let retained = LIVE.load(Relaxed) - before;
    let overhead = retained - count * size;
    println!("{kind:?} {count} x {size}: retained={retained} above_payload={overhead}");

    // All projections and serialization run outside the measured interval.
    let cp = repo.read_checkpoint().unwrap().unwrap();
    assert_eq!(cp.messages.len(), count);
    for (i, message) in cp.messages.iter().enumerate() {
        assert_eq!(projection::decode(message).unwrap(), kind.message(i, size));
    }
    let snapshot = fs::metadata(root.path().join("sessions/.runtime/id.session"))
        .unwrap()
        .len();
    let messages = serde_json::to_vec(&cp.messages).unwrap().len();
    println!(
        "  serialized: messages={messages} checkpoint={} snapshot={} events={}",
        serde_json::to_vec(&cp).unwrap().len(),
        snapshot,
        serde_json::to_vec(&cp.events).unwrap().len()
    );

    // Imports have no events. Measure a real admission and its framed delta separately.
    if matches!(kind, Kind::User) && (count == 1056 || cfg!(debug_assertions)) {
        let profile = SawyerProfile::new("scope".into(), Limits::default());
        let image = repo.snapshot().unwrap().unwrap();
        let mut next = image.clone();
        next.revision += 1;
        let Body::Live(live) = &mut next.body else {
            panic!("not live")
        };
        let control = AdmittedControl {
            id: Id("control".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind: ControlKind::Steer(
                codec::encode(Id("new".into()), &kind.message(count, size))
                    .unwrap()
                    .into(),
            ),
        };
        live.checkpoint
            .admit(control, Durability::RestartSafe)
            .unwrap();
        let event = serde_json::to_vec(&live.checkpoint.events[0])
            .unwrap()
            .len();
        let mut bytes = file_codec::snapshot(&image, &profile).unwrap();
        let position = file_codec::Position {
            revision: image.revision,
            snapshot_bytes: bytes.len(),
            valid_bytes: bytes.len(),
        };
        let delta = file_codec::append(&image, &next, position, &profile).unwrap();
        println!("  admission: event={event} delta_frame={}", delta.len());
        bytes.extend(delta);
        // The slice decoder returns inline text. Compare the logical envelopes, including pinned bytes.
        let decoded = |bytes: &[u8]| {
            serde_json::to_vec(&file_codec::decode(bytes, &profile).unwrap().image).unwrap()
        };
        assert_eq!(decoded(&bytes), serde_json::to_vec(&next).unwrap());
        bytes.pop();
        assert_eq!(decoded(&bytes), serde_json::to_vec(&image).unwrap());
    }
    Sample { overhead, messages }
}

#[test]
fn imported_session_after_reopen() {
    if cfg!(debug_assertions) {
        for kind in [Kind::User, Kind::Assistant, Kind::Call, Kind::Result] {
            measure(kind, 8, 320);
        }
        return;
    }
    let long = measure(Kind::User, 1056, 320);
    // These are the message JSON sizes for 512 rows on 8568cd0.
    let baselines = [
        (Kind::User, 236435),
        (Kind::Assistant, 352659),
        (Kind::Call, 409893),
        (Kind::Result, 283831),
    ];
    let samples = baselines.map(|(kind, baseline)| {
        let small = measure(kind, 512, 320);
        let first = measure(kind, 160, 65536);
        let last = measure(kind, 512, 65536);
        let slope = (last.overhead as f64 - first.overhead as f64) / (512 - 160) as f64;
        println!("{kind:?} above payload (B/message): {slope:.2}");
        (kind, baseline, small, last, slope)
    });
    let small_slope = (long.overhead as f64 - samples[0].2.overhead as f64) / (1056 - 512) as f64;
    println!("small user above payload (B/message): {small_slope:.2}");
    assert!(
        small_slope <= 400.,
        "small user overhead reached {small_slope} B/message"
    );
    for (kind, baseline, small, last, slope) in samples {
        assert!(
            last.overhead <= small.overhead + 1024,
            "{kind:?} payload cost exceeds one copy"
        );
        assert!(
            small.messages < baseline,
            "{kind:?} message JSON did not shrink"
        );
        let budget = match kind {
            Kind::User => 400.,
            Kind::Assistant | Kind::Call => 700.,
            Kind::Result => 550.,
        };
        assert!(
            slope <= budget,
            "{kind:?} overhead reached {slope} B/message"
        );
    }
}
