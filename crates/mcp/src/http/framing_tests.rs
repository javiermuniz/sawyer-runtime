//! The expected event tuples are an independent framing oracle for our subset.
//! Empty priming events and unused id/retry fields do not authorize resends.
use futures::StreamExt;
use proptest::prelude::*;
use serde_json::{json, Value};
use std::{io::Cursor, task::Poll};

fn parse(data: &[u8], cuts: &[usize], fail: bool) -> Vec<Value> {
    let mut starts = vec![0];
    starts.extend_from_slice(cuts);
    starts.push(data.len());
    let chunks: Vec<_> = starts
        .windows(2)
        .map(|pair| Ok::<_, std::io::Error>(Cursor::new(data[pair[0]..pair[1]].to_vec())))
        .chain(fail.then(|| Err(std::io::Error::other("injected"))))
        .collect();
    let mut chunks = chunks.into_iter();
    let mut ready = false;
    let input = futures::stream::poll_fn(move |cx| {
        if !ready {
            ready = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        ready = false;
        Poll::Ready(chunks.next())
    });
    let mut events = sse_stream::SseStream::from_bytes_stream(input);
    futures::executor::block_on(async {
        let mut values = Vec::new();
        while let Some(event) = events.next().await {
            match event {
                Ok(event) => values.push(json!([event.event, event.data, event.id, event.retry])),
                Err(_) => {
                    values.push(json!("error"));
                    assert!(events.next().await.is_none());
                    break;
                }
            }
        }
        values
    })
}

#[test]
fn framing_oracle_at_every_pair_of_byte_cuts_with_pending_and_empty_chunks() {
    let mut cases = Vec::new();
    for (name, newline) in [("lf", "\n"), ("cr", "\r"), ("crlf", "\r\n")] {
        cases.push((
            name,
            format!("data: {{\"x\":\"😀é\"}}{newline}{newline}").into_bytes(),
            vec![json!([null, "{\"x\":\"😀é\"}", null, null])],
            false,
        ));
    }
    cases.extend([
        (
            "priming",
            b"data: \nid: 0\nretry: 3000\n\n".to_vec(),
            vec![json!([null, "", "0", 3000])],
            false,
        ),
        ("comment", b": keep alive\n\n:\n\n".to_vec(), vec![], false),
        (
            "multiline",
            b"data: one\ndata: two\n\n".to_vec(),
            vec![json!([null, "one\ntwo", null, null])],
            false,
        ),
        (
            "event",
            b"event: message\ndata: {}\n\n".to_vec(),
            vec![json!(["message", "{}", null, null])],
            false,
        ),
        (
            "bom",
            b"\xef\xbb\xbfdata: {}\n\n".to_vec(),
            vec![json!([null, "{}", null, null])],
            false,
        ),
        ("incomplete_block", b"data: {}\n".to_vec(), vec![], false),
        ("incomplete_line", b"data: {}".to_vec(), vec![], false),
        (
            "nul_id",
            b"id: bad\0id\ndata: {}\n\n".to_vec(),
            vec![json!([null, "{}", null, null])],
            false,
        ),
        (
            "invalid_data_utf8",
            b"data: \xff\n\n".to_vec(),
            vec![json!("error")],
            false,
        ),
        (
            "invalid_id_utf8",
            b"id: \xff\ndata: {}\n\n".to_vec(),
            vec![json!("error")],
            false,
        ),
        (
            "invalid_comment_utf8",
            b":\xff\ndata: {}\n\n".to_vec(),
            vec![json!([null, "{}", null, null])],
            false,
        ),
        (
            "unknown_field",
            b"other: value\ndata: {}\n\n".to_vec(),
            vec![json!([null, "{}", null, null])],
            false,
        ),
        (
            "duplicate_id",
            b"id: a\nid: b\ndata: {}\n\n".to_vec(),
            vec![json!([null, "{}", "b", null])],
            false,
        ),
        (
            "invalid_retry",
            b"retry: +1\ndata: {}\n\n".to_vec(),
            vec![json!([null, "{}", null, null])],
            false,
        ),
        (
            "io_error",
            b"data: incomplete".to_vec(),
            vec![json!("error")],
            true,
        ),
        ("empty_eof", vec![], vec![], false),
    ]);
    let mut tested = 0;
    for (name, data, expected, fail) in cases {
        for a in 0..=data.len() {
            for b in a..=data.len() {
                assert_eq!(
                    parse(&data, &[a, b], fail),
                    expected,
                    "{name} cuts {a}, {b}"
                );
                tested += 1;
            }
        }
    }
    assert_eq!(tested, 3762);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_unicode_json_data_survives_arbitrary_byte_chunks(text in any::<String>(), cuts in proptest::collection::vec(any::<usize>(), 0..30), newline in prop_oneof![Just("\n"), Just("\r"), Just("\r\n")]) {
        let json_text = serde_json::to_string(&text).expect("JSON");
        let bytes = format!("\u{feff}: keep alive{newline}{newline}data: {json_text}{newline}{newline}").into_bytes();
        let mut cuts: Vec<_> = cuts.into_iter().map(|n| n % (bytes.len() + 1)).collect();
        cuts.sort();
        prop_assert_eq!(parse(&bytes, &cuts, false), vec![json!([null,json_text,null,null])]);
    }
}
