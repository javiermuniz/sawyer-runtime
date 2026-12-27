use super::*;

use crate::{
    checkpoint::Checkpoint,
    protocol::{Id, Limits},
    repository::test_profile::TestProfile,
};
use proptest::prelude::*;
use serde_json::json;
fn snapshot(image: Envelope) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    write_snapshot(&mut out, &image, &TestProfile)?;
    Ok(out)
}

fn image(host: Value) -> Envelope {
    let mut cp =
        Checkpoint::new_closed(Id("chat".into()), "scope".into(), vec![], Limits::default());
    cp.host = host.into();
    Envelope {
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: "chat".into(),
        revision: 1,
        changed_secs: 7,
        body: Body::Live(Box::new(Live {
            checkpoint: cp.into(),
            display: json!({"id":"chat"}),
        })),
    }
}
#[test]
fn borrowed_writer_matches_v19_nested_snapshot_and_append() -> Result<(), CodecError> {
    for bytes in [
        include_bytes!("fixtures/v19-nested.session").as_slice(),
        include_bytes!("fixtures/v19.session").as_slice(),
    ] {
        let (mut stream, image) = Stream::open(bytes, &TestProfile.format(), |_, input| {
            let mut original = Vec::new();
            input.read_to_end(&mut original)?;
            let image = slice_snapshot(&original)?;
            let mut encoded = Vec::new();
            write_snapshot(&mut encoded, &image, &TestProfile)?;
            assert_eq!(encoded, original);
            Ok(image)
        })?;
        if stream.position().valid_bytes == bytes.len() {
            continue;
        }
        let Body::Live(live) = &image.body else {
            panic!("expected live snapshot")
        };
        let first = stream.next_record(|input| {
            let mut original = Vec::new();
            input.read_to_end(&mut original)?;
            let (stamp, delta) = slice_transaction(&original, &live.checkpoint)?;
            let mut encoded = Vec::new();
            write_transaction(&mut encoded, stamp, &delta, &live.checkpoint)?;
            assert_eq!(encoded, original);
            Ok(())
        })?;
        assert!(matches!(first, StreamRecord::Record { revision: 2, .. }));
    }
    Ok(())
}

fn documents(bytes: &[u8]) -> Vec<Value> {
    std::str::from_utf8(bytes)
        .unwrap()
        .split_terminator('\n')
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn pack(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    for v in values {
        out.extend(serde_json::to_vec(v).unwrap());
        out.push(b'\n')
    }
    out
}
// Independent materialized oracle. It uses JSON values and fixed field paths,
// not the production sections, slot enum, line reader or typed assembler.
fn oracle_value(head: &Value, lines: &mut impl Iterator<Item = Value>) -> Value {
    if head == "Json" {
        return lines.next().unwrap();
    }
    let t = &head["Text"];
    let mut s = String::new();
    for _ in 0..t["chunks"].as_u64().unwrap() {
        let p = lines.next().unwrap();
        let p = p.as_str().unwrap();
        assert!(p.len() <= 32768);
        s.push_str(p)
    }
    assert_eq!(s.len() as u64, t["bytes"]);
    json!(s)
}
fn oracle_host(shape: &Value, lines: &mut impl Iterator<Item = Value>) -> Value {
    if shape == "Other" {
        let head = lines.next().unwrap();
        return oracle_value(&head, lines);
    }
    let mut out = serde_json::Map::new();
    for _ in 0..shape["Object"].as_u64().unwrap() {
        let h = lines.next().unwrap();
        let key = h["key"].as_str().unwrap().to_owned();
        assert!(out.insert(key, oracle_value(&h["value"], lines)).is_none())
    }
    Value::Object(out)
}
fn target<'a>(root: &'a mut Value, slot: &str, delta: bool) -> &'a mut Value {
    let field = match slot {
        "context_pinned" => "pinned",
        "context_view" => "view/summary",
        "context_durable" => "durable/summary",
        "context_model_request" => "model_request",
        "context_active" => "active/summary",
        s => s,
    };
    let path = if slot.starts_with("context_") {
        if delta {
            if root["context"].get("Replace").is_some() {
                format!("/context/Replace/{field}")
            } else {
                let f = if slot == "context_active" {
                    "active/value/summary"
                } else {
                    field
                };
                let suffix = if slot == "context_active" {
                    ""
                } else {
                    "/replacements"
                };
                format!("/context/Update/{f}{suffix}")
            }
        } else {
            format!("/context/{field}")
        }
    } else if delta {
        format!(
            "/{field}/{}",
            if matches!(slot, "input_turns" | "erased_unknown") {
                "value"
            } else {
                "replacements"
            }
        )
    } else {
        format!("/{field}")
    };
    root.pointer_mut(&path).unwrap()
}
fn oracle(bytes: &[u8], delta: bool) -> Value {
    let mut lines = documents(bytes).into_iter();
    let head = lines.next().unwrap();
    let mut logical = if delta {
        head["checkpoint"].clone()
    } else {
        head["snapshot"].clone()
    };
    for section in head["sections"].as_array().unwrap() {
        let slot = section["slot"].as_str().unwrap();
        let count = section["rows"].as_u64().unwrap();
        let dest = if slot == "deleted_unknown" {
            logical.pointer_mut("/body/data/unknown").unwrap()
        } else {
            let root = if delta {
                &mut logical
            } else {
                logical.pointer_mut("/body/data/checkpoint").unwrap()
            };
            // A checkpoint with no nested record has no `nested` field. The
            // skeleton of a snapshot is such a checkpoint.
            if slot == "nested" && !delta {
                assert!(root.get("nested").is_none());
                root["nested"] = json!([]);
            }
            target(root, slot, delta)
        };
        assert_eq!(dest, &json!([]));
        *dest = Value::Array((0..count).map(|_| lines.next().unwrap()).collect());
    }
    let h = &head["host"];
    if delta {
        if !h.is_null() {
            let patch = if let Some(shape) = h.get("Replace") {
                json!({"Replace":oracle_host(shape,&mut lines)})
            } else {
                let mut changes = Vec::new();
                for _ in 0..h["Namespaces"].as_u64().unwrap() {
                    let row = lines.next().unwrap();
                    let v = if row["value"].is_null() {
                        Value::Null
                    } else {
                        oracle_value(&row["value"], &mut lines)
                    };
                    changes.push(json!([row["key"], v]));
                }
                json!({"Namespaces":changes})
            };
            logical["host"] = patch;
        }
    } else if !h.is_null() {
        logical["body"]["data"]["checkpoint"]["host"] = oracle_host(h, &mut lines)
    }
    assert!(lines.next().is_none());
    logical
}
fn assert_snapshot(expected: Envelope) {
    let bytes = snapshot(expected.clone()).unwrap();
    let first = bytes.split(|&b| b == b'\n').next().unwrap();
    let owned: SnapshotHead = serde_json::from_slice(first).unwrap();
    assert_eq!(serde_json::to_vec(&owned).unwrap(), first);
    assert_eq!(
        oracle(&bytes, false),
        serde_json::to_value(&expected).unwrap()
    );
    assert_eq!(
        read_snapshot(bytes.as_slice(), bytes.len()).unwrap(),
        expected
    );
    assert_eq!(slice_snapshot(&bytes).unwrap(), expected);
}
proptest! {
 #![proptest_config(ProptestConfig::with_cases(96))]
 #[test]
 fn prop_wire_preserves_unicode_and_logical_host(text in "(?s).{0,2000}",copies in 0..40usize,object in any::<bool>()){
 let text=text.repeat(copies);let host=if object{json!({"text":text,"null":null,"nested":{"text":"ordinary"},"array":[1,true]})}else{json!(text)};assert_snapshot(image(host));
 }
}
#[test]
fn four_byte_and_escaped_characters_cross_chunk_edges() {
    for text in [
        String::new(),
        "🚀".repeat(CHUNK / 4 + 1),
        format!("{}\"\\\n🚀", "x".repeat(CHUNK - 1)),
    ] {
        assert_snapshot(image(json!({"text":text})))
    }
}

#[test]
fn capped_text_hint_still_completes_received_unicode_chunks() {
    let text = "🚀\\\n".repeat(256 * 1024);
    let expected = image(json!({"text": text}));
    let bytes = snapshot(expected.clone()).unwrap();
    // No trusted remaining-byte hint: every Text allocation after the empty
    // initial reserve must grow from checked, received chunks.
    assert_eq!(read_snapshot(bytes.as_slice(), 0).unwrap(), expected);
}
fn rejected(lines: Vec<Value>) {
    let bytes = pack(&lines);
    assert!(slice_snapshot(&bytes).is_err());
    assert!(read_snapshot(bytes.as_slice(), bytes.len()).is_err());
}
#[test]
fn malformed_text_is_rejected_even_after_a_valid_chunk() {
    let good = documents(&snapshot(image(json!({"text":"ab"}))).unwrap());
    let mut head = good[..2].to_vec();
    head[1]["value"] = json!({"Text":{"bytes":2,"chunks":2}});
    for bad in [&b"\"\xff\"\n"[..], b"\"\\x\"\n", b"42\n", b"\"b\" false\n"] {
        let mut bytes = pack(&head);
        bytes.extend_from_slice(b"\"a\"\n");
        bytes.extend_from_slice(bad);
        assert!(slice_snapshot(&bytes).is_err());
        assert!(read_snapshot(bytes.as_slice(), bytes.len()).is_err());
    }
}
#[test]
fn malformed_wire_cannot_duplicate_or_bypass_host_ownership() {
    let good = documents(&snapshot(image(json!({"text":"x"}))).unwrap());
    for head in [
        json!({"Text":{"bytes":2,"chunks":1}}),
        json!({"Text":{"bytes":0,"chunks":1}}),
        json!({"Text":{"bytes":u64::MAX,"chunks":0}}),
        json!({"Text":{"bytes":1,"chunks":2}}),
        json!({"Text":{"bytes":1,"chunks":1,"extra":true}}),
        json!("Wrong"),
        Value::Null,
    ] {
        let mut v = good.clone();
        v[1]["value"] = head;
        rejected(v)
    }
    let mut v = good.clone();
    v[1]["value"] = json!("Json");
    rejected(v);
    let mut v = good.clone();
    v[1]["value"] = json!({"Text":{"bytes":CHUNK+1,"chunks":1}});
    v[2] = json!("x".repeat(CHUNK + 1));
    rejected(v);
    let mut v = good.clone();
    v[0]["snapshot"]["body"]["data"]["checkpoint"]["host"] = json!({"hidden":true});
    rejected(v);
    let mut v = good.clone();
    v[0].as_object_mut().unwrap().remove("host");
    rejected(v);
    let mut v = good.clone();
    v[0]["sections"][0]["rows"] = json!(1);
    rejected(v);
    let mut v = good.clone();
    v[0]["sections"][0]["slot"] = json!("tools");
    rejected(v);
    let mut v = good.clone();
    v[0]["sections"].as_array_mut().unwrap().swap(0, 1);
    rejected(v);
    let mut v = good.clone();
    v[0]["sections"].as_array_mut().unwrap().pop();
    rejected(v);
    for field in ["extra", "host", "snapshot"] {
        let mut first = good[0].to_string();
        first.pop();
        first.push_str(&format!(",\"{field}\":null}}\n"));
        let mut bytes = first.into_bytes();
        bytes.extend(pack(&good[1..]));
        assert!(slice_snapshot(&bytes).is_err());
    }
    let mut v = good.clone();
    v[0]["host"] = json!({"Object":2});
    v.extend(good[1..].iter().cloned());
    rejected(v);
}
#[test]
fn transaction_keeps_the_existing_patch_algebra_and_deletions() {
    let before = image(json!({"keep":"long".repeat(CHUNK),"remove":"gone"}));
    let Body::Live(live) = &before.body else {
        unreachable!()
    };
    let old = &live.checkpoint;
    for host in [
        json!({"keep":"next","added":false}),
        Value::Null,
        json!("replacement"),
        serde_json::to_value(&old.host).unwrap(),
    ] {
        let mut after = (**old).clone();
        after.host = host.into();
        let delta = CheckpointDelta::between(old, &after).unwrap();
        let logical = serde_json::to_value(&delta).unwrap();
        let mut bytes = Vec::new();
        write_transaction(&mut bytes, 18, &delta, old).unwrap();
        assert_eq!(oracle(&bytes, true), logical);
        let (stamp, read) = read_transaction(bytes.as_slice(), bytes.len(), old).unwrap();
        assert_eq!(stamp, 18);
        assert_eq!(read.apply(old).unwrap(), after);
        assert_eq!(
            slice_transaction(&bytes, old)
                .unwrap()
                .1
                .apply(old)
                .unwrap(),
            after
        );
        let mut raw = documents(&bytes);
        raw[0]["checkpoint"]["host"] = json!({"Replace":null});
        assert!(slice_transaction(&pack(&raw), old).is_err());
    }
}
#[test]
fn tiny_inputs_cannot_reserve_claimed_lengths_and_contexts_do_not_leak() {
    let bytes = snapshot(image(json!({"text":"🚀".repeat(10)}))).unwrap();
    assert_eq!(
        read_snapshot(bytes.as_slice(), 0).unwrap(),
        slice_snapshot(&bytes).unwrap()
    );
    let mut v = documents(&bytes);
    v[1]["value"] = json!({"Text":{"bytes":u64::MAX,"chunks":0}});
    rejected(v);
}
#[test]
fn noncanonical_other_object_refuses_before_bytes_are_written() {
    let mut v = image(Value::Null);
    let Body::Live(live) = &mut v.body else {
        unreachable!()
    };
    live.checkpoint.host = HostValue::Other(json!({"namespace":true}).into());
    assert!(snapshot(v).is_err());
}
#[test]
fn whitespace_missing_lf_and_extra_documents_refuse() {
    let good = snapshot(image(json!({}))).unwrap();
    for mut bytes in [
        good[..good.len() - 1].to_vec(),
        [b" ".as_slice(), &good].concat(),
        [b"\n".as_slice(), &good].concat(),
        [good.as_slice(), b"null\n"].concat(),
    ] {
        assert!(slice_snapshot(&bytes).is_err());
        assert!(read_snapshot(bytes.as_slice(), bytes.len()).is_err());
        bytes.clear();
    }
    let lf = good.iter().position(|b| *b == b'\n').unwrap();
    for pad in [b' ', b'\t', b'\r'] {
        let mut bytes = good.clone();
        bytes.insert(lf, pad);
        assert!(slice_snapshot(&bytes).is_err());
        assert!(read_snapshot(bytes.as_slice(), bytes.len()).is_err());
    }
}
#[test]
fn all_context_lists_are_separate_and_nonempty_skeletons_refuse() {
    use crate::{
        context::*,
        protocol::{Content, Message, OperationId, Role},
    };
    let mut v = image(json!({}));
    let Body::Live(live) = &mut v.body else {
        unreachable!()
    };
    let cp = &mut live.checkpoint;
    let m = Message {
        id: Id("user".into()),
        role: Role::User,
        content: vec![Content::Text("hello".into())],
        metadata: Default::default(),
    };
    cp.messages.push(m.clone());
    let view = ContextView {
        cut: 0,
        summary: vec![m.clone()].into(),
        kind: ViewKind::Compacted,
        stamp: 1,
    };
    cp.context = Some(ContextState {
        pinned: vec![m.clone()].into(),
        frontier: 1,
        view: view.clone(),
        durable: view,
        active: Some(ContextRequest {
            operation: OperationId {
                lane: Id("chat".into()),
                run: 1,
                owner: 1,
                sequence: 1,
            },
            length: 1,
            frontier: 1,
            overflow: false,
            finishing: false,
            start: 0,
            summary: vec![m.clone()].into(),
        }),
        prepared: false,
        preparations_started: 1,
        overflow_retries: 0,
        overflow_used: 0,
        needs_overflow: false,
        model_request: vec![m.clone()].into(),
    });
    let mut before = (**cp).clone();
    before.context = None;
    let mut update = (**cp).clone();
    let context = update.context.as_mut().unwrap();
    context.active = None;
    context.model_request.clear();
    context.durable.summary.clear();
    for old in [&before, &update] {
        let delta = CheckpointDelta::between(old, cp).unwrap();
        let mut bytes = Vec::new();
        write_transaction(&mut bytes, 1, &delta, old).unwrap();
        let first = bytes.split(|&b| b == b'\n').next().unwrap();
        let owned: TransactionHead = serde_json::from_slice(first).unwrap();
        assert_eq!(serde_json::to_vec(&owned).unwrap(), first);
        assert_eq!(oracle(&bytes, true), serde_json::to_value(delta).unwrap());
    }
    assert_snapshot(v.clone());
    let mut lines = documents(&snapshot(v).unwrap());
    lines[0]["snapshot"]["body"]["data"]["checkpoint"]["context"]["model_request"] = json!([m]);
    rejected(lines);
}

/// A checkpoint with one call of the model that runs, and two nested calls:
/// one runs, and one waits for its authorization.
fn nested_image() -> (Envelope, crate::protocol::Dispatch) {
    use crate::{
        checkpoint::Effect,
        conformance::calls::{self, Steps},
        protocol::EffectClass,
    };
    let limits = Limits {
        parallel: 2,
        ..Default::default()
    };
    let script = calls::call("call", "script", json!({"code":"read"}));
    let (mut cp, owner, parent) =
        calls::script_run("chat", "scope", limits, script, EffectClass::ReadOnly);
    let mut steps = (&mut cp, &owner);
    let read = |path| calls::call("", "read", json!({ "path": path }));
    calls::run_nested(
        &mut steps,
        &parent,
        read("a.txt"),
        EffectClass::ReadOnly,
        true,
    );
    steps.apply(|cp| cp.nest_call(&parent, "read".into(), read("b.txt").arguments));
    assert!(matches!(steps.advance(), Effect::Authorize { .. }));
    cp.validate().unwrap();
    let mut image = image(json!({}));
    let Body::Live(live) = &mut image.body else {
        unreachable!()
    };
    live.checkpoint = cp.into();
    (image, parent)
}

#[test]
fn repeated_input_allocation_links_each_control_to_a_distinct_row() {
    use crate::protocol::*;
    let mut image = image(json!({}));
    let Body::Live(live) = &mut image.body else {
        panic!()
    };
    let message = Message {
        id: Id("same".into()),
        role: Role::User,
        content: vec![Content::Text("shared".into())],
        metadata: Default::default(),
    };
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![message.clone()],
        Limits::default(),
    );
    let kind = ControlKind::Steer(message.into());
    for id in ["first", "second"] {
        cp.admit(
            AdmittedControl {
                id: Id(id.into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "person".into(),
                kind: kind.clone(),
            },
            Durability::RestartSafe,
        )
        .unwrap();
    }
    let owner = cp.claim_owner().unwrap();
    cp.advance(&owner).unwrap();
    live.checkpoint = cp.into();
    let bytes = snapshot(image.clone()).unwrap();
    assert_eq!(
        documents(&bytes)[0]["sections"][2]["inputs"],
        json!([[0, 1], [1, 2]])
    );
    let restored = read_snapshot(bytes.as_slice(), bytes.len()).unwrap();
    assert_eq!(restored, image);
    assert_eq!(snapshot(restored.clone()).unwrap(), bytes);
    let Body::Live(live) = restored.body else {
        panic!()
    };
    let cp = &live.checkpoint;
    for (control, message) in cp.controls.iter().zip(&cp.messages.records()[1..]) {
        assert!(control.kind.message().unwrap().ptr_eq(message));
    }
}

#[test]
fn linked_inputs_restore_the_original_control_rows_and_refuse_bad_links() {
    use crate::protocol::*;
    let mut image = image(json!({}));
    let Body::Live(live) = &mut image.body else {
        panic!()
    };
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let admission = AdmittedControl {
        id: Id("input".into()),
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "person".into(),
        kind: ControlKind::Steer(
            Message {
                id: Id("message".into()),
                role: Role::User,
                content: vec![Content::Text("private body".into())],
                metadata: Default::default(),
            }
            .into(),
        ),
    };
    cp.admit(admission.clone(), Durability::RestartSafe)
        .unwrap();
    let owner = cp.claim_owner().unwrap();
    let pending = cp.clone();
    cp.advance(&owner).unwrap();
    cp.host = json!({"import":"host"}).into();
    live.checkpoint = cp.clone().into();
    let bytes = snapshot(image.clone()).unwrap();
    let mut frame = Vec::new();
    write_transaction(
        &mut frame,
        19,
        &CheckpointDelta::between(&pending, &cp).unwrap(),
        &pending,
    )
    .unwrap();
    struct Controls(Vec<Value>);
    impl RecordVisitor for Controls {
        fn section_action(&mut self, slot: Slot, _: usize) -> Result<VisitAction, ProjectionError> {
            Ok(if slot == Slot::Controls {
                VisitAction::Read
            } else {
                VisitAction::Skip
            })
        }
        fn on_section_row(&mut self, slot: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
            assert_eq!(slot, Slot::Controls);
            self.0.push(serde_json::from_slice(raw).unwrap());
            Ok(())
        }
    }
    for (data, patch) in [(&bytes, false), (&frame, true)] {
        assert_eq!(
            std::str::from_utf8(data)
                .unwrap()
                .matches("private body")
                .count(),
            1
        );
        let mut lines = PayloadLines::new(data.as_slice(), data.len());
        let head: Value = read(&mut lines).unwrap();
        let sections = serde_json::from_value(head["sections"].clone()).unwrap();
        let mut visitor = Controls(vec![]);
        visit_projected_sections(
            &mut lines,
            sections,
            &mut visitor,
            Some(SCHEMA_VERSION),
            patch,
            bodies::Projected::snapshot(&mut None, None, None),
            false,
        )
        .unwrap();
        let expected = if patch {
            json!([0, cp.controls[0]])
        } else {
            json!(cp.controls[0])
        };
        assert_eq!(visitor.0, vec![expected]);
    }
    assert_eq!(read_snapshot(bytes.as_slice(), bytes.len()).unwrap(), image);
    let mut reopened = slice_transaction(&frame, &pending)
        .unwrap()
        .1
        .apply(&pending)
        .unwrap();
    assert!(
        reopened
            .admit(admission.clone(), Durability::RestartSafe)
            .unwrap()
            .applied
    );
    let mut other = admission;
    let ControlKind::Steer(m) = &mut other.kind else {
        panic!()
    };
    m.content = vec![Content::Text("changed body".into())];
    assert!(matches!(
        reopened.admit(other, Durability::RestartSafe),
        Err(Error::Conflict)
    ));
    let original = documents(&bytes);
    assert_eq!(original[0]["sections"][2]["inputs"], json!([[0, 0]]));
    // Import already has the checkpoint. Invalid row values prove that the
    // host-only pass neither reads a message nor expands a control link.
    let mut skipped = original.clone();
    skipped[1] = Value::Null;
    skipped[3] = Value::Null;
    let data = pack(&skipped);
    let mut lines = PayloadLines::new(data.as_slice(), data.len());
    let pin = PinSource {
        file: &|| panic!("no pinned host values"),
        selects: &|_| false,
        payload_start: 0,
    };
    assert_eq!(imported_host(&mut lines, pin).unwrap(), cp.host);
    for bad in [json!([[0, 1]]), json!([[1, 0]]), json!([[0, 0], [0, 0]])] {
        let mut lines = original.clone();
        lines[0]["sections"][2]["inputs"] = bad;
        rejected(lines);
    }
    let mut lines = original.clone();
    lines[0]["sections"][2]["inputs"] = json!([]);
    rejected(lines);
    let mut lines = original.clone();
    lines[3]["input"]["applied"] = json!(false);
    rejected(lines);
    let mut lines = original;
    lines[3]["input"]["kind"] = json!({"Erased":"Cancel"});
    rejected(lines);
}

fn slots(bytes: &[u8]) -> Vec<(String, u64)> {
    documents(bytes)[0]["sections"]
        .as_array()
        .unwrap()
        .iter()
        .map(|section| {
            (
                section["slot"].as_str().unwrap().to_owned(),
                section["rows"].as_u64().unwrap(),
            )
        })
        .collect()
}

#[test]
fn the_nested_section_holds_one_row_for_each_nested_record() {
    // An image with no nested record has no `nested` section. A reader
    // before checkpoint version 19 knows each of its sections.
    let plain = snapshot(image(json!({}))).unwrap();
    assert!(!slots(&plain).iter().any(|(slot, _)| slot == "nested"));
    // The only use of the word is the limit `nested` of the checkpoint.
    let text = String::from_utf8(plain).unwrap();
    assert_eq!(
        text.matches("nested").count(),
        text.matches("\"nested\":1000").count()
    );

    let (image, _) = nested_image();
    assert_snapshot(image.clone());
    let bytes = snapshot(image.clone()).unwrap();
    let sections = slots(&bytes);
    // The section follows the calls of the model. It has one row for each
    // nested record, and the record of the model's call holds no nested call.
    let tools = sections
        .iter()
        .position(|(slot, _)| slot == "tools")
        .unwrap();
    assert_eq!(sections[tools], ("tools".to_string(), 1));
    assert_eq!(sections[tools + 1], ("nested".to_string(), 2));
    let lines = documents(&bytes);
    assert!(lines[0]["snapshot"]["body"]["data"]["checkpoint"]
        .get("nested")
        .is_none());
    let rows: Vec<_> = lines
        .iter()
        .filter(|line| line.get("parent").is_some())
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["call"]["id"], "call.1");
    assert_eq!(rows[1]["call"]["id"], "call.2");
    let tool = lines
        .iter()
        .find(|line| line["call"]["id"] == "call")
        .unwrap();
    assert!(tool.get("nested").is_none());

    // A head that holds a nested record beside the section is refused.
    let mut filled = lines.clone();
    filled[0]["snapshot"]["body"]["data"]["checkpoint"]["nested"] = json!([rows[0]]);
    rejected(filled);
    // The section has one place in the order of the sections.
    let mut moved = lines.clone();
    let list = moved[0]["sections"].as_array_mut().unwrap();
    list.swap(tools, tools + 1);
    rejected(moved);
    // A row count that does not match the rows is refused.
    let mut short = lines;
    short[0]["sections"][tools + 1]["rows"] = json!(1);
    rejected(short);
}

#[test]
fn a_transaction_writes_one_row_for_each_changed_nested_record() {
    use crate::protocol::ToolOutcome;
    let (image, _) = nested_image();
    let Body::Live(live) = &image.body else {
        unreachable!()
    };
    let old = &live.checkpoint;
    let crate::checkpoint::NestedState::Running(dispatch) = old.nested[0].state.clone() else {
        panic!("the first nested call runs")
    };
    let mut after = (**old).clone();
    let done = ToolOutcome::Completed {
        value: json!("a result value that no record keeps"),
        error: false,
        terminate: false,
    };
    assert!(after.tool_result(&dispatch, done).unwrap());
    let delta = CheckpointDelta::between(old, &after).unwrap();
    let logical = serde_json::to_value(&delta).unwrap();
    // One nested record changed. The record of the model's call did not.
    assert!(logical.get("tools").is_none());
    assert_eq!(
        logical["nested"]["replacements"].as_array().unwrap().len(),
        1
    );
    let mut bytes = Vec::new();
    write_transaction(&mut bytes, 19, &delta, old).unwrap();
    assert_eq!(oracle(&bytes, true), logical);
    assert!(slots(&bytes).contains(&("nested".to_string(), 1)));
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(!text.contains("a result value"));
    assert!(text.contains(r#""Completed":{"error":false,"value":"NotKept"}"#));
    let (stamp, read) = read_transaction(bytes.as_slice(), bytes.len(), old).unwrap();
    assert_eq!(stamp, 19);
    assert_eq!(read.apply(old).unwrap(), after);
    assert_eq!(
        slice_transaction(&bytes, old)
            .unwrap()
            .1
            .apply(old)
            .unwrap(),
        after
    );
}
