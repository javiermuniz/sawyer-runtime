use super::*;
use crate::{runtime_archive as archive, runtime_import, session::legacy::LegacyDocument};
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Content as RtContent, Id, Limits, Message as RtMessage},
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec,
        state::State as StoreState,
        Mode,
    },
};
use serde_json::{json, Value};

fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Limits::default())
}
fn checkpoint() -> Checkpoint {
    let doc=LegacyDocument::decode(b"{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"cwd\":\"work\",\"timestamp\":\"created\"}\n","source").unwrap();
    runtime_import::convert(&doc, "scope", Limits::default()).unwrap()
}
fn user(text: &str) -> RtMessage {
    crate::runtime_codec::encode(
        Id("repeated".into()),
        &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
            content: sawyer_runtime_messages::UserContent::Text(text.into()),
            timestamp: 1,
        }),
    )
    .unwrap()
}
fn image(cp: Checkpoint, revision: u64) -> Envelope {
    let display = profile().metadata(&cp).unwrap();
    Envelope {
        changed_secs: 17,
        schema: SCHEMA,
        profile: profile().format(),
        identity: cp.lane.0.clone(),
        revision,
        body: Body::Live(Box::new(Live {
            checkpoint: cp.into(),
            display,
        })),
    }
}
fn cp(image: &Envelope) -> &Checkpoint {
    let Body::Live(live) = &image.body else {
        panic!("live")
    };
    &live.checkpoint
}
fn cp_mut(image: &mut Envelope) -> &mut Checkpoint {
    let Body::Live(live) = &mut image.body else {
        panic!("live")
    };
    &mut live.checkpoint
}
fn oracle(cp: &Checkpoint) -> u64 {
    cp.messages
        .iter()
        .filter(|message| {
            if message.role != Role::User {
                return false;
            }
            let texts: Option<Vec<_>> = message
                .content
                .iter()
                .map(|block| match block {
                    RtContent::Text(t) => Some(t.as_str()),
                    _ => None,
                })
                .collect();
            texts.is_some_and(|texts| {
                let joined = texts.join(" ");
                let trimmed = joined.trim();
                !trimmed.is_empty() && !trimmed.starts_with('<')
            })
        })
        .count() as u64
}
fn stream(bytes: &[u8]) -> Result<CountProjection, CodecError> {
    read(bytes, "source", &profile())
}
fn append_bytes(bytes: &mut Vec<u8>, before: &Envelope, after: &Envelope) {
    let pos = file_codec::decode(bytes, &profile()).unwrap().position;
    bytes.extend(file_codec::append(before, after, pos, &profile()).unwrap());
}
#[test]
fn stream_import_compaction_clear_and_fork_count() {
    let text=concat!("{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"cwd\":\"work\",\"timestamp\":\"created\"}\n",
      "{\"type\":\"message\",\"id\":\"one\",\"parentId\":null,\"timestamp\":\"then\",\"message\":{\"role\":\"user\",\"timestamp\":1,\"content\":\"first\"}}\n",
      "{\"type\":\"message\",\"id\":\"two\",\"parentId\":\"one\",\"timestamp\":\"then\",\"message\":{\"role\":\"user\",\"timestamp\":1,\"content\":\"second\"}}\n",
      "{\"type\":\"compaction\",\"id\":\"compact\",\"parentId\":\"two\",\"timestamp\":\"then\",\"summary\":\"summary\",\"firstKeptEntryId\":\"two\",\"tokensBefore\":10}\n");
    let doc = LegacyDocument::decode(text.as_bytes(), "source").unwrap();
    let mut cp = runtime_import::convert(&doc, "scope", Limits::default()).unwrap();
    let bytes = file_codec::snapshot(&image(cp.clone(), 1), &profile()).unwrap();
    assert_eq!(stream(&bytes).unwrap().count, 2);
    cp.messages.push(user("after"));
    let before = image(cp.clone(), 2);
    let bytes = file_codec::snapshot(&before, &profile()).unwrap();
    assert_eq!(stream(&bytes).unwrap().count, 3);
    let fork = crate::fork::checkpoint(&cp, "fork", Id("cancel-fork".into()), "person", &profile())
        .unwrap();
    let fork_bytes = file_codec::snapshot(&image(fork, 1), &profile()).unwrap();
    assert_eq!(
        read(fork_bytes.as_slice(), "fork", &profile())
            .unwrap()
            .count,
        3
    );

    let request = archive::prepare(&cp, "person").unwrap();
    cp.edit(request, sawyer_runtime::protocol::Durability::Volatile)
        .unwrap();
    let bytes = file_codec::snapshot(&image(cp.clone(), 3), &profile()).unwrap();
    assert_eq!(stream(&bytes).unwrap().count, 0);
    cp.messages.push(user("new branch"));
    let bytes = file_codec::snapshot(&image(cp.clone(), 4), &profile()).unwrap();
    assert_eq!(stream(&bytes).unwrap().count, 1);
    let request = archive::prepare(&cp, "person").unwrap();
    cp.edit(request, sawyer_runtime::protocol::Durability::Volatile)
        .unwrap();
    let bytes = file_codec::snapshot(&image(cp, 5), &profile()).unwrap();
    assert_eq!(stream(&bytes).unwrap().count, 0);
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_stream_positional_messages_match_full_decode(
        texts in prop::collection::vec("[a-z<> \\t]{0,25}",0..80),
        replacements in prop::collection::vec((0usize..90,"[a-z<> \\t]{0,25}"),0..16),
        length in 0usize..90,
    ) {
        let mut cp=checkpoint();
        for text in &texts {cp.messages.push(user(text));}
        let before=image(cp,1);
        let mut bytes=file_codec::snapshot(&before,&profile()).unwrap();
        let mut after=before.clone();after.revision+=1;
        let cp=cp_mut(&mut after);
        cp.messages.truncate(length);
        while cp.messages.len()<length {cp.messages.push(user("added"));}
        for (index,text) in replacements { if let Some(m)=cp.messages.get_mut(index) {*m=user(&text);} }
        append_bytes(&mut bytes,&before,&after);
        let full=file_codec::decode(&bytes,&profile()).unwrap();
        let observed=stream(&bytes).unwrap();
        prop_assert_eq!(observed.count,oracle(super::tests::cp(&full.image)));
        prop_assert_eq!(observed.position,full.position);
        prop_assert!(!observed.torn);
    }
}
#[test]
fn stream_all_cuts_of_count_changing_append_keep_predecessor() {
    let before = image(checkpoint(), 1);
    let mut after = before.clone();
    after.revision += 1;
    cp_mut(&mut after).messages.push(user("first"));
    let mut bytes = file_codec::snapshot(&before, &profile()).unwrap();
    let base = bytes.len();
    append_bytes(&mut bytes, &before, &after);
    for cut in base..bytes.len() {
        let result = stream(&bytes[..cut]).unwrap();
        assert_eq!(result.count, 0);
        assert_eq!(result.position.valid_bytes, base);
    }
    assert_eq!(stream(&bytes).unwrap().count, 1);
}
#[test]
fn stream_known_seed_with_non_string_source_is_observation_only() {
    let before = image(checkpoint(), 1);
    let mut after = before.clone();
    after.revision += 1;
    *cp_mut(&mut after).host.inline_mut(LEGACY).unwrap() = json!({"not":"a string"});
    let bytes = unchecked_append(&before, &after);
    assert_eq!(stream(&bytes).unwrap().count, 0);
    let decoded = file_codec::decode(&bytes, &profile()).unwrap();
    let state = StoreState::open(
        "source".into(),
        Ok(Some(decoded.image)),
        None,
        true,
        false,
        &profile(),
    );
    assert_eq!(state.mode, Mode::InvalidImage);
}
#[test]
fn stream_unknown_seed_and_missing_source_refuse() {
    for bad in [
        json!({"rule":2,"value":0}),
        json!({"value":0}),
        json!({"rule":1,"value":u64::MAX}),
    ] {
        let mut cp = checkpoint();
        cp.host.inline_mut(TREE).unwrap()["legacy"]["count"] = bad;
        cp.messages.push(user("one"));
        let before = image(checkpoint(), 1);
        let mut after = before.clone();
        after.revision += 1;
        *cp_mut(&mut after) = cp;
        let bytes = unchecked_append(&before, &after);
        assert!(stream(&bytes).is_err());
    }
    let before = image(checkpoint(), 1);
    let mut after = before.clone();
    after.revision += 1;
    cp_mut(&mut after)
        .host
        .as_object_mut()
        .unwrap()
        .remove(LEGACY);
    assert!(stream(&unchecked_append(&before, &after)).is_err());
}
fn wire_transaction(mut delta: Value, changed_secs: u64) -> Vec<u8> {
    // Independent test-only line assembly for invalid Profile/patch inputs.
    let host = delta
        .as_object_mut()
        .unwrap()
        .remove("host")
        .unwrap_or(Value::Null);
    let mut sections = Vec::new();
    let mut rows = Vec::new();
    for key in [
        "messages",
        "input_turns",
        "controls",
        "tools",
        "unknown_archive",
        "erased_unknown",
        "interrupted",
        "events",
    ] {
        if let Some(patch) = delta.get_mut(key) {
            let field = if matches!(key, "input_turns" | "erased_unknown") {
                "value"
            } else {
                "replacements"
            };
            let values = std::mem::replace(&mut patch[field], json!([]));
            let values = values.as_array().unwrap();
            sections.push(json!({"slot":key,"rows":values.len()}));
            rows.extend(values.iter().cloned());
        }
    }
    assert!(
        delta.get("context").is_none(),
        "fixture context needs an explicit wire mapping"
    );
    fn value(v: &Value) -> (Value, Vec<Value>) {
        if let Some(s) = v.as_str() {
            let mut tail = s;
            let mut chunks = Vec::new();
            while !tail.is_empty() {
                let mut n = tail.len().min(32768);
                while !tail.is_char_boundary(n) {
                    n -= 1
                }
                chunks.push(json!(&tail[..n]));
                tail = &tail[n..]
            }
            (
                json!({"Text":{"bytes":s.len(),"chunks":chunks.len()}}),
                chunks,
            )
        } else {
            (json!("Json"), vec![v.clone()])
        }
    }
    let mut host_rows = Vec::new();
    let shape = if let Some(changes) = host.get("Namespaces") {
        for pair in changes.as_array().unwrap() {
            let (head, body) = if pair[1].is_null() {
                (Value::Null, vec![])
            } else {
                value(&pair[1])
            };
            host_rows.push(json!({"key":pair[0],"value":head}));
            host_rows.extend(body);
        }
        json!({"Namespaces":changes.as_array().unwrap().len()})
    } else if let Some(host) = host.get("Replace") {
        if let Some(object) = host.as_object() {
            for (key, v) in object {
                let (head, body) = value(v);
                host_rows.push(json!({"key":key,"value":head}));
                host_rows.extend(body)
            }
            json!({"Replace":{"Object":object.len()}})
        } else {
            let (head, body) = value(host);
            host_rows.push(head);
            host_rows.extend(body);
            json!({"Replace":"Other"})
        }
    } else {
        Value::Null
    };
    let mut lines = vec![
        json!({"checkpoint":delta,"changed_secs":changed_secs,"sections":sections,"host":shape}),
    ];
    lines.extend(rows);
    lines.extend(host_rows);
    let mut out = Vec::new();
    for line in lines {
        out.extend(serde_json::to_vec(&line).unwrap());
        out.push(b'\n')
    }
    out
}
fn unchecked_append(before: &Envelope, after: &Envelope) -> Vec<u8> {
    // A defective/foreign writer can produce valid framing with invalid Profile
    // inputs. Use the public neutral frame encoder, never weaken production.
    let delta = sawyer_runtime::delta::CheckpointDelta::between(cp(before), cp(after)).unwrap();
    let payload = wire_transaction(serde_json::to_value(delta).unwrap(), after.changed_secs);
    let mut bytes = file_codec::snapshot(before, &profile()).unwrap();
    bytes.extend(file_codec::frame(
        before.revision,
        after.revision,
        &payload,
        &[0; sawyer_runtime::repository::footer::SIZE],
    ));
    bytes
}
#[test]
fn stream_patch_validates_order_holes_and_seed_after_whole_transaction() {
    let cp = checkpoint();
    let mut state = State {
        version: cp.version,
        lane: cp.lane.0,
        scope: cp.scope,
        messages: Bits::default(),
        host: Host {
            tree: None,
            legacy: true,
            header_id: Some("source".into()),
        },
    };
    for patch in [
        json!({"length":usize::MAX,"replacements":[]}),
        json!({"length":2,"replacements":[[1,{"role":"User","content":[]}]]}),
        json!({"length":1,"replacements":[[0,{"role":"User","content":[]}],[0,{"role":"User","content":[]}]]}),
    ] {
        let patch: Patch = serde_json::from_value(patch).unwrap();
        assert!(patch.apply(&mut state.messages).is_err());
    }
    let tree: Tree = serde_json::from_value(json!({
        "legacy": {
            "seed_len": 1,
            "leaf_ordinal": 0,
            "preview_message": null,
            "count": {"rule": 1, "value": 5}
        }
    }))
    .unwrap();
    let patch: Patch = serde_json::from_value(json!({
        "length": 1,
        "replacements": [[0, {"role": "User", "content": [{"Text": "not counted seed"}]}]]
    }))
    .unwrap();
    let delta = Delta {
        schema: 1,
        version: SCHEMA_VERSION,
        lane: "source".into(),
        scope: "scope".into(),
        messages: Some(patch),
        host: Some(HostPatch::Namespaces(Changes(vec![Change::Tree(Some(
            tree,
        ))]))),
    };
    state.apply(delta, "source").unwrap();
    assert_eq!(state.count().unwrap(), 5);
}

#[test]
fn stream_content_blocks_equal_independent_app_rule() {
    let mut checkpoint = checkpoint();
    for content in [
        vec![],
        vec![RtContent::Text("".into())],
        vec![
            RtContent::Text(" \u{2003}".into()),
            RtContent::Text("<system>".into()),
        ],
        vec![
            RtContent::Text(" \u{2003}".into()),
            RtContent::Text("hello".into()),
        ],
        vec![
            RtContent::Text("hello".into()),
            RtContent::Image {
                mime: "image/png".into(),
                source: json!({"uri":"image"}),
            },
        ],
        vec![
            RtContent::Text("first".into()),
            RtContent::Text("second".into()),
        ],
    ] {
        let mut message = user("unused");
        message.content = content;
        checkpoint.messages.push(message);
    }
    let expected = oracle(&checkpoint);
    assert_eq!(expected, 2);
    let bytes = file_codec::snapshot(&image(checkpoint, 1), &profile()).unwrap();
    assert_eq!(stream(&bytes).unwrap().count, expected);
}

#[test]
fn stream_host_replace_refreshes_seed_and_ignores_other_namespaces() {
    let before = image(checkpoint(), 1);
    let mut host = cp(&before).host.clone();
    host.as_object_mut().unwrap().remove(TREE);
    *host.inline_mut("unrelated").unwrap() = json!({"deep":[{"skip":"payload"}]});
    let patch = json!({"changed_secs":20,"checkpoint":{"schema":1,"version":SCHEMA_VERSION,"lane":"source","scope":"scope","host":{"Replace":host},"messages":{"length":1,"replacements":[[0,{"id":"m","role":"User","content":[{"Text":"hello"}],"metadata":{}}]]}}});
    let mut bytes = file_codec::snapshot(&before, &profile()).unwrap();
    bytes.extend(file_codec::frame(
        1,
        2,
        &wire_transaction(
            patch["checkpoint"].clone(),
            patch["changed_secs"].as_u64().unwrap(),
        ),
        &[0; sawyer_runtime::repository::footer::SIZE],
    ));
    assert_eq!(stream(&bytes).unwrap().count, 1);
    let decoded = file_codec::decode(&bytes, &profile()).unwrap();
    assert_eq!(oracle(cp(&decoded.image)), 1);
    // A subsequent sorted source removal is legal without an active seed.
    let patch = json!({"changed_secs":21,"checkpoint":{"schema":1,"version":SCHEMA_VERSION,"lane":"source","scope":"scope","host":{"Namespaces":[[LEGACY,null]]}}});
    bytes.extend(file_codec::frame(
        2,
        3,
        &wire_transaction(
            patch["checkpoint"].clone(),
            patch["changed_secs"].as_u64().unwrap(),
        ),
        &[0; sawyer_runtime::repository::footer::SIZE],
    ));
    assert_eq!(stream(&bytes).unwrap().count, 1);
}

// Test writer supplies arbitrary advisory footer pairs without exposing a
// production encoder API that accepts a caller-provided hint.
struct Hint(sawyer_runtime::repository::footer::FooterCount);
impl Profile for Hint {
    fn format(&self) -> sawyer_runtime::repository::Format {
        profile().format()
    }
    fn footer_count(
        &self,
        _: Option<(&Checkpoint, sawyer_runtime::repository::footer::FooterCount)>,
        _: &Checkpoint,
    ) -> Result<sawyer_runtime::repository::footer::FooterCount, String> {
        Ok(self.0)
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, id: &str) -> Result<(), String> {
        profile().validate_checkpoint(cp, id)
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<serde_json::Value, String> {
        profile().metadata(cp)
    }
    fn validate_metadata(&self, m: &serde_json::Value, id: &str) -> Result<(), String> {
        profile().validate_metadata(m, id)
    }
    fn list_metadata(&self, m: &serde_json::Value) -> Result<serde_json::Value, String> {
        profile().list_metadata(m)
    }
    fn metadata_changed(&self, a: &Checkpoint, b: &Checkpoint) -> bool {
        profile().metadata_changed(a, b)
    }
    fn decode_legacy_source(
        &self,
        b: &[u8],
        id: &str,
    ) -> Result<
        std::sync::Arc<dyn sawyer_runtime::repository::profile::LegacySource>,
        sawyer_runtime::repository::RepositoryError,
    > {
        profile().decode_legacy_source(b, id)
    }
    fn legacy_list_metadata(&self, b: &[u8], id: &str) -> Result<serde_json::Value, String> {
        profile().legacy_list_metadata(b, id)
    }
    fn checkpoint_for_legacy(
        &self,
        legacy: &dyn sawyer_runtime::repository::profile::LegacySource,
    ) -> Result<Checkpoint, sawyer_runtime::repository::RepositoryError> {
        profile().checkpoint_for_legacy(legacy)
    }
    fn validate_legacy_import(
        &self,
        legacy: &dyn sawyer_runtime::repository::profile::LegacySource,
        cp: &Checkpoint,
    ) -> Result<(), sawyer_runtime::repository::RepositoryError> {
        profile().validate_legacy_import(legacy, cp)
    }
    fn audit_tool(&self, g: &sawyer_runtime::protocol::Grant) -> String {
        profile().audit_tool(g)
    }
}
#[test]
fn summary_known_footer_unknown_rule_and_damage_choose_one_count() {
    use crate::summary::{self, CountSource};
    use sawyer_runtime::repository::footer::{FooterCount, SIZE};
    let mut cp = checkpoint();
    cp.messages.push(user("first"));
    let image = image(cp, 1);
    let known = file_codec::snapshot(&image, &profile()).unwrap();
    let observed = summary::read(std::io::Cursor::new(&known), "source", &profile()).unwrap();
    assert_eq!(observed.turns, 1);
    assert_eq!(observed.source, CountSource::Footer);
    let unknown = file_codec::snapshot(
        &image,
        &Hint(FooterCount {
            rule: 99,
            value: 999,
        }),
    )
    .unwrap();
    let observed = summary::read(std::io::Cursor::new(&unknown), "source", &profile()).unwrap();
    assert_eq!(observed.turns, 1);
    assert_eq!(observed.source, CountSource::Stream);
    let mut damaged = known.clone();
    let start = damaged.len() - SIZE;
    damaged[start..].fill(0);
    let observed = summary::read(std::io::Cursor::new(&damaged), "source", &profile()).unwrap();
    assert_eq!(observed.turns, 1);
    assert_eq!(observed.source, CountSource::Stream);
    let overflow = file_codec::snapshot(
        &image,
        &Hint(FooterCount {
            rule: crate::count::RULE,
            value: u64::MAX,
        }),
    )
    .unwrap();
    assert!(summary::read(std::io::Cursor::new(&overflow), "source", &profile()).is_err());
    let mut after = image.clone();
    after.revision += 1;
    cp_mut(&mut after).host.inline_mut(TREE).unwrap()["legacy"]["count"]["rule"] = json!(99);
    assert!(summary::read(
        std::io::Cursor::new(unchecked_append(&image, &after)),
        "source",
        &profile()
    )
    .is_err());
    // Force fallback and corrupt the content, rather than trusting an intact
    // advisory footer. A checksummed hint intentionally does not validate body.
    let payload = 12 + u32::from_le_bytes(damaged[8..12].try_into().unwrap()) as usize + 32 + 40;
    damaged[payload] ^= 1;
    assert!(summary::read(std::io::Cursor::new(&damaged), "source", &profile()).is_err());
}

#[test]
fn every_kernel_content_variant_has_a_streaming_block_rule() {
    fn name(content: &RtContent) -> &'static str {
        // Update this match when a new Content variant is added, so the
        // streamed parser's acceptance and count rule are decided.
        match content {
            RtContent::Text(_) => "Text",
            RtContent::Image { .. } => "Image",
            RtContent::ToolCall(_) => "ToolCall",
            RtContent::ToolResult { .. } => "ToolResult",
            RtContent::Extension { .. } => "Extension",
            _ => panic!("unexpected content variant"),
        }
    }
    for value in [
        json!({"Text":"hello"}),
        json!({"Image":{"mime":"image/png","source":{}}}),
        json!({"ToolCall":{"id":"c","name":"tool","arguments":{"Complete":{}},"metadata":{}}}),
        json!({"ToolResult":{"call":"c","value":{},"error":false}}),
        json!({"Extension":{"namespace":"x","value":{}}}),
    ] {
        let content: RtContent = serde_json::from_value(value).unwrap();
        let block: Block = serde_json::from_value(serde_json::to_value(&content).unwrap()).unwrap();
        let observed = match block {
            Block::Text(_) => "Text",
            Block::Image(_) => "Image",
            Block::ToolCall(_) => "ToolCall",
            Block::ToolResult(_) => "ToolResult",
            Block::Extension(_) => "Extension",
        };
        assert_eq!(name(&content), observed);
    }
}

#[test]
fn state_validate_accepts_legacy_v17_and_rejects_unknown_schema_versions() {
    let cp = checkpoint();
    let header_id = cp
        .host
        .get_inline(HEADER)
        .and_then(|v| v.get("id"))
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    for (version, ok) in [(16, false), (17, true), (SCHEMA_VERSION, true), (99, false)] {
        let state = State {
            version,
            lane: cp.lane.0.clone(),
            scope: cp.scope.clone(),
            messages: Bits::default(),
            host: Host {
                header_id: header_id.clone(),
                tree: None,
                legacy: false,
            },
        };
        assert_eq!(state.validate("source").is_ok(), ok, "version {version}");
    }
}
