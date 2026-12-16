use super::*;
use proptest::prelude::*;
use serde_json::json;

fn compare(bytes: &[u8], identity: &str) {
    // The full document retains typed entries and uses the old replay walk.
    // Facts retain no message payload and compute the replay ordinal from flags.
    match (
        LegacyDocument::decode(bytes, identity),
        LegacyFacts::decode(bytes, Some(identity)),
    ) {
        (Ok(doc), Ok(facts)) => {
            assert_eq!(facts.complete, doc.complete());
            assert_eq!(facts.leaf, doc.leaf_ordinal());
            assert_eq!(
                facts.count,
                crate::count::LegacyCount::from_document(&doc).unwrap()
            );
            assert_eq!(facts.preview, doc.preview_message());
        }
        (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
        (Ok(_), Err(error)) => panic!("facts refused accepted source: {error}"),
        (Err(error), Ok(_)) => panic!("facts accepted refused source: {error}"),
    }
}

fn source(commands: &[(u8, u8, u8, String)]) -> Vec<u8> {
    let mut text = format!(
        "{}\n",
        json!({"type":"session","version":3,"id":"source","timestamp":"then","cwd":"work"})
    );
    for (i, (kind, parent, target, text_value)) in commands.iter().enumerate() {
        let pick = |v: u8| {
            (usize::from(v) % (i + 1))
                .checked_sub(1)
                .map(|n| format!("e{n}"))
        };
        let mut entry = json!({"id":format!("e{i}"),"parentId":pick(*parent),"timestamp":"then"});
        let body = match kind % 12 {
            0 => {
                json!({"type":"message","message":{"role":"user","content":text_value,"timestamp":0}})
            }
            1 => {
                json!({"type":"message","message":{"role":"user","content":[{"type":"text","text":" "},{"type":"text","text":text_value}],"timestamp":0}})
            }
            2 => {
                json!({"type":"message","message":{"role":"user","content":[{"type":"image","data":"x","mimeType":"image/png"}],"timestamp":0}})
            }
            3 => json!({"type":"branch_summary","fromId":"old","summary":text_value}),
            4 => {
                json!({"type":"custom_message","customType":"note","content":text_value,"display":true})
            }
            5 => {
                json!({"type":"custom_message","customType":"note","content":[{"type":"bad"},{"type":"text","text":text_value}],"display":false})
            }
            6 => {
                json!({"type":"compaction","summary":text_value,"firstKeptEntryId":pick(*target).unwrap_or_else(||"missing".into()),"tokensBefore":12})
            }
            7 => json!({"type":"leaf","targetId":pick(*target)}),
            8 => json!({"type":"model_change","provider":"p","modelId":"m"}),
            9 => json!({"type":"custom","customType":"opaque","data":{"text":text_value}}),
            10 => {
                json!({"type":"message","message":{"role":"toolResult","toolCallId":"call","toolName":"tool","content":[{"type":"text","text":text_value}],"isError":false,"timestamp":0}})
            }
            _ => {
                json!({"type":"message","message":sawyer_runtime_messages::Message::Assistant(Default::default())})
            }
        };
        entry
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        text.push_str(&format!("{entry}\n"));
    }
    text.into_bytes()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]
    #[test]
    fn prop_facts_equal_full_legacy_replay(commands in prop::collection::vec((any::<u8>(),any::<u8>(),any::<u8>(),"(?s).{0,50}"),0..48), torn in any::<bool>(), crlf in any::<bool>()) {
        let mut bytes=source(&commands);
        if crlf { bytes=String::from_utf8(bytes).unwrap().replace('\n',"\r\n").into_bytes(); }
        if torn { bytes.extend_from_slice(b"{\"type\":\"message\""); }
        // Guard reachability: malformed inputs belong to the separate property.
        prop_assert!(LegacyDocument::decode(&bytes,"source").is_ok());
        compare(&bytes,"source");
        compare(&bytes,"wrong-id");
    }
    #[test]
    fn prop_facts_keep_full_parser_errors(bytes in prop::collection::vec(any::<u8>(),0..512)) {
        compare(&bytes,"source");
    }
}

#[test]
fn facts_match_at_every_cut_and_on_committed_invalid_lines() {
    let bytes = source(&[
        (0, 0, 0, "<skip>".into()),
        (4, 1, 0, "custom".into()),
        (6, 2, 1, "summary".into()),
        (0, 3, 0, " real user".into()),
    ]);
    let facts = LegacyFacts::decode(bytes.as_slice(), Some("source")).unwrap();
    assert_eq!(facts.count.value, 1);
    assert_eq!(facts.preview, Some(1));
    for end in 0..=bytes.len() {
        compare(&bytes[..end], "source");
    }
    for line in [
        json!({"type":"custom","id":"e0","parentId":null,"timestamp":"t","customType":"x"}),
        json!({"type":"custom","id":"bad","parentId":"future","timestamp":"t","customType":"x"}),
        json!({"type":"leaf","id":"bad","parentId":null,"timestamp":"t","targetId":"future"}),
        json!({"type":"message","id":"bad","parentId":null,"timestamp":"t","message":{"role":"invalid"}}),
    ] {
        let mut bad = bytes.clone();
        bad.extend_from_slice(format!("{line}\n").as_bytes());
        compare(&bad, "source");
    }
}
