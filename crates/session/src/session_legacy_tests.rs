#![allow(clippy::unwrap_used)]
use super::*;
use proptest::prelude::*;

const HEADER: &str = r#"{ "type":"session", "version":3, "id":"source", "timestamp":"then", "cwd":"work", "opaque":9007199254740993123456789 }"#;

fn node(id: &str, parent: &str) -> String {
    format!(
        r#"{{"type":"custom","id":"{id}","parentId":{parent},"timestamp":"then","customType":"test","data":{{"z":9007199254740993123456789,"a":"\u0061"}}}}"#
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn prop_verbatim_prefix_and_selected_tree_match_ordinal_oracle(
        commands in prop::collection::vec((any::<u8>(), any::<bool>(), any::<u8>()), 0..32),
        crlf in any::<bool>(),
        torn in any::<bool>(),
        final_newline in any::<bool>(),
    ) {
        let separator = if crlf { "\r\n" } else { "\n" };
        let mut text = format!("{HEADER}{separator}");
        let mut parents = Vec::new();
        let mut selected = None;
        for (i, (parent_pick, leaf_command, target_pick)) in commands.iter().enumerate() {
            let parent = (usize::from(*parent_pick) % (i + 1)).checked_sub(1);
            let parent_json = parent.map_or_else(|| "null".into(), |p| format!("\"e{p}\""));
            let line = if *leaf_command {
                let target = (usize::from(*target_pick) % (i + 1)).checked_sub(1);
                selected = target;
                let target_json = target.map_or_else(|| "null".into(), |p| format!("\"e{p}\""));
                format!(r#"{{"type":"leaf","id":"e{i}","parentId":{parent_json},"timestamp":"then","targetId":{target_json}}}"#)
            } else {
                selected = Some(i);
                node(&format!("e{i}"), &parent_json)
            };
            parents.push(parent);
            text.push_str(&line);
            text.push_str(separator);
        }
        if !torn && !final_newline {
            text.truncate(text.len() - separator.len());
        }
        let mut input = text.clone();
        if torn {
            input.push_str(r#"{"type":"message","id":"unfinished""#);
        }
        let doc = LegacyDocument::decode(input.as_bytes(), "source").unwrap();
        for candidate in ["e0".to_owned(), format!("e{}", commands.len() / 2), "unfinished".into(), "absent".into()] {
            prop_assert_eq!(
                contains_entry_id(input.as_bytes(), Some("source"), &candidate).unwrap(),
                doc.entries().iter().any(|entry| entry.id() == candidate)
            );
        }
        let borrowed = LegacyDocument::borrowed(input.as_bytes(), "source").unwrap();
        prop_assert_eq!(borrowed.text().as_ptr(), input.as_ptr());
        prop_assert!(matches!(doc.text, SourceText::Shared(_)));
        prop_assert!(matches!(borrowed.text, SourceText::Borrowed(_)));
        prop_assert_eq!(doc.source_record().as_str().unwrap().as_ptr(), doc.text().as_ptr());
        prop_assert_eq!(borrowed.text(), doc.text());
        prop_assert_eq!(borrowed.complete(), doc.complete());
        prop_assert_eq!(borrowed.leaf_ordinal(), doc.leaf_ordinal());
        prop_assert_eq!(borrowed.path_ordinals(), doc.path_ordinals());
        prop_assert_eq!(serde_json::to_value(borrowed.entries()).unwrap(), serde_json::to_value(doc.entries()).unwrap());
        // This oracle uses only generator indices; no decoder or replay helper.
        let mut expected_path = Vec::new();
        let mut next = selected;
        while let Some(i) = next {
            expected_path.push(i);
            next = parents[i];
        }
        expected_path.reverse();
        prop_assert_eq!(doc.text().as_bytes(), text.as_bytes());
        prop_assert_eq!(doc.complete(), !torn);
        prop_assert_eq!(doc.leaf_ordinal(), selected);
        prop_assert_eq!(doc.path_ordinals(), expected_path.as_slice());
        prop_assert_eq!(doc.entries().len(), commands.len());
        prop_assert!(doc.metadata().path.as_os_str().is_empty());
        prop_assert_eq!(doc.metadata().id, "source");
        for (i, entry) in doc.entries().iter().enumerate() {
            prop_assert_eq!(entry.id(), format!("e{i}"));
        }
    }

    #[test]
    fn prop_committed_errors_and_invalid_references_refuse(choice in 0u8..4, newline in prop_oneof![Just("\n"), Just("\r\n")]) {
        let good = node("first", "null");
        let bad = match choice {
            0 => node("first", "null"), // duplicate id
            1 => node("second", "\"future\""),
            2 => r#"{"type":"leaf","id":"second","parentId":null,"timestamp":"then","targetId":"missing"}"#.into(),
            _ => r#"{"type":"message""#.into(), // newline makes it committed
        };
        let source = format!("{HEADER}{newline}{good}{newline}{bad}{newline}");
        prop_assert!(LegacyDocument::decode(source.as_bytes(), "source").is_err());
        prop_assert!(LegacyDocument::borrowed(source.as_bytes(), "source").is_err());
    }

    #[test]
    fn prop_headerless_input_is_no_discovery_row(id in "[a-z0-9]{0,30}") {
        let bytes = node(&id, "null");
        prop_assert!(header_metadata(bytes.as_bytes()).is_none());
        prop_assert!(LegacyDocument::decode(bytes.as_bytes(), "source").is_err());
    }
}

#[test]
fn empty_wrong_identity_and_invalid_committed_utf8_refuse() {
    assert!(LegacyDocument::decode(b"", "source").is_err());
    assert!(header_metadata(b"").is_none());
    assert!(LegacyDocument::decode(HEADER.as_bytes(), "other").is_err());
    let mut bytes = format!("{HEADER}\n{}\n", node("e", "null")).into_bytes();
    let index = bytes.iter().rposition(|b| *b == b'a').unwrap();
    bytes[index] = 0xff;
    assert!(LegacyDocument::decode(&bytes, "source").is_err());
}

#[test]
fn complete_final_record_and_header_only_keep_every_byte() {
    for source in [
        HEADER.to_owned(),
        format!("{HEADER}\r\n{} ", node("e", "null")),
    ] {
        let doc = LegacyDocument::decode(source.as_bytes(), "source").unwrap();
        assert!(doc.complete());
        assert_eq!(doc.text(), source);
        assert_eq!(header_metadata(source.as_bytes()).unwrap().cwd, "work");
    }
}

#[test]
fn settings_only_selected_leaf_has_no_messages_and_clear_selects_no_leaf() {
    let source = format!("{HEADER}\n{{\"type\":\"thinking_level_change\",\"id\":\"setting\",\"parentId\":null,\"timestamp\":\"then\",\"thinkingLevel\":\"high\"}}\n");
    let doc = LegacyDocument::decode(source.as_bytes(), "source").unwrap();
    assert_eq!(doc.leaf_ordinal(), Some(0));
    assert!(doc.context().messages.is_empty());
    assert!(doc.context_messages().is_empty());
    assert_eq!(doc.context().thinking_level.as_deref(), Some("high"));
    let source = format!("{source}{{\"type\":\"leaf\",\"id\":\"clear\",\"parentId\":null,\"timestamp\":\"then\",\"targetId\":null}}\n");
    let doc = LegacyDocument::decode(source.as_bytes(), "source").unwrap();
    assert_eq!(doc.leaf_ordinal(), None);
    assert!(doc.path_ordinals().is_empty());
    assert_eq!(doc.entries().len(), 2);
    assert_eq!(doc.context(), SessionContext::default());
}

#[test]
fn matching_id_does_not_hide_an_invalid_later_entry() {
    let input = format!(
        "{HEADER}\n{}\n{}\n",
        node("first", "null"),
        node("later", "\"absent\"")
    );
    assert!(contains_entry_id(input.as_bytes(), Some("source"), "first").is_err());
}
