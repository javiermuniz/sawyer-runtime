use super::*;
use crate::host_value::{HostValue, NamespaceRecord};
use proptest::prelude::*;
use serde_json::json;
use std::io::{Seek, SeekFrom};
use tempfile::NamedTempFile;

fn write_range(file: &mut NamedTempFile, parts: &[String]) -> PinnedText {
    let start = file.stream_position().unwrap();
    let mut raw = Vec::new();
    for part in parts {
        serde_json::to_writer(&mut raw, part).unwrap();
        raw.push(b'\n');
    }
    file.write_all(&raw).unwrap();
    PinnedText::new(
        PinnedText::source(file.as_file()).unwrap(),
        start..file.stream_position().unwrap(),
        parts.iter().map(String::len).sum(),
        parts.len(),
        Sha256::digest(raw).into(),
    )
}
fn host(p: PinnedText) -> HostValue {
    let mut host = HostValue::from(json!({"policy": true}));
    host.as_object_mut()
        .unwrap()
        .insert_shared("branch".into(), NamespaceRecord::Pinned(p));
    host
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_platform_pinned_text_matches_logical_json(parts in prop::collection::vec(".{0,50}",0..15)) {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(b"unrelated prefix\n").unwrap();
        let p = write_range(&mut file, &parts);
        let text = parts.concat();
        let mut streamed = String::new();
        p.decoded_reader().read_to_string(&mut streamed).unwrap();
        prop_assert_eq!(&streamed, &text);
        let single = write_range(&mut file, std::slice::from_ref(&text));
        let end = file.stream_position().unwrap();
        prop_assert_eq!(p == single, parts.len() == 1);
        prop_assert!(p.same_content(&single).unwrap());
        let host = host(p.clone());
        let value = json!({"branch":text,"policy": true});
        prop_assert!(host != value);
        let pinned = &host.as_object().unwrap().records()["branch"];
        let inline = NamespaceRecord::from(value["branch"].clone());
        prop_assert!(pinned != &inline);
        prop_assert!(pinned.same_content(&inline).unwrap());
        prop_assert!(inline.same_content(pinned).unwrap());
        prop_assert_eq!(serde_json::to_value(&host).unwrap(), value);
        prop_assert_eq!(host.read_text("branch").unwrap().unwrap(), text.as_str());

        prop_assert!(host.inline("branch").is_err());
        let mut copy = host.clone();
        prop_assert!(copy.inline_mut("branch").is_err());
        prop_assert_eq!(copy.read_text("branch").unwrap().unwrap(),text.as_str());
        prop_assert_eq!(file.stream_position().unwrap(), end);
    }
}
#[test]
fn platform_read_after_path_replacement_uses_the_original_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session");
    let original = b"\"original\"\n";
    std::fs::write(&path, original).unwrap();
    let file = File::open(&path).unwrap();
    let pin = PinnedText::new(
        PinnedText::source(&file).unwrap(),
        0..original.len() as u64,
        8,
        1,
        Sha256::digest(original).into(),
    );
    drop(file);
    std::fs::rename(&path, dir.path().join("old")).unwrap();
    std::fs::write(&path, b"\"replaced\"\n").unwrap();
    assert_eq!(pin.read().unwrap(), "original");
    let mut copied = Vec::new();
    pin.copy_encoded(&mut copied).unwrap();
    assert_eq!(&copied, original);
}

#[test]
fn platform_damaged_archive_refuses_reads_and_inline_edits() {
    let mut file = NamedTempFile::new().unwrap();
    let p = write_range(&mut file, &["b".into()]);
    let same = write_range(&mut file, &["b".into()]);
    let other = write_range(&mut file, &["x".into()]);
    assert!(!p.same_content(&other).unwrap());
    let mut host = host(p.clone());
    assert_eq!(host.read_text("branch").unwrap().unwrap(), "b");
    // Change valid text without changing its length, shape, or file identity.
    file.seek(SeekFrom::Start(1)).unwrap();
    file.write_all(b"x").unwrap();
    assert!(host.inline("branch").is_err());
    assert!(host.inline_mut("branch").is_err());
    assert!(host.as_object().unwrap().records().contains_key("branch"));
    assert_eq!(p, same);
    assert_ne!(p, other);
    assert!(p.same_content(&same).is_err());
    assert!(p.same_content(&other).is_err());
    let record = &host.as_object().unwrap().records()["branch"];
    let inline = NamespaceRecord::from(json!("b"));
    assert_ne!(record, &inline);
    assert!(record.same_content(&inline).is_err());
    assert!(host.read_text("branch").is_err());
    assert!(serde_json::to_value(&host).is_err());
    assert!(p.decoded_reader().read_to_end(&mut Vec::new()).is_err());
    assert!(p.copy_encoded(&mut Vec::new()).is_err());
    file.as_file().set_len(0).unwrap();
    assert_eq!(p.read().unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
}
#[test]
fn platform_rebinding_does_not_read_or_copy_the_range() {
    use crate::{
        checkpoint::Checkpoint,
        delta::CheckpointDelta,
        protocol::{Id, Limits},
    };
    let mut file = NamedTempFile::new().unwrap();
    let p = write_range(&mut file, &["sealed".into()]);
    let mut before = Checkpoint::new(Id("test".into()), "scope".into(), vec![], Limits::default());
    before.host = host(p.clone());
    let mut after = before.clone();
    let map = after.host.as_object_mut().unwrap();
    let record = map.remove("branch").unwrap();
    map.insert_shared("new".into(), record.clone());
    let patch = CheckpointDelta::between(&before, &after).unwrap();
    let bytes = serde_json::to_vec(&patch).unwrap();
    let plain: CheckpointDelta = serde_json::from_slice(&bytes).unwrap();
    let decoded = plain.apply(&before).unwrap();
    let inline = &decoded.host.as_object().unwrap().records()["new"];
    assert!(inline.same_content(&record).unwrap());
    let mut expected = after.clone();
    expected
        .host
        .as_object_mut()
        .unwrap()
        .insert("new".into(), json!("sealed"));
    assert_eq!(decoded, expected);
    // A failed external read cannot break record sharing or a pure rebind.
    file.as_file().set_len(0).unwrap();
    let restored = patch.apply(&before).unwrap();
    assert_eq!(restored, after);
    assert!(restored.host.as_object().unwrap().records()["new"].ptr_eq(&record));
    assert!(serde_json::to_vec(&patch).is_err());
}
