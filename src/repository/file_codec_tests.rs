use super::*;
use crate::repository::test_profile::TestProfile;
use crate::{checkpoint::Checkpoint, protocol::*};
use proptest::prelude::*;
use serde_json::json;

#[path = "file_projection_migration_tests.rs"]
mod projection_migration;
#[path = "file_tool_body_tests.rs"]
mod tool_bodies;

fn message(role: Role, text: &str) -> Message {
    Message {
        id: Id("same".into()),
        role,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    }
}
/// Both decoders of a session file.
fn decoded(bytes: &[u8]) -> [Decoded; 2] {
    [
        decode(bytes).unwrap(),
        decode_reader(Cursor::new(bytes), &TestProfile).unwrap(),
    ]
}
/// The files of an old version: a snapshot, a delta, the snapshot after the
/// delta, and two session files with the same history.
struct OldVersion {
    snapshot: &'static [u8],
    delta: &'static [u8],
    last: &'static [u8],
    sessions: [&'static [u8]; 2],
}
macro_rules! old_version {
    ($version:literal) => {
        OldVersion {
            snapshot: include_bytes!(concat!("fixtures/", $version, "-snapshot.json")),
            delta: include_bytes!(concat!("fixtures/", $version, "-delta.json")),
            last: include_bytes!(concat!("fixtures/", $version, "-final.json")),
            sessions: [
                include_bytes!(concat!("fixtures/", $version, ".session")),
                include_bytes!(concat!("fixtures/", $version, "-final.session")),
            ],
        }
    };
}
impl OldVersion {
    /// Replay the delta on the snapshot. The logical records and each
    /// session file give the same checkpoint of the current version, and
    /// each one needs a replacement. The call with an unknown result stays.
    /// The answer has the checkpoint of the snapshot, and the checkpoint
    /// after the delta.
    fn replay(&self) -> (Checkpoint, Checkpoint) {
        use crate::repository::migration::StoredCheckpoint;
        let mut logical = StoredCheckpoint::decode(self.snapshot).unwrap();
        let before = logical.checkpoint().clone();
        logical.replay(self.delta).unwrap();
        assert!(logical.requires_replace());
        let cp = logical.checkpoint().clone();
        assert_eq!(cp.version, crate::protocol::SCHEMA_VERSION);
        assert_eq!(cp.tools[0], before.tools[0]);
        let last = StoredCheckpoint::decode(self.last).unwrap();
        assert!(last.requires_replace());
        assert_eq!(last.checkpoint(), &cp);
        for bytes in self.sessions {
            for mut result in decoded(bytes) {
                assert!(result.requires_replace);
                assert_eq!(result.image.revision, 2);
                assert_eq!(cp_mut(&mut result.image), &cp);
            }
        }
        (before, cp)
    }
}

#[test]
fn v17_files_and_logical_records_replay_the_same_history() {
    let (before, cp) = old_version!("v17").replay();
    assert_eq!(cp.messages, before.messages);
    assert!(cp
        .controls
        .iter()
        .all(|control| control.barrier_epoch.is_none()));
    let cause = SuppressionCause::Legacy("control accepted before dispatch reservation".into());
    assert_eq!(
        cp.tools[1].state,
        crate::checkpoint::ToolState::Suppressed(cause.clone())
    );
    assert!(
        matches!(&cp.events[16].kind, EventKind::Suppressed { reason, .. } if reason == &cause)
    );
}

/// The v18 fixtures come from the v0.1.2 writer. See `fixtures/v18.md`.
#[test]
fn v18_files_and_logical_records_replay_the_same_history() {
    let (_, cp) = old_version!("v18").replay();
    // Version 18 records need no change. The typed cause and the barrier of
    // its control are the same values in version 19.
    let cause = SuppressionCause::Cancel(Id("control-4".into()));
    for tool in [&cp.tools[1], &cp.tools[2]] {
        assert_eq!(
            tool.state,
            crate::checkpoint::ToolState::Suppressed(cause.clone())
        );
    }
    assert!(cp.nested.is_empty());
    assert_eq!(cp.controls[3].barrier_epoch, Some(2));
}

/// The v19 fixtures come from the first version 19 writer. See
/// `fixtures/v19.md`. `tests/compat/check-v18-reader.sh` gives the same files
/// to the v0.1.2 reader, which must refuse them.
#[test]
fn v19_files_keep_nested_records_and_need_no_replacement() {
    use crate::checkpoint::{NestedState, NestedValue, ToolState};
    use crate::repository::migration::StoredCheckpoint;
    let mut logical =
        StoredCheckpoint::decode(include_bytes!("fixtures/v19-snapshot.json")).unwrap();
    assert!(!logical.requires_replace());
    assert!(matches!(
        logical.checkpoint().tools[0].state,
        ToolState::Running(_)
    ));
    logical
        .replay(include_bytes!("fixtures/v19-delta.json"))
        .unwrap();
    let cp = logical.checkpoint();
    assert_eq!(cp.version, 19);
    // The parent ended with no known result while one nested call ran.
    assert!(matches!(cp.tools[0].state, ToolState::Uncertain { .. }));
    let ids: Vec<_> = cp.nested.iter().map(|n| n.call.id.0.as_str()).collect();
    assert_eq!(ids, ["call-0.1", "call-0.2", "call-0.3", "call-0.4"]);
    assert_eq!(
        cp.nested[0].state,
        NestedState::Completed {
            error: false,
            value: NestedValue::NotKept
        }
    );
    assert_eq!(
        cp.nested[1].state,
        NestedState::Suppressed(SuppressionCause::PolicyDenied("no".into()))
    );
    assert!(matches!(cp.nested[2].state, NestedState::Running(_)));
    assert_eq!(
        cp.nested[3].state,
        NestedState::Suppressed(SuppressionCause::ParentEnded)
    );
    assert!(cp.events.iter().any(|event| matches!(
        &event.kind,
        EventKind::NestedCall { parent, call } if parent.0 == "call-0" && call.0 == "call-0.4"
    )));
    let final_snapshot =
        StoredCheckpoint::decode(include_bytes!("fixtures/v19-final.json")).unwrap();
    assert_eq!(final_snapshot.checkpoint(), cp);
    // `v19.session`: a snapshot with no nested record, then one appended
    // frame for each of 16 commits. `v19-nested.session`: one snapshot of the
    // same final state, with the `nested` section.
    for (bytes, revision, section_in_snapshot) in [
        (include_bytes!("fixtures/v19.session").as_slice(), 17, false),
        (
            include_bytes!("fixtures/v19-nested.session").as_slice(),
            17,
            true,
        ),
    ] {
        for mut result in decoded(bytes) {
            assert!(!result.requires_replace);
            assert_eq!(result.image.revision, revision);
            let snapshot = &bytes[..result.position.snapshot_bytes];
            let marker = br#""slot":"nested""#;
            assert_eq!(
                snapshot.windows(marker.len()).any(|part| part == marker),
                section_in_snapshot
            );
            assert_eq!(cp_mut(&mut result.image), cp);
        }
    }
}

#[test]
fn v18_rejects_mixed_versions_and_the_current_reader_rejects_a_later_version() {
    use crate::repository::migration::StoredCheckpoint;
    let old = include_str!("fixtures/v18-snapshot.json");
    let mut logical = StoredCheckpoint::decode(old.as_bytes()).unwrap();
    let before = logical.checkpoint().clone();
    for version in [17, 19] {
        let mixed = include_str!("fixtures/v18-delta.json")
            .replace("\"version\":18", &format!("\"version\":{version}"));
        assert!(logical.replay(mixed.as_bytes()).is_err());
        assert_eq!(logical.checkpoint(), &before);
    }
    // The rule of each reader: a version that it does not know is the schema
    // error. `check-old-reader.sh` runs the v0.1.2 reader on a version 19 file.
    let later = old.replace("\"version\":18", "\"version\":20");
    assert_ne!(old, later);
    assert!(matches!(
        StoredCheckpoint::decode(later.as_bytes()),
        Err(CodecError::Checkpoint(crate::protocol::Error::Schema(20)))
    ));
}

#[test]
fn v17_rejects_unknown_and_mixed_versions_even_with_valid_checksums() {
    use crate::repository::migration::StoredCheckpoint;
    let bytes = include_bytes!("fixtures/v17.session");
    let base = decode(bytes).unwrap().position.snapshot_bytes;
    let payload_len = number(&bytes[base + 8..base + 16]).unwrap() as usize;
    let payload = std::str::from_utf8(&bytes[base + PREFIX..base + PREFIX + payload_len]).unwrap();
    for version in [18, 19, 99] {
        let wrong = payload.replace("\"version\":17", &format!("\"version\":{version}"));
        assert_ne!(payload, wrong);
        let file = join(
            &bytes[..base],
            &frame(1, 2, wrong.as_bytes(), &[0; footer::SIZE]),
        );
        assert!(decode(&file).is_err());
        assert!(decode_reader(Cursor::new(file), &TestProfile).is_err());
    }
    let old = include_str!("fixtures/v17-snapshot.json");
    let cp: Checkpoint = serde_json::from_str(old).unwrap();
    assert!(cp.validate().is_err());
    assert!(
        StoredCheckpoint::decode(old.replace("\"version\":17", "\"version\":99").as_bytes())
            .is_err()
    );
    let mut logical = StoredCheckpoint::decode(old.as_bytes()).unwrap();
    let before = logical.checkpoint().clone();
    let mixed = include_str!("fixtures/v17-delta.json").replace("\"version\":17", "\"version\":18");
    assert!(logical.replay(mixed.as_bytes()).is_err());
    assert_eq!(logical.checkpoint(), &before);
}

fn image() -> Envelope {
    Envelope {
        changed_secs: 17,
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: "chat".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            checkpoint: Checkpoint::new(
                Id("lane".into()),
                "chat:chat".into(),
                vec![message(Role::User, "hi")],
                Limits::default(),
            )
            .into(),
            display: json!({"id":"chat"}),
        })),
    }
}
#[test]
fn schema11_v17_oracle_preserves_complete_snapshot_and_append_bytes() {
    let bytes = include_bytes!("fixtures/v17-golden.session");
    let host = include_bytes!("fixtures/v17-golden-host.session");
    let decoded = decode(bytes).unwrap();
    assert!(decoded.requires_replace);
    assert_eq!(decoded.image, decode(host).unwrap().image);
    let (base, frame) = bytes.split_at(decoded.position.snapshot_bytes);
    let mut deleted = image();
    deleted.body = Body::Deleted(Default::default());
    let deleted = snapshot(&deleted).unwrap();
    let hashes = [base, host, &deleted, frame].map(|bytes| format!("{:x}", Sha256::digest(bytes)));
    assert_eq!(
        hashes,
        [
            "d9868412d3f661281a9a3c98479868e7f7ecfef7b11e11f83ad9eec967c0ced7",
            "4f1610dfdcaff9529cf9a08a362023c85dd451ed256d7a475afa19762ebb4683",
            "fee2eb1390ab7802b287c0d7b3841b24a12b4e6cece153498c6536a3ba6c47a6",
            "166875f61fbb3252fbb5b4c853bd83c98013ff56bedad9719c163e2ea58661ed",
        ]
    );
}

#[test]
fn schema11_v18_oracle_preserves_complete_snapshot_and_append_bytes() {
    let bytes = include_bytes!("fixtures/v18-golden.session");
    let host = include_bytes!("fixtures/v18-golden-host.session");
    let decoded = decode(bytes).unwrap();
    assert!(decoded.requires_replace);
    assert_eq!(decoded.image, decode(host).unwrap().image);
    let (base, frame) = bytes.split_at(decoded.position.snapshot_bytes);
    let hashes = [base, host, frame].map(|bytes| format!("{:x}", Sha256::digest(bytes)));
    assert_eq!(
        hashes,
        [
            "56a49bd8062a6736b88fd470f92782e5cf13b6b2310a52d806c1ddba9eecd5d5",
            "9c192bc06cf73f87f8afaa5695b5b947744b207bf1cbf237eae3f65e04b2b33c",
            "fb497f56b19ad7eb154e939d16367b2c552821f64ca32524b7ea5f78c2938aed",
        ]
    );
}

#[test]
fn schema11_v19_writer_preserves_complete_snapshot_and_append_bytes() {
    let base = image();
    let with_host = next(&base, &format!("{}\"\n🚀", "host".repeat(8192)));
    let mut deleted = base.clone();
    deleted.body = Body::Deleted(Default::default());
    let first = snapshot(&base).unwrap();
    let record = append(&base, &with_host, first.len()).unwrap();
    let hashes = [
        first,
        snapshot(&with_host).unwrap(),
        snapshot(&deleted).unwrap(),
        record,
    ]
    .map(|bytes| format!("{:x}", Sha256::digest(bytes)));
    assert_eq!(
        hashes,
        [
            "900443eb04f210ff2a9edf55dc5a04d2d39e4e087b02791a4c98f58b8b5b1d34",
            "fa0826cbbb6f7e037b28410a93e86102778084362dc634bd7a85a365d42d073f",
            "fee2eb1390ab7802b287c0d7b3841b24a12b4e6cece153498c6536a3ba6c47a6",
            "08698d37bba5c2b8b2e34f82b9171fb7e157d00b359d9609404cc76a3f8c7990"
        ]
    );
}
#[test]
fn streamed_snapshot_matches_buffered_bytes_for_live_and_deleted_images() {
    let base = image();
    let large = next(&base, &"\"\n🚀".repeat(20_000));
    let mut deleted = large.clone();
    deleted.body = Body::Deleted(Default::default());
    for image in [base, large, deleted] {
        let count = footer::FooterCount { rule: 7, value: 42 };
        let expected = snapshot_with_count(&image, &TestProfile, count).unwrap();
        let mut out = Cursor::new(Vec::new());
        let header = snapshot_header(&image, &TestProfile).unwrap();
        let len = stream_snapshot(&mut out, &header, &image, &TestProfile, count).unwrap();
        assert_eq!(len, expected.len());
        assert_eq!(out.position(), len as u64);
        assert_eq!(out.into_inner(), expected);
    }
}

#[test]
fn streamed_snapshot_reports_storage_failure_inside_payload_and_footer() {
    let image = next(&image(), &"x".repeat(65536));
    let header = snapshot_header(&image, &TestProfile).unwrap();
    let len = snapshot(&image).unwrap().len();
    for capacity in [header.len() + 40 + 9000, len - 1] {
        let mut bytes = vec![0; capacity];
        let mut out = Cursor::new(bytes.as_mut_slice());
        let error = stream_snapshot(&mut out, &header, &image, &TestProfile, Default::default())
            .unwrap_err();
        assert!(matches!(error, SnapshotError::Storage(_)));
    }
}

#[test]
fn large_message_does_not_double_the_snapshot_for_its_suffix() {
    let mut base = image();
    cp_mut(&mut base)
        .messages
        .push(message(Role::User, &"x".repeat(2 * 1024 * 1024)));
    let bytes = snapshot(&base).unwrap();
    assert!(bytes.capacity() <= bytes.len() + bytes.len() / 8);
    assert_eq!(decode(&bytes).unwrap().image, base);
}

#[test]
fn schema10_fixture_is_refused_after_the_wire_change() {
    let bytes = include_bytes!("fixtures/schema10.session");
    assert_eq!(SCHEMA, 11);
    assert!(decode(bytes)
        .err()
        .unwrap()
        .to_string()
        .contains("unsupported session envelope format"));
}
fn cp_mut(image: &mut Envelope) -> &mut Checkpoint {
    let Body::Live(live) = &mut image.body else {
        panic!("live")
    };
    &mut live.checkpoint
}
fn next(before: &Envelope, value: &str) -> Envelope {
    let mut result = before.clone();
    result.revision += 1;
    *cp_mut(&mut result).host.inline_mut("tick").unwrap() = json!(value);
    result
}
fn join(base: &[u8], frame: &[u8]) -> Vec<u8> {
    [base, frame].concat()
}
#[test]
fn replay_and_torn_recovery_do_not_enforce_a_tail_size_limit() {
    let mut current = image();
    let mut bytes = snapshot(&current).unwrap();
    let base = bytes.len();
    for i in 0..12 {
        let after = next(&current, &format!("frame {i}"));
        bytes.extend(append(&current, &after, bytes.len()).unwrap());
        current = after;
    }
    let complete = decode(&bytes).unwrap();
    assert!(complete.position.replace_due());
    assert_eq!(complete.position.snapshot_bytes, base);
    assert_eq!(complete.image, current);
    let record = append(&current, &next(&current, "torn"), bytes.len()).unwrap();
    bytes.extend(&record[..record.len() / 2]);
    let recovered = decode(&bytes).unwrap();
    assert!(recovered.torn);
    assert_eq!(recovered.position, complete.position);
    assert_eq!(recovered.image, current);
}

#[test]
fn every_final_append_truncation_keeps_exactly_its_predecessor() {
    let first = image();
    let second = next(&first, "second");
    let third = next(&second, "third");
    let base = snapshot(&first).unwrap();
    let prefix = join(&base, &append(&first, &second, base.len()).unwrap());
    let record = append(&second, &third, prefix.len()).unwrap();
    for end in 0..record.len() {
        let read = decode(&join(&prefix, &record[..end])).unwrap();
        assert_eq!(read.image, second);
        assert_eq!(read.position.valid_bytes, prefix.len());
        assert_eq!(read.position.snapshot_bytes, base.len());
        assert_eq!(read.torn, end != 0);
    }
    let complete = decode(&join(&prefix, &record)).unwrap();
    assert_eq!(complete.image, third);
    assert!(!complete.torn);
    // An incomplete base is never a fallback to a source or empty lane.
    for end in 0..base.len() {
        assert!(decode(&base[..end]).is_err());
    }
}
#[test]
fn full_length_torn_zero_and_old_prefix_are_not_semantic_recovery() {
    let first = image();
    let second = next(&first, "second");
    let third = next(&second, "third");
    let base = snapshot(&first).unwrap();
    let good = append(&first, &second, base.len()).unwrap();
    let mut damaged = good.clone();
    damaged[PREFIX] ^= 1;
    assert_eq!(decode(&join(&base, &damaged)).unwrap().image, first);
    assert!(decode(&join(
        &join(&base, &damaged),
        &append(&second, &third, base.len() + good.len()).unwrap()
    ))
    .is_err());
    for tail in [
        vec![0; good.len()],
        vec![0xff; good.len()],
        good[..PREFIX - 1].to_vec(),
    ] {
        let read = decode(&join(&base, &tail)).unwrap();
        assert!(read.torn);
        assert_eq!(read.image, first);
    }
    // Valid checksums never turn invalid JSON or an invalid transition into
    // a torn tail; the same rule holds at EOF and in the middle.
    assert!(decode(&join(&base, &frame(1, 2, b"not json", &[0; footer::SIZE]))).is_err());
    assert!(decode(&join(&base, &frame(1, 2, b"{}", &[0; footer::SIZE]))).is_err());
    assert!(decode(&join(
        &base,
        &append(&second, &third, base.len() + good.len()).unwrap()
    ))
    .is_err());
    let doubled = join(&join(&base, &good), &good);
    assert!(decode(&doubled).is_err());
}
#[test]
fn unknown_format_and_damaged_snapshot_are_refused() {
    let first = image();
    let mut base = snapshot(&first).unwrap();
    assert_eq!(&base[..8], b"LATCH011");
    assert_eq!(
        read_header(base.as_slice()).unwrap(),
        first.header(&TestProfile).unwrap()
    );
    let payload_last = base.len() - footer::SIZE - 1;
    base[payload_last] ^= 1;
    assert!(decode(&base).is_err());
    let mut record = append(&first, &next(&first, "next"), base.len()).unwrap();
    record[7] = b'X';
    let digest = Sha256::digest(&record[..32]);
    record[32..PREFIX].copy_from_slice(&digest);
    assert!(decode(&join(&snapshot(&first).unwrap(), &record)).is_err());
    let mut old = snapshot(&first).unwrap();
    old[..8].copy_from_slice(b"LATCT002");
    assert!(decode(&old).is_err());
}
#[test]
fn valid_json_damage_is_rejected_by_each_snapshot_checksum_and_header_binding() {
    let image = image();
    let bytes = snapshot(&image).unwrap();
    let header_len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let header_end = 12 + header_len;
    let offset = 12
        + bytes[12..header_end]
            .windows(4)
            .position(|v| v == b"chat")
            .unwrap();
    let mut header_damage = bytes.clone();
    header_damage[offset] = b'b';
    assert!(serde_json::from_slice::<Header>(&header_damage[12..header_end]).is_ok());
    assert!(decode(&header_damage)
        .err()
        .unwrap()
        .to_string()
        .contains("header checksum mismatch"));
    let checksum = Sha256::digest(&header_damage[..header_end]);
    header_damage[header_end..header_end + 32].copy_from_slice(&checksum);
    assert!(decode(&header_damage)
        .err()
        .unwrap()
        .to_string()
        .contains("header and snapshot disagree"));

    let payload_start = header_end + 32 + 40;
    let offset = payload_start
        + bytes[payload_start..]
            .windows(13)
            .position(|v| v == b"\"lane\":\"lane\"")
            .unwrap()
        + 8;
    let mut payload_damage = bytes;
    payload_damage[offset] = b'm';
    let changed = wire::read_snapshot(
        &payload_damage[payload_start..payload_damage.len() - footer::SIZE],
        payload_damage.len() - payload_start,
    )
    .unwrap();
    changed.validate(&TestProfile).unwrap();
    assert!(decode(&payload_damage)
        .err()
        .unwrap()
        .to_string()
        .contains("snapshot checksum mismatch"));
}
#[test]
fn byte_cadence_counts_bytes_not_revisions_and_allows_one_overshoot() {
    let position = Position {
        revision: 100,
        snapshot_bytes: 1000,
        valid_bytes: 2000,
    };
    assert!(!position.replace_due());
    assert!(Position {
        valid_bytes: 2001,
        ..position
    }
    .replace_due());
    assert!(!Position {
        valid_bytes: 1000,
        ..position
    }
    .replace_due());
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_contiguous_frames_reconstruct_the_last_image(values in prop::collection::vec(".{0,100}",0..12)) {
        let mut current = image();
        let mut bytes = snapshot(&current).unwrap();
        let snapshot_bytes = bytes.len();
        for value in values {
            let after = next(&current,&value);
            bytes.extend(append(&current,&after,bytes.len()).unwrap());
            current = after;
        }
        let result = decode(&bytes).unwrap();
        prop_assert_eq!(result.image,current);
        prop_assert_eq!(result.position.valid_bytes,bytes.len());
        prop_assert_eq!(result.position.snapshot_bytes,snapshot_bytes);
        prop_assert!(!result.torn);
    }
}

fn snapshot(image: &Envelope) -> Result<Vec<u8>, CodecError> {
    super::snapshot(image, &TestProfile)
}
fn append(before: &Envelope, after: &Envelope, offset: usize) -> Result<Vec<u8>, CodecError> {
    super::append(
        before,
        after,
        Position {
            revision: before.revision,
            snapshot_bytes: 0,
            valid_bytes: offset,
        },
        &TestProfile,
    )
}
fn decode(bytes: &[u8]) -> Result<Decoded, CodecError> {
    super::decode(bytes, &TestProfile)
}
fn read_header(reader: impl Read) -> Result<Header, CodecError> {
    super::read_header(reader, &TestProfile.format())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_footer_every_byte_cut_is_a_complete_write_or_unknown(
        values in prop::collection::vec(".{0,80}", 1..5),
        stamps in prop::collection::vec(any::<u64>(), 5)
    ) {
        let mut current = image();
        let header = current.header(&TestProfile).unwrap();
        current.changed_secs = stamps[0];
        let mut bytes = super::snapshot(&current, &TestProfile).unwrap();
        let mut ends = vec![(bytes.len(), current.revision, stamps[0])];
        for (i, value) in values.iter().enumerate() {
            let mut after = next(&current, value);
            after.changed_secs = stamps[i+1];
            let position = Position { revision: current.revision, snapshot_bytes: ends[0].0, valid_bytes: bytes.len() };
            bytes.extend(super::append(&current, &after, position, &TestProfile).unwrap());
            ends.push((bytes.len(), after.revision, stamps[i+1]));
            current = after;
        }
        for cut in 0..=bytes.len() {
            let observed = cut.checked_sub(footer::SIZE)
                .and_then(|start| footer::decode(&bytes[start..cut], &header, cut as u64));
            let expected = ends.iter().find(|(end, _, _)| *end == cut)
                .map(|(_, revision, stamp)| footer::Footer {revision:*revision,end_offset:cut as u64,changed_secs:*stamp,count:footer::FooterCount::default()});
            prop_assert_eq!(observed, expected, "cut {}", cut);
        }
        prop_assert_eq!(decode(&bytes).unwrap().image, current);
        println!("footer_prefix_corpus files=1 cuts={}", bytes.len()+1);
    }
}

#[test]
fn footer_damage_is_not_content_damage_and_checks_are_bound_to_identity_and_offset() {
    let first = image();
    let header = first.header(&TestProfile).unwrap();
    let base = snapshot(&first).unwrap();
    let start = base.len() - footer::SIZE;
    assert_eq!(
        footer::decode(&base[start..], &header, base.len() as u64)
            .unwrap()
            .changed_secs,
        17
    );
    for index in 0..footer::SIZE {
        let mut damaged = base.clone();
        damaged[start + index] ^= 1;
        assert!(footer::decode(&damaged[start..], &header, damaged.len() as u64).is_none());
        assert_eq!(decode(&damaged).unwrap().image, first);
    }
    let mut different = header.clone();
    different.identity.push('x');
    assert!(footer::decode(&base[start..], &different, base.len() as u64).is_none());
    assert!(footer::decode(&base[start..], &header, base.len() as u64 + 1).is_none());
    different = header.clone();
    different.revision += 1;
    assert!(footer::decode(&base[start..], &different, base.len() as u64).is_none());
    let mut arbitrary_hint = base.clone();
    arbitrary_hint[start..].copy_from_slice(
        &footer::encode(
            &Envelope {
                changed_secs: u64::MAX,
                ..first.clone()
            },
            base.len() as u64,
            footer::FooterCount::default(),
        )
        .unwrap(),
    );
    assert_eq!(decode(&arbitrary_hint).unwrap().image, first);
    assert_eq!(
        footer::decode(&arbitrary_hint[start..], &header, base.len() as u64)
            .unwrap()
            .changed_secs,
        u64::MAX
    );
}

#[test]
fn runtime_footer_schema11_has_the_same_layout_with_new_fingerprint() {
    let bytes = footer::encode(
        &Envelope {
            changed_secs: 5678,
            ..image()
        },
        1234,
        footer::FooterCount { rule: 7, value: 9 },
    )
    .unwrap();
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    // Independently calculated from the documented tuple, domains and LE fields.
    assert_eq!(hex, "4c41544630313000872526029d6630cf51117b43469aaddd31c6a62ba6f9e207c2dbb694d8ebb7520100000000000000d2040000000000002e1600000000000007000000000000000900000000000000283f48f9a7679bd66693f708ec35630f41e77e77279cd0be2be7495d36b16c84");
}

#[test]
fn schema9_image_is_refused_without_legacy_fallback() {
    use crate::repository::{state::State, JsonLegacySource, LegacySource, Mode, RepositoryError};
    let bytes = include_bytes!("fixtures/schema9.session");
    assert_eq!(&bytes[..8], b"LATCH009");
    let decoded = decode(bytes)
        .map(|decoded| Some(decoded.image))
        .map_err(RepositoryError::from);
    assert!(decoded
        .as_ref()
        .unwrap_err()
        .to_string()
        .contains("unsupported session envelope format"));
    let mut cp = image();
    let legacy: std::sync::Arc<dyn LegacySource> = std::sync::Arc::new(JsonLegacySource {
        value: serde_json::to_value(cp_mut(&mut cp)).unwrap(),
        complete: true,
    });
    let state = State::open(
        "chat".into(),
        decoded,
        Some(Ok(legacy)),
        true,
        false,
        &TestProfile,
    );
    assert_eq!(state.mode, Mode::InvalidImage);
    assert!(state.image.is_none());
}

#[test]
fn count_footer_is_unchanged_in_schema11() {
    assert_eq!(SCHEMA, 11);
    assert_eq!(footer::SIZE, 112);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_footer_count_is_bound_but_never_used_by_recovery(rule in any::<u64>(), value in any::<u64>()) {
        let first = image();
        let mut bytes = snapshot(&first).unwrap();
        let length = bytes.len();
        let start = length - footer::SIZE;
        let count = footer::FooterCount { rule, value };
        bytes[start..].copy_from_slice(&footer::encode(&first, length as u64, count).unwrap());
        let mut streamed = Cursor::new(Vec::new());
        let header = snapshot_header(&first, &TestProfile).unwrap();
        stream_snapshot(&mut streamed, &header, &first, &TestProfile, count).unwrap();
        prop_assert_eq!(streamed.into_inner(), &bytes[..]);
        let hint = footer::decode(&bytes[start..], &first.header(&TestProfile).unwrap(), length as u64).unwrap();
        prop_assert_eq!(hint.count, count);
        prop_assert_eq!(hint.changed_secs, first.changed_secs);
        prop_assert_eq!(decode(&bytes).unwrap().image, first.clone());
        // Every bit in either count word is covered by the footer's own digest.
        for offset in 64..80 {
            bytes[start + offset] ^= 1;
            prop_assert!(footer::decode(&bytes[start..], &first.header(&TestProfile).unwrap(), length as u64).is_none());
            prop_assert_eq!(decode(&bytes).unwrap().image, first.clone());
            bytes[start + offset] ^= 1;
        }
    }
}

// The projection here deliberately materializes typed values only as a test
// oracle. Production summary projections retain bits and small metadata.
fn stream_decode(reader: impl Read) -> Result<Decoded, CodecError> {
    // Unknown extent means no speculative reserve, not an invented bound.
    super::decode_stream(reader, 0, &TestProfile)
}

fn assert_stream_equal(bytes: &[u8]) {
    match (decode(bytes), stream_decode(bytes)) {
        (Ok(full), Ok(stream)) => {
            assert_eq!(full.image, stream.image);
            assert_eq!(full.position, stream.position);
            assert_eq!(full.torn, stream.torn);
        }
        (Err(_), Err(_)) => {}
        (a, b) => panic!(
            "framing disagreement: full={}, stream={}",
            a.is_ok(),
            b.is_ok()
        ),
    }
}
#[test]
fn stream_every_byte_cut_matches_complete_boundaries() {
    let first = image();
    let second = next(&first, "second");
    let third = next(&second, "third");
    let base = snapshot(&first).unwrap();
    let two = join(&base, &append(&first, &second, base.len()).unwrap());
    let three = join(&two, &append(&second, &third, two.len()).unwrap());
    // Expected boundaries come from the writer lengths, not either classifier.
    for cut in 0..=three.len() {
        if cut < base.len() {
            assert!(stream_decode(&three[..cut]).is_err());
        } else {
            let expected = if cut == three.len() {
                (&third, three.len())
            } else if cut >= two.len() {
                (&second, two.len())
            } else {
                (&first, base.len())
            };
            let read = stream_decode(&three[..cut]).unwrap();
            assert_eq!(&read.image, expected.0, "cut {cut}");
            assert_eq!(read.position.valid_bytes, expected.1);
            assert_eq!(read.torn, cut != expected.1);
        }
        assert_stream_equal(&three[..cut]);
    }
}
#[test]
fn stream_damage_and_revision_classification_matches_full_open() {
    let first = image();
    let second = next(&first, "second");
    let base = snapshot(&first).unwrap();
    let good = append(&first, &second, base.len()).unwrap();
    for offset in [
        0,
        8,
        16,
        24,
        32,
        PREFIX,
        good.len() - SUFFIX,
        good.len() - 1,
    ] {
        let mut damaged = good.clone();
        damaged[offset] ^= 1;
        assert_stream_equal(&join(&base, &damaged));
        assert_stream_equal(&join(&join(&base, &damaged), &good));
    }
    let mut zero_footer = good.clone();
    let footer_start = zero_footer.len() - footer::SIZE;
    zero_footer[footer_start..].fill(0);
    assert_eq!(
        stream_decode(&*join(&base, &zero_footer)).unwrap().image,
        second
    );
    for record in [
        frame(1, 2, b"not json", &[0; footer::SIZE]),
        frame(2, 3, b"{}", &[0; footer::SIZE]),
        frame(1, 3, b"{}", &[0; footer::SIZE]),
    ] {
        assert!(stream_decode(&*join(&base, &record)).is_err());
        assert_stream_equal(&join(&base, &record));
    }
    let mut unknown = good.clone();
    unknown[0] ^= 1;
    let digest = Sha256::digest(&unknown[..32]);
    unknown[32..PREFIX].copy_from_slice(&digest);
    assert!(stream_decode(&*join(&base, &unknown))
        .err()
        .unwrap()
        .to_string()
        .contains("unsupported session transaction"));
    assert_stream_equal(&join(&base, &unknown));
    // Parse failures from a corrupted final payload are not published.
    let mut bad = good;
    bad[PREFIX] = b'!';
    let result = stream_decode(&*join(&base, &bad)).unwrap();
    assert_eq!(result.image, first);
    assert!(result.torn);
}
#[test]
fn stream_claimed_lengths_never_allocate_the_declared_extent() {
    let first = image();
    let base = snapshot(&first).unwrap();
    let prefix_start = 12 + u32::from_le_bytes(base[8..12].try_into().unwrap()) as usize + 32;
    for length in [1_000_000_000u64, u64::MAX] {
        let mut snapshot = base.clone();
        snapshot[prefix_start..prefix_start + 8].copy_from_slice(&length.to_le_bytes());
        assert!(stream_decode(snapshot.as_slice()).is_err());
        assert_stream_equal(&snapshot);
        let mut record = append(&first, &next(&first, "next"), base.len()).unwrap();
        record[8..16].copy_from_slice(&length.to_le_bytes());
        let digest = Sha256::digest(&record[..32]);
        record[32..PREFIX].copy_from_slice(&digest);
        assert_stream_equal(&join(&base, &record));
    }
}
struct ShortReads<R> {
    inner: R,
    width: usize,
}
impl<R: Read> Read for ShortReads<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let end = out.len().min(self.width);
        self.inner.read(&mut out[..end])
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_stream_chunking_and_torn_prefix(values in prop::collection::vec(".{0,40}", 0..5), width in 1usize..129, cut in any::<usize>()) {
        let mut current = image();
        let mut bytes = snapshot(&current).unwrap();
        let mut boundaries = vec![(bytes.len(),current.clone())];
        for value in values {
            let after = next(&current,&value);
            bytes.extend(append(&current,&after,bytes.len()).unwrap());
            current = after;
            boundaries.push((bytes.len(),current.clone()));
        }
        let cut = cut % (bytes.len()+1);
        assert_stream_equal(&bytes[..cut]);
        let read = stream_decode(ShortReads { inner: &bytes[..cut], width });
        if let Some((end, expected)) = boundaries.iter().rev().find(|(end,_)| *end <= cut) {
            let read = read.unwrap();
            prop_assert_eq!(&read.image,expected);
            prop_assert_eq!(read.position.valid_bytes,*end);
            prop_assert_eq!(read.torn,cut != *end);
        } else { prop_assert!(read.is_err()); }
    }
}
#[test]
fn stream_drains_early_parser_and_never_yields_a_failed_record() {
    let first = image();
    let base = snapshot(&first).unwrap();
    let bytes = join(
        &base,
        &append(&first, &next(&first, "next"), base.len()).unwrap(),
    );
    let (mut stream, ()) =
        Stream::open(bytes.as_slice(), &TestProfile.format(), |_, _| Ok(())).unwrap();
    assert_eq!(stream.position().valid_bytes, base.len());
    assert!(stream
        .next_record::<()>(|_| Err("projection refused".into()))
        .is_err());
    assert_eq!(stream.position().valid_bytes, base.len());
    assert!(stream.next_record::<()>(|_| panic!("terminal")).is_err());
    let (mut stream, ()) =
        Stream::open(bytes.as_slice(), &TestProfile.format(), |_, _| Ok(())).unwrap();
    assert!(matches!(
        stream.next_record(|_| Ok(7)),
        Ok(StreamRecord::Record {
            value: 7,
            revision: 2
        })
    ));
    assert_eq!(stream.position().valid_bytes, bytes.len());
    assert!(matches!(
        stream.next_record::<()>(|_| panic!("at EOF")),
        Ok(StreamRecord::End { torn: false })
    ));
}

#[test]
fn stream_io_error_cannot_be_swallowed_by_a_projection() {
    struct Fault<'a> {
        bytes: &'a [u8],
        at: usize,
        position: usize,
        fired: bool,
    }
    impl Read for Fault<'_> {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if self.position == self.at && !self.fired {
                self.fired = true;
                return Err(std::io::Error::other("injected read error"));
            }
            let limit = if self.fired {
                out.len()
            } else {
                out.len().min(self.at - self.position)
            };
            let n = self.bytes.read(&mut out[..limit])?;
            self.position += n;
            Ok(n)
        }
    }
    let first = image();
    let base = snapshot(&first).unwrap();
    let bytes = join(
        &base,
        &append(&first, &next(&first, "next"), base.len()).unwrap(),
    );
    let at = base.len() + PREFIX + 3;
    let (mut stream, ()) = Stream::open(
        Fault {
            bytes: &bytes,
            at,
            position: 0,
            fired: false,
        },
        &TestProfile.format(),
        |_, _| Ok(()),
    )
    .unwrap();
    let error = stream
        .next_record(|input| {
            // A callback that drops its I/O error still cannot certify a record.
            let _ = std::io::copy(input, &mut std::io::sink());
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("injected read error"));
    assert_eq!(stream.position().valid_bytes, base.len());
    assert!(stream
        .next_record::<()>(|_| panic!("failed reader"))
        .is_err());
}

#[test]
fn stream_snapshot_hash_precedes_projection_error_and_footer_is_opaque() {
    let base = snapshot(&image()).unwrap();
    let payload_start = 12 + u32::from_le_bytes(base[8..12].try_into().unwrap()) as usize + 32 + 40;
    let mut damaged = base.clone();
    damaged[payload_start] = b'!';
    assert!(stream_decode(damaged.as_slice())
        .err()
        .unwrap()
        .to_string()
        .contains("snapshot checksum mismatch"));
    for index in base.len() - footer::SIZE..base.len() {
        let mut bytes = base.clone();
        bytes[index] ^= 1;
        assert_eq!(stream_decode(bytes.as_slice()).unwrap().image, image());
    }
}

#[test]
fn streaming_projection_folds_messages_and_selected_namespaces_and_discards_torn_tail() {
    use crate::protocol::{Content, Id, Message, Role};
    #[derive(Default)]
    struct SnapStage {
        messages: Vec<String>,
        kept_tag: Option<String>,
        skipped_large: bool,
    }
    impl RecordVisitor for SnapStage {
        fn section_action(&mut self, slot: Slot, _: usize) -> Result<VisitAction, ProjectionError> {
            Ok(if slot == Slot::Messages {
                VisitAction::Read
            } else {
                VisitAction::Skip
            })
        }
        fn on_section_row(&mut self, slot: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
            assert_eq!(slot, Slot::Messages);
            let message: Message = serde_json::from_slice(raw)?;
            self.messages.push(message.id.0);
            Ok(())
        }
        fn namespace_action(
            &mut self,
            key: &str,
            _: NamespaceValueKind,
        ) -> Result<VisitAction, ProjectionError> {
            Ok(if key == "tag" {
                VisitAction::Read
            } else {
                VisitAction::Skip
            })
        }
        fn on_namespace_json(&mut self, key: &str, raw: &[u8]) -> Result<(), ProjectionError> {
            if key == "tag" {
                let value: serde_json::Value = serde_json::from_slice(raw)?;
                self.kept_tag = value["name"].as_str().map(str::to_owned);
            }
            Ok(())
        }
        fn on_namespace_skipped(
            &mut self,
            key: &str,
            _: NamespaceValueKind,
        ) -> Result<(), ProjectionError> {
            if key == "large" {
                self.skipped_large = true;
            }
            Ok(())
        }
    }
    #[derive(Default)]
    struct DeltaStage {
        new_len: Option<usize>,
        replacements: Vec<(usize, String)>,
        tag_removed: bool,
    }
    impl RecordVisitor for DeltaStage {
        fn section_action(&mut self, slot: Slot, _: usize) -> Result<VisitAction, ProjectionError> {
            Ok(if slot == Slot::Messages {
                VisitAction::Read
            } else {
                VisitAction::Skip
            })
        }
        fn on_section_row(&mut self, _: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
            let (idx, message): (usize, Message) = serde_json::from_slice(raw)?;
            self.replacements.push((idx, message.id.0));
            Ok(())
        }
        fn on_namespace_removed(&mut self, key: &str) -> Result<(), ProjectionError> {
            if key == "tag" {
                self.tag_removed = true;
            }
            Ok(())
        }
    }
    #[derive(Default)]
    struct Fold {
        messages: Vec<String>,
        tag: Option<String>,
        skipped_large: bool,
        deltas_applied: usize,
    }
    impl Projection for Fold {
        type Snapshot = SnapStage;
        type Delta = DeltaStage;
        type Output = (Vec<String>, Option<String>, bool, usize);
        fn begin_snapshot(
            &mut self,
            meta: &SnapshotMeta<'_>,
        ) -> Result<SnapStage, ProjectionError> {
            if meta.live.is_none() {
                return Err(ProjectionError::Invalid("expected live snapshot".into()));
            }
            Ok(SnapStage::default())
        }
        fn apply_snapshot(&mut self, snapshot: SnapStage) -> Result<(), ProjectionError> {
            self.messages = snapshot.messages;
            self.tag = snapshot.kept_tag;
            self.skipped_large = snapshot.skipped_large;
            Ok(())
        }
        fn begin_delta(&mut self, meta: &DeltaMeta<'_>) -> Result<DeltaStage, ProjectionError> {
            Ok(DeltaStage {
                new_len: meta.messages_length,
                ..Default::default()
            })
        }
        fn apply_delta(&mut self, delta: DeltaStage, _: u64) -> Result<(), ProjectionError> {
            if let Some(len) = delta.new_len {
                self.messages.truncate(len);
                for (idx, id) in delta.replacements {
                    if idx == self.messages.len() {
                        self.messages.push(id);
                    } else {
                        self.messages[idx] = id;
                    }
                }
            }
            if delta.tag_removed {
                self.tag = None;
            }
            self.deltas_applied += 1;
            Ok(())
        }
        fn finish(self) -> Result<Self::Output, ProjectionError> {
            Ok((
                self.messages,
                self.tag,
                self.skipped_large,
                self.deltas_applied,
            ))
        }
    }

    let mut first = image();
    cp_mut(&mut first).messages.push(Message {
        id: Id("m0".into()),
        role: Role::User,
        content: vec![Content::Text("hello".into())],
        metadata: Default::default(),
    });
    *cp_mut(&mut first).host.inline_mut("tag").unwrap() = serde_json::json!({"name": "alpha"});
    *cp_mut(&mut first).host.inline_mut("large").unwrap() =
        serde_json::json!("x".repeat(64 * 1024));
    let mut second = first.clone();
    second.revision += 1;
    cp_mut(&mut second).messages.push(Message {
        id: Id("m1".into()),
        role: Role::Assistant,
        content: vec![Content::Text("world".into())],
        metadata: Default::default(),
    });
    cp_mut(&mut second)
        .host
        .as_object_mut()
        .unwrap()
        .remove("tag");
    let mut bytes = snapshot(&first).unwrap();
    let frame1 = append(&first, &second, bytes.len()).unwrap();
    bytes.extend_from_slice(&frame1);
    let mut third = second.clone();
    third.revision += 1;
    cp_mut(&mut third).messages.push(Message {
        id: Id("m2-torn".into()),
        role: Role::User,
        content: vec![Content::Text("torn".into())],
        metadata: Default::default(),
    });
    let frame2 = append(&second, &third, bytes.len()).unwrap();
    bytes.extend_from_slice(&frame2[..frame2.len() / 2]);

    let projected = project(bytes.as_slice(), &TestProfile.format(), Fold::default()).unwrap();
    assert!(projected.torn);
    assert_eq!(
        projected.output.0,
        vec!["same".to_string(), "m0".to_string(), "m1".to_string()]
    );
    assert_eq!(projected.output.1, None);
    assert!(projected.output.2);
    assert_eq!(projected.output.3, 1);
}
