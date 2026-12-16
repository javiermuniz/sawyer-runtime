use super::*;
use crate::{runtime_archive as archive, runtime_import, runtime_profile::SawyerProfile};
use proptest::prelude::*;
use sawyer_runtime::{
    protocol::{Id, Limits},
    repository::Profile,
};
use serde_json::json;

fn native(texts: &[String]) -> Checkpoint {
    Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        texts
            .iter()
            .map(|text| Message {
                id: Id("same".into()),
                role: Role::User,
                content: vec![Content::Text(text.clone())],
                metadata: Default::default(),
            })
            .collect::<Vec<_>>(),
        Limits::default(),
    )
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
                    Content::Text(text) => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            texts.is_some_and(|texts| {
                let joined = texts.join(" ");
                let text = joined.trim();
                !text.is_empty() && !text.starts_with('<')
            })
        })
        .count() as u64
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_cached_replacements_truncations_and_new_allocations_equal_full_count(
        texts in prop::collection::vec("[a-z<> \\t]{0,20}", 0..32),
        replacements in prop::collection::vec((0usize..40,"[a-z<> \\t]{0,20}"),0..16),
        length in 0usize..40,
    ) {
        let before = native(&texts);
        let old = checkpoint(None, &before).unwrap();
        let mut after = before.clone();
        after.messages.truncate(length);
        while after.messages.len() < length { after.messages.push(native(&["added".into()]).messages[0].clone()); }
        for (at, text) in replacements {
            if let Some(message) = after.messages.get_mut(at) { message.content = vec![Content::Text(text)]; }
        }
        prop_assert_eq!(checkpoint(Some((&before,old)), &after).unwrap().value, oracle(&after));
        let decoded:Checkpoint=serde_json::from_value(serde_json::to_value(&after).unwrap()).unwrap();
        prop_assert_eq!(checkpoint(Some((&before,old)), &decoded).unwrap().value, oracle(&after));
    }
}

fn imported() -> Checkpoint {
    let lines = [
        json!({"type":"session","version":3,"id":"source","timestamp":"created","cwd":"work"}),
        json!({"type":"message","id":"one","parentId":null,"timestamp":"then","message":{"role":"user","timestamp":1,"content":"first"}}),
        json!({"type":"message","id":"abandoned","parentId":"one","timestamp":"then","message":{"role":"user","timestamp":1,"content":"abandoned"}}),
        json!({"type":"message","id":"two","parentId":"one","timestamp":"then","message":{"role":"user","timestamp":1,"content":[{"type":"text","text":"  "},{"type":"text","text":"second"}]}}),
        json!({"type":"compaction","id":"compact","parentId":"two","timestamp":"then","summary":"summary","firstKeptEntryId":"two","tokensBefore":10}),
    ];
    let text = lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let doc = LegacyDocument::decode(text.as_bytes(), "source").unwrap();
    runtime_import::convert(&doc, "scope", Limits::default()).unwrap()
}

#[test]
fn selected_legacy_count_ignores_abandoned_branch_and_compaction_copy() {
    let cp = imported();
    assert_eq!(checkpoint(None, &cp).unwrap().value, 2);
    assert_eq!(
        archive::active_tree(&cp)
            .unwrap()
            .legacy
            .unwrap()
            .count
            .value,
        2
    );
    let mut after = cp.clone();
    after
        .messages
        .push(native(&["new".into()]).messages[0].clone());
    assert_eq!(
        checkpoint(Some((&cp, checkpoint(None, &cp).unwrap())), &after)
            .unwrap()
            .value,
        3
    );
    let request = archive::prepare(&after, "person").unwrap();
    after
        .edit(request, sawyer_runtime::protocol::Durability::Volatile)
        .unwrap();
    assert_eq!(checkpoint(None, &after).unwrap().value, 0);
}

#[test]
fn incorrect_missing_and_unknown_seed_counts_are_refused_by_full_validation() {
    let cp = imported();
    let profile = SawyerProfile::new("scope".into(), Limits::default());
    profile.validate_checkpoint(&cp, "source").unwrap();
    for bad in [
        json!({"rule":1,"value":999}),
        json!({"rule":2,"value":2}),
        json!({"value":2}),
        serde_json::Value::Null,
    ] {
        let mut after = cp.clone();
        after.host.inline_mut(TREE).unwrap()["legacy"]["count"] = bad;
        assert!(profile.validate_checkpoint(&after, "source").is_err());
        assert!(profile.validate_commit(None, &after, "source").is_err());
    }
    let mut absent = cp.clone();
    absent.host.inline_mut(TREE).unwrap()["legacy"]
        .as_object_mut()
        .unwrap()
        .remove("count");
    assert!(checkpoint(None, &absent).is_err());
    let mut future = cp;
    future.host.inline_mut(TREE).unwrap()["legacy"]["count"]["rule"] = json!(2);
    assert_eq!(
        checkpoint(None, &future).unwrap_err(),
        CountError::UnsupportedRule(2)
    );
}

#[test]
fn count_overflow_refuses_instead_of_wrapping_or_saturating() {
    let mut cp = imported();
    cp.host.inline_mut(TREE).unwrap()["legacy"]["count"]["value"] = json!(u64::MAX);
    cp.messages
        .push(native(&["new".into()]).messages[0].clone());
    assert_eq!(checkpoint(None, &cp).unwrap_err(), CountError::Overflow);
}

#[test]
fn cached_arithmetic_failure_recomputes_from_content() {
    let before = native(&["counted".into()]);
    let after = native(&["<not counted>".into(), "new".into()]);
    assert_eq!(
        checkpoint(
            Some((
                &before,
                FooterCount {
                    rule: RULE,
                    value: 0
                }
            )),
            &after
        )
        .unwrap()
        .value,
        1
    );
    let before = native(&[]);
    assert_eq!(
        checkpoint(
            Some((
                &before,
                FooterCount {
                    rule: RULE,
                    value: u64::MAX
                }
            )),
            &after
        )
        .unwrap()
        .value,
        1
    );
}
