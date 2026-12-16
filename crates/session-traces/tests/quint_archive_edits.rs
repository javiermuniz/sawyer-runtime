//! The edit model with the real archive code of the session crate.
//!
//! `tests/quint_edits.rs` of sawyer-runtime replays `specs/kernel/edits.qnt`
//! with a neutral host: that host seals a branch with test code. This test
//! replays the same model with `runtime_archive::prepare`, so the model checks
//! the real seal. Each state has a call of the model that made a nested call
//! (nested.qnt), and the result of the nested call is not known. A sealed
//! branch must name the nested call, and Retract and Clear must keep it.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::edits::{self, Branch, EditFixture};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    edits::AdmittedEdit,
    protocol::{Content, Error, Message},
};
use serde_json::json;

/// The real archive preparation of the session crate.
struct SessionEdits;
impl EditFixture for SessionEdits {
    /// The archive codec wants the call metadata of a provider message. The
    /// shared driver makes neutral messages, so add that one key. No value
    /// of the model enters here.
    fn fixture_message(mut message: Message) -> Message {
        for block in &mut message.content {
            if let Content::ToolCall(call) = block {
                call.metadata
                    .insert("thought_signature".into(), json!("fixture"));
            }
        }
        message
    }
    fn prepare(cp: &Checkpoint) -> Result<Option<AdmittedEdit>, Error> {
        sawyer_runtime_session_traces::prepare(cp)
    }
    fn branches(cp: &Checkpoint) -> Vec<Branch> {
        sawyer_runtime_session_traces::branches(cp)
    }
}

fn replay(retained: bool, init: &str, must_take: &[&str]) -> quint_connect::Result {
    edits::replay_nested_unknown::<SessionEdits>("session-edits", retained, init, must_take)
}

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_session_edits_nested_unknown() -> quint_connect::Result {
    replay(false, "initNestedUnknown", &["Preserve", "Clear"])
}

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_session_edits_retained_nested_unknown() -> quint_connect::Result {
    replay(
        true,
        "initRetainedNestedUnknown",
        &["Retract", "Preserve", "Clear"],
    )
}
