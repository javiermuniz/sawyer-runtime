//! Common edit corpus with the neutral host archive fixture.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::quint_run;
use sawyer_runtime::conformance::edits;
type EditDriver = edits::EditDriver<edits::NeutralEdits>;

#[quint_run(
    spec = "specs/kernel/edits.qnt",
    main = "edits_fixed",
    init = "initImported",
    step = "traceStep",
    max_samples = 128,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_edits() -> impl Driver {
    EditDriver::default()
}

#[quint_run(
    spec = "specs/kernel/edits.qnt",
    main = "edits_fixed",
    init = "initImportedAttachments",
    step = "traceStep",
    max_samples = 128,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_edits_imported_attachments() -> impl Driver {
    EditDriver::imported(true)
}

/// The neutral host has the name `edits` for its corpus.
fn nested_unknown(retained: bool, init: &str, must_take: &[&str]) -> quint_connect::Result {
    edits::replay_nested_unknown::<edits::NeutralEdits>("edits", retained, init, must_take)
}

/// Seal and Clear with a nested call that has an unknown result: the sealed
/// branch names it, and Clear keeps its audit.
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_edits_nested_unknown() -> quint_connect::Result {
    nested_unknown(false, "initNestedUnknown", &["Preserve", "Clear"])
}

/// Retract, Seal and Clear with a nested call in the archive.
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_edits_retained_nested_unknown() -> quint_connect::Result {
    nested_unknown(
        true,
        "initRetainedNestedUnknown",
        &["Retract", "Preserve", "Clear"],
    )
}
