//! Common edit corpus with the neutral host archive fixture.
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
#[ignore = "needs the quint CLI; run by verify.yml"]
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
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_edits_imported_attachments() -> impl Driver {
    EditDriver::imported(true)
}
