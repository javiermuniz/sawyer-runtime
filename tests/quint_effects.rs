use quint_connect::Result;
use sawyer_runtime::conformance::effects::run_effects;

#[test]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_effects() -> Result {
    run_effects::<false>(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/specs/kernel/effects_trace.qnt"
    ))
}
