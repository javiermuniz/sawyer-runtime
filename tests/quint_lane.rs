use quint_connect::quint_run;
use sawyer_runtime::conformance::lane::LaneDriver;

#[quint_run(
    spec = "specs/kernel/lane.qnt",
    main = "lane_fixed",
    step = "traceStep",
    max_samples = 256,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_lane() -> impl Driver {
    LaneDriver::default()
}
