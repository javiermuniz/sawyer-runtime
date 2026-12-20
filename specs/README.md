# Runtime-owned specifications

[Control admission and tool dispatch](control-suppression.md) specifies skip causes, host events, result pairing, and version 17 compatibility.

Run `bash specs/check.sh control_cut` for the [control cut model](control-cut/README.md) and its production replays.

[Nested tool calls](nested-tool-calls.md) specifies the calls that a running tool makes: the interfaces, the records, the rules, recovery, and checkpoint version 19. `bash specs/check.sh nested` checks its model, `kernel/nested.qnt`.

[The tool list of a live run](live-tool-list.md) specifies the change of the tools of a live run: the rules, the stored form of the policy revision, and the skip cause `tool_withheld`. `bash specs/check.sh tool_list` checks its model, `kernel/tool_list.qnt`.

`bash specs/check.sh` from this project runs kernel/control, scheduling, nested,
tool list, effects, context, delivery, edits, unknown successor, neutral store and
cancellation checks. The bounded verifier has a 1200-second deadline per proof
and requires both exit zero and a successful proof report. Quint 0.33.1 gives
no result and exit zero for a model file that is too large ([sawyer-runtime#14](https://github.com/javiermuniz/sawyer-runtime/issues/14)).
Thus the fault modules of `edits`, `nested`, and `tool_list` are in
`kernel/edits_faults.qnt`, `kernel/nested_faults.qnt`, and
`kernel/tool_list_faults.qnt`. `specs/one_main.py` gives each check of a fault
module, and each TLC search of `nested`, a file with only the modules that it
needs. Run
`python3 specs/check_gate_test.py` to test that gate. The Responses transport
model has its own `specs/responses-ws/check.sh` entry.

The lane model's random steps and its Rust replay include supervised child delivery, live follow-up pacing, and a successor that explicitly releases a previously queued follow-up. Ordinary mail can accompany a request started by a child. Only the supervising delivery port can grant that child permission to start the request. A reopened runtime must obtain new permission. A released follow-up can accompany a steer or a normal batch. It does not spend the batch allowance. The release belongs to the successor owner and ends when the owner is lost.

`LaneDriver` issues deliveries through `ChildContinuations::deliver`, attaches that handle on claim, and calls `Owner::start_successor_from_held` for the selected follow-up. The driver records returned receipt IDs and accepted selections for comparison with the model's volatile fields. The independently observed checkpoint, returned effects, and durable control dispositions check their consequences. In `Safe`, `ReleaseOwnedBySuccessor` binds the selected inputs to the live owner and `SuccessorRequiresAuthorizedInput` checks the right to start work. The connected Poll compares both the model request and the applied controls under the caller’s live pacing setting. Three fixed model runs cover a released input beside an ordinary batch, a release beside a steer, and a crash before the reservation. The Rust cases exercise those orders and check live child delivery against a reopen with the same outstanding mail.

The host can share an automatic compaction guard between runs of one open session. Three consecutive failed preparations disable automatic compaction until reopen. An automatic summary resets the count before the cutoff. Unchanged answers do not reset it. The guard uses the existing disabled policy: unchanged context normally, or a fatal preparation failure on overflow. The kernel stores no guard state.

[Large message rows](message-rows.md) specifies how owning readers and the history extractor preserve message contents when reusing row buffers.

[Tool bodies in session transactions](tool-frame-bodies.md) describes the compact wire form, its replay rules, and the allocation test for the store.

All protocol definitions are local. `kernel/store_fixed.qnt` instantiates
`store_protocol` for neutral trace tests. Its switches equal chat's policy at
L1c extraction, but this entry does not depend on a consumer configuration.
Both consumers import the protocol from this project. Their policy-specific
checks are their responsibility; this checker never invokes a consumer.

Rust trace mappings: tests/quint_control.rs, quint_lane.rs,
quint_scheduling.rs, quint_nested.rs, quint_effects.rs, quint_composed.rs, quint_context.rs,
quint_delivery.rs, quint_edits.rs, quint_unknown_successor.rs and
quint_store.rs drive the real kernel/repository. The drivers of
quint_scheduling.rs and quint_nested.rs are in src/conformance, and
crates/host/src/controller/tool_lists_trace.rs holds them for the trace of
kernel/tool_list_trace.qnt on the real controller host. Interfaces' cancellation
traces drive real futures. Every trace is ignored in normal cargo test and
selected with `cargo test --workspace quint_ -- --ignored --nocapture` when
Quint is on PATH. Bounds and all fault witnesses are explicit in check.sh.

L1c moves paths without changing protocol definitions. Full checks and
before/after seeded corpus counts are recorded by the packet; moving a file
is not evidence by itself. Hosted Quint remains paused.

L1c extraction keeps all protocol definitions local. The full aggregate
check and all three connect parts pass on Linux.

U3b Create extension is a specification candidate after Review128 scope,
not a frozen protocol revision. `StageCreate` and `RefusedCreate` distinguish
first-image creation from the older `StageWrite` abstraction. The new
`NoCreateOverExistingImage` predicate checks installation origins, including
visible writes with lost replies. CREATE_OVER_IMAGE is the one new fault;
the neutral, chat, and session profiles each instantiate it separately. Existing
predicates and bounds stay intact. The 11 fixed Create/refusal runs and three
constructive witnesses are shared. Rust drivers have not yet been updated:
a candidate model pass must not be reported as a current trace pass.

### Candidate U5 release-record retention refinement (V3)

`kernel/tool_retention.qnt` refines lane owner release and effects settlement.
V2 proved the terminal whole-list rule (Review317/J173). V3 is under review;
its Rust driver and kernel are not yet changed, so no V3 connect pass is claimed.
The proposed rule and prefix cases are summarized below.

The proposed rule removes each whole paired, settled tool round only at a
current-owner release, regardless of terminal phase or current round number.
Unsettled/unpaired groups stay whole, paired messages stay, order and counters
stay. Recovery of an active Model rewinds its reserved round and never collects
by itself. A retained old observer sees its original records. No removal inside
an owned run. The full old all-settled terminal case remains; mixed terminal
rounds may now lose their settled groups.

Seven native prefixes are built from real kernel operations: the original four
paired Done+Done, same-round Done+Uncertain, earlier paired Done plus current
Uncertain, paired Suppressed+Done; then two earlier paired rounds with current
Pending, a paired two-call round with current Pending, and two paired rounds
with a third Model outstanding. No independent Pair action or direct ToolState
assignment belongs to the native mapping. A separate `initStructural` supplies
two partially paired/paired-uncertain images that atomic pairing cannot create;
its safety proof and guard tests are explicitly outside native trace starts.

Named invariants: RemovedOnlyAtRelease (current owner and release only),
UnpairedRetained, UnsettledRetained, WholeRounds, EligibleGroupsReleased,
PairedMessagesRetained, StoreAgreement. The memory obligation reads the captured
pre-release group fields independently, so the old nonterminal retention rule
is a negative control. WholeListOrNone is superseded, not silently weakened.
Six witnesses and negative simulations cover early, unpaired, uncertain,
partial-group, stale-owner removal and the old retention rule. Five bounded
queries (native init depth8, closed/unpaired/mixed/structural depth4), 20,000x40
simulations with seed0x51a7, exhaustive TLC native and structural queries, and
an exhaustive early-removal negative control are declared. Each proof retains
the 900 s ceiling. Fixed tests cover Model rollback and crash/reopen separately.

Reconcile maps to Checkpoint::reconcile in Runtime::transaction, with no owner
parameter (also after reopen). A Model-active native start must reserve the
model after Runtime::open/claim; otherwise open's recovery would erase the very
state being tested. The driver must assert each prefix projection before its
first action. Status/round slots of removed records are ghost history; compare
only extant native slots and capture the raw pre-write values in the removal
audit. On every successful changed release, capture the audit even when no
record was removed, so EligibleGroupsReleased detects a retained eligible group.

`bash specs/check.sh tool_retention` checks the retention model. V1 independent pairing and V2 whole-list records remain historical.

V4 supersedes the release-only scope above (Review339/Q3): Runtime::open applies
the same collection after recover in its existing commit; pure recover remains
unchanged. Reopen models that commit. RemovedOnlyAtSafeBoundary permits current-
owner release or reopen, and EligibleGroupsCollected applies at both. The
additional faults are message_loss (PairedMessagesRetained must detect erased
paired history) and reopen_skip (eligible groups cannot survive open). V4 has
18 fixed tests, eight negative simulations, the same five bounded/positive
queries and native/structural exhaustive TLC checks, same 900 s ceiling.

J219 (2026-11-27) refines the stored-image Reopen action. A clean Ready
image keeps the revision. Active recovery or an eligible paired tool round
requires a commit. The retention invariant `ReopenWritesExactlyWhenNeeded`
checks that decision against the pre-open image. The `clean_write` and
`skip_write` faults exercise both directions. The lane model checks that a
clean reopen is independent of a write fault. Raw store initialization still
writes. The native driver also opens the same image twice on disk for owner
recovery, context recovery, collection alone and a mixed tool history.

Status mapping: `pending` abstracts Pending, Authorizing, WaitingApproval and
Prepared; `uncertain` abstracts Running and Uncertain. Recover changes status
only inside these groups, so captured pre-recovery group statuses are valid for
the removal audit. `done` is Done(Completed); `suppressed` is Suppressed. The
invalid/structural Done(Uncertain) variant is guarded by native structural tests,
not a successful native result prefix. No driver implementation or model-to-code
conformance is claimed until its reviewed update. Fork already collects at its
release; conformance's pure recover call is unchanged.
