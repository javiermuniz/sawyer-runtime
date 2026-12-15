# Host presentation model — candidate

This is the U5.1 model and reviewed driver, not the completed controller freeze.
The private typed pump is component evidence. Production adoption is pending.

`presentation.qnt` models ordered tool observation for one active round of
three calls, two observer generations and an optional successor boundary.
The world represents committed kernel facts. It is not a replacement model
for scheduling, authorization, storage recovery or context selection.

## Issue #7: execution and suppression

`Reserve(c)` adds execution reservations through call `c`. Pending, authorizing, waiting, and prepared calls have no execution reservation.
Parallel progress waits for starts in the current reservation batch. Later reservations do not block earlier progress.
A receipt first observed after completion still requires a start. An uncertain receipt produces only a recovery notice.

An unreserved suppression replaces the old start/end pair with one `tool_execution_skipped` event.
The event has `toolCallId`, `toolName`, `cause`, `reason`, and `isError`. It has no argument or result field.
The following `message_start` and `message_end` contain the paired tool result. Control skips are not tool errors.
The host uses `SuppressionCause::projection()` for the reason and error flag. The wire cause uses snake case.
The native refusal captures remain unchanged. The comparison substitutes the skip only for refused calls.
The native `steer_tool_order.json` capture still applies to calls reserved before control admission.

Malformed arguments remain `Arguments::Invalid` in the stored message. Display preserves the raw text. Trusted replay rejects the malformed receipt.
Provider replay uses `{}` only for a matching skipped result at the expected position.
It checks the round, call identity, tool name, `runtime.skip_cause`, and error flag. It does not interpret result text.
A migrated `legacy` result can qualify. An unmarked v17 result must be a generated string error in the same ordered group.
Arbitrary assistant IDs are valid. The generated result IDs must agree on the run and round.
Both views discard opaque provider replay data. Their diagnostic blocks receipt encoding.
Checkpoint validation permits canonical `Arguments::Invalid` without making it executable. Compaction uses the checked provider view, not raw argument text.

The observer tracks starts and finals by identity, a paired-message baseline,
and already settled identities at bind. It retains no result payload. It
announces parallel starts before progress, presents sequential results before
pairing, holds an early later-call suppression, flushes an unpaired terminal
parallel round, and excludes old results on successor or active-run rebind.
`ToolOrder` currently checks sequential start order and final call order
in both modes. `FinalOnce` also covers record-to-message pairing deduplication.

NoWork is an observer End with no public AgentEnd when it bound a terminal
lane. TerminalOnce counts actual AgentEnd publications, not that internal end.
A failed completion publishes no final; the full Rust fixture must also prove
owner release and the actual RunError shape. Assistant MessageEnd and
Compaction after ContextResult need the fixed real-runner fixtures named in
the design: this finite model's producer-final examples are tool results.
Generation isolation and post-drop silence are stream ownership facts, tested
on real futures, not fault switches that invent cross-stream delivery.

The model assumes a committed record can be projected. Fatal typed projection
failure is an adapter boundary outside this model (Review324). The pump drops
the owned runner, attempts to flush committed output, keeps any secondary
projection error in bounded private diagnostics, emits the original RunError,
then closes a started invocation with AgentEnd using only positions that
actually completed MessageEnd. It does not mark undecodable pending finals as
presented or weaken the reducer's end guard. The fixed real-pump evidence is
`controller::pump::tests::properties::store_failure_with_malformed_final_in_flush_still_closes_agent_end`:
two committed finals (the first malformed), a failed store write for another
call, exact output ending in RunError/AgentEnd, no event after it.

Historical v1 checks included:
- six fixed scenarios;
- 5,000 fixed simulations of 40 steps, seed 0x51a7;
- nine constructive fault witnesses and negative simulations with those same
  budgets, requiring a reported violation of the predicate in faults.tsv;
- one initial bounded query at depth 8, Safe, existing 900-second deadline.

These are candidate bounds for review. Long fixed scenarios cover successor
and rebind paths beyond depth 8. Do not call the initial bounded query an
unbounded proof or claim it covers every such long path. A reviewed owner
script and short reachable-seed checks remain to be selected with the model
review before driver integration. No existing bound or budget is reduced.

Retained first failure: presentation-typecheck-v1.log used reserved word `run`
as a record field. Renamed to runId; typecheck-v2 and the fixed runs pass.
No protocol behavior was changed to repair the parsing error. Every log and
source hash belongs in the candidate record; later edits invalidate its inputs.

The original candidate had no Rust driver. The current mapping is the
Review297 fact-domain driver below; it never computes output eligibility.

## Review290 corrections and v2

The owner check is check.sh. It prints the complete argv before each command.
V2 retains initial depth8 and adds reachable seeds initParallel:14,
initSequential:14, initResume:11, initUnpaired:4. Fixed seed-equality runs prove
these states reachable from init. The ceiling stays900 seconds per query;
no depth is reduced on a timeout. Each seed also gets5,000 simulations x40
steps with requested seed0x51a7. Idle is removed.

Three independent predicates use g.output only: MessagesIncrease,
StartsIncrease and FinalsHaveEarlierStart. ToolOrder retains the old flags for
sequential starts and final order in both modes. early_suppression now relaxes
both start guards and Publish only for a suppressed call; its first witness
is the sequential late refusal. A second witness exercises the independent
start-order predicate. Pairing deduplication stays in FinalOnce.

On storage failure the wrapper drops runner/owner first, flushes any previously
observed committed finals in call order, emits RunError, then AgentEnd if the
observer began. AgentEnd remains the last event. It contains no failed result.
The model's ReportError precedes End and FailureEndOrdered checks it; the
failureFlushErrorEndTest pins the order. Rebinding to a failed terminal lane
must not replay its old error. Release itself is a real-future fixture, not
modeled authority.

Seed reporting: the installed Quint0.33.1 CLI passes args.seed to the Rust
CommandWrapper.simulate input. After simulation, cliCommands.js assigns
simulator.seed = outcome.bestTraces[0]?.seed, and outputResult prints that
selected trace seed. Thus the hint reproduces one selected trace, not the
initial seed of the batch. commandWrapper.js converts trace.seed to BigInt.
The declared batch seed is proven by the command line now recorded in every
v2 log. No arithmetic inference from a v1 hint is claimed. In the Quint 0.33.1
package, see `cliCommands.js` and `rust/commandWrapper.js`.

Scope limits: integer call positions in one active round do not prove identity
across rounds. The real reducer owes prop_reused_call_ids_across_rounds_and_runs
with equal provider ids in two rounds and two runs, each start/end/message once.
CommitAssistant permits only run1 in this model; successor with fresh run2 work
is a fixed real-runner fixture. At successor the kernel also pairs an unknown
result for each Uncertain call; the post-pair baseline covers it. This model
tracks only known/suppressed final publications, not an invented known outcome
for the unknown record. Cancel's epoch change is checkpoint.rs:622-630;
suppress_stale then suppresses undispatched old-epoch calls.

## Review291 monitor and v3

V2 is failed: init depth8 passed in160877ms, initParallel depth14 exceeded
the unchanged900-second ceiling; the remaining bounded queries did not run.
All11 fixed cases, five5,000x40 simulations,11 fault witnesses and ten
negative runs passed. The owner runner omitted its faults.tsv redirection;
the retained separate supplement ran all ten fault rows. Its correction
adds explicit input and a zero-row refusal. That failed run does not clear
driver integration.

V3 keeps the same depths and ceiling. emit() updates a monitor per observer
generation from emitted records only: last start/message call, started and
message sets, terminal count and error marker. It sets independent violation
flags; none uses correctOrder, candidates or eligible. KEEP_LIST=true retains
the old list predicates as an equality oracle in every fixed/witness state
and simulation state, including separate oracle-only simulations under each
fault. Bounded checks use KEEP_LIST=false and the identical monitor predicates.

The list does not retain progress. The monitor records reserved calls that lacked starts when progress occurred.
New reservations cannot clear this record. Bind resets it for the new observer.
`NoStartAfterParallelProgress` detects a later start for any recorded call.
The actual driver/future fixtures still check real progress events; this ghost
projection is not the complete product event stream.

The V3 run protocol was declared before the checks. The same five seeded
bounded queries remain owed until they pass.

## Review292 successor mapping and v4

PairAtSuccessor now sets fresh run2, matching the actual Finishing checkpoint
after start_successor. Bind there begins the new observer. CompleteEmptySuccessor
represents a model turn with no calls, after which End emits AgentEnd.
terminalNoWorkTest pins Bind at terminal without successor: Started occurs
but no AgentStart/AgentEnd is shown. successorEmptyRunTest pins the other case.
Run2 still has no tool round in this model; M4 remains owed on real code.

Early baseline capture cannot occur in this model's order: Bind makes live true
and PairAtSuccessor requires not live. Its real-runner regression must include
old Done and Uncertain results, actual new admission and successor pairing,
a stale pre-successor snapshot refusal, and no old final in the new observer.
No fault is claimed for an order this model does not permit.

V3-run2 is retained as interrupted for this accepted model revision, not a pass
or timeout: initial depth8 passed90.949s; the parallel proof was interrupted;
remaining proofs did not run. Its75,000 list/monitor simulation traces and all
fault checks passed. V4 declares all five original bounds again.

## Reviews293–294: v5 and exhaustive monitor check

V4 is retained failed: init:8 passed98.370s; initParallel:14 exceeded900s.
The remaining three bounded queries did not run. All13 fixed runs,14 fault
witnesses,10 negative simulations and75,000 list/monitor traces passed.
This was insufficient to start the driver.

Two explicit mapping probes showed that the old model permitted a start on a
NoWork bind and a start for an inherited Uncertain tool. They were allowed by
the old predicates, not counterexamples to a claimed proof. V5 requires began
for start/progress/final output and excludes uncertain calls from one startable
set, used by Announce, preceding-start order and parallel progress. Sequential
final order is unchanged. FailCommit requires tools phase: the real runner
returns after its first store error. NoRunOutputUnlessBegan covers tool start,
progress, end, message and AgentEnd; RunError and recovery notices are outside
it. NoUncertainStart separately checks the emitted start tag. Both have fault
witnesses and simulations. Eighteen fixed tests include these boundaries.

The new list predicates use raw emitted began/uncertain tags; their monitor
flags are compared on each state. Progress is omitted from the list: a progress
without begin already requires a start without begin in this observer. The
real-future tests still owe the complete event stream, not this projection.

Review294 replaces the timed-out seeded proof proposal with exhaustive TLC on
the finite, list-disabled monitor model from init. check.sh declares4 workers,
4GiB heap,16MiB stack,900s for each verification command. It requires an actual
exhaustive success and one deliberately faulty TLC counterexample, then keeps
Apalache init:8 as an independent second tool. Deadlock checking is disabled by
the pinned Quint backend: terminal states are expected, no liveness claim.
Tool failure or timeout is not model success. State count and diameter belong
in the result record. If TLC is unusable, the reviewed seed alternative needs
its own declaration, equality traces and exact coverage limitation first.

Calibration retained five5,000x40 rows: complete parallel End had zero hits.
A declared100,000x40 parallel row hit it twice; all other required families had
hits across the calibration. The final budget is100,000x40 for each of five
initial states,seed0x51a7. Seven witness counts are recorded, including zeros
per seed; each family must have a nonzero total. WFailedFlush specifically
requires publication after the failed-commit cut, not a pre-failure message.
Twelve fault modules retain5,000x40 monitor-oracle and negative simulations.
No production code or existing model bound changes.


## Review295 checker identity and evidence interpretation

The v5 gate passed: TLC234,418 distinct states, depth26, with an empty queue;
Apalache initial depth 8 also passed. The complete-round claim rests on exhaustive
TLC and the fixed tests: only3 sequential and2 parallel endings occurred in
500,000 positive simulation traces. Those five random hits are weak evidence.

TLC is bundled in the installed Apalache0.62.4 jar, selected by Quint0.33.1 at
$QUINT_HOME/apalache-dist-0.62.4/apalache/lib/apalache.jar (default ~/.quint).
checker.py now refuses another Quint version or jar hash before any check.
The exact jar hash is e5223915507b65cc5f1638bd037ede60f8a4fc1644aff46355779f9b05df9262.
Quint's pinned installer names
https://github.com/apalache-mc/apalache/releases/download/v0.62.4/apalache.tgz;
the recorded source is the locally installed distribution, not a new network
comparison. The TLC log's Version2026.11.24.024325 is a build stamp, not a
release pin. The v5 run preceded this executable pin, and the path and hash
were recorded afterward.

In the retained v5 AUDIT.json, row field success means the log contains the
verification marker '[ok] No violation found'. False on typecheck or fixed
tests does not mean command failure; their outcomes are in owner exit0 and
their individual logs. The owner result is the gate, not this marker alone.
check.sh and this README changed after v5 only for the checker pin and these
record qualifications. presentation.qnt and its predicates remain equal.


## Review296: v6 progress boundary

The real-reducer mapping found one further domain gap: v5 allowed Progress
on a still-pending call after FailCommit. A retained named probe demonstrates
it under v5 Safe; it is not a counterexample to a v5 predicate. Review296
accepts phase tools as a Progress guard. NoProgressAfterTerminal independently
records progress observed with raw terminal phase; late_progress removes only
the guard and must fail that predicate. Progress remains outside the retained
list projection, as for the independent parallel-progress monitor.

V6 keeps exhaustive TLC, the TLC uncertain_start negative control, Apalache
init:8, the five100,000x40 positive simulations and5,000x40 per fault oracle
and negative simulations. The new total is19fixed,17constructive,13faults.
No bound or ceiling changes. v5 remains a pass for its original abstraction.
The producer-to-reducer Progress mapping checks the production call-index
gate. Actual execution-operation correlation remains a real-future fixture.


## Review297 driver and producer boundary

The five `quint_host_presentation*` tests in runtime-host use one validated
fact builder and the production PresentationState. They cover the initial
state and the four reachable model seeds, 500 traces of 40 steps per test.
The shared connect selector runs them at seeds 1, 3, 5 and a fresh random seed.
They do not simulate kernel scheduling. Their observation domain is a superset
of reachable producer states. No expected model field selects a Rust output.

`controller/presentation/facts.rs` lists every checkpoint field read by the
reducer. `runner_projection.rs` maps actual run_owned observations through that
projection, rebuilds a checkpoint and compares two independent reducer
instances at every observation. Its generated batch sizes cover nine real
scenario families in both modes, with explicit observed coverage counts.
An independent checker uses emitted plans only. Fixed real futures cover drop
before polling, drop while a host future is pending, owner release on failed
commit, and a successor whose old Done/Uncertain results pair before Started.
`runtime_tests.rs` pins a final completion and next-round model reservation in
one real complete_and_advance transaction. The old round still drains first.

This proves tool identity plans, not full AgentEvent values. Assistant,
compaction and native wire equality stay owed with the controller renderer.
`bash specs/check.sh host` checks the host model without changing kernel bounds.

Cold checker installation: checker.py first verifies Quint 0.33.1. If the jar
is absent, it calls that pinned package's download-only fetchApalache(0.62.4)
entry point, then verifies the same jar hash before any checker execution.
A present wrong jar is refused, never replaced. This uses the same installer
as Quint verify, including its temporary-directory installation. It adds no
second archive extraction implementation. The fresh-cache probe is separate
from the v6 model evidence; v6 used the already installed, hash-checked jar.
README/checker wiring changes after v6 do not change presentation.qnt.

## Review298: v7 and checking forbidden outputs

The first reducer candidate is historical, not a checkpoint. Review298 found
an extra sequential start after a failed commit. Its red Rust test uses the
nonterminal last committed checkpoint; the old model also allowed the start.
V7 starts only settled calls when terminal/failed, records a bad start from
raw terminal/disposition facts, and retains terminal_pending_start as its fault.
Bind and PairAtSuccessor refuse a failed observer's world. Recovery is the
separate resume seed. The unused failedAtBind field is removed. The no_begin
fault now emits a spurious AgentEnd on ordinary terminal NoWork; its former
failed-bind witness is outside the corrected domain.

Every transition records `offered`: next start, next final, progress call set,
error readiness and internal/public end readiness. The driver independently
probes clones of the real reducer for each result at every state. A deliberate
wrong probe is a retained negative control of this state comparison. Failed
commit calls fail() without turning its checkpoint terminal.

All fixed runs are instrumented mechanically by generate_trace.py; --check
refuses stale output. Each instrumented action delegates exactly once to the
checked model and records its name/arguments for quint_test. Quint's .fail()
adds an empty final ITF state, which cannot name a Rust transition. Those seven
replays stop at the successful prefix and assert its disabled offer (or the
failed-world precondition for producer-only actions). The owner test still
runs every original exact .fail() case. No empty state is silently skipped.
The additional completionStep excludes failure, cancellation, observer drop,
uncertainty and progress stutters, and supplies complete-round random coverage;
the general step retains all those actions. Each driver prints completed rounds.

V7 keeps the v6 gate bounds: exhaustive TLC plus the negative TLC control,
Apalache init:8, five100,000x40 positive seeds,5,000x40 monitor-oracle and
negative runs for each fault. There are23 fixed runs,18 constructive witnesses,
14 fault rows,570,000 positive/oracle traces and55 commands including generated
trace checks. No proof ceiling changes. Source and the declared command set
are captured before the run.
The fact-driver comparison and stronger gated-producer properties remain code
review evidence separate from this model gate.

V7 run2 retains a 900-second Apalache timeout at initial depth8; it is not a
pass. TLC exhausted154,460 states at depth26; fixed, constructive, simulation
and negative checks passed. The first v7 run retains QNT409 (one state-writing
helper used in init and step); run2 split the identical assignments. No bound
changed. The failed gate also had a separate completion-coverage supplement
(1,879 sequential and 1,852 parallel of 5,000 traces). The unrestricted witness counts remain1/0. A proposed projection
of the derived offered field out of bounded proofs awaits review; no model
change implements that proposal yet.

Review299 accepts RECORD_OFFERS=false only for Apalache init:8. TLC keeps
recording on, and also runs the projected module once per owner check to compare
state counts (v7 had recording on:154,460). OfferedMatchesState checks the
recorded value against enabledFor(k,o); Safe and each monitor-oracle simulation
include it. No action/guard/monitor reads offered. All fixed, fault and driver
runs keep recording on. Generated .fail-prefix assertions read the observation
as test assertions only, outside the protocol. V8 retains the complete v7
command set plus the completion-focused simulation and recording-off TLC:
57 commands, same depths, seeds and900-second ceilings. The completion subset
adds5,000 positive traces; no general step or bound is removed.

Review300 adds the missing guard-to-offer link. Fault-free named predicates
canAnnounce/canPublish/canProgress/canReportError/canEnd are the normal action
guards. Existing deliberately faulted modules keep their former relaxations.
OffersMatchGuards equates every recorded offer with these predicates on each
reachable state (including no offered call and the exact end kind). TLC and
Safe simulations check this invariant with recording on; Apalache retains the
reviewed projection. wrong_offer changes only the offer function: it offers
call2 before call0 in a newly bound sequential round. Its constructive run
passes OfferedMatchesState and fails OffersMatchGuards; the negative simulation
must find the latter. This prevents the function/assignment tautology from
serving as the safety link. The empty tmp directory is removed.
V9 declares60 commands,15faults,19constructive runs,580,000 positive/oracle
traces; all other bounds and positive scenarios remain. The stronger real
checker tags every unsettled, non-uncertain raw call, even if never announced.
Its new negative control is red first. Generated cancel, commit failure and
out-of-order completion must each be observed at least once.

## Reserved model rounds can roll back (U5.3 preparation correction)

`presentation.qnt` also contains `host_presentation_round_protocol`. Its
`cp.round` is Checkpoint.rounds; `cursor.round` is PresentationState.round.
These are not the earlier module's run id or observer generation. The existing
three-call module remains unchanged. This smaller product covers the ordering
check before tool presentation, including one prior tool batch.

Kernel commits update cp/history only. ObserveCurrent calls the real reducer's
observe; AdvanceCursor calls the same method when old finals have drained;
Present calls next_start/next_final. The real driver never assigns a reducer
field. Kernel Reserve, Fail, Rollback, CommitTools, PairReserve, FinishEmpty and
FinishTools use real kernel calls (FinishTools closes the settled batch by
Cancel). Paired tool rounds reserve their successor before the observer drains.
There is one abstract record per batch; the original model covers ordering
within the three-call batch. Logical events/messages count abstract transitions,
not the number of kernel audit rows each transition emits. They preserve
history order; the driver retains the exact actual checkpoint for every old
snapshot offered by the model. Structural offers are labelled corrupt inputs,
not states claimed reachable through the kernel.

The independent observer can miss commits and see a later one. This is a
superset of the pump, which drains each runner observation before polling its
next output. A real-kernel fixed test also pins two rollbacks/re-reservations
of round 2 before one observer read. Another pins two actual overflow retries
of one number, using kernel ContextAnswer::Unchanged only as a kernel projection
fixture; public Controller tests separately exercise real shrinking summaries.

Bounds: two reserved round numbers and one rollback per number in the finite
model. Production can roll back one number repeatedly. After rollback and a
new reservation, the cursor has the same structural state with higher history
counters; repetition introduces no new ordering case. The real fixed tests
exercise that repetition. The one-step exception requires a speculative
Model/ModelFailed observation, exactly one lower round, Ready/Terminal, and an
unchanged tool floor. Empty tool presentation sets follow from a speculative
cursor and are asserted; they are not a redundant extra guard.

Named invariants: LegitimateRoundObservation (current kernel state remains
presentable), StaleHistoryRefused (lost history is rejected),
RollbackPreservesToolPresentation (tool floor and sets are unchanged),
StructuralRollbackRefused (each corrupt one-term offer refuses), and
SpeculativeHasNoToolPresentation (a speculative cursor has no tool identities).
The six faults are reject_rollback, accept_any_older, without_speculative,
skip_round, wrong_phase and changed_floor. Each has a constructive witness,
5,000 x 40 negative simulation with initial seed 0x51a7 and an exhaustive TLC
negative. The fixed module has the same simulation budget and exhaustive TLC.
Every TLC call retains the 900-second ceiling. check.sh invokes check-rounds.sh.
The shell log records the supplied initial seed; Quint's final reproduction seed
identifies its last sampled trace, not a changed command-line seed.

Rust connection: `controller/presentation/round_trace.rs`,
`quint_host_presentation_round_order`, included in the existing shared connect
part. Public regression tests in `tests/support/controller_round_rollback.rs`
cover overflow/Cancel/Pause and overflow after a tool round. No kernel scheduling
transition or stored format changes in this correction.
