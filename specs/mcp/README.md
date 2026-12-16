# Direct MCP client: candidate lifecycle and catalog models

Status: reviewed model and decision/driver candidate; no HTTP client freeze evidence.
The HTTP module owns these decisions. No kernel, Sawyer, daemon, or Tool type
appears in either model.

`lifecycle.qnt` models two immutable connection owners and two invocation slots.
A three-slot fixed run covers two siblings on an expired owner while a fresh
owner performs another call. Request IDs are allocated within each owner;
the two owners may have the same ID. `catalog.qnt` models two pages, two
independent refresh jobs and two selected handles. A job returns one complete
immutable catalog; the library has no current/published cache. Select is the
caller choosing a returned tool, and loading either job never blocks old calls.

## Predicates

| Predicate | Rule |
|---|---|
| OneTerminal | One delivered result at most; the selected result never changes, including after cancellation. |
| NoNotRunAfterPossibleSend | Permission to send rules out a later not-submitted answer. |
| NoAutomaticResend | Each invocation starts at most one HTTP request; a lost session does not replay it. |
| NoCrossConnection | A response or progress token from another owner/id cannot update this call as its own. |
| NoPermissionAfterStop | A retired or closing owner grants no new permission. |
| RetirementChangesOnlyPhase | Retire changes only one owner phase; every call field, send slot and other owner stays equal. |
| SelectedRequestReleased | Selecting any outcome drops the request immediately. |
| CancelRequiresSubmission | An active cancel notice requires permission and a started request. |
| OneDeletePerOwner | Each owner registers DELETE at most once, including overlapping individual/group Close. |
| LocalClosePreservesOtherOwner | Closing one owner does not change another owner's calls. |
| ClosedOwnerSettled | Closed/dropped owners leave no registered invocation without a selected outcome. |
| SelectedTerminalEnabled | A selected result on a live surface can be delivered even while protocol sends remain pending. |
| DroppedSurfaceReleased | A dropped surface owns no request, result value or progress, including after a late reply. |
| BoundedRetainedOutput | At most one progress and one final slot per invocation; delivery releases them. |
| CleanupOwned | Unfinished notification, reply and DELETE sends belong to a live/closing owner. |
| SingleShutdownDeadline | Expiry of the one shutdown deadline drops all unfinished sends. |
| AbortIsLocal | Local abort selects a terminal without waiting for a notification attempt or a server. |
| NoPartialCatalog | Only a complete valid candidate can return a catalog. |
| OldSelectionStable | Publishing a new catalog does not retarget an already selected handle. |
| RefreshDoesNotBlockCall | Loading pages never removes the old handle's call eligibility. |

`emissionPermitted` is the sole non-fault guard of EmitTerminal; the enabledness
predicate compares this guard with the selected/live/not-delivered condition.
It is not a claim of scheduler fairness or a delivery time bound. The catalog's
call guard similarly has no counter or page-loading dependency in the fixed
model. Calls may stutter after their observation is already recorded.

The ghost flags for permission, foreign data and retirement compare the actual
precondition or before/after effect. They do not infer a violation simply from
which fault switch is enabled. `faults.tsv` names each switch, its predicate and
the initial state used for sensitivity. Every switch also has a constructive
counterexample run. Reachable seeds expose deep races within practical bounds;
a seed is pinned by a fixed run that reaches exactly the same whole state.

## Checks and evidence

`bash check.sh` checks types, fixed examples, bounded proofs, 20,000 x 40 fixed
simulations and each negative at the same simulation budget, seed 0x51a7. It
uses the existing owner helper's 900-second hard deadline per bounded query and
requires both a successful proof outcome and exit status. Negative simulation
must report an actual violation, not merely fail to run. Java 21 and Quint
0.33.1 are required. Run locally only; no hosted workflow is enabled.

Bounds are eight steps from the empty lifecycle, six from two submitted sibling
requests, four from an already selected response, four from a submitted/registered
sibling pair, ten from an empty catalog and four from a published selected catalog.
The longer three-slot overlap is a constructive fixed run, not an exhaustive
three-slot claim. The first random sensitivity run from the empty state missed the
response-overwrite fault at 20,000 traces despite its constructive witness;
that run remains failed. Later runs use reachable seeds and report margins.
The first late-permission negative also missed from empty, and catalog retarget
had a thin margin. The revised starts expose both directly. No initial-state
miss is called a pass. The Review242 bounded queries pass on their own source hashes; they become
historical after Review243's Retire refinement below.

## Production and driver mapping (decision stage; HTTP wiring pending)

The internal decision owner is
`crates/mcp/src/http/state.rs`. Its operations will match Register/PermitSend,
response/failure selection, retirement, surface drop and Close. Actual HTTP
futures remain in the HTTP module. Each refresh candidate belongs beside that owner, returns its own immutable
result, and does not share an SDK dispatcher or mutable published catalog. The runtime-mcp adapter maps the
selected result to ToolCompletion without another terminal decision.

The `quint_mcp_lifecycle*` and `quint_mcp_catalog*` drivers call these same
decision types. They must assert the real request-drop and terminal effects,
not simulate those effects in a second state machine. Supplemental real-future
fixtures are required for a dropped surface, stuck connect/headers, slow
notification, sibling completion after retirement, stalled refresh, late reply,
and multi-connection Close. Parser/projection properties separately cover JSON,
SSE, credentials and the exact terminal of unsupported data. The model's
StartRequest marks the local HTTP operation, not server receipt; side-effect
marker fixtures pin the uncertain outcome after a remote action and lost reply.

The shared owner script delegates this model, the agent-runtime matrix names
`mcp`, and the shared workspace connect command discovers the real drivers.
The existing shared/agent-runtime/** filter covers both source and specs.
The formal-verification inventory records the mapping and its remaining HTTP
limits. No workflow has been run or enabled.

## Limits

A network may remain silent indefinitely. No total tool-call deadline or remote
rollback is proved. Slot cardinalities do not limit bytes or concurrent calls
in production: pending cancellation memory can grow with calls aborted within
the delivery deadline. Independent timing/allocation measurements carry that
cost. A killed client need not send DELETE; daemon session/token retention is
L2a.2's separate obligation. Catalog publication freezes only local definitions,
not the remote implementation behind a name. Integer IDs abstract strings and
JSON fields; pure tests must establish that parser correlation reaches the
correct model operation. One abstract final value does not prove preservation
of its content, which belongs to the independent projection oracle.

An individual Close is separate from group shutdown: BeginOwnerClose settles
only its owner and registers cancel/DELETE bookkeeping; its timer drops those
sends. Group Close uses one expiry across all owners. Retire is independent of a primary
request's MatchingResponse or ResponseFailure. Parser tests establish valid
matching responses; the model cannot infer JSON validity. Close cancellation slots, and timers that preserve
the earlier per-send deadline, still need real-future evidence.

Review242: request release and cancel eligibility are distinct from terminal
delivery. PermitSend alone conservatively permits Uncertain but does not warrant
a notification; StartRequest must also have occurred. Abort/DropSurface share
canCancel. Group Close keeps an already-closing DELETE slot and registration
count. The original duplicate-DELETE sequence fails in the retained red model
before that change. The model's possible MatchingResponse while reply is active
is a safety superset of real stream backpressure. Real-future enabledness and
deadline assertions remain required even though the pure guard is structural.

Concurrent Refresh operations are independent, without an implicit queue or
shared publication. A later job may complete before an earlier job. Both return
immutable values and only the caller chooses which to use. initPublished pins
a host-selected result from job zero; its name is not a library cache claim.
No ordering preference between independent refresh results is proved or imposed.

The existing shared connect command already runs `--workspace --locked quint_`,
so adding the crate/driver to that workspace makes it discoverable without a
second test-selection rule. Wire an `mcp` owner selection through the shared
check script and the agent-runtime verification matrix in verify-plan.py; the
existing pr.yml shared/agent-runtime/** area filter already covers these paths.
Check the real selected command list before claiming integration. No workflow
execution is part of that file edit.

## Review242 historical candidate results

The pre-Retire candidate results below are historical.
Six bounded queries pass at unchanged depths 8/6/4/4/10/4 and the 900-second
ceiling. Runner times are 765.3/467.8/78.2/96.0/6.3/4.3 seconds. The initial
query has only about 135 seconds of ceiling headroom on this machine; do not
call it a cheap gate. Six positive simulations and all 21 fault negatives pass
at 20,000 x 40, seed 0x51a7. The smallest sensitivity margin is 8.64
(queue_progress, sample 2314). Fixed runs: 14 lifecycle, 15 three-slot including
inherited examples, 5 catalog, and 21 dedicated fault witnesses.

## Review243 retirement mapping

Retire(owner) is legal only from Open and changes only that phase. Its ghost
compares the whole resulting state with the prior state after restoring just
that phase; faults select the observing call or cancel a sibling. RefusedRetire
models a late/repeated 404 during Retired/Closing/Closed without changing state.
A primary 404 ends separately via MatchingResponse (Known) or ResponseFailure
(Uncertain); Abort may win between retirement and response selection.

A reply POST's 404 leaves the original request live; a cancel POST's 404 leaves
a live sibling untouched (the cancelled call already has immutable Uncertain).
Fixed runs finish their protocol-send slots and then obtain Known from those
live requests. FaultResend explicitly sends a second request after retirement,
both on the old owner and a fresh owner, and keeps the invocation's post count.
A prior permission can still start its first request; no new permission or
second request is allowed. There is no automatic initialization action.

The new source has its own six proofs at the same bounds and 900-second
ceiling, recorded below. Prior successful proofs remain historical; a timeout
would not count as a pass.
Real-request drop, correlation, slot release, timer preservation and terminal
guard fixtures remain mandatory when the Rust decision owner and driver land.


## Review243 candidate results

For the phase-only Retire model, all six bounded queries pass at depths 8/6/4/4/10/4
with the unchanged 900-second ceiling. Runner times are 774.9/417.2/71.2/89.4/6.2/4.4
seconds. The longest query uses about 86 percent of its ceiling.

All 53 fixed-run/simulation commands pass: 19 lifecycle cases, 20 three-slot
cases including inherited examples, 5 catalog cases, 22 constructive fault
witnesses, 22 negative simulations and 6 positive simulations. Simulations
keep 20,000 samples x 40 steps and seed 0x51a7. The weakest first-hit margin
is queue_progress: the rounded CLI rate identifies trace 4250 or 4251, giving
a conservative margin of 4.70. This is a narrower margin than Review242, not
an exact-count claim. MARGINS.json records the integer interval for each row.

Start/end source hashes and every log hash match. The prior Review242 packet
remains historical; it is not proof of this refinement. The reserved local
name `next` caused a retained typecheck setup failure before the current runs;
it is not a behavioral counterexample. No Rust driver, HTTP client or freeze
evidence is claimed by these model results.


Review244 gate planning: the whole owner check currently takes about 23 minutes
on this Linux machine, including the six proofs and simulations. Budget that
time once for the unit/freeze plan. The initial proof is 774.9 of 900 seconds;
if a later revision exceeds the ceiling, retain the timeout and review a seed
proposal. Do not silently lower the depth or raise the ceiling.


Review244 implementation stage: `crates/mcp/src/http/state.rs` owns connection
phase/IDs, request future/result/progress and cleanup send slots. Its Request
selects an outcome once and drops its actual future before exposing a terminal.
`lifecycle_trace.rs` replays five 300 x 40 corpora (empty, submitted, selected,
mixed, three slots), observes a pending future's Drop counter, and records the
actual cleanup registrations returned to the owner. The first outcome and
DELETE registrations are independent observations; no expected model state is
read by the driver. Ghost `bad` is empty in the fixed model; whole-state equality
after every action checks the affected fields. Payload preservation, foreign
progress data and release of a selected result are separate focused tests.

`catalog.rs` owns a candidate's definitions and cursor/name checks. Completion
returns an immutable Arc slice. `catalog_trace.rs` uses two fixture pages in the
model's arrival order, supplying a next cursor until both fixture pages arrive.
It observes candidate items and returned values, and retains each selection's
original generation separately. The two 300 x 40 corpora cover empty and
host-selected starts. Parser/shape validation and a stalled real HTTP refresh
are still owed; this is not an HTTP integration claim.

The shared owner script now delegates `mcp`, and verify-plan.py includes the
MCP row in the agent-runtime matrix. specs/connect.sh's shared workspace command
includes the new crate at seeds 1, 3, 5 and a fresh seed. No workflow is enabled.
Review243 model/proof hashes remain the basis; its README/design hashes predate
these mapping and Review244 timing/Close notes. The decision implementation is
not the final .1 checkpoint, and the temporary dead-code allowance in http/mod.rs
must disappear with the HTTP caller before that checkpoint.

For a submitted tool request, exhaustion of either the connection timeout or
the total HTTP response timeout takes `ResponseFailure`. The model checks
the ordering at that boundary. The clock and reqwest's timeout machinery are
outside its state. `callDeadlineAfterProgressTest` covers progress, expiry,
a late reply and a sibling's successful response. `responseWinsDeadlineTest`
checks that a selected response has released the network future, disabling a
later failure. The socket tests
`call_connect_timeout_expires_during_tls_handshake_before_the_total_deadline`
and `platform_call_deadline_covers_a_stalled_response_body_and_preserves_its_owner`
exercise those clock boundaries in the transport. The original tool request
has one submission.
