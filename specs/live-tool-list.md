# The tool list of a live run

A host gives a run its tools as a tool list. The host can change the list while the run is live. The change applies at once: to each call of the model, to each nested call of a tool that runs, and to the next model request.

`ToolLists` is the object of a session that holds its lists. The host makes one value for the session, gives a copy to each controller in `ToolConfiguration::lists`, and calls `ToolLists::change(runtime, list)` for each change. A change with no live run uses the same call.

## The rules

The kernel has no tool list. It has the policy revision of the session. A commit of a new policy revision returns each call with no dispatch reservation to authorization, and it makes each older grant and each older answer void. The tool lists use that fence, and add no second one.

1. One policy revision names one list. A change of the list is one commit of a new policy revision. That commit is the point of the change.
2. The controller finds the list of each effect by the policy revision of that effect. A model request has the list of its snapshot. An authorization has the list of its offer. A dispatch has the list of its grant.
3. A call to a tool that the list of its offer does not have is refused. The refusal has one of two causes. `tool_withheld`: the host knows the tool, and the list withholds it. `preflight_unknown_tool`: no list has a tool with that name.
4. An answer binds the list of its offer. After a change, the controller asks again for each call with no dispatch reservation. This includes a call that the policy allowed, a call that the user allowed, and a call to a tool that the new list has.
5. A call with a dispatch reservation starts at most one time, with the tool that checked it. A change does not stop a tool that started, and it does not start it again. That tool runs to its end. The tool starts only while the grant of the dispatch binds the session.
6. A nested call has the rules of a call of the model. The list of a nested call is the list of its own offer. It is not the list that the parent call had at its start.
7. A model request has the tool declarations and the system text of one list.
8. The label of the list is in the stored policy revision. A new owner after a restart reads it, and gives the session the same list.

Under rule 4, a list change invalidates a pending approval, even if the new list contains the same tool. The controller asks the policy again. The policy can ask the user again.

Rule 5 has one interval. The runner commits the dispatch reservation, and then it reads the session for the start of the tool. A change of the list, a steer, or a cancel can commit between the two. The controller starts the tool only if the grant binds the session at that read: the policy revision and the epoch of the grant are those of the session. Thus no tool starts under a list that is not the list of its grant. If the grant does not bind the session, the tool does not start, and the call gets a result for the model:

| Cause | Result text |
| --- | --- |
| A change of the list | `The tool did not run because the tool list changed before the call started. You can make the call again.` |
| A steer or a cancel | `The tool did not run because the turn was redirected or cancelled before the call started. You can make the call again.` |

The result is a known `ToolOutcome::NotRun` receipt with its stable cause code, paired with the error flag for the model. The round pairs it, and the next model request has it. The kernel does not ask again for the call, because the call has its dispatch reservation. The model makes the call again, and the new call gets the new list: a call to a withheld tool then gets the reason of the host. One function gives the text of each cause: `NotRun::text` in `crates/host/src/controller/dispatch.rs`. These two causes are a normal order of two commits, so they are not in the count `dispatch_mismatches`. An internal mismatch keeps its text and its count.

The steer and the cancel in this interval are behavior of the kernel from before v0.3.0. They are in the model now.

The controller also checks the [start gate](nested-tool-calls.md#the-start-gate) of a nested call after it checks the grant. A seal can arrive between reservation and entry. A refusal gives a known receipt and releases the reservation. It does not change the tool list.

## A tool list

`ToolList` has four fields.

| Field | Content |
| --- | --- |
| `label` | The name of the list in the stored policy revision. Only the first list of a session can have no label. |
| `tools` | The tools, each with its execution mode. |
| `system` | A text for the model, for this list only. The controller adds it after the system text of the model configuration, and before the block of the skills. The parts have an empty line between them. |
| `withheld` | The tools that the host knows and that this list does not have. Each one has a reason. The model gets the reason as the result of a refused call. |

Two lists can have a tool with the same name. They are two tools. A call that did not get its dispatch reservation before a change is checked again, by the tool of the new list.

A controller with skills adds the tool `open_skill` to each list, and it reserves that name in the lists of the session. A list of the host cannot have a tool with that name, and it cannot withhold that name. One check refuses such a list. `Controller::new` refuses it as the list of the host at that moment: the first list of `ToolLists::new` or of `ToolLists::resume`. `ToolLists::change` refuses it as a later list, with `ToolListError::Reserved`, before the commit: the stored session and the list of the host do not change, and a live run continues with its list. The name stays reserved while the session has these lists.

## The stored form

The policy revision of a list with a label has this form:

```text
<policy>#tools:<label>:<serial>
```

- `<policy>` is the revision text of the host policy. It can have each character, and also the text `#tools:`.
- `<label>` has 1 to 32 bytes (`MAX_LABEL_BYTES`), each of them one of `a-z`, `0-9`, `_`, and `-`. `ToolLists` refuses a different label with `ToolListError::Label`.
- `<serial>` is the number of the list in its session, as a decimal number with no sign and no leading zero. Each change adds 1. Thus each change gives a policy revision that the session did not have before, also a change to a list with the same label.

A later release keeps this form. One function writes it and one function parses it, in `crates/host/src/controller/lists.rs`. The parser reads from the right: the serial is the text after the last `:`, and the label is the text between the last `#tools:` before it and that `:`. A label has no `#` and no `:`, so a mark in the policy text is not the mark of the writer. A text that does not have this form names no list.

The first list of a session can have no label. Its policy revision is the policy text. `ToolLists` refuses a policy text that has the stored form, if the first list has no label.

`tool_list_label(checkpoint)` gives the label of the list of a session, or `None`. `None` is the answer for a session of a release before v0.3.0, and for a host with one list that has no label.

`ToolLists::resume(policy, list, checkpoint)` makes the lists of a stored session. The stored policy revision stays if it has the same policy text and the same label. A run of the session then continues with no commit. If not, `ToolLists::revision()` is a new revision, and the host commits it with `Checkpoint::change_policy_revision` before the first run. If the stored revision has a label, `resume` refuses a list with no label, with `ToolListError::StoredLabel` and the stored label. A list with no label has no serial, so a later list could get a revision that the session had before.

The checkpoint version does not change. It is 19. No record has a list that grows with the number of changes: a change writes one policy revision and one `PolicyChanged` event. The lists are in memory only. The session keeps the lists that a change replaced in the live run, because a reader of that run can have their revisions: a model request and the display have the revision of a snapshot that the runner read, and an authorization has the revision of its offer. A change with no live run removes them, and a change in a different run removes them too. Thus a session holds the list of the host and the lists of one run, also after many changes. No grant of an earlier list starts a tool, so no reader finds a list by the grant of an earlier run: not for a call with an unknown result, not for a call of a run that a crash stopped, and not for a nested call record.

## A policy revision that names no list

A commit of `Checkpoint::change_policy_revision` that does not come from `ToolLists` gives the session a revision that names no list. The controller then gives no tool and sends no model request:

- A run does not start. The error is `controller policy revision does not match the session`.
- In a live run, each authorization gets the refusal `authorization_unavailable`, and the next model request fails with the error above.

Before v0.3.0, a call with such a grant got the result "not run" at its dispatch, and the model request used the one catalog of the controller.

## A build of an older release

A build of v0.2.1 reads a session that has a label in its policy revision. The kernel and the host codec of that release read the revision as a text with no meaning. A controller of that release starts a run only after its host commits the revision of that host.

A build of v0.2.1 does not read a session in which a call was refused with the cause `tool_withheld`. The kernel of that release refuses the checkpoint while it has the event of the refusal, with an error that starts with ``unknown variant `ToolWithheld` ``. The host codec of that release refuses the result message of the call, with an error that starts with ``unknown variant `tool_withheld` ``. The result message stays in the session. `tests/compat/check-v0.2.1-reader.sh` runs that reader on two checkpoints of this release.

## The model

`specs/kernel/tool_list.qnt` is the model. It does not describe the round or the nested calls. It imports `specs/kernel/nested.qnt` as an instance, and that model imports `specs/kernel/scheduling.qnt`. Thus each call, each barrier, the policy revision, and each restart are the ones of those two models. The model adds the lists of the controller and their rules only. `scheduling.qnt` and `nested.qnt` have a new bound, `POLICY_CHANGES`, and they export the condition of each step by its name: `canRespond`, `canAuthorize`, `canReserve`, `canPair`, and `canRequest`. A model of a host imports these conditions, and has no copy of them.

A model of a host replays a real run on its real code. A real run does not wait for the test between its own steps. `tool_list.qnt` has those steps for such a model: `anyAuto` is true while the run has a step that needs no input of a host, and `Automatic` takes one. The model takes these steps before it takes an input, and it compares the real run only in a state with no such step. Each condition of `Automatic` is the condition that its action reads. `canNest` and `canEnd` keep an input of the replay inside the bounds of the model. The fixed run `automaticTest` shows that these steps take a run to each state in which it waits for an input.

The model has four tool names: a tool that each list has, a tool that the second list withholds, a tool that has a different implementation in each list, and a name that no list has. A run has at most two changes: to the second list, and back to a list that is equal to the first one.

Each invariant reads a history of observations. It does not state a guard again.

| Invariant | Rule |
| --- | --- |
| `DispatchInCurrentList` | From the commit of a change, each dispatch reservation is for a tool of the list of the host, and the tool of that list checked the call. |
| `GrantOfCurrentList` | Each dispatch reservation has a grant from the list of the host at that commit. |
| `StartedAsChecked` | The tool that checked a call for its grant is the tool that starts. |
| `OneStartPerDispatch` | A call with a dispatch reservation starts at most one time. |
| `StartWhileGrantBinds` | A tool starts only while the grant of its dispatch binds the session: the policy revision and the epoch of the grant are those of the session at the read of the controller. |
| `NoStartAfterSeal` | A nested tool cannot enter after its parent seals starts. |
| `SealIsLocal` | A seal cannot block a valid entry for a different parent. |
| `UnrunGetsEnd` | A call that the controller did not start gets its end: the controller gives its result, which is a known result, and the round can pair. This is a progress check as enabledness. It is not a fairness theorem. |
| `UnrunHasOwnEnd` | A call that the controller did not start gets the known end `not_run`, never the end `done` of a tool that ran. |
| `RequestShowsItsList` | A model request has the tool declarations of the list of the host at its commit. |
| `RequestIsOneList` | A model request has the system text of the list of its declarations. |
| `RefusedOnlyIfAbsent` | The controller refuses a call only if the list of its offer has no such tool. A tool that a later list has again gets a decision of the policy. |
| `CauseTellsWithheld` | The cause of a refusal tells a withheld tool from a name that no list has. |
| `GrantedOnlyIfPresent` | A grant is for a tool that the list of its offer has. |
| `OfferedGetsAnswer` | The controller gives an answer to each offer that still binds a call. Thus a call to a tool that the list does not have gets its end, and the round can pair. This is a progress check as enabledness. It is not a fairness theorem. |

`specs/kernel/tool_list_faults.qnt` has one module for each old rule. Each module breaks one rule, and the gate must find a counterexample for it:

| Old rule | The defect that the counterexample shows |
| --- | --- |
| `first_list` | The controller has the list of the start of the run for each effect. A call to a withheld tool gets a dispatch reservation after the change. |
| `parent_list` | A nested call has the list that its parent call had at its start. |
| `unfenced` | A change of the list does not change the policy revision. A grant from before the change starts a call. |
| `restart_first_list` | A new owner after a restart has the first list. |
| `unknown_cause` | A call to a withheld tool gets the cause of an unknown tool. |
| `latest_at_start` | The dispatch has the list of the host at the start of the tool. The tool that starts did not check the call. |
| `restart_on_change` | A change starts a running call again. |
| `old_declarations` | A model request after a change has the tool declarations of the list before it. |
| `split_text` | A model request has the declarations of one list and the system text of a different list. |
| `sticky_removal` | A tool that a list withheld stays refused when a later list has it. |
| `hold_absent` | The controller gives no answer for a call to a tool that the list does not have. The call waits with no end. |
| `stale_start` | The controller starts a call with a grant that does not bind the session: after a change of the list, or after a steer. A tool starts under a list that is not the list of its grant. |
| `ignore_seal` | The controller ignores a seal at entry. |
| `reserve_only` | The controller checks the seal at reservation, not at entry. |
| `lose_sealed` | The controller gives no receipt after a seal blocks entry. |
| `hold_unrun` | The controller gives no result for a call that it did not start. The call waits with no end. |
| `not_run_as_error` | A call that did not run gets the end `done` of a tool error. |

`bash specs/check.sh tool_list` is the gate. It runs the fixed runs, random runs from `init` and from five seeds, one TLC search from `init` and from each seed, one fixed run and one TLC search for each old rule, and the checks of the trace model. TLC searches each state that is at most a fixed number of steps away: 8 steps from `init`, and 6 steps from each seed.

## The readers in the code

The controller has these readers of the tools or of the system text of a run. Each one asks `Lists::resolve` with a policy revision, and the model has each one.

| Reader | File | Policy revision |
| --- | --- | --- |
| The tool declarations and the system text of a model request | `host.rs`, `model.rs` | The snapshot of the request |
| The tool of an authorization: the schema, `Tool::check`, the call mode, and the cause of a refusal | `host.rs`, `authorization.rs` | The `Authorize` effect |
| The tool of a dispatch, and its call mode | `dispatch.rs` | The grant of the dispatch, only if it is the revision of the session at the read of the runner |
| The check at the start of a run | `pump.rs` | The checkpoint at the start |
| The order of the events of a round | `pump.rs`, `drain.rs` | The checkpoint at the first observation of the round. This reader selects no tool and gives no grant. A limit: if a change gives the round a different batch mode, the display keeps the mode of the first observation. The execution has the mode of the list of each grant. See [sawyer-runtime#17](https://github.com/javiermuniz/sawyer-runtime/issues/17). |
| The tool of the skills, and the reserved name | `lists.rs`, `api.rs` | Each list |

`crates/host/src/controller/tool_lists_trace.rs` replays the traces of `specs/kernel/tool_list_trace.qnt` on the real code. It holds the driver of the nested trace test for the round and for the nested calls, in the same way as the model imports `nested.qnt`. `ToolLists` makes each change and each restart. `ControllerHost::perform` answers each authorization, starts each tool, and sends each model request. For a start, the controller gets the session at that step, as the runner reads it. After each step, the test compares three states with the model: the round and the nested calls, from the committed checkpoints, and the tool lists. The state of the tool lists has each answer that the kernel took, each dispatch reservation, each tool that started with its grant and the session at its start, each call that the controller did not start, and each model request that the provider got. The kernel takes the result that the controller gave for a call that did not start.

`refine_sealReservedTest` replays a seal after an exclusive reservation. `refine_sealApprovalTest` replays an approval after a seal. The fixture seals the actual handle. The replay checks the refusal text, the running sibling, and entry for a different parent.

The test `a_change_between_the_reservation_and_the_start_starts_no_tool` in the same file gives the real runner the order of the interval of rule 5. `run_owned_with_step` of the runner (feature `test-support`) runs a step of the test between the commit of a dispatch reservation and the read of the session. The step changes the list. The tool does not start, the model gets the result text of the cause, and the run continues with the new list.
