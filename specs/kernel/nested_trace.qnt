// Sampling refinement only: each labeled action calls the broad protocol once.
// The weights favor a step that makes progress: both model calls run, then
// their nested calls. Each control, each restart and each stale answer of the
// broad protocol stays possible.
module nested_trace {
  import runtime_types.* from "./types"
  import nested_protocol(SKIP_GRANT=false,RUN_DENIED=false,IGNORE_BARRIER=false,IGNORE_PAUSE=false,IGNORE_PARENT=false,KEEP_UNSTARTED=false,END_WITH_RUNNING=false,KEEP_PARENT=false,EARLY_UNKNOWN=false,IGNORE_UNKNOWN=false,WAIT_FOR_SIBLING=false,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,IGNORE_ORDER=false,PARENT_SCOPE=false,WAIT_EXCLUSIVE=false,NO_NEST_LIMIT=false,EARLY_RECONCILE=false,CLOSE_WAITS=false,ABORT_IS_DONE=false,SILENT_RECOVERY=false,RECONCILE_PARENT=false,DROP_HELD=false,ABORT_BEFORE_CLOSE=false,RECONCILE_RUNNING=false,LIST_BY_TOOL=false,LIST_FROM_LOG=false,REFUSE_EXCLUSIVE=false,INHERIT_MODE=false,BESIDE_NESTED=false,BESIDE_MODEL=false,START_NESTED_BESIDE=false,START_MODEL_BESIDE=false,START_BESIDE_UNKNOWN=false,WAITS_UNGRANTED=false,LATER_FIRST=false,BESIDE_CLOSED=false,ABORT_ON_SEAL=false,LIST_AT_CLOSE=false,NOT_RUN_AS_ERROR=false,POLICY_CHANGES=1).* from "./nested"
  // `i` is a model call or the slot of a nested call. `offer` is an offer for
  // a nested call, and `model` is an offer for a model call.
  type Taken = {exclusive0:bool,exclusive1:bool,i:int,flag:bool,offer:NGrant,model:ModelGrant,answer_kind:int}
  var taken:{tag:str,value:Taken}
  pure val NONE:Taken = {exclusive0:false,exclusive1:false,i:0,flag:false,offer:EMPTY_GRANT,model:EMPTY_MODEL_GRANT,answer_kind:0}
  action mark(tag:str,value:Taken):bool = taken'={tag:tag,value:value}
  action at(tag:str,i:int,flag:bool):bool = mark(tag,NONE.with("i",i).with("flag",flag))
  action traceInitWith(a:bool,b:bool):bool = all {initWith(a,b),mark("init",NONE.with("exclusive0",a).with("exclusive1",b))}
  action traceInit = {nondet a=0.to(4).oneOf(); nondet b=0.to(4).oneOf(); traceInitWith(a==0,b==0)}
  action TResponse(tools:bool):bool = all {Response(tools),at("Response",0,tools)}
  action TModelAuthorize(p:int):bool = all {ModelAuthorize(p),at("ModelAuthorize",p,false)}
  action TModelAnswer(g:ModelGrant,kind:int):bool = all {ModelAnswer(g,kind),mark("ModelAnswer",NONE.with("model",g).with("answer_kind",kind))}
  action TModelCurrent(p:int,kind:int):bool = {
    nondet g=modelOffers(p).oneOf()
    TModelAnswer(g,kind)
  }
  action TModelReserve(p:int):bool = all {ModelReserve(p),at("ModelReserve",p,false)}
  action TNest(p:int,exclusive:bool):bool = all {Nest(p,exclusive),at("Nest",p,exclusive)}
  action TAuthorize(c:int):bool = all {Authorize(c),at("Authorize",c,false)}
  action TAnswer(g:NGrant,kind:int):bool = all {Answer(g,kind),mark("Answer",NONE.with("offer",g).with("answer_kind",kind))}
  action TCurrent(c:int,kind:int):bool = {
    nondet g=currentOffers(c).oneOf()
    TAnswer(g,kind)
  }
  action TReserve(c:int):bool = all {Reserve(c),at("Reserve",c,false)}
  action TComplete(c:int,known:bool):bool = all {Complete(c,known),at("Complete",c,known)}
  action TNotRunNested(c:int):bool = all {NotRunNested(c),at("NotRunNested",c,false)}
  action TSeal(p:int):bool = all {Seal(p),at("Seal",p,false)}
  action TClose(p:int):bool = all {Close(p),at("Close",p,false)}
  action TCloseAnswer(p:int):bool = all {CloseAnswer(p),at("CloseAnswer",p,false)}
  action TToolEnds(p:int):bool = all {ToolEnds(p),at("ToolEnds",p,false)}
  action TParentEnd(p:int,known:bool):bool = all {ParentEnd(p,known),at("ParentEnd",p,known)}
  action TNotRunParent(p:int):bool = all {NotRunParent(p),at("NotRunParent",p,false)}
  action TReconcile(p:int):bool = all {Reconcile(p),at("Reconcile",p,false)}
  action TReconcileNested(c:int):bool = all {ReconcileNested(c),at("ReconcileNested",c,false)}
  action TPolicyChange = all {PolicyChange,at("PolicyChange",0,false)}
  action TSuppress = all {Suppress,at("Suppress",0,false)}
  action TSchedule = all {Schedule,at("Schedule",0,false)}
  action TRestart = all {Restart,at("Restart",0,false)}
  action TSteer = all {Steer,at("Steer",0,false)}
  action TFollowUp = all {FollowUp,at("FollowUp",0,false)}
  action TPause = all {Pause,at("Pause",0,false)}
  action TResume = all {Resume,at("Resume",0,false)}
  action TCancel = all {Cancel,at("Cancel",0,false)}
  action TPair = all {Pair,at("Pair",0,false)}
  action TNextModel = all {NextModel,at("NextModel",0,false)}
  action TIdle = all {Idle,at("Idle",0,false)}
  // One useful step for model call `p` or nested call `c`. The broad branch
  // of traceStep keeps each refusal: an action that the kernel refuses is
  // still taken there.
  action progress = {
    nondet p=CALLS.oneOf()
    nondet c=SLOTS.oneOf()
    nondet choice=0.to(39).oneOf()
    val kind=if(choice<30) 0 else if(choice<35) 1 else 2
    if(round.phase=="model") TResponse(choice<38)
    else if(round.pauseAccepted and not(round.cancelled)) TResume
    else any {
      all {tool(p).status=="pending",TModelAuthorize(p)},
      all {OFFERED.contains(tool(p).status),TModelCurrent(p,if(choice<36) 0 else kind)},
      all {tool(p).status=="prepared",TModelReserve(p)},
      all {runs(p),choice<30,TNest(p,choice<4)},
      all {status(c)=="pending",TAuthorize(c)},
      all {OFFERED.contains(status(c)),TCurrent(c,kind)},
      all {status(c)=="prepared",TReserve(c)},
      all {status(c)=="running",TComplete(c,choice<32)},
      all {choice>=32 and choice<36,status(c)=="running",TNotRunNested(c)},
      all {choice<2,runs(p),TClose(p)},
      all {choice<2,runs(p),TSeal(p)},
      // A tool that closed its calls asks for the answer.
      all {closeReady(p),not(n.answered.contains(p)),TCloseAnswer(p)},
      all {choice==2,runs(p),TToolEnds(p)},
      all {choice>=2 and choice<6,runs(p),TParentEnd(p,choice<5)},
      all {choice==9,runs(p),kids(p).size()==0,TNotRunParent(p)},
      all {choice==6,TSuppress},
      all {choice==7,TPair},
      all {choice==8,TNextModel},
      all {choice<12,TReconcile(p)},
      // The host reconciles a nested call after the end of its parent.
      all {status(c)=="uncertain",not(runs(child(c).parent)),TReconcileNested(c)},
      all {choice>=12 and choice<16,status(c)=="uncertain",TReconcileNested(c)},
      // The scheduler does the same work as the direct actions above. A
      // part of the steps goes through it.
      all {choice>=24,TSchedule},
      all {choice>=36,TIdle}
    }
  }
  action traceStep = {
    nondet bias=0.to(9).oneOf()
    nondet rare=0.to(9).oneOf()
    nondet p=CALLS.oneOf()
    nondet c=SLOTS.oneOf()
    nondet flag=Set(true,false).oneOf()
    nondet offer=n.offers.union(Set(EMPTY_GRANT)).oneOf()
    nondet model=round.offers.union(Set(EMPTY_MODEL_GRANT)).oneOf()
    nondet kind=Set(0,1,2).oneOf()
    if(bias<8) progress
    else any {TNest(p,flag),TAuthorize(c),TAnswer(offer,kind),TPolicyChange,TReserve(c),TSuppress,TSchedule,
      TComplete(c,flag),TNotRunNested(c),TParentEnd(p,flag),TNotRunParent(p),TReconcile(p),TReconcileNested(c),TModelAuthorize(p),TModelAnswer(model,kind),
      TModelReserve(p),TResponse(flag),TPause,TResume,TFollowUp,TPair,TNextModel,TIdle,
      all {rare<3,TSeal(p)},all {rare<3,TClose(p)},all {rare<3,TCloseAnswer(p)},all {rare<3,TToolEnds(p)},all {rare<3,TSteer},all {rare<2,TCancel},all {rare==0,TRestart}}
  }
  // The step of the corpus for the exclusive rule. A part of the steps
  // takes a call of the model that runs to an exclusive nested call, and
  // such a call to its grant and to its dispatch. Thus two parents wait for
  // an exclusive nested call at the same time. Each other step is a step of
  // `traceStep`, so each control and each refusal stays possible.
  action exclusiveStep = {
    nondet p=CALLS.oneOf()
    nondet c=SLOTS.oneOf()
    nondet often=0.to(9).oneOf()
    if(often>=6 or round.phase!="tools" or round.pauseAccepted) traceStep
    else if(runs(p) and not(asks(p)) and admits(p)) TNest(p,true)
    else if(child(c).exclusive and status(c)=="pending") TAuthorize(c)
    else if(child(c).exclusive and OFFERED.contains(status(c))) TCurrent(c,0)
    else if(child(c).exclusive and status(c)=="prepared" and canReserve(c)) TReserve(c)
    else traceStep
  }
  action tFirstRuns(a:bool,b:bool):bool = traceInitWith(a,b).then(TResponse(true)).then(TModelAuthorize(0))
    .then(TModelCurrent(0,0)).then(TModelReserve(0))
  action tBothRun = traceInitWith(false,false).then(TResponse(true)).then(TModelAuthorize(0)).then(TModelCurrent(0,0))
    .then(TModelAuthorize(1)).then(TModelCurrent(1,0)).then(TModelReserve(0)).then(TModelReserve(1))
  action tGranted(c:int):bool = TAuthorize(c).then(TCurrent(c,0))
  action tStarted(c:int):bool = tGranted(c).then(TReserve(c))
  // Two parents, each with a nested call that runs, to the next model request.
  run refine_twoParentsTest = tBothRun.then(TNest(0,false)).then(TNest(1,false)).then(tStarted(0)).then(tStarted(1))
    .expect(Safe and not(NeverParallel)).then(TComplete(0,true)).then(TComplete(1,true)).then(TClose(0))
    .then(TParentEnd(0,true)).then(TParentEnd(1,true)).then(TPair).then(TNextModel)
    .expect(Safe and round.phase=="model" and round.completed==Set(0,1))
  // Deny: the call never starts, also not with a late answer.
  run refine_denyTest = tFirstRuns(false,false).then(TNest(0,false)).then(TAuthorize(0)).then(TCurrent(0,1))
    .then(TCurrent(0,2)).then(TCurrent(0,0)).then(TReserve(0)).then(TAuthorize(0))
    .expect(Safe and NeverStarted and status(0)=="suppressed")
  // Cancel during the approval: the answer is not live, and no call starts.
  run refine_cancelTest = tFirstRuns(false,false).then(TNest(0,false)).then(TAuthorize(0)).then(TCurrent(0,1))
    .then(TCancel).then(TCurrent(0,0)).then(TReserve(0)).then(TNest(0,false)).then(TAuthorize(1)).then(TSuppress)
    .then(TParentEnd(0,true)).expect(Safe and NeverStarted and status(0)=="suppressed" and status(1)=="absent")
  // Steer and pause: a granted call does not start behind either one.
  run refine_steerTest = tFirstRuns(false,false).then(TNest(0,false)).then(tGranted(0)).then(TPause)
    .then(TReserve(0)).then(TResume).then(TSteer).then(TReserve(0)).then(TSuppress)
    .expect(Safe and NeverStarted and status(0)=="suppressed")
  // The end of the parent: no known result while a call runs.
  run refine_parentEndTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TNest(0,false))
    .then(TAuthorize(1)).then(TParentEnd(0,true)).expect(Safe and runs(0))
    .then(TClose(0)).expect(status(1)=="suppressed").then(TCurrent(1,0)).then(TComplete(0,true))
    .then(TParentEnd(0,true)).expect(Safe and tool(0).status=="done")
  // A parent that ends with no known result while its nested call runs. The
  // reconciliation waits for the receipt.
  run refine_detachedTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TParentEnd(0,false))
    .expect(Safe and status(0)=="running" and tool(0).status=="uncertain").then(TReconcile(0))
    .expect(tool(0).status=="uncertain").then(TComplete(0,true)).then(TReconcile(0))
    .expect(Safe and tool(0).status=="done")
  // An unknown nested result. The tool of the parent still executes, so the
  // parent runs until its own result. That result is not a known result.
  // The nested calls of the other parent continue.
  run refine_nestedUnknownTest = tBothRun.then(TNest(0,false)).then(tStarted(0)).then(TNest(0,false))
    .then(tGranted(1)).then(TNest(1,false)).then(TComplete(0,false))
    .expect(Safe and runs(0) and status(1)=="suppressed").then(TCurrent(1,0)).then(TReserve(1)).then(TNest(0,false))
    .expect(Safe and NeverParallel and n.made==3).then(tStarted(2)).expect(status(2)=="running")
    .then(TClose(0)).then(TParentEnd(0,true)).expect(Safe and tool(0).status=="uncertain")
  // The host reconciles a nested call with an unknown result, and then
  // its parent. The round pairs, and a reopen removes it with no loss.
  run refine_reconcileTest = tBothRun.then(TNest(0,false)).then(tStarted(0)).then(TComplete(0,false))
    .then(TParentEnd(0,true)).then(TParentEnd(1,true)).then(TReconcile(0))
    .expect(Safe and tool(0).status=="uncertain").then(TReconcileNested(0)).then(TReconcile(0))
    .expect(Safe and status(0)=="done" and tool(0).status=="done" and n.reconciled==[{parent:0,gave:true,held:true}])
    .then(TPair).then(TRestart).expect(Safe)
  // A different model call has an unknown result. The scheduler still gives
  // the nested calls of the call that runs their authorization and dispatch.
  run refine_siblingTest = tBothRun.then(TParentEnd(1,false)).then(TNest(0,false)).then(TSchedule)
    .expect(status(0)=="authorizing").then(TCurrent(0,1)).then(TSchedule).then(TCurrent(0,0)).then(TSchedule)
    .expect(Safe and status(0)=="running").then(TNest(0,false)).then(TSchedule).then(TCurrent(1,0)).then(TSchedule)
    .expect(Safe and not(NeverParallel)).then(TSchedule).then(TComplete(0,true))
    .then(TComplete(1,true)).then(TClose(0)).then(TParentEnd(0,true))
    .expect(Safe and tool(0).status=="done" and tool(1).status=="uncertain")
  // The scheduler: the nested calls come before a model call that waits.
  // Then stale calls, the order of the records, and a pause.
  run refine_scheduleTest = tFirstRuns(false,false).then(TNest(0,false)).then(TNest(0,false)).then(TSchedule).then(TSchedule)
    .expect(status(0)=="authorizing" and status(1)=="authorizing" and tool(1).status=="pending")
    .then(TModelAuthorize(1)).then(TCurrent(1,0)).then(TSchedule).expect(Safe and status(1)=="prepared" and NeverStarted)
    .then(TPause).then(TCurrent(0,0)).then(TSchedule).expect(NeverStarted).then(TResume).then(TSchedule).then(TSchedule)
    .expect(Safe and not(NeverParallel)).then(TCancel).then(TSchedule).expect(Safe and tool(1).status=="suppressed")
  // An exclusive nested call of a parallel parent gets its grant. It waits
  // for the other call of the model, which works, and it starts after the
  // end of that call.
  run refine_exclusiveTest = tBothRun.then(TNest(0,true)).then(tGranted(0)).then(TReserve(0)).then(TSchedule)
    .expect(Safe and status(0)=="prepared" and NeverStarted).then(TParentEnd(1,true)).then(TSchedule)
    .expect(Safe and status(0)=="running")
  // Below an exclusive parent, an exclusive nested call runs alone, and
  // two nested calls of parallel tools run together.
  run refine_exclusiveParentTest = tFirstRuns(true,false).then(TNest(0,false)).then(TNest(0,true)).then(tStarted(0))
    .then(tStarted(1)).expect(Safe and status(1)=="prepared").then(TComplete(0,true)).then(TReserve(1))
    .expect(Safe and status(1)=="running")
  run refine_parallelBelowExclusiveTest = tFirstRuns(true,false).then(TNest(0,false)).then(TNest(0,false))
    .then(tStarted(0)).then(tStarted(1)).expect(Safe and not(NeverParallel))
  // Two parallel parents each ask for an exclusive nested call. Both wait,
  // and the scheduler starts the first record. The second call waits for
  // the receipt, and then for the first parent, which works again. The
  // first parent asks again: both wait, and the earlier record starts.
  action tWriters = tBothRun.then(TNest(0,true)).then(TNest(1,true)).then(tGranted(0)).then(tGranted(1))
  run refine_writersTest = tWriters.then(TSchedule).expect(Safe and status(0)=="running" and status(1)=="prepared")
    .then(TSchedule).then(TReserve(1)).expect(Safe and NeverParallel).then(TComplete(0,true)).then(TSchedule)
    .expect(Safe and status(1)=="prepared").then(TNest(0,true)).then(tGranted(2)).then(TSchedule)
    .expect(Safe and status(1)=="running" and status(2)=="prepared").then(TComplete(1,true)).then(TParentEnd(1,true))
    .then(TSchedule).expect(Safe and status(2)=="running")
  // The wait of the second parent ends while the first exclusive nested
  // call runs: a policy change, and then a denial. The second parent
  // continues. Its next nested call does not start until the first
  // exclusive nested call ends.
  run refine_waitEndsTest = tWriters.then(TReserve(0)).then(TPolicyChange).then(TAuthorize(1)).then(TCurrent(1,2))
    .expect(Safe and status(0)=="running" and status(1)=="suppressed" and runs(1))
    .then(TNest(1,false)).then(tGranted(2)).then(TReserve(2)).then(TSchedule).expect(Safe and status(2)=="prepared")
    .then(TComplete(0,true)).then(TSchedule).expect(Safe and status(2)=="running")
  // The same with a cancel of the run: the kernel records no later call.
  run refine_waitEndsCancelTest = tWriters.then(TReserve(0)).then(TCancel).then(TSuppress)
    .expect(Safe and status(0)=="running" and status(1)=="suppressed" and runs(1)).then(TNest(1,false))
    .expect(Safe and n.made==2)
  // The exclusive nested call of the first parent waits for an approval.
  // That parent has no grant, so the granted call of the second parent
  // does not start. The approval comes, and the first record starts.
  action tApproval = tBothRun.then(TNest(0,true)).then(TNest(1,true)).then(TAuthorize(0)).then(TCurrent(0,1))
    .then(tGranted(1)).then(TReserve(1)).then(TSchedule)
  run refine_approvalTest = tApproval.expect(Safe and status(1)=="prepared" and NeverStarted)
    .then(TCurrent(0,0)).then(TSchedule).expect(Safe and status(0)=="running" and status(1)=="prepared")
  // The host denies the call: the second call waits for the end of the
  // first parent.
  run refine_approvalDeniedTest = tApproval.then(TCurrent(0,2)).then(TSchedule)
    .expect(Safe and status(0)=="suppressed" and status(1)=="prepared").then(TParentEnd(0,true)).then(TSchedule)
    .expect(Safe and status(1)=="running")
  // A nested call of a parallel tool and an exclusive nested call of two
  // parents: neither one starts beside the other one.
  run refine_besideTest = tBothRun.then(TNest(1,false)).then(TNest(1,true)).then(TNest(0,true)).then(tGranted(0))
    .then(tGranted(1)).then(tGranted(2)).then(TReserve(2)).expect(Safe and status(2)=="running").then(TReserve(0))
    .then(TSchedule).expect(Safe and NeverParallel).then(TComplete(2,true)).then(TSchedule)
    .expect(Safe and status(0)=="running").then(TReserve(2)).then(TSchedule).expect(Safe and NeverParallel)
    .then(TComplete(0,true)).then(TSchedule).expect(Safe and status(1)=="prepared").then(TParentEnd(0,true))
    .then(TSchedule).expect(Safe and status(1)=="running")
  // The second parent closed its nested calls, and its tool did not end. It
  // does not wait, so the exclusive nested call of the first parent does not
  // start beside it. That call starts after the end of the second parent.
  run refine_besideClosedTest = tBothRun.then(TNest(0,true)).then(tGranted(0)).then(TClose(1)).then(TReserve(0))
    .then(TSchedule).expect(Safe and status(0)=="prepared" and runs(1) and NeverStarted).then(TParentEnd(1,true))
    .then(TReserve(0)).expect(Safe and status(0)=="running")
  // No call of the model starts while an exclusive nested call runs.
  run refine_modelStartTest = tFirstRuns(false,false).then(TNest(0,true)).then(tGranted(0)).then(TModelAuthorize(1))
    .then(TModelCurrent(1,0)).then(TReserve(0)).then(TModelReserve(1)).then(TSchedule)
    .expect(Safe and status(0)=="running" and not(runs(1))).then(TComplete(0,true)).then(TModelReserve(1))
    .expect(Safe and runs(1))
  // The capacity of the round, and the limit for the records of one parent.
  run refine_capacityTest = tBothRun.then(TNest(0,false)).then(TNest(1,false)).then(TNest(1,false)).then(TNest(1,false))
    .expect(n.made==3).then(tStarted(0)).then(tStarted(1)).then(tStarted(2)).expect(Safe and status(2)=="prepared")
    .then(TComplete(0,true)).then(TReserve(2)).expect(Safe and status(2)=="running")
  // Recovery: a call that ran is unknown, and no call is replayed.
  run refine_restartTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TNest(0,false))
    .then(tGranted(1)).then(TRestart).expect(Safe and status(0)=="uncertain" and status(1)=="suppressed")
    .then(TCurrent(1,0)).then(TReserve(1)).then(TAuthorize(1)).then(TNest(0,false))
    .expect(Safe and status(1)=="suppressed" and n.made==2)
  // The result message of each call has the list of its nested calls: one
  // that ran, and one that the host denied. A reopen removes the records of
  // the paired round, and the list stays in the message.
  run refine_listTest = tBothRun.then(TNest(0,false)).then(TNest(0,false)).then(TNest(1,false)).then(tStarted(0))
    .then(TAuthorize(1)).then(TCurrent(1,2)).then(TComplete(0,true)).then(TParentEnd(0,true)).then(TParentEnd(1,true))
    .expect(Safe and n.messages==Set()).then(TPair).expect(Safe and n.messages==Set(0,1) and n.results==LISTS)
    .then(TRestart).expect(Safe and n.results==LISTS and not(n.log))
  // A cancel of the run while a nested call runs. The result message of the
  // parent has the list.
  run refine_listCancelTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TCancel)
    .then(TSuppress).then(TComplete(0,true)).then(TParentEnd(0,true)).then(TPair)
    .expect(Safe and n.results.get(0)==[{call:0,end:"done"}])
  // A tool closes its calls while one of them runs, and it asks for the
  // answer. No answer comes before the receipt of that call. The answer has
  // each call with its end, and the result message has the same list.
  run refine_closeListTest = tBothRun.then(TNest(0,false)).then(TNest(0,false)).then(tStarted(0)).then(TClose(0))
    .then(TCloseAnswer(0)).expect(Safe and n.answered==Set() and status(1)=="suppressed")
    .then(TComplete(0,true)).then(TCloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"done"},{call:1,end:"suppressed"}])
    .then(TParentEnd(0,true)).then(TParentEnd(1,true)).then(TPair)
    .expect(Safe and n.results.get(0)==n.closed.get(0))
  // The call that runs at the close has an unknown result. The answer says
  // so, and the parent then has an unknown result.
  run refine_closeListUnknownTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TClose(0))
    .then(TComplete(0,false)).then(TCloseAnswer(0)).expect(Safe and n.closed.get(0)==[{call:0,end:"uncertain"}])
    .then(TParentEnd(0,true)).expect(Safe and tool(0).status=="uncertain")
  // A call has a grant and no dispatch reservation at the close: it is
  // prepared. The close suppresses it. The answer does not wait for a start
  // of that call, and the list has its end.
  run refine_closeListPreparedTest = tFirstRuns(false,false).then(TNest(0,false)).then(tGranted(0))
    .expect(Safe and status(0)=="prepared").then(TClose(0)).expect(Safe and status(0)=="suppressed")
    .then(TCloseAnswer(0)).expect(Safe and n.closed.get(0)==[{call:0,end:"suppressed"}])
    .then(TParentEnd(0,true)).expect(Safe and NeverStarted and tool(0).status=="done")
  // An exclusive nested call that waits for a call that works, at the close
  // of its parent. The close suppresses it, and the answer has it with the
  // end "suppressed". The result message has the same list.
  run refine_closeListWaitingTest = tBothRun.then(TNest(0,true)).then(tGranted(0)).then(TReserve(0))
    .expect(Safe and status(0)=="prepared" and NeverStarted).then(TClose(0)).expect(Safe and status(0)=="suppressed")
    .then(TCloseAnswer(0)).expect(Safe and n.closed.get(0)==[{call:0,end:"suppressed"}])
    .then(TParentEnd(0,true)).then(TParentEnd(1,true)).then(TPair)
    .expect(Safe and NeverStarted and n.results.get(0)==n.closed.get(0))
  // The same close while the exclusive nested call of the other parent runs.
  run refine_closeListWritersTest = tWriters.then(TReserve(0)).expect(Safe and status(0)=="running")
    .then(TClose(1)).expect(Safe and status(1)=="suppressed")
    .then(TCloseAnswer(1)).expect(Safe and n.closed.get(1).length()==1 and n.closed.get(1)[0].end=="suppressed")
    .then(TComplete(0,true)).expect(Safe and status(0)=="done")
  // An exclusive nested call with an unknown result holds a later model call
  // until the host reconciles it after the end of its parent.
  run refine_unknownExclusiveModelTest = tFirstRuns(false,false).then(TNest(0,true)).then(tGranted(0))
    .then(TModelAuthorize(1)).then(TModelCurrent(1,0)).then(TReserve(0)).then(TComplete(0,false))
    .expect(Safe and status(0)=="uncertain" and modelHeld).then(TModelReserve(1))
    .expect(Safe and not(runs(1))).then(TParentEnd(0,true)).then(TReconcileNested(0))
    .expect(Safe and status(0)=="done" and not(modelHeld)).then(TReconcile(0))
    .then(TModelReserve(1)).expect(Safe and runs(1))
  // An exclusive nested call with an unknown result holds a later nested call
  // of another parent until the host reconciles it after the end of its parent.
  run refine_unknownExclusiveWriterTest = tWriters.then(TReserve(0)).then(TComplete(0,false)).then(TReserve(1))
    .expect(Safe and status(1)=="prepared").then(TParentEnd(0,true)).expect(Safe and tool(0).status=="uncertain")
    .then(TReserve(1)).expect(Safe and status(1)=="prepared" and status(0)=="uncertain")
    .then(TReconcileNested(0)).expect(Safe and status(0)=="done")
    .then(TReserve(1)).expect(Safe and status(1)=="running")
  // A cancel suppresses the held nested call of the other parent while the
  // exclusive nested call stays unknown.
  run refine_unknownExclusiveCancelTest = tWriters.then(TReserve(0)).then(TComplete(0,false))
    .then(TParentEnd(0,true)).then(TReserve(1)).expect(Safe and status(1)=="prepared")
    .then(TCancel).then(TSchedule).expect(Safe and status(1)=="suppressed" and status(0)=="uncertain")
  // A policy change returns a granted call to authorization.
  // A seal is not a checkpoint change. A close still suppresses the call
  // that waits and keeps the receipt of the call that runs.
  action tSealed = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0))
    .then(TNest(0,false)).then(TAuthorize(1)).then(TSeal(0))
  run refine_sealTest = tSealed.then(TCancel).then(TClose(0)).then(TComplete(0,true)).then(TCloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"done"},{call:1,end:"suppressed"}])
  run refine_sealRestartTest = tSealed.then(TRestart)
    .expect(Safe and not(sealed(0)) and status(0)=="uncertain" and status(1)=="suppressed")
  run refine_policyTest = tFirstRuns(false,false).then(TNest(0,false)).then(tGranted(0)).then(TPolicyChange)
    .then(TReserve(0)).expect(NeverStarted).then(tStarted(0)).expect(Safe and status(0)=="running")
  // A nested call that did not run after dispatch has the end "not_run" in
  // both the close answer and the result message.
  run refine_notRunNestedTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TNotRunNested(0))
    .expect(Safe and status(0)=="not_run").then(TClose(0)).then(TCloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"not_run"}])
    .then(TParentEnd(0,true)).then(TModelAuthorize(1)).then(TModelCurrent(1,2)).then(TPair)
    .expect(Safe and n.results.get(0)==[{call:0,end:"not_run"}])
  // A model call that did not run after dispatch has the end "not_run" and
  // the round pairs.
  run refine_notRunParentTest = tFirstRuns(false,false).then(TNotRunParent(0))
    .expect(Safe and tool(0).status=="not_run").then(TModelAuthorize(1)).then(TModelCurrent(1,2)).then(TPair)
    .expect(Safe and round.phase=="ready")
  // A nested call reserved before Close can get "not_run" when the parent
  // family ends before tool entry.
  run refine_notRunAfterCloseTest = tFirstRuns(false,false).then(TNest(0,false)).then(tStarted(0)).then(TClose(0))
    .then(TNotRunNested(0)).then(TCloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"not_run"}])
    .then(TParentEnd(0,true)).then(TModelAuthorize(1)).then(TModelCurrent(1,2)).then(TPair)
    .expect(Safe and n.results.get(0)==[{call:0,end:"not_run"}])
}
