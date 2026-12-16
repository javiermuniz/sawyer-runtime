// Sampling refinement only: each labeled action calls the broad protocol once.
// The weights favor a step that makes progress: both model calls run, then
// their nested calls. Each control, each restart and each stale answer of the
// broad protocol stays possible.
module nested_trace {
  import runtime_types.* from "./types"
  import nested_protocol(SKIP_GRANT=false,RUN_DENIED=false,IGNORE_BARRIER=false,IGNORE_PAUSE=false,IGNORE_PARENT=false,KEEP_UNSTARTED=false,END_WITH_RUNNING=false,KEEP_PARENT=false,EARLY_UNKNOWN=false,IGNORE_UNKNOWN=false,WAIT_FOR_SIBLING=false,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,IGNORE_ORDER=false,PARENT_SCOPE=false,WAIT_EXCLUSIVE=false,NO_NEST_LIMIT=false,EARLY_RECONCILE=false,CLOSE_WAITS=false,ABORT_IS_DONE=false,SILENT_RECOVERY=false,RECONCILE_PARENT=false,DROP_HELD=false,ABORT_BEFORE_CLOSE=false,RECONCILE_RUNNING=false,LIST_BY_TOOL=false,LIST_FROM_LOG=false).* from "./nested"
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
  action TClose(p:int):bool = all {Close(p),at("Close",p,false)}
  action TToolEnds(p:int):bool = all {ToolEnds(p),at("ToolEnds",p,false)}
  action TParentEnd(p:int,known:bool):bool = all {ParentEnd(p,known),at("ParentEnd",p,known)}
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
      all {choice<2,runs(p),TClose(p)},
      all {choice==2,runs(p),TToolEnds(p)},
      all {choice>=2 and choice<6,runs(p),TParentEnd(p,choice<5)},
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
      TComplete(c,flag),TParentEnd(p,flag),TReconcile(p),TReconcileNested(c),TModelAuthorize(p),TModelAnswer(model,kind),
      TModelReserve(p),TResponse(flag),TPause,TResume,TFollowUp,TPair,TNextModel,TIdle,
      all {rare<3,TClose(p)},all {rare<3,TToolEnds(p)},all {rare<3,TSteer},all {rare<2,TCancel},all {rare==0,TRestart}}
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
  // An exclusive nested call: suppressed under a parallel parent, and alone
  // under an exclusive parent.
  run refine_exclusiveTest = tBothRun.then(TNest(0,true)).then(tGranted(0)).then(TReserve(0))
    .expect(Safe and status(0)=="suppressed" and NeverStarted)
  run refine_exclusiveParentTest = tFirstRuns(true,false).then(TNest(0,false)).then(TNest(0,true)).then(tStarted(0))
    .then(tStarted(1)).expect(Safe and status(1)=="prepared").then(TComplete(0,true)).then(TReserve(1))
    .expect(Safe and status(1)=="running")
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
  // A policy change returns a granted call to authorization.
  run refine_policyTest = tFirstRuns(false,false).then(TNest(0,false)).then(tGranted(0)).then(TPolicyChange)
    .then(TReserve(0)).expect(NeverStarted).then(tStarted(0)).expect(Safe and status(0)=="running")
}
