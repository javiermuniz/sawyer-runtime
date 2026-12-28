// Sampling refinement only: each labeled action calls the broad protocol once.
// The weights favor a step that makes progress: both model calls run, then
// their nested calls, with a change of the list between them. Each control,
// each restart and each stale answer of the broad protocol stays possible.
//
// The replay on the real kernel and the real controller lists is
// `crates/host/src/controller/tool_lists_trace.rs`.
module tool_list_trace {
  import runtime_types.* from "./types"
  import tool_list_protocol(FAULT="none").* from "./tool_list"
  // `i` is a model call or the slot of a nested call. `offer` is an offer for
  // a nested call, and `model` is an offer for a model call. `name` and
  // `second` are tool names. `first` is the first list.
  type Taken = {first:int,exclusive0:bool,exclusive1:bool,i:int,flag:bool,name:str,second:str,
    offer:{call:int,policy:int,epoch:int,ticket:Ticket},
    model:{call:int,payload:int,scope:int,policy:int,epoch:int,ticket:Ticket},answer_kind:int}
  var taken:{tag:str,value:Taken}
  pure val NONE:Taken = {first:0,exclusive0:false,exclusive1:false,i:0,flag:false,name:"",second:"",
    offer:NO_OFFER,model:NO_MODEL_OFFER,answer_kind:0}
  action mark(tag:str,value:Taken):bool = taken'={tag:tag,value:value}
  action at(tag:str,i:int,flag:bool):bool = mark(tag,NONE.with("i",i).with("flag",flag))
  action traceInitWith(first:int,a:bool,b:bool):bool = all {initWith(first,a,b),
    mark("init",NONE.with("first",first).with("exclusive0",a).with("exclusive1",b))}
  action traceInit = {nondet first=Set(0,1).oneOf(); nondet a=0.to(4).oneOf(); nondet b=0.to(4).oneOf(); traceInitWith(first,a==0,b==0)}
  action TResponse(tools:bool,a:str,b:str):bool = all {Response(tools,a,b),
    mark("Response",NONE.with("flag",tools).with("name",a).with("second",b))}
  action TModelAuthorize(p:int):bool = all {ModelAuthorize(p),at("ModelAuthorize",p,false)}
  action TModelAnswer(g:{call:int,payload:int,scope:int,policy:int,epoch:int,ticket:Ticket},kind:int):bool =
    all {ModelAnswer(g,kind),mark("ModelAnswer",NONE.with("model",g).with("answer_kind",kind))}
  action TModelCurrent(p:int,kind:int):bool = {
    nondet g=round.offers.filter(g=>g.call==p and g.ticket==tool(p).auth).oneOf()
    TModelAnswer(g,kind)
  }
  action TModelReserve(p:int):bool = all {ModelReserve(p),at("ModelReserve",p,false)}
  action TBegin(p:int):bool = all {Begin(p),at("Begin",p,false)}
  action TNest(p:int,exclusive:bool,name:str):bool = all {Nest(p,exclusive,name),
    mark("Nest",NONE.with("i",p).with("flag",exclusive).with("name",name))}
  action TAuthorize(c:int):bool = all {Authorize(c),at("Authorize",c,false)}
  action TAnswer(g:{call:int,policy:int,epoch:int,ticket:Ticket},kind:int):bool =
    all {Answer(g,kind),mark("Answer",NONE.with("offer",g).with("answer_kind",kind))}
  action TCurrent(c:int,kind:int):bool = {
    nondet g=nested.offers.filter(g=>g.call==c and g.ticket==child(c).auth).oneOf()
    TAnswer(g,kind)
  }
  action TReserve(c:int):bool = all {Reserve(c),at("Reserve",c,false)}
  action TBeginNested(c:int):bool = all {BeginNested(c),at("BeginNested",c,false)}
  action TComplete(c:int,known:bool):bool = all {Complete(c,known),at("Complete",c,known)}
  action TSeal(p:int):bool = all {Seal(p),at("Seal",p,false)}
  action TClose(p:int):bool = all {Close(p),at("Close",p,false)}
  action TToolEnds(p:int):bool = all {ToolEnds(p),at("ToolEnds",p,false)}
  action TParentEnd(p:int,known:bool):bool = all {ParentEnd(p,known),at("ParentEnd",p,known)}
  action TReconcile(p:int):bool = all {Reconcile(p),at("Reconcile",p,false)}
  action TReconcileNested(c:int):bool = all {ReconcileNested(c),at("ReconcileNested",c,false)}
  action TChange = all {Change,at("Change",0,false)}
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
    nondet a=NAMES.oneOf()
    nondet b=NAMES.oneOf()
    val kind=if(choice<30) 0 else if(choice<35) 1 else 2
    if(round.phase=="model") any {TResponse(choice<38,a,b),all {choice<4,TChange}}
    else if(round.pauseAccepted and not(round.cancelled)) TResume
    else any {
      all {tool(p).status=="pending",TModelAuthorize(p)},
      all {Set("authorizing","waiting").contains(tool(p).status),TModelCurrent(p,if(choice<36) 0 else kind)},
      all {tool(p).status=="prepared",TModelReserve(p)},
      all {runs(p),TBegin(p)},
      all {runs(p),choice<30,TNest(p,choice<4,a)},
      all {status(c)=="pending",TAuthorize(c)},
      all {Set("authorizing","waiting").contains(status(c)),TCurrent(c,kind)},
      all {status(c)=="prepared",TReserve(c)},
      all {status(c)=="running",TBeginNested(c)},
      all {status(c)=="running",TComplete(c,choice<32)},
      all {choice<2,runs(p),TClose(p)},
      all {choice<2,runs(p),TSeal(p)},
      all {choice==2,runs(p),TToolEnds(p)},
      all {choice>=2 and choice<6,runs(p),TParentEnd(p,choice<5)},
      all {choice==6,TSuppress},
      all {choice==7,TPair},
      all {choice==8,TNextModel},
      all {choice<12,TReconcile(p)},
      // The host changes the list while calls wait and while tools run.
      all {choice>=12 and choice<20,TChange},
      all {status(c)=="uncertain",not(runs(child(c).parent)),TReconcileNested(c)},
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
    nondet a=NAMES.oneOf()
    nondet b=NAMES.oneOf()
    nondet offer=nested.offers.union(Set(NO_OFFER)).oneOf()
    nondet model=round.offers.union(Set(NO_MODEL_OFFER)).oneOf()
    nondet kind=Set(0,1,2).oneOf()
    if(bias<8) progress
    else any {TNest(p,flag,a),TAuthorize(c),TAnswer(offer,kind),TChange,TReserve(c),TBeginNested(c),TSuppress,TSchedule,
      TComplete(c,flag),TParentEnd(p,flag),TReconcile(p),TReconcileNested(c),TModelAuthorize(p),TModelAnswer(model,kind),
      TModelReserve(p),TBegin(p),TResponse(flag,a,b),TPause,TResume,TFollowUp,TPair,TNextModel,TIdle,
      all {rare<3,TSeal(p)},all {rare<3,TClose(p)},all {rare<3,TToolEnds(p)},all {rare<3,TSteer},all {rare<2,TCancel},all {rare==0,TRestart}}
  }
  action tCalled(first:int,a:str,b:str):bool = traceInitWith(first,false,false).then(TResponse(true,a,b))
  action tGranted(p:int):bool = TModelAuthorize(p).then(TModelCurrent(p,0))
  action tBegun(p:int):bool = tGranted(p).then(TModelReserve(p)).then(TBegin(p))
  action tKidGranted(c:int):bool = TAuthorize(c).then(TCurrent(c,0))
  action tKidBegun(c:int):bool = tKidGranted(c).then(TReserve(c)).then(TBeginNested(c))
  // The sealed call gets a known "not_run" receipt. Its exclusive reservation ends.
  run refine_sealReservedTest = tCalled(0,"kept","kept").then(tBegun(0)).then(TNest(0,true,"kept"))
    .then(tKidGranted(0)).then(TReserve(0)).then(TSeal(0)).then(TBeginNested(0))
    .expect(Safe and l.kidsUnrun==Set(0) and l.kidsUnrunCauses.get(0)=="parent_sealed")
    .then(TComplete(0,true)).then(TParentEnd(0,true)).then(tBegun(1))
    .expect(Safe and status(0)=="not_run" and l.begun.contains(1))
  // The first tool runs before the seal. Approval for its sibling comes
  // later. The second parent can still start a tool.
  run refine_sealApprovalTest = tCalled(0,"kept","kept").then(tBegun(0)).then(tBegun(1))
    .then(TNest(0,false,"kept")).then(tKidBegun(0)).then(TNest(0,false,"kept")).then(TAuthorize(1))
    .then(TSeal(0)).then(TCurrent(1,0)).then(TReserve(1)).then(TBeginNested(1))
    .expect(Safe and l.kidsUnrun==Set(1) and status(0)=="running").then(TComplete(1,true))
    .then(TNest(1,false,"kept")).then(tKidBegun(2)).then(TComplete(0,true)).then(TClose(0))
    .expect(Safe and l.kidsBegun==Set(0,2) and status(2)=="running")
  // The reduced list from the start: a refusal for each cause, and the
  // implementation of that list.
  run refine_reducedTest = tCalled(1,"wrong","removed").then(tGranted(0)).then(tGranted(1))
    .expect(Safe and l.answers[0].cause=="unknown" and lastAnswer.cause=="withheld" and canPair)
    .then(TPair).then(TNextModel).expect(Safe and lastRequest=={version:0,tools:1,text:1})
  // The reduced list starts while a call waits with a grant and a tool runs.
  run refine_queuedTest = tCalled(0,"kept","removed").then(tBegun(0)).then(tGranted(1)).then(TChange)
    .expect(Safe and runs(0) and tool(1).status=="pending").then(tGranted(1))
    .expect(Safe and tool(1).status=="suppressed" and lastAnswer.cause=="withheld")
    .then(TParentEnd(0,true)).then(TPair).then(TNextModel).expect(Safe and lastRequest=={version:1,tools:1,text:1})
  // The complete list starts while a call waits.
  run refine_returnedTest = tCalled(1,"kept","removed").then(tBegun(0)).then(TChange).then(tBegun(1))
    .expect(Safe and lastStart=={nested:false,call:1,name:"removed",impl:1,checked:1})
  // A change between the dispatch reservation and the start of the tool.
  // The tool does not start, and the call gets the result "not run". A
  // nested call after the change gets the implementation of the new list.
  run refine_swappedTest = tCalled(0,"swapped","kept").then(tGranted(0)).then(TModelReserve(0)).then(TChange)
    .then(TBegin(0)).expect(Safe and l.starts.length()==0 and l.unrun==Set(0) and l.unrunCauses.get(0)=="list_changed")
    .then(TParentEnd(0,true)).expect(Safe and tool(0).status=="not_run")
    .then(tBegun(1)).then(TNest(1,false,"swapped")).then(tKidBegun(0))
    .expect(Safe and lastStart=={nested:true,call:0,name:"swapped",impl:2,checked:2})
  // The same order for a tool that the reduced list does not have. The
  // round pairs, and the next model request has the new list.
  run refine_reservedTest = tCalled(0,"removed","kept").then(tGranted(0)).then(TModelReserve(0)).then(TChange)
    .then(TBegin(0)).expect(Safe and l.starts.length()==0 and l.unrun==Set(0) and l.unrunCauses.get(0)=="list_changed")
    .then(TParentEnd(0,true)).then(tBegun(1)).then(TParentEnd(1,true)).expect(Safe and canPair)
    .then(TPair).then(TNextModel).expect(Safe and lastRequest=={version:1,tools:1,text:1})
  // A steer between the dispatch reservation and the start of the tool.
  run refine_steeredTest = tCalled(0,"kept","kept").then(tGranted(0)).then(TModelReserve(0)).then(TSteer)
    .then(TBegin(0)).expect(Safe and l.starts.length()==0 and l.unrun==Set(0) and l.unrunCauses.get(0)=="interrupted")
    .then(TParentEnd(0,true)).expect(Safe and tool(0).status=="not_run")
  // A change between the dispatch reservation and the start of a nested
  // call. The script gets the result "not run" for that call.
  run refine_scriptReservedTest = tCalled(0,"kept","kept").then(tBegun(0)).then(TNest(0,false,"swapped")).then(tKidGranted(0))
    .then(TReserve(0)).then(TChange).then(TBeginNested(0)).expect(Safe and l.starts.length()==1 and l.kidsUnrun==Set(0) and l.kidsUnrunCauses.get(0)=="list_changed")
    .then(TComplete(0,true)).then(TParentEnd(0,true)).expect(Safe and status(0)=="not_run" and tool(0).status=="done")
  // A script: nested calls before and after a change.
  run refine_scriptTest = tCalled(0,"kept","kept").then(tBegun(0)).then(TNest(0,false,"removed")).then(tKidGranted(0))
    .then(TChange).expect(Safe and status(0)=="pending").then(tKidGranted(0))
    .expect(Safe and status(0)=="suppressed" and lastAnswer.cause=="withheld")
    .then(TNest(0,false,"swapped")).then(tKidBegun(1)).expect(Safe and lastStart.impl==2)
    .then(TComplete(1,true)).then(TParentEnd(0,true)).expect(Safe and tool(0).status=="done")
  // An exclusive nested call that waits for a call that works, at a change
  // of the list. The change returns it to authorization. The reduced list
  // withholds its tool, so the controller refuses it.
  action tWaiting(name:str):bool = tCalled(0,"kept","kept").then(tBegun(0)).then(tBegun(1))
    .then(TNest(0,true,name)).then(tKidGranted(0))
  run refine_waitingWithheldTest = tWaiting("removed").then(TReserve(0)).expect(Safe and status(0)=="prepared")
    .then(TChange).expect(Safe and status(0)=="pending").then(tKidGranted(0))
    .expect(Safe and status(0)=="suppressed" and lastAnswer.cause=="withheld")
    .then(TParentEnd(1,true)).then(TParentEnd(0,true)).expect(Safe and tool(0).status=="done")
  // The new list has the tool. The call gets a new grant and waits again.
  // It starts after the end of the second call, with the new implementation.
  run refine_waitingSwappedTest = tWaiting("swapped").then(TChange).then(tKidGranted(0)).then(TReserve(0))
    .expect(Safe and status(0)=="prepared").then(TParentEnd(1,true)).then(TReserve(0)).then(TBeginNested(0))
    .expect(Safe and lastStart=={nested:true,call:0,name:"swapped",impl:2,checked:2})
    .then(TComplete(0,true)).then(TParentEnd(0,true)).expect(Safe and status(0)=="done" and tool(0).status=="done")
  // A nested call with a dispatch reservation runs to its end with its tool.
  run refine_scriptRunsOnTest = tCalled(0,"kept","kept").then(tBegun(0)).then(TNest(0,false,"removed")).then(tKidBegun(0))
    .then(TChange).expect(Safe and status(0)=="running").then(TComplete(0,true)).then(TParentEnd(0,true))
    .expect(Safe and status(0)=="done" and tool(0).status=="done")
  // An answer of the user from before a change, and an answer to the old
  // offer after it.
  run refine_answeredTest = tCalled(0,"kept","swapped").then(tBegun(0)).then(TModelAuthorize(1)).then(TModelCurrent(1,1))
    .then(TChange).expect(Safe and tool(1).status=="pending")
    .then({nondet g=round.offers.filter(g=>g.call==1).oneOf(); TModelAnswer(g,0)})
    .expect(Safe and tool(1).status=="pending").then(tBegun(1))
    .expect(Safe and lastStart=={nested:false,call:1,name:"swapped",impl:2,checked:2})
  // Two changes in one run.
  run refine_thereAndBackTest = tCalled(0,"kept","removed").then(tBegun(0)).then(TNest(0,false,"removed")).then(tGranted(1))
    .then(TChange).then(tKidGranted(0)).expect(Safe and status(0)=="suppressed").then(TModelAuthorize(1)).then(TChange)
    .expect(Safe and tool(1).status=="pending" and l.version==2).then(TNest(0,false,"removed")).then(tKidBegun(1))
    .then(tBegun(1)).expect(Safe and lastStart=={nested:false,call:1,name:"removed",impl:1,checked:1})
    .then(TComplete(1,true)).then(TParentEnd(0,true)).then(TParentEnd(1,true)).then(TPair).then(TNextModel)
    .expect(Safe and lastRequest=={version:2,tools:0,text:0})
  // A restart after a change: the new owner has the list of the change.
  run refine_restartTest = tCalled(0,"removed","kept").then(TChange).then(TRestart).then(tGranted(0))
    .expect(Safe and tool(0).status=="suppressed" and lastAnswer.cause=="withheld")
    .then(tBegun(1)).expect(Safe and lastStart.impl==1)
  // A change while the model answers. Its calls go through the new list.
  run refine_requestTest = traceInitWith(0,false,false).then(TChange).then(TResponse(true,"removed","swapped"))
    .then(tGranted(0)).expect(Safe and tool(0).status=="suppressed").then(tBegun(1))
    .expect(Safe and lastStart=={nested:false,call:1,name:"swapped",impl:2,checked:2})
}
