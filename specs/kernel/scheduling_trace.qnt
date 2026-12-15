// Sampling refinement only: each labeled action calls the broad protocol once.
// Favor useful progress without removing the broad fault/control transitions.
module scheduling_trace {
  import runtime_types.* from "./types"
  import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* from "./scheduling"
  var taken:{tag:str,value:{exclusive0:bool,exclusive1:bool,tools:bool,i:int,offer:Grant,answer_kind:int}}
  action mark(tag:str,i:int,offer:Grant,kind:int,a:bool,b:bool):bool =
    taken'={tag:tag,value:{exclusive0:a,exclusive1:b,tools:a,i:i,offer:offer,answer_kind:kind}}
  action traceInitWith(a:bool,b:bool):bool = all {initWith(a,b),mark("init",0,EMPTY_GRANT,0,a,b)}
  action traceInit = {nondet a=0.to(3).oneOf(); nondet b=0.to(3).oneOf(); traceInitWith(a==0,b==0)}
  action TSteer = all {Steer,mark("Steer",0,EMPTY_GRANT,0,false,false)}
  action TFollowUp = all {FollowUp,mark("FollowUp",0,EMPTY_GRANT,0,false,false)}
  action TPause = all {Pause,mark("Pause",0,EMPTY_GRANT,0,false,false)}
  action TResume = all {Resume,mark("Resume",0,EMPTY_GRANT,0,false,false)}
  action TCancel = all {Cancel,mark("Cancel",0,EMPTY_GRANT,0,false,false)}
  action TPolicyChange = all {PolicyChange,mark("PolicyChange",0,EMPTY_GRANT,0,false,false)}
  action TSuppress = all {Suppress,mark("Suppress",0,EMPTY_GRANT,0,false,false)}
  action TRestart = all {Restart,mark("Restart",0,EMPTY_GRANT,0,false,false)}
  action TPair = all {Pair,mark("Pair",0,EMPTY_GRANT,0,false,false)}
  action TNextModel = all {NextModel,mark("NextModel",0,EMPTY_GRANT,0,false,false)}
  action TRetryModel = all {RetryModel,mark("RetryModel",0,EMPTY_GRANT,0,false,false)}
  action TIdle = all {Idle,mark("Idle",0,EMPTY_GRANT,0,false,false)}
  action TAuthorize(i:int):bool = all {Authorize(i),mark("Authorize",i,EMPTY_GRANT,0,false,false)}
  action TReserve(i:int):bool = all {Reserve(i),mark("Reserve",i,EMPTY_GRANT,0,false,false)}
  action TComplete(i:int):bool = all {Complete(i),mark("Complete",i,EMPTY_GRANT,0,false,false)}
  action TLose(i:int):bool = all {Lose(i),mark("Lose",i,EMPTY_GRANT,0,false,false)}
  action TReconcile(i:int):bool = all {Reconcile(i),mark("Reconcile",i,EMPTY_GRANT,0,false,false)}
  action TResponse(tools:bool):bool = all {Response(tools),mark("Response",0,EMPTY_GRANT,0,tools,false)}
  action TAnswer(g:Grant,kind:int):bool = all {Answer(g,kind),mark("Answer",0,g,kind,false,false)}
  action TCurrent(i:int,kind:int):bool = {
    nondet g=currentOffers(i).oneOf()
    TAnswer(g,kind)
  }
  action progress = {
    nondet i=IDS.oneOf()
    nondet choice=0.to(9).oneOf()
    val kind=if(choice<8) 0 else if(choice==8) 1 else 2
    if(s.phase=="model") (if(choice==9 and s.operation<12) TRetryModel else TResponse(choice<8))
    else if(s.pauseAccepted and not(s.cancelled)) TResume
    else if(s.phase=="tools") any {
      TAuthorize(i),
      all {OFFERED.contains(s.tools.get(i).status),TCurrent(i,kind)},
      TReserve(i),TComplete(i),TReconcile(i),TSuppress,TPair,
      all {s.cancelled or s.operation>=12,TIdle}
    }
    else if(modelEnabled) TNextModel
    else TIdle
  }
  action traceStep = {
    nondet bias=0.to(9).oneOf()
    nondet cancelChance=0.to(19).oneOf()
    nondet i=IDS.oneOf()
    nondet tools=Set(true,false).oneOf()
    nondet offer=s.offers.union(Set(EMPTY_GRANT)).oneOf()
    nondet kind=Set(0,1,2).oneOf()
    if(bias<8) progress
    else any {TSteer,TFollowUp,TPause,TResume,all {cancelChance==0,TCancel},TResponse(tools),TAuthorize(i),
      TAnswer(offer,kind),TPolicyChange,TReserve(i),TSuppress,TComplete(i),TLose(i),TRestart,
      TReconcile(i),TPair,TNextModel,TRetryModel}
  }
  run refine_parallelTest = traceInitWith(false,false).then(TResponse(true))
    .then(TAuthorize(0)).then(TCurrent(0,0)).then(TReserve(0))
    .then(TAuthorize(1)).then(TCurrent(1,0)).then(TReserve(1)).expect(Safe and not(NeverParallel))
  run refine_pauseHoldTest = traceInitWith(false,false).then(TResponse(true)).then(TAuthorize(0)).then(TCurrent(0,0))
    .then(TPause).then(TResume).then(TReserve(0)).expect(Safe and not(NeverHeldGrantResumed))
  run refine_approvalOrderTest = traceInitWith(false,true).then(TResponse(true)).then(TAuthorize(0)).then(TCurrent(0,1))
    .then(TAuthorize(1)).then(TCurrent(1,0)).then(TCurrent(0,2)).then(TReserve(1)).then(TComplete(1)).then(TPair).then(TNextModel).expect(Safe)
  run refine_recoverRunningTest = traceInitWith(false,false).then(TResponse(true)).then(TAuthorize(0)).then(TCurrent(0,0)).then(TReserve(0))
    .then(TRestart).then(TReconcile(0)).then(TSteer).then(TSuppress).then(TPair).then(TNextModel).expect(Safe and s.steerApplied)
  run refine_lostResultTest = traceInitWith(false,false).then(TResponse(true)).then(TAuthorize(0)).then(TCurrent(0,0)).then(TReserve(0))
    .then(TAuthorize(1)).then(TCurrent(1,2)).then(TLose(0)).expect(Safe and s.tools.get(0).status=="uncertain")
    .then(TReconcile(0)).then(TPair).then(TNextModel).expect(Safe)
  run refine_oldAnswersTest = traceInitWith(false,false).then(TResponse(true)).then(TAuthorize(0)).then(TRestart).then(TAuthorize(0))
    .then(TAnswer(OLD_OFFER,0)).then(TAnswer(OLD_OFFER,1)).then(TAnswer(OLD_OFFER,2)).expect(Safe)
  run refine_policyTest = traceInitWith(false,false).then(TResponse(true)).then(TAuthorize(0)).then(TCurrent(0,0))
    .then(TPolicyChange).then(TAnswer(OLD_OFFER,0)).then(TAuthorize(0)).then(TCurrent(0,0)).then(TReserve(0)).expect(Safe)
  run refine_followThenSteerTest = traceInitWith(false,false).then(TResponse(false)).then(TFollowUp).then(TSteer).then(TNextModel)
    .expect(Safe and s.steerApplied and not(s.followApplied)).then(TResponse(false)).then(TNextModel).expect(Safe and s.followApplied)
  run refine_retryTest = traceInitWith(false,false).then(TRetryModel).then(TPause).then(TRetryModel).then(TResume).then(TNextModel).expect(Safe)
  run refine_cancelTest = traceInitWith(false,false).then(TResponse(true)).then(TAuthorize(0)).then(TCurrent(0,0)).then(TReserve(0))
    .then(TCancel).then(TComplete(0)).then(TSuppress).then(TPair).then(TIdle).expect(Safe)
}
