// Sampling refinement only; every action delegates to context.qnt.
module context_trace {
  import runtime_types.* from "./types"
  import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).* from "./context"
  type Picks={unread:bool,request:Request,cut:int,kind:int,summary:int,start:int,continueOnFailure:bool,withTools:bool,record:Summary}
  pure val PICKS:Picks={unread:false,request:EMPTY_REQUEST,cut:0,kind:0,summary:1,start:0,continueOnFailure:false,withTools:false,record:{ticket:NO_TICKET,start:0,cut:0,summary:0}}
  var taken:{tag:str,value:Picks}
  action mark(tag:str,value:Picks):bool=taken'={tag:tag,value:value}
  action traceInitWith(unread:bool):bool=all {initWith(unread),mark("traceInit",PICKS.with("unread",unread))}
  action traceInit={nondet unread=Bool.oneOf();traceInitWith(unread)}
  action TAdmit=all {Admit,mark("TAdmit",PICKS)}
  action TCancel=all {Cancel,mark("TCancel",PICKS)}
  action TPrepare=all {Prepare,mark("TPrepare",PICKS)}
  action TContextAnswer(request:Request,cut:int,kind:int,summary:int,start:int):bool=all {ContextAnswer(request,cut,kind,summary,start),mark("TContextAnswer",PICKS.with("request",request).with("cut",cut).with("kind",kind).with("summary",summary).with("start",start))}
  action TPreparationFailure(request:Request,continueOnFailure:bool):bool=all {PreparationFailure(request,continueOnFailure),mark("TPreparationFailure",PICKS.with("request",request).with("continueOnFailure",continueOnFailure))}
  action TModel=all {Model,mark("TModel",PICKS)}
  action TModelAnswer(withTools:bool):bool=all {ModelAnswer(withTools),mark("TModelAnswer",PICKS.with("withTools",withTools))}
  action TOverflow=all {Overflow,mark("TOverflow",PICKS)}
  action TCrash=all {Crash,mark("TCrash",PICKS)}
  action TFinish=all {Finish,mark("TFinish",PICKS)}
  action TCloseCancelled=all {CloseCancelled,mark("TCloseCancelled",PICKS)}
  action TPersist(record:Summary):bool=all {Persist(record),mark("TPersist",PICKS.with("record",record))}
  action TIdle=all {Idle,mark("TIdle",PICKS)}
  action progress(choice:int):bool =
    if(g.summaries.exclude(persisted).size()>0) {nondet record=g.summaries.exclude(persisted).oneOf();TPersist(record)}
    else if(k.phase=="preparing")
      if(choice==0) TPreparationFailure(k.active,true)
      else if(choice<3) TContextAnswer(k.active,k.view.cut,NONE,1,k.active.start)
      else {
        nondet cut=0.to(k.frontier).filter(c=>c>=k.view.cut and safeCut(k.transcript,c)).oneOf()
        TContextAnswer(k.active,cut,if(choice<5) REQUEST_ONLY else COMPACTED,1,k.active.start)
      }
    else if(k.cancelled and Set("ready","finishing").contains(k.phase)) TCloseCancelled
    else if(k.phase=="model") (if(choice==0 or k.transcript.length()>=6) TOverflow else TModelAnswer(choice<4))
    else if(k.cancelled) TIdle
    else if(k.phase=="finishing" and (not(k.accepted) or k.applied)) TFinish
    else if(k.operation>=5) TIdle
    else if(Set("ready","finishing").contains(k.phase) and k.prepared) TModel
    else if(Set("ready","tools","finishing").contains(k.phase)) TPrepare
    else TIdle
  action traceStep={
    nondet bias=0.to(9).oneOf()
    nondet choice=0.to(9).oneOf()
    if(bias<8) progress(choice) else {
    nondet withTools=Bool.oneOf()
    nondet request=g.requests.union(Set(EMPTY_REQUEST)).oneOf()
    nondet cut=0.to(7).oneOf()
    nondet start=0.to(7).oneOf()
    nondet continueOnFailure=Bool.oneOf()
    nondet kind=Set(NONE,COMPACTED,REQUEST_ONLY).oneOf()
    nondet summary=Set(1,2).oneOf()
    nondet record=g.summaries.union(Set(PICKS.record)).oneOf()
    any {TAdmit,TCancel,TPrepare,TContextAnswer(request,cut,kind,summary,start),TPreparationFailure(request,continueOnFailure),TModel,TModelAnswer(withTools),TFinish,TOverflow,TCrash,TCloseCancelled,TPersist(record),TIdle}
    }
  }
  val traceSafe=Safe
  run refine_staleAnswerTest=traceInitWith(false).then(TPrepare).then(TCrash).then(TPrepare).then(TContextAnswer(FIRST,1,COMPACTED,1,0)).expect(CurrentContextAnswer==not(false))
  run refine_unreadCutTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,4,COMPACTED,1,0)).expect(ProtectedFrontier==not(false))
  run refine_pairCutTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,2,COMPACTED,1,0)).expect(CompleteToolGroups==not(false))
  run refine_admittedDuringPreparationTest=traceInitWith(false).then(TPrepare).then(TAdmit).then(TContextAnswer(FIRST,1,COMPACTED,1,0)).then(TModel)
    .expect(k.applied and g.contexts[0]==[PINNED,SUMMARY,CALL,RESULT,ASSISTANT,CONTROL] and ControlConservation)
  run refine_fallbackRestartTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,3,REQUEST_ONLY,1,0)).then(TCrash).expect(k.view==EMPTY_VIEW and FallbackExpires)
  run refine_overflowRestartTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,0,NONE,1,0)).then(TModel).then(TOverflow).then(TPrepare).then(TCrash).then(TPrepare)
    .expect(OverflowBound==not(false) and (k.phase=="budget")==not(false))
  run refine_cancelledPreparationTest=traceInitWith(false).then(TPrepare).then(TCancel).then(TPreparationFailure(FIRST,false)).then(TCloseCancelled).expect(k.phase=="closed")
  run refine_committedSummaryTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,1,COMPACTED,1,0)).then(TPersist({ticket:FIRST.ticket,start:0,cut:1,summary:1}))
    .expect(persisted.size()==1 and PersistedSummaryCommitted)
  run refine_fallbackOneRequestTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,3,REQUEST_ONLY,1,0)).then(TModel)
    .expect(FallbackExpires==not(false) and (k.view==EMPTY_VIEW)==not(false))

  run refine_summaryGapTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,3,REQUEST_ONLY,1,0)).then(TModel).then(TModelAnswer(false)).then(TAdmit).then(TPrepare)
    .then(TContextAnswer(AFTER_FALLBACK,3,COMPACTED,1,3)).expect(NoSummaryGap==not(false))
  run refine_failureUsesDurableTest=traceInitWith(false).then(TPrepare).then(TPreparationFailure(FIRST,true)).then(TModel).expect(k.modelContext==[PINNED,PLAIN,CALL,RESULT,ASSISTANT])
  run refine_failureIsFatalTest=traceInitWith(false).then(TPrepare).then(TPreparationFailure(FIRST,false)).expect(k.phase=="failed")
  run refine_oldFailureTest=traceInitWith(false).then(TPrepare).then(TCrash).then(TPrepare).then(TPreparationFailure(FIRST,false)).expect(CurrentContextAnswer==not(false))
  run refine_unreadToolResultTest=traceInitWith(true).then(TPrepare).then(TContextAnswer(FIRST.with("frontier",2),3,COMPACTED,1,0)).expect(k.phase=="preparing" and k.frontier==2 and k.view.cut==0)

  run refine_controlInLaterRequestTest=traceInitWith(false).then(TPrepare).then(TPreparationFailure(FIRST,true)).then(TModel).then(TModelAnswer(false))
    .then(TAdmit).then(TPrepare).then(TPreparationFailure(LATER_REQUEST,true)).then(TModel).expect(ControlConservation and k.applied)

  run refine_toolRoundPreparationTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,0,NONE,1,0)).then(TModel).then(TModelAnswer(true)).then(TPrepare)
    .expect(k.phase=="preparing" and k.transcript==INITIAL.concat([CALL,RESULT]) and k.frontier==4 and k.active.length==6)
  run refine_completedModelTest=traceInitWith(false).then(TPrepare).then(TContextAnswer(FIRST,0,NONE,1,0)).then(TModel).then(TModelAnswer(false)).then(TFinish).expect(k.phase=="completed")

  run refine_preparationRestartTest=traceInitWith(false).then(TPrepare).then(TCrash).then(TPrepare).then(TCrash).then(TPrepare).then(TCrash).then(TPrepare)
    .expect(PreparationBound==not(false) and (k.phase=="budget")==not(false))

  run refine_droppedControlTest=traceInitWith(false).then(TAdmit).then(TPrepare).then(TContextAnswer(FIRST,0,NONE,1,0)).then(TModel)
    .expect(ControlConservation==not(false))

}
