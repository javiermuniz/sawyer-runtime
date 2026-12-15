// Executable sampling refinement of effects.qnt. Every transition delegates
// unchanged to the broad protocol. Labels make fixed exports replayable.
module effects_trace_protocol {
  const PROJECT_OBSERVATIONS: bool
  import runtime_types.* from "./types"
  import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=PROJECT_OBSERVATIONS,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* from "./effects"
  var taken:{tag:str,value:{reset:bool,modelTicket:Ticket,resolutionTicket:Ticket,transient:bool}}
  action mark(tag:str,ticket:Ticket,flag:bool):bool = taken'={tag:tag,value:{reset:flag,modelTicket:ticket,resolutionTicket:ticket,transient:flag}}
  action traceInitWith(reset:bool):bool = all {initWith(reset),mark("init",NO_TICKET,reset)}
  action traceInit = {nondet reset=Set(false,true).oneOf(); traceInitWith(reset)}
  action TPause = all {Pause,mark("Pause",NO_TICKET,false)}
  action TResume = all {Resume,mark("Resume",NO_TICKET,false)}
  action TSteer = all {Steer,mark("Steer",NO_TICKET,false)}
  action TObservation = all {Observation,mark("Observation",NO_TICKET,false)}
  action TModelIntent = all {ModelIntent,mark("ModelIntent",NO_TICKET,false)}
  action TModelDispatch = all {ModelDispatch,mark("ModelDispatch",NO_TICKET,false)}
  action TPartial = all {Partial,mark("Partial",NO_TICKET,false)}
  action TSettle = all {Settle,mark("Settle",NO_TICKET,false)}
  action TReserve = all {Reserve,mark("Reserve",NO_TICKET,false)}
  action TExecute = all {Execute,mark("Execute",NO_TICKET,false)}
  action TExternalComplete = all {ExternalComplete,mark("ExternalComplete",NO_TICKET,false)}
  action TToolUnknown = all {ToolUnknown,mark("ToolUnknown",NO_TICKET,false)}
  action TCrash = all {Crash,mark("Crash",NO_TICKET,false)}
  action TCancel = all {Cancel,mark("Cancel",NO_TICKET,false)}
  action TCloseCancelled = all {CloseCancelled,mark("CloseCancelled",NO_TICKET,false)}
  action TMailSuccessor = all {MailSuccessor,mark("MailSuccessor",NO_TICKET,false)}
  action TFinish = all {Finish,mark("Finish",NO_TICKET,false)}
  action TIdle = all {Idle,mark("Idle",NO_TICKET,false)}
  action TModelAnswer(ticket:Ticket):bool = all {ModelAnswer(ticket),mark("ModelAnswer",ticket,false)}
  action THostResolve(ticket:Ticket):bool = all {HostResolve(ticket),mark("HostResolve",ticket,false)}
  action TStreamResolved(ticket:Ticket):bool = all {StreamResolved(ticket),mark("StreamResolved",ticket,false)}
  action TToolAnswer(ticket:Ticket):bool = all {ToolAnswer(ticket),mark("ToolAnswer",ticket,false)}
  action TReconcile(ticket:Ticket):bool = all {Reconcile(ticket),mark("Reconcile",ticket,false)}
  action TModelFailure(ticket:Ticket,transient:bool):bool = all {ModelFailure(ticket,transient),mark("ModelFailure",ticket,transient)}
  // Favor actual progress, while retaining every crash/control/callback action.
  action progress(choice:int):bool =
    if(k.phase=="resolving") (if(w.resolved.contains(k.active)) TStreamResolved(k.active) else THostResolve(k.active))
    else if(k.phase=="failed") TSettle
    else if(k.phase=="model")
      if(not(w.wire.contains(k.active))) TModelDispatch
      else if(k.cancelled or choice<2) TModelFailure(k.active,true)
      else if(choice<4 and not(w.visible.contains(k.active))) TPartial
      else TModelAnswer(k.active)
    else if(canCloseCancelled) TCloseCancelled
    else if(k.paused and not(k.closed)) TResume
    else if(k.tool=="uncertain")
      if(w.done.contains(k.execution) or not(w.started.contains(k.execution))) TReconcile(k.execution)
      else TExternalComplete
    else if(k.closed) TIdle
    else if(k.tool=="reserved")
      if(not(w.started.contains(k.execution))) TExecute
      else if(not(w.done.contains(k.execution))) TExternalComplete
      else TToolAnswer(k.execution)
    else if(k.phase=="tools" and not(steerPending)) TReserve
    else if(k.phase=="finishing" and not(steerPending) and not(PROJECT_OBSERVATIONS and observationPending)) TFinish
    else TModelIntent
  action traceStep = {
    nondet bias=0.to(9).oneOf()
    nondet choice=0.to(9).oneOf()
    nondet transient=Set(false,true).oneOf()
    nondet modelTicket=w.wire.union(Set(NO_TICKET)).oneOf()
    nondet resolutionTicket=g.intents.indices().map(n=>g.intents[n]).filter(i=>i.kind=="resolution").map(i=>i.ticket).union(Set(NO_TICKET)).oneOf()
    if(bias<8) progress(choice)
    else any {TPause,TResume,TSteer,TObservation,TModelIntent,TModelDispatch,TPartial,TModelFailure(modelTicket,transient),
      THostResolve(resolutionTicket),TStreamResolved(resolutionTicket),TSettle,TModelAnswer(modelTicket),TReserve,TExecute,TExternalComplete,
      TToolAnswer(k.execution),TToolUnknown,TCrash,TReconcile(k.execution),TCancel,TCloseCancelled,TMailSuccessor,TFinish}
  }
  // Two existing logical actions refine one Rust commit. The Rust driver
  // captures the real intermediate candidate inside complete_and_advance;
  // no actor or durable acknowledgment is allowed between each marked pair.
  run refine_composedCycleTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch)
    .then(TModelAnswer(FIRST)).then(TReserve).then(TExecute).then(TExternalComplete)
    .then(TToolAnswer(SECOND)).then(TModelIntent).then(TModelDispatch)
    .then(TModelAnswer({owner:1,runId:1,operation:3})).then(TFinish).expect(Safe)
  run refine_observationDeferredTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation)
    .then(TPause).then(TSettle).then(TResume).then(TModelIntent).expect(Safe and k.observationApplied==PROJECT_OBSERVATIONS)
  run refine_observationSteerTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation)
    .then(TSteer).then(TSettle).expect(Safe and k.observationApplied)
  run refine_observationAfterAnswerTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation).then(TSettle)
    .then(TModelDispatch).then(TModelAnswer({owner:1,runId:1,operation:3})).then(TReserve).then(TExecute).then(TExternalComplete)
    .then(TToolAnswer({owner:1,runId:1,operation:4})).then(TModelIntent).expect(Safe and k.observationApplied)
  run refine_observationCancelTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation).then(TCancel).then(TSettle)
    .expect(Safe and k.closed and not(k.observationApplied))
  run refine_uncertainReconcileTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TModelAnswer(FIRST))
    .then(TReserve).then(TExecute).then(TCrash).then(TExternalComplete).then(TReconcile(SECOND))
    .then(TModelIntent).then(TModelDispatch).then(TModelAnswer({owner:2,runId:1,operation:3})).then(TFinish).expect(Safe and k.closed)
  run refine_cancelUnknownTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TModelAnswer(FIRST))
    .then(TReserve).then(TExecute).then(TCrash).then(TCancel).then(TCloseCancelled).then(TExternalComplete).then(TReconcile(SECOND))
    .expect(Safe and k.closed and g.reconciled)
  run refine_liveUnknownLateAnswerTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TModelAnswer(FIRST))
    .then(TReserve).then(TExecute).then(TCancel).then(TToolUnknown).then(TCloseCancelled).then(TExternalComplete).then(TToolAnswer(SECOND))
    .expect(Safe and k.closed and k.tool=="uncertain" and k.owner==1 and not(g.reconciled))
  run refine_unknownBeforeDispatchTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TModelAnswer(FIRST))
    .then(TReserve).then(TToolUnknown)
    .expect(Safe and not(canExecute) and w.dispatches==[] and k.owner==1)
  run refine_staleAnswerTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TCrash)
    .then(TModelIntent).then(TModelAnswer(FIRST)).expect(Safe and k.phase=="model")
  run refine_steerResetCapableTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TPartial).then(TSteer)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TSettle)
    .expect(Safe and g.preserved.contains(FIRST))
  run refine_steerKeepCrashTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TPartial).then(TSteer)
    .then(TModelFailure(FIRST,true)).then(TCrash).then(TSettle).then(THostResolve(SECOND)).then(THostResolve(REPLACEMENT))
    .then(TStreamResolved(REPLACEMENT)).then(TSettle).expect(Safe and g.preserved.contains(FIRST))
  run refine_lateSteerResetChoiceTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(TSteer).then(TCrash).then(TSettle)
    .then(THostResolve(SECOND)).then(THostResolve(REPLACEMENT)).then(TStreamResolved(REPLACEMENT)).then(TSettle)
    .expect(Safe and not(g.preserved.contains(FIRST)))
  run refine_observationKeepsResetTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TPartial).then(TObservation)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TSettle)
    .expect(Safe and not(g.preserved.contains(FIRST)) and not(k.observationApplied))
  run refine_resetRetryTest = traceInitWith(true).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TSettle).expect(Safe)
  run refine_mailReadyTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation)
    .then(TPause).then(TSettle).then(TResume).then(TModelIntent).expect(Safe and k.observationApplied==PROJECT_OBSERVATIONS)
  run refine_mailRetryFrozenTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,true)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation).then(TSettle)
    .expect(Safe and not(k.observationApplied) and k.slot==FIRST)
  run refine_mailFinishingTest = traceInitWith(false).then(TModelIntent).then(TModelDispatch).then(TPartial)
    .then(TModelFailure(FIRST,false)).then(THostResolve(SECOND)).then(TStreamResolved(SECOND)).then(TObservation).then(TSettle)
    .then(if(PROJECT_OBSERVATIONS) TMailSuccessor else TIdle).then(if(PROJECT_OBSERVATIONS) TModelIntent else TIdle)
    .expect(Safe and k.observationApplied==PROJECT_OBSERVATIONS and (not(PROJECT_OBSERVATIONS) or k.runId==2))

  val traceSafe = Safe
}

module effects_trace { import effects_trace_protocol(PROJECT_OBSERVATIONS=false).*
}
