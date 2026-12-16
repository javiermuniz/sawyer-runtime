// Kernel commits, scripted outside world, and independent observations. Every
// local kernel action is one production call. Reserve imports scheduling and
// Crash imports lane recovery; world actions perform no kernel mutation.
module effects_protocol {
  import runtime_types.* from "./types"
  const CLOSE_UNCERTAIN_ON_CANCEL: bool
  const PRESERVE_INTERRUPTED: bool
  const REPLAY_ON_RESTART: bool
  const ACCEPT_UNKNOWN_ANSWER: bool // mutation: a late result overwrites uncertainty
  const ACCEPT_STALE: bool
  const SKIP_RESET: bool
  const GUESS_ABSENT: bool
  const MODEL_OVER_UNKNOWN: bool
  const BARRIER_BYPASS_RESET: bool
  const RECHOOSE_MODE: bool
  const STEER_PRESERVES: bool
  const CANCEL_PRESERVES: bool
  const DROP_SLOT: bool
  const RETRY_PROJECTS: bool
  const RESTART_RENEWS: bool
  const OBSERVATION_PROJECTS: bool // continuation-capable chat observations
  const LEAK_OBSERVATION_PROJECTION: bool // mutation: protocol projects under strict policy
  const DROP_OBSERVATION_TAIL: bool // mutation: project partial without mail group
  type Kernel = {runId:int,owner:int,operation:int,phase:str,active:Ticket,source:Ticket,
    resolved:bool,mode:str,paused:bool,slot:Ticket,transient:bool,retries:int,attempts:int,budgetBlocked:bool,tool:str,execution:Ticket,
    toolOrigin:Ticket,cancelled:bool,closed:bool,steerAccepted:bool,steerApplied:bool,
    transferred:bool,interrupted:bool,observationAccepted:bool,observationApplied:bool}
  type World = {supportsReset:bool,wire:Set[Ticket],visible:Set[Ticket],visibleTokens:Set[Ticket],
    resolved:Set[Ticket],preserved:Set[Ticket],dispatches:List[Ticket],started:Set[Ticket],done:Set[Ticket]}
  type Intent = {kind:str,ticket:Ticket,source:Ticket,mode:str}
  type Accepted = {supplied:Ticket,expected:Ticket}
  type Ghost = {intents:List[Intent],accepted:List[Accepted],failed:Set[Ticket],
    requiredKeep:Set[Ticket],observationUses:List[bool],retryVisible:List[bool],requestInterrupted:List[bool],recorded:Set[Ticket],pending:Ticket,required:Set[Ticket],attemptCounts:List[int],sinceAnswer:int,preserved:Set[Ticket],known:bool,wrote:bool,reconciled:bool}
  var k:Kernel
  var w:World
  var g:Ghost
  pure val EMPTY_KERNEL:Kernel = {runId:1,owner:1,operation:0,phase:"ready",active:NO_TICKET,source:NO_TICKET,resolved:false,
    mode:"none",paused:false,slot:NO_TICKET,transient:false,retries:0,attempts:0,budgetBlocked:false,tool:"absent",execution:NO_TICKET,toolOrigin:NO_TICKET,
    cancelled:false,closed:false,steerAccepted:false,steerApplied:false,transferred:false,interrupted:false,observationAccepted:false,observationApplied:false}
  pure def emptyWorld(reset:bool):World = {supportsReset:reset,wire:Set(),visible:Set(),visibleTokens:Set(),resolved:Set(),
    preserved:Set(),dispatches:[],started:Set(),done:Set()}
  pure val EMPTY_GHOST:Ghost = {requiredKeep:Set(),observationUses:[],intents:[],accepted:[],failed:Set(),retryVisible:[],requestInterrupted:[],recorded:Set(),pending:NO_TICKET,required:Set(),attemptCounts:[],sinceAnswer:0,preserved:Set(),known:false,wrote:false,reconciled:false}
  action initWith(reset:bool):bool = all {k'=EMPTY_KERNEL,w'=emptyWorld(reset),g'=EMPTY_GHOST}
  action init = {nondet reset=Set(true,false).oneOf();initWith(reset)}
  def fresh:Ticket = {owner:k.owner,runId:k.runId,operation:k.operation+1}
  def steerPending:bool = k.steerAccepted and not(k.steerApplied)
  def observationPending:bool = k.observationAccepted and not(k.observationApplied)
  def takeObservation:bool = observationPending and (k.slot==NO_TICKET or steerPending or OBSERVATION_PROJECTS or LEAK_OBSERVATION_PROJECTION)
  def projectForIntent:bool = steerPending or ((OBSERVATION_PROJECTS or LEAK_OBSERVATION_PROJECTION) and observationPending)
  pure def clearFailure(s:Kernel):Kernel = s.with("source",NO_TICKET).with("resolved",false).with("mode","none").with("transient",false)
  def modelState(retry:bool):Kernel = clearFailure(k).with("phase","model").with("active",fresh)
    .with("operation",k.operation+1).with("attempts",k.attempts+1).with("retries",if(retry) k.retries+1 else k.retries)
    .with("steerApplied",k.steerAccepted).with("observationApplied",k.observationApplied or (not(retry) and takeObservation))
    .with("slot",if(not(retry) and projectForIntent) NO_TICKET else k.slot)
  pure def closed(s:Kernel):Kernel = clearFailure(s).with("closed",true).with("phase","closed").with("active",NO_TICKET)
    .with("transferred",s.steerAccepted and not(s.steerApplied))
  pure def budgetClosed(s:Kernel):Kernel = closed(s).with("budgetBlocked",true)
  pure def intent(kind:str,ticket:Ticket,source:Ticket,mode:str):Intent = {kind:kind,ticket:ticket,source:source,mode:mode}
  def failedVisible:bool = w.visible.exists(t=>g.failed.contains(t))
  def modelHistory(updated:Kernel,history:Ghost,tailInterrupted:bool):Ghost = history.with("intents",history.intents.append(intent("model",updated.active,NO_TICKET,"none")))
    .with("observationUses",if(updated.observationApplied and not(k.observationApplied)) history.observationUses.append(history.pending==NO_TICKET or steerPending or OBSERVATION_PROJECTS) else history.observationUses)
    .with("required",if((steerPending or (OBSERVATION_PROJECTS and updated.observationApplied and not(k.observationApplied))) and history.pending!=NO_TICKET) history.required.union(Set(history.pending)) else history.required)
    .with("pending",if(steerPending or (OBSERVATION_PROJECTS and updated.observationApplied and not(k.observationApplied))) NO_TICKET else history.pending)
    .with("requestInterrupted",history.requestInterrupted.append(tailInterrupted))
    .with("sinceAnswer",history.sinceAnswer+1).with("attemptCounts",history.attemptCounts.append(history.sinceAnswer+1))
    .with("retryVisible",if(history.failed.size()>0) history.retryVisible.append(w.visible.exists(t=>history.failed.contains(t))) else history.retryVisible)
  def resolvingState(source:Ticket,mode:str,transient:bool):Kernel = k.with("phase","resolving").with("active",fresh)
    .with("source",source).with("mode",mode).with("resolved",false).with("transient",transient).with("operation",k.operation+1)

  action Pause = all {not(k.closed),not(k.paused),k'=k.with("paused",true),w'=w,g'=g}
  action Resume = all {not(k.closed),k.paused,k'=k.with("paused",false),w'=w,g'=g}
  def projectSlot(history:Ghost):Ghost = if(k.slot!=NO_TICKET) history.with("preserved",history.preserved.union(Set(k.slot))) else history
  action Steer = all {not(k.closed),not(k.steerAccepted),k'=k.with("steerAccepted",true),w'=w,g'=g}
  action Observation = all {not(k.observationAccepted),k'=k.with("observationAccepted",true),w'=w,g'=g}
  action ModelIntent = {
    val replan=k.phase=="tools" and k.tool=="prepared" and steerPending
    val updated=if(k.attempts<2) modelState(false).with("tool",if(replan) "suppressed" else k.tool)
      else budgetClosed(k).with("tool",if(replan) "suppressed" else k.tool)
    all {not(k.closed),not(k.cancelled),not(k.paused),k.operation<8,
      k.phase=="ready" or (k.phase=="finishing" and (steerPending or (OBSERVATION_PROJECTS and observationPending))) or replan,
      Set("absent","done","suppressed").contains(k.tool) or replan or (MODEL_OVER_UNKNOWN and k.tool=="uncertain"),
      k'=updated,w'=w,g'=if(updated.phase=="model") modelHistory(updated,if(projectForIntent) projectSlot(g) else g,projectForIntent and k.slot!=NO_TICKET and not(steerPending) and (not(takeObservation) or DROP_OBSERVATION_TAIL)) else g}
  }
  action ModelDispatch = all {k.phase=="model",not(k.closed),not(w.wire.contains(k.active)),
    k'=k,w'=w.with("wire",w.wire.union(Set(k.active))),g'=g}
  action Partial = all {k.phase=="model",not(k.closed),w.wire.contains(k.active),
    k'=k,w'=w.with("visible",w.visible.union(Set(k.active))).with("visibleTokens",w.visibleTokens.union(Set(k.active))),g'=g}
  action ModelFailure(ticket:Ticket,transient:bool):bool = {
    val valid=not(k.closed) and k.phase=="model" and (ACCEPT_STALE or (ticket==k.active and ticket.owner==k.owner))
    val started=w.visible.contains(ticket)
    val bypass=(SKIP_RESET or (BARRIER_BYPASS_RESET and steerPending)) and started
    val resolve=started and not(bypass) and (w.supportsReset or PRESERVE_INTERRUPTED)
    val mode=if(k.cancelled and PRESERVE_INTERRUPTED and CANCEL_PRESERVES) "keep"
      else if(steerPending and PRESERVE_INTERRUPTED and STEER_PRESERVES) "keep"
      else if(w.supportsReset) "reset" else "keep"
    val barrier=steerPending or k.cancelled or k.paused
    val updated=if(resolve) resolvingState(ticket,mode,transient)
      else if(started and not(bypass)) closed(k)
      else if(barrier) clearFailure(k).with("phase","ready").with("active",NO_TICKET)
      else if(transient and k.retries<1) (if(k.attempts<2) modelState(true) else budgetClosed(k))
      else closed(k)
    val observed=g.with("failed",g.failed.union(Set(ticket))).with("accepted",g.accepted.append({supplied:ticket,expected:k.active}))
      .with("requiredKeep",if(started and (k.cancelled or steerPending)) g.requiredKeep.union(Set(ticket)) else g.requiredKeep)
    val history=if(resolve) observed.with("intents",observed.intents.append(intent("resolution",updated.active,ticket,mode)))
      else if(updated.phase=="model") modelHistory(updated,observed,false) else observed
    all {w.wire.contains(ticket),k.operation<8,
      k'=if(valid) updated else k,w'=w,g'=if(valid) history else g}
  }
  // Presentation is idempotent and bound to its original model, including late
  // resolution callbacks after a new owner has issued a replacement ticket.
  action HostResolve(ticket:Ticket):bool = {
    nondet i=g.intents.indices().map(n=>g.intents[n]).filter(i=>i.kind=="resolution" and i.ticket==ticket).oneOf()
    all {k'=k,g'=g,
      w'=w.with("visible",w.visible.exclude(Set(i.source))).with("resolved",w.resolved.union(Set(ticket)))
        .with("visibleTokens",if(i.mode=="reset") w.visibleTokens.exclude(Set(i.source)) else w.visibleTokens)
        .with("preserved",if(i.mode=="keep") w.preserved.union(Set(i.source)) else w.preserved)}
  }
  action StreamResolved(ticket:Ticket):bool = {
    val valid=k.phase=="resolving" and not(k.closed) and (ACCEPT_STALE or (ticket==k.active and ticket.owner==k.owner))
    all {w.resolved.contains(ticket),
      k'=if(valid) k.with("phase","failed").with("active",NO_TICKET).with("resolved",true)
        .with("slot",if(k.mode=="keep") k.source else k.slot) else k,w'=w,
      g'=if(valid) g.with("accepted",g.accepted.append({supplied:ticket,expected:k.active}))
        .with("recorded",if(k.mode=="keep") g.recorded.union(Set(k.source)) else g.recorded)
        .with("pending",if(k.mode=="keep") k.source else g.pending) else g}
  }
  action Settle = {
    val updated=if(not(k.resolved)) resolvingState(k.source,if(RECHOOSE_MODE and k.cancelled and PRESERVE_INTERRUPTED) "keep" else k.mode,k.transient)
      else if(k.cancelled) closed(k).with("slot",NO_TICKET)
      else if(k.paused) clearFailure(k).with("phase","ready").with("active",NO_TICKET).with("slot",if(DROP_SLOT) NO_TICKET else k.slot)
      else if(steerPending) (if(k.attempts<2) modelState(false) else budgetClosed(k))
      else if(k.transient and k.retries<1) (if(k.attempts<2) modelState(true) else budgetClosed(k))
      else closed(k)
    val project=k.resolved and (k.cancelled or (updated.phase=="model" and (steerPending or RETRY_PROJECTS)))
    val projected=if(project) projectSlot(g) else g
    val observed=if(k.resolved and k.cancelled) projected.with("pending",NO_TICKET) else projected
    val history=if(updated.phase=="resolving") observed.with("intents",observed.intents.append(intent("resolution",updated.active,k.source,updated.mode)))
      else if(updated.phase=="model") modelHistory(updated,observed,project and k.slot!=NO_TICKET and not(steerPending)) else observed
    all {k.phase=="failed",not(k.closed),k.operation<8,k'=updated,w'=w,g'=history}
  }
  action ModelAnswer(ticket:Ticket):bool = {
    val valid=not(k.closed) and k.phase=="model" and (ACCEPT_STALE or (ticket==k.active and ticket.owner==k.owner))
    all {w.wire.contains(ticket),
      k'=if(valid) clearFailure(k).with("slot",NO_TICKET).with("attempts",0).with("retries",0).with("phase",if(k.tool=="absent") "tools" else "finishing").with("active",NO_TICKET)
        .with("tool",if(k.tool=="absent") "prepared" else k.tool).with("toolOrigin",if(k.tool=="absent") ticket else k.toolOrigin) else k,
      w'=if(valid) w.with("visible",w.visible.exclude(Set(ticket))) else w,
      g'=if(valid) g.with("pending",NO_TICKET).with("sinceAnswer",0).with("accepted",g.accepted.append({supplied:ticket,expected:k.active})) else g}
  }
  // Scheduling establishes CurrentReservationAuthority before this projection.
  // Its authorization tickets are not model/tool/resolution tickets here.
  action Reserve = all {k.tool=="prepared",not(k.closed),not(k.cancelled),not(k.paused),not(steerPending),k.operation<8,
    k'=k.with("tool","reserved").with("execution",fresh).with("operation",k.operation+1),w'=w,
    g'=g.with("intents",g.intents.append(intent("tool",fresh,NO_TICKET,"none")))}
  def canExecute:bool = k.tool=="reserved" and not(k.closed) and (not(w.started.contains(k.execution)) or REPLAY_ON_RESTART)
  action Execute = all {canExecute,
    k'=k,g'=g,w'=w.with("dispatches",w.dispatches.append(k.execution)).with("started",w.started.union(Set(k.execution)))}
  action ExternalComplete = all {w.started.contains(k.execution),not(w.done.contains(k.execution)),k'=k,g'=g,w'=w.with("done",w.done.union(Set(k.execution)))}
  action ToolAnswer(ticket:Ticket):bool = {
    val valid=(k.tool=="reserved" or (ACCEPT_UNKNOWN_ANSWER and k.tool=="uncertain")) and ticket==k.execution and ticket.owner==k.owner
    all {w.done.contains(ticket),w.dispatches.listAny(t=>t==ticket),
      k'=if(valid) k.with("tool","done").with("phase","ready") else k,w'=w,
      g'=if(valid) g.with("known",true).with("wrote",true) else g}
  }
  // A live host can report loss without changing owner or asserting what the
  // outside world did. It may be before dispatch or while work still runs.
  action ToolUnknown = all {k.tool=="reserved",
    k'=k.with("tool","uncertain").with("phase","ready").with("interrupted",true),w'=w,g'=g}
  action Crash = {
    val unknown=k.tool=="reserved"
    val wasModel=k.phase=="model"
    val wasResolution=k.phase=="resolving"
    val updated=if(wasModel) clearFailure(k).with("phase","ready")
        .with("attempts",if(RESTART_RENEWS) 0 else k.attempts).with("retries",if(RESTART_RENEWS) 0 else k.retries)
      else if(wasResolution) k.with("phase","failed").with("resolved",false) else k
    all {k.owner<3,
      k'=updated.with("owner",k.owner+1).with("active",NO_TICKET)
        .with("phase",if(unknown) "ready" else updated.phase)
        .with("tool",if(unknown) (if(REPLAY_ON_RESTART) "reserved" else "uncertain") else k.tool)
        .with("interrupted",k.interrupted or unknown),
      w'=w.with("visible",Set()),g'=g}
  }
  action Reconcile(ticket:Ticket):bool = all {k.tool=="uncertain",ticket==k.execution,
    w.done.contains(ticket) or not(w.started.contains(ticket)) or GUESS_ABSENT,
    k'=k.with("tool","done").with("phase",if(k.closed) "closed" else "ready"),w'=w,
    g'=g.with("known",true).with("wrote",w.done.contains(ticket)).with("reconciled",true)}
  action Cancel = all {not(k.cancelled),not(k.closed),k'=k.with("cancelled",true),w'=w,g'=g}
  def canCloseCancelled:bool = k.cancelled and not(k.closed) and Set("ready","tools","finishing").contains(k.phase)
    and k.tool!="reserved" and (k.tool!="uncertain" or CLOSE_UNCERTAIN_ON_CANCEL)
  action CloseCancelled = all {canCloseCancelled,
    k'=closed(k).with("slot",NO_TICKET).with("tool",if(k.tool=="prepared") "suppressed" else k.tool),w'=w,g'=projectSlot(g).with("pending",NO_TICKET)}
  // Narrow imported lane successor: no tools, no budget stop, one pending
  // chat observation. This exposes the kept-partial Finishing boundary without
  // reimplementing lane's budget/unknown/control transfer protocol here.
  action MailSuccessor = all {OBSERVATION_PROJECTS,k.closed,k.runId==1,not(k.budgetBlocked),
    k.tool=="absent",not(k.steerAccepted),observationPending,
    k'=clearFailure(k).with("runId",2).with("phase","finishing").with("closed",false)
      .with("cancelled",false).with("paused",false).with("attempts",0).with("retries",0),
    w'=w,g'=g.with("sinceAnswer",0)}
  action Finish = all {k.phase=="finishing",not(steerPending),not(OBSERVATION_PROJECTS and observationPending),not(k.closed),not(k.paused),k'=closed(k),w'=w,g'=g}
  action Idle = all {k'=k,w'=w,g'=g}
  action step = {
    nondet transient=Set(true,false).oneOf()
    nondet modelTicket=w.wire.union(Set(NO_TICKET)).oneOf()
    nondet resolutionTicket=g.intents.indices().map(n=>g.intents[n]).filter(i=>i.kind=="resolution").map(i=>i.ticket).union(Set(NO_TICKET)).oneOf()
    any {Pause,Resume,Steer,Observation,ModelIntent,ModelDispatch,Partial,ModelFailure(modelTicket,transient),HostResolve(resolutionTicket),
      StreamResolved(resolutionTicket),Settle,ModelAnswer(modelTicket),Reserve,Execute,ExternalComplete,
      ToolAnswer(k.execution),ToolUnknown,Crash,Reconcile(k.execution),Cancel,CloseCancelled,MailSuccessor,Finish,Idle}
  }
  val IntentBeforeDispatch = w.wire.forall(t=>g.intents.listAny(i=>i.kind=="model" and i.ticket==t))
    and w.dispatches.listAll(t=>g.intents.listAny(i=>i.kind=="tool" and i.ticket==t))
    and w.resolved.forall(t=>g.intents.listAny(i=>i.kind=="resolution" and i.ticket==t))
  val AtMostOneDispatch = w.dispatches.length()<=1
  val UncertainUntilReconciled = not(k.interrupted and k.tool=="done") or g.reconciled
  val NoInventedOutcome = not(g.known) or (g.wrote and w.done.contains(k.execution)) or (not(g.wrote) and not(w.started.contains(k.execution)))
  val StaleAttemptRejected = g.accepted.listAll(a=>a.supplied==a.expected)
  val RetryAddsNoTools = not(g.failed.contains(k.toolOrigin))
  val RetryNeedsResolution = g.retryVisible.listAll(visible=>not(visible))
  val SteeringReadsKept = g.required.subseteq(g.preserved)
  val ObservationProjectionFollowsPolicy = g.observationUses.listAll(valid=>valid)
  val ObservationCannotProjectPartial = OBSERVATION_PROJECTS or ObservationProjectionFollowsPolicy
  val NoInterruptedPrefill = g.requestInterrupted.listAll(interruptedTail=>not(interruptedTail))
  val BoundedAttempts = g.attemptCounts.listAll(n=>n<=2)
  // Use native quantifiers: nested calls to the same higher-order list helper
  // do not preserve the outer predicate binding in Quint 0.33.1 evaluation.
  val StableResolutionChoice = g.intents.indices().forall(ai=>g.intents.indices().forall(bi=>
    g.intents[ai].kind!="resolution" or g.intents[bi].kind!="resolution" or
    g.intents[ai].source!=g.intents[bi].source or g.intents[ai].mode==g.intents[bi].mode))
  // Observe control/visible state at first choice, independently of the chosen mode.
  val ControlKeepsVisible = g.requiredKeep.forall(t=>g.intents.indices().exists(n=>
    g.intents[n].kind=="resolution" and g.intents[n].source==t and g.intents[n].mode=="keep"))
  val InterruptedContentKept = g.preserved.forall(t=>w.visibleTokens.contains(t) and w.preserved.contains(t))
  // Quiescent enabledness; Cancel and the actual closure are separate commits.
  val CancelWithUncertain = not(k.cancelled and not(k.closed) and k.tool=="uncertain" and Set("ready","tools","finishing").contains(k.phase)) or canCloseCancelled
  val NoModelWithUncertain = k.tool!="uncertain" or k.phase!="model"
  val KnownOrUncertainOutcome = AtMostOneDispatch and UncertainUntilReconciled and NoInventedOutcome and NoModelWithUncertain
  val Safe = Set(IntentBeforeDispatch,KnownOrUncertainOutcome,StaleAttemptRejected,RetryAddsNoTools,RetryNeedsResolution,ObservationProjectionFollowsPolicy,ObservationCannotProjectPartial,NoInterruptedPrefill,SteeringReadsKept,BoundedAttempts,StableResolutionChoice,ControlKeepsVisible,InterruptedContentKept,CancelWithUncertain).forall(ok=>ok)
  val NeverUncertain = k.tool!="uncertain"
  val NeverReconciled = not(g.reconciled)
  val NeverClosedUncertain = not(k.closed and k.tool=="uncertain")
  pure val FIRST = {owner:1,runId:1,operation:1}
  pure val SECOND = {owner:1,runId:1,operation:2}
  pure val REPLACEMENT = {owner:2,runId:1,operation:3}
  // Reachable deep start: a kept stream was acknowledged while paused, then
  // the run resumed with an observation and no real steering message.
  pure val KEPT_KERNEL=EMPTY_KERNEL.with("operation",2).with("attempts",1).with("slot",FIRST).with("observationAccepted",true)
  pure val KEPT_WORLD=emptyWorld(false).with("wire",Set(FIRST)).with("visibleTokens",Set(FIRST)).with("resolved",Set(SECOND)).with("preserved",Set(FIRST))
  pure val KEPT_GHOST=EMPTY_GHOST.with("intents",[intent("model",FIRST,NO_TICKET,"none"),intent("resolution",SECOND,FIRST,"keep")])
    .with("accepted",[{supplied:FIRST,expected:FIRST},{supplied:SECOND,expected:SECOND}]).with("failed",Set(FIRST))
    .with("requestInterrupted",[false]).with("recorded",Set(FIRST)).with("pending",FIRST).with("attemptCounts",[1]).with("sinceAnswer",1)
  action initKeptObservation = all {k'=KEPT_KERNEL,w'=KEPT_WORLD,g'=KEPT_GHOST}
  run strictObservationProjectionLeakTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Observation)
    .then(Pause).then(Settle).then(Resume).then(ModelIntent)
    .expect(ObservationProjectionFollowsPolicy==not(LEAK_OBSERVATION_PROJECTION and not(OBSERVATION_PROJECTS)))
  run keptObservationPrefixTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Observation).then(Pause).then(Settle).then(Resume)
    .expect(k==KEPT_KERNEL and w==KEPT_WORLD and g==KEPT_GHOST)
  run observationDefersPartialTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Observation).then(Pause).then(Settle).then(Resume).then(ModelIntent)
    .expect(k.observationApplied==OBSERVATION_PROJECTS and ObservationProjectionFollowsPolicy)
    .expect(NoInterruptedPrefill==not(OBSERVATION_PROJECTS and DROP_OBSERVATION_TAIL))
  run observationWithSteerTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Observation).then(Steer).then(Settle)
    .expect(Safe and k.observationApplied and g.preserved.contains(FIRST) and k.slot==NO_TICKET)
  run observationAfterAnswerTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Observation).then(Settle)
    .then(ModelDispatch).then(ModelAnswer({owner:1,runId:1,operation:3})).then(Reserve).then(Execute).then(ExternalComplete)
    .then(ToolAnswer({owner:1,runId:1,operation:4})).then(ModelIntent)
    .expect(k.observationApplied and k.slot==NO_TICKET and NoInterruptedPrefill)
  run observationCancelTransferTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Observation).then(Cancel).then(Settle)
    .expect(Safe and k.closed and not(k.observationApplied) and g.preserved.contains(FIRST))
  run steeredPartialTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(Steer).then(ModelFailure(FIRST,false))
    .then(if(PRESERVE_INTERRUPTED) HostResolve(SECOND) else Idle)
    .then(if(PRESERVE_INTERRUPTED) StreamResolved(SECOND) else Idle)
    .then(if(PRESERVE_INTERRUPTED) Settle else Idle)
    .expect(if(PRESERVE_INTERRUPTED) (k.phase=="model" and InterruptedContentKept and g.preserved.size()==1)
      else (k.closed and k.transferred))
  run replayTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST))
    .then(Reserve).then(Execute).then(Crash).then(if(REPLAY_ON_RESTART) Execute else Idle)
    .expect(AtMostOneDispatch==not(REPLAY_ON_RESTART))
  run staleAttemptTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelFailure(FIRST,true))
    .then(ModelDispatch).then(ModelAnswer(FIRST)).expect(StaleAttemptRejected==not(ACCEPT_STALE))
  run resetTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(if(SKIP_RESET) Idle else HostResolve(SECOND)).then(if(SKIP_RESET) Idle else StreamResolved(SECOND))
    .then(if(SKIP_RESET) Idle else Settle).expect(RetryNeedsResolution==not(SKIP_RESET) and k.phase=="model")
  run staleResolutionTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(HostResolve(SECOND)).then(Crash).then(Settle).then(StreamResolved(SECOND))
    .expect(StaleAttemptRejected==not(ACCEPT_STALE))
  run guessAbsentTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST))
    .then(Reserve).then(Execute).then(Crash).then(if(GUESS_ABSENT) Idle else ExternalComplete).then(Reconcile(SECOND))
    .expect(NoInventedOutcome==not(GUESS_ABSENT) and not(NeverReconciled))
  run liveUnknownLateAnswerTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST))
    .then(Reserve).then(Execute).then(Cancel).then(ToolUnknown)
    .then(if(CLOSE_UNCERTAIN_ON_CANCEL) CloseCancelled else Idle).then(ExternalComplete).then(ToolAnswer(SECOND))
    .expect(UncertainUntilReconciled==not(ACCEPT_UNKNOWN_ANSWER) and k.owner==1 and not(g.reconciled))
  run unknownBeforeDispatchTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST))
    .then(Reserve).then(ToolUnknown)
    .expect(Safe and k.tool=="uncertain" and k.owner==1 and w.dispatches==[] and not(canExecute))
  run cancelUncertainTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST))
    .then(Reserve).then(Execute).then(Crash).then(Cancel)
    .then(if(CLOSE_UNCERTAIN_ON_CANCEL) CloseCancelled else Idle)
    .expect(CancelWithUncertain==CLOSE_UNCERTAIN_ON_CANCEL and NeverClosedUncertain==not(CLOSE_UNCERTAIN_ON_CANCEL))
  run modelUnknownTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST))
    .then(Reserve).then(Execute).then(Crash).then(if(MODEL_OVER_UNKNOWN) ModelIntent else Idle)
    .expect(NoModelWithUncertain==not(MODEL_OVER_UNKNOWN) and not(NeverUncertain))
  run steeredResetTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(Steer).then(ModelFailure(FIRST,false))
    .then(if(BARRIER_BYPASS_RESET) Idle else HostResolve(SECOND)).then(if(BARRIER_BYPASS_RESET) Idle else StreamResolved(SECOND))
    .then(if(BARRIER_BYPASS_RESET) ModelIntent else Settle).expect(RetryNeedsResolution==not(BARRIER_BYPASS_RESET))
  run steerResetCapableTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(Steer)
    .then(ModelFailure(FIRST,true)).expect(ControlKeepsVisible==STEER_PRESERVES)
    .then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Settle)
    .expect(k.phase=="model" and g.preserved.contains(FIRST)==STEER_PRESERVES)
  run steerKeepCrashTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(Steer)
    .then(ModelFailure(FIRST,true)).then(Crash).then(Settle).then(HostResolve(SECOND)).then(HostResolve(REPLACEMENT))
    .then(StreamResolved(REPLACEMENT)).then(Settle)
    .expect(StableResolutionChoice and g.preserved.contains(FIRST)==STEER_PRESERVES)
  run lateSteerResetChoiceTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial)
    .then(ModelFailure(FIRST,true)).then(Steer).then(Crash).then(Settle)
    .then(HostResolve(SECOND)).then(HostResolve(REPLACEMENT)).then(StreamResolved(REPLACEMENT)).then(Settle)
    .expect(StableResolutionChoice and not(g.preserved.contains(FIRST)))
  run observationKeepsResetTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(Observation)
    .then(ModelFailure(FIRST,true)).expect(k.mode=="reset" and g.requiredKeep==Set())
  run cancelModelTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Cancel)
    .expect(not(k.closed)).then(ModelFailure(FIRST,false)).then(CloseCancelled).expect(k.closed)
  run cancelPartialTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(Cancel).then(ModelFailure(FIRST,false))
    .then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Settle).expect(k.closed and g.preserved.contains(FIRST))
  run cancelResetPartialTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(Cancel).then(ModelFailure(FIRST,false))
    .then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Settle)
    .expect(k.closed and g.preserved.contains(FIRST)==CANCEL_PRESERVES)
  run lateResolutionModeTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(Cancel).then(Crash).then(Settle).then(HostResolve(SECOND)).then(HostResolve(REPLACEMENT)).then(StreamResolved(REPLACEMENT)).then(Settle)
    .expect(InterruptedContentKept==not(RECHOOSE_MODE) and StableResolutionChoice==not(RECHOOSE_MODE))

  run keepRetryTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(if(SKIP_RESET) Idle else HostResolve(SECOND)).then(if(SKIP_RESET) Idle else StreamResolved(SECOND))
    .then(if(SKIP_RESET) Idle else Settle)
    .expect(k.phase=="model" and RetryNeedsResolution==not(SKIP_RESET) and NoInterruptedPrefill==not(RETRY_PROJECTS)
      and (SKIP_RESET or (g.recorded.contains(FIRST) and w.visibleTokens.contains(FIRST))))
  run steerAfterKeepChoiceTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Steer).then(Settle)
    .expect(k.phase=="model" and g.preserved.contains(FIRST) and NoInterruptedPrefill)
  run keepRestartTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(Crash).then(Settle).then(HostResolve(REPLACEMENT)).then(StreamResolved(REPLACEMENT)).then(Settle)
    .expect(k.phase=="model" and g.recorded.contains(FIRST) and g.preserved.size()==0 and StableResolutionChoice)
  run keepFailureTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,false))
    .then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Settle)
    .expect(k.closed and g.recorded.contains(FIRST) and g.preserved.size()==0 and w.visibleTokens.contains(FIRST))

  run pausedSteerTest = initWith(false).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true))
    .then(Pause).then(HostResolve(SECOND)).then(StreamResolved(SECOND)).then(Settle)
    .expect(k.phase=="ready" and g.preserved.size()==0)
    .then(Steer).then(Crash).then(Resume).then(ModelIntent)
    .expect(k.phase=="model" and NoInterruptedPrefill and SteeringReadsKept==not(DROP_SLOT))

  run restartBudgetTest = initWith(true).then(ModelIntent).then(Crash).then(ModelIntent).then(Crash).then(ModelIntent)
    .expect(BoundedAttempts==not(RESTART_RENEWS) and k.budgetBlocked==not(RESTART_RENEWS))

  // Exact six-transition prefixes for the checks that begin past the longer
  // dispatch/recovery setup. Equality witnesses cover every modeled field.
  pure val RESOLUTION_KERNEL = EMPTY_KERNEL.with("owner",2).with("operation",2).with("phase","failed")
    .with("source",FIRST).with("mode","reset").with("transient",true).with("attempts",1).with("cancelled",true)
  pure val RESOLUTION_WORLD = emptyWorld(true).with("wire",Set(FIRST)).with("visibleTokens",Set(FIRST))
  pure val RESOLUTION_GHOST = EMPTY_GHOST.with("intents",[intent("model",FIRST,NO_TICKET,"none"),intent("resolution",SECOND,FIRST,"reset")])
    .with("accepted",[{supplied:FIRST,expected:FIRST}]).with("failed",Set(FIRST)).with("attemptCounts",[1]).with("requestInterrupted",[false]).with("sinceAnswer",1)
  action initInterruptedResolution = all {k'=RESOLUTION_KERNEL,w'=RESOLUTION_WORLD,g'=RESOLUTION_GHOST}
  run resolutionPrefixTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(Partial).then(ModelFailure(FIRST,true)).then(Cancel).then(Crash)
    .expect(k==RESOLUTION_KERNEL and w==RESOLUTION_WORLD and g==RESOLUTION_GHOST)
  pure val UNCERTAIN_KERNEL = EMPTY_KERNEL.with("owner",2).with("operation",2).with("tool","uncertain")
    .with("execution",SECOND).with("toolOrigin",FIRST).with("interrupted",true)
  pure val UNCERTAIN_WORLD = emptyWorld(true).with("wire",Set(FIRST)).with("dispatches",[SECOND]).with("started",Set(SECOND))
  pure val UNCERTAIN_GHOST = EMPTY_GHOST.with("intents",[intent("model",FIRST,NO_TICKET,"none"),intent("tool",SECOND,NO_TICKET,"none")])
    .with("accepted",[{supplied:FIRST,expected:FIRST}]).with("attemptCounts",[1]).with("requestInterrupted",[false])
  action initLiveUncertain = all {k'=UNCERTAIN_KERNEL.with("owner",1),w'=UNCERTAIN_WORLD,g'=UNCERTAIN_GHOST}
  run liveUncertainPrefixTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST)).then(Reserve).then(Execute).then(ToolUnknown)
    .expect(k==UNCERTAIN_KERNEL.with("owner",1) and w==UNCERTAIN_WORLD and g==UNCERTAIN_GHOST)
  action initUncertain = all {k'=UNCERTAIN_KERNEL,w'=UNCERTAIN_WORLD,g'=UNCERTAIN_GHOST}
  run uncertainPrefixTest = initWith(true).then(ModelIntent).then(ModelDispatch).then(ModelAnswer(FIRST)).then(Reserve).then(Execute).then(Crash)
    .expect(k==UNCERTAIN_KERNEL and w==UNCERTAIN_WORLD and g==UNCERTAIN_GHOST)

}
module effects_fixed { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_old_replay { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=true,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_old_attempt { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=true,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_old_reset { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=true,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_old_cancel { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=false,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_guess_absent { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=true,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_model_unknown { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=true,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_old_steered_partial { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=true,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_transfer_partial { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=false,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }

module effects_rechoose_mode { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=true,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
module effects_reset_cancel { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=false,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }

module effects_restart_renews { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=true).* }

module effects_retry_projects { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=true,RESTART_RENEWS=false).* }

module effects_drop_slot { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=true,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }

module effects_strict_observation_projects { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=true,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }

module effects_reset_steer { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=false,STEER_PRESERVES=false,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }

module effects_accept_unknown_answer { import effects_protocol(ACCEPT_UNKNOWN_ANSWER=true,STEER_PRESERVES=true,LEAK_OBSERVATION_PROJECTION=false,DROP_OBSERVATION_TAIL=false,OBSERVATION_PROJECTS=false,CLOSE_UNCERTAIN_ON_CANCEL=true,PRESERVE_INTERRUPTED=true,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,SKIP_RESET=false,GUESS_ABSENT=false,MODEL_OVER_UNKNOWN=false,BARRIER_BYPASS_RESET=false,RECHOOSE_MODE=false,CANCEL_PRESERVES=true,DROP_SLOT=false,RETRY_PROJECTS=false,RESTART_RENEWS=false).* }
