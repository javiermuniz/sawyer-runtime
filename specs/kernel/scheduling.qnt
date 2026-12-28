// Atomic-commit projection: lane.qnt owns failed/ambiguous writes. Two tools
// retain real authorization/reservation/completion boundaries; approvals may
// answer in either order or after policy change/restart.
module scheduling_protocol {
  import runtime_types.* from "./types"
  const ORDERED_BARRIERS: bool // D1, proposed true
  const HOLD_ON_PAUSE: bool   // D6, proposed true
  const IGNORE_EPOCH: bool
  const IGNORE_POLICY: bool
  const IGNORE_AUTH_ID: bool
  const GLOBAL_FIFO: bool
  const LATE_PAUSE: bool
  // The model reserves no operation at or above this identity. A model that
  // imports this one needs more operations for its own records.
  const OPERATION_LIMIT: int
  // The number of changes of the policy revision in one run. A model of a
  // host that changes its tool list during a run needs two: see
  // tool_list.qnt.
  const POLICY_CHANGES: int
  type Tool = {status:str, epoch:int, auth:Ticket, execution:Ticket, exclusive:bool}
  type Grant = {call:int, payload:int, scope:int, policy:int, epoch:int, ticket:Ticket}
  type Reservation = {call:int, grant:Grant, epoch:int, policy:int, owner:int, expected:Ticket,
    before:List[str],exclusive:bool, paused:bool, cancelled:bool}
  type AnswerRecord = {supplied:Ticket,expected:Ticket,policy:int,expectedPolicy:int,kind:int}
  type Context = {steeringPending:bool, steeringUsed:bool, followUsed:bool, paired:bool}
  type State = {epoch:int, policy:int, owner:int, operation:int, phase:str,
    modelEpoch:int, tools:int -> Tool, offers:Set[Grant], approvals:int -> Grant,
    paused:bool, pauseAccepted:bool, cancelled:bool, pauseUsed:bool, steerAccepted:bool, followAccepted:bool,
    steerApplied:bool, followApplied:bool, completed:Set[int], paired:Set[int],
    reservations:List[Reservation], contexts:List[Context], authAccepted:List[AnswerRecord],pauseEpochs:List[(int,int)],heldGrant:Ticket,resumed:bool}
  pure val IDS = Set(0,1)
  pure val EMPTY_TOOL:Tool = {status:"absent",epoch:0,auth:NO_TICKET,execution:NO_TICKET,exclusive:false}
  pure val EMPTY_GRANT:Grant = {call:0,payload:0,scope:0,policy:0,epoch:0,ticket:NO_TICKET}
  var s: State
  action initWith(exclusive0:bool,exclusive1:bool):bool = {
    s'={epoch:0,policy:0,owner:1,operation:1,phase:"model",modelEpoch:0,
      tools:IDS.mapBy(i=>EMPTY_TOOL.with("exclusive",if(i==0) exclusive0 else exclusive1)),
      offers:Set(),approvals:IDS.mapBy(_=>EMPTY_GRANT),paused:false,pauseAccepted:false,cancelled:false,
      pauseUsed:false,steerAccepted:false,followAccepted:false,steerApplied:false,
      followApplied:false,completed:Set(),paired:Set(),reservations:[],contexts:[],authAccepted:[],pauseEpochs:[],heldGrant:NO_TICKET,resumed:false}
  }
  action init = {
    nondet exclusive0=Set(false,true).oneOf()
    nondet exclusive1=Set(false,true).oneOf()
    initWith(exclusive0,exclusive1)
  }
  action ReceiveFor(i:int):bool = {
    nondet g=s.offers.filter(g=>g.call==i).oneOf()
    Answer(g,0)
  }
  run parallelTest = initWith(false,false).then(Response(true))
    .then(Authorize(0)).then(ReceiveFor(0)).then(Reserve(0))
    .then(Authorize(1)).then(ReceiveFor(1)).then(Reserve(1))
    .expect(not(NeverParallel))
  run barrierTest = initWith(false,false).then(Response(true))
    .then(Authorize(0)).then(ReceiveFor(0)).then(Steer)
    .then(if(IGNORE_EPOCH) Reserve(0) else Suppress)
    .expect(NoStaleReservation == not(IGNORE_EPOCH))
  // The rules below are for one list of calls. nested.qnt applies them to
  // the nested calls of one parent: it reads these definitions.
  //
  // A call with an end.
  pure def ended(status:str):bool = status=="done" or status=="not_run" or status=="suppressed"
  pure def settled(t:Tool):bool = ended(t.status)
  // A call with an offer that the host did not grant or deny.
  pure val OFFERED = Set("authorizing","waiting")
  // A call that the scheduler can move with no answer of the host.
  pure val SCHEDULABLE = Set("pending","prepared")
  // The answer rule. Answer 0 is a grant, 1 is a wait, and 2 is a denial.
  // A call that waits does not take a second wait.
  pure def answerable(status:str,kind:int):bool = OFFERED.contains(status) and (status=="authorizing" or kind!=1)
  pure def answered(kind:int):str = if(kind==0) "prepared" else if(kind==1) "waiting" else "suppressed"
  // The offers that bind the current authorization of one call.
  pure def currentOf(offers,call,auth) = offers.filter(g=>g.call==call and g.ticket==auth)
  // A policy change and a restart return a call to authorization, if the
  // call has an authorization and no dispatch reservation.
  pure def reauthorized(t) = if(OFFERED.contains(t.status) or t.status=="prepared")
    t.with("status","pending").with("auth",NO_TICKET) else t
  // The order invariants for one dispatch reservation. `before` has the
  // status of each call at that commit. `earlier(i)`: call `i` is an earlier
  // call of the same list.
  pure def noneCrossed(before:List[str],earlier:int=>bool):bool =
    before.indices().forall(i=>not(earlier(i)) or ended(before[i]) or before[i]=="running")
  pure def exclusiveWaited(before:List[str],earlier:int=>bool,exclusive:bool):bool =
    not(exclusive) or before.indices().forall(i=>not(earlier(i)) or ended(before[i]))
  def atBoundary:bool = s.phase=="ready" or s.phase=="finishing"
  def steerPending:bool = s.steerAccepted and not(s.steerApplied)
  def followPending:bool = s.followAccepted and not(s.followApplied)
  def modelEnabled:bool = s.operation<OPERATION_LIMIT and atBoundary and not(s.pauseAccepted) and not(s.cancelled)
    and (s.phase=="ready" or steerPending or followPending)
    and not(GLOBAL_FIFO and steerPending and followPending and s.phase=="ready")
  // The order rule for one earlier call of the same list. The earlier call
  // blocks a later one until it has an end. Two calls run together only if
  // the earlier one runs and neither is exclusive. nested.qnt applies the
  // same rule to the nested calls of one parent.
  pure def orderBlocks(status:str,exclusive:bool,laterExclusive:bool):bool =
    not(ended(status)) and (status!="running" or exclusive or laterExclusive)
  def blockedBefore(i:int):bool = IDS.exists(j=>j<i and
    orderBlocks(s.tools.get(j).status,s.tools.get(j).exclusive,s.tools.get(i).exclusive))
  // A call with no dispatch reservation. A barrier invalidates it.
  pure val UNRESERVED = Set("pending","authorizing","waiting","prepared")
  def staleWork:bool = s.phase=="tools"
    and IDS.exists(i=>s.tools.get(i).epoch!=s.epoch and UNRESERVED.contains(s.tools.get(i).status))

  action Steer = all {not(s.steerAccepted),s'=s.with("steerAccepted",true).with("epoch",s.epoch+1)}
  action FollowUp = all {not(s.followAccepted),s'=s.with("followAccepted",true)}
  action Pause = all {not(s.pauseUsed),not(s.cancelled),
    s'=s.with("paused",not(LATE_PAUSE) or atBoundary).with("pauseAccepted",true).with("pauseUsed",true)
      .with("heldGrant",if(s.tools.get(0).status=="prepared") s.tools.get(0).auth else NO_TICKET).with("epoch",if(HOLD_ON_PAUSE) s.epoch else s.epoch+1)
      .with("pauseEpochs",s.pauseEpochs.append((s.epoch,if(HOLD_ON_PAUSE) s.epoch else s.epoch+1)))}
  action Resume = all {s.pauseAccepted,s'=s.with("paused",false).with("pauseAccepted",false).with("resumed",true)}
  action Cancel = all {not(s.cancelled),s'=s.with("cancelled",true).with("epoch",s.epoch+1)}
  // The condition of each step that the round takes with no input of a
  // host. Each action reads its condition here. nested.qnt gives them to a
  // model that imports it, so that such a model has no copy of a condition.
  def canRespond:bool = s.phase=="model"
  def canAuthorize(i:int):bool = s.phase=="tools" and s.tools.get(i).status=="pending" and s.tools.get(i).epoch==s.epoch
    and not(s.paused) and not(s.cancelled) and s.operation<OPERATION_LIMIT
  action Response(withTools:bool):bool = all {
    canRespond,
    s'=s.with("phase",if(withTools and s.tools.get(0).status=="absent") "tools" else "finishing")
      .with("tools",if(withTools and s.tools.get(0).status=="absent") IDS.mapBy(i=>s.tools.get(i).with("status","pending").with("epoch",s.modelEpoch)) else s.tools),
  }
  action Authorize(i:int):bool = {
    val t=s.tools.get(i)
    val ticket={owner:s.owner,runId:1,operation:s.operation+1}
    val g={call:i,payload:i,scope:0,policy:s.policy,epoch:t.epoch,ticket:ticket}
    all {canAuthorize(i),
      s'=s.with("operation",s.operation+1).with("tools",s.tools.set(i,t.with("status","authorizing").with("auth",ticket))).with("offers",s.offers.union(Set(g)))}
  }
  // All three asynchronous answers bind the same historical offer. Old
  // waiting/denied answers cannot alter a replacement authorization either.
  // The kernel takes the answer `kind` to the offer `g`: the offer still
  // binds its call.
  def accepts(g:Grant,kind:int):bool = {
    val t=s.tools.get(g.call)
    (answerable(t.status,kind) or IGNORE_AUTH_ID)
      and (IGNORE_AUTH_ID or (g.ticket==t.auth and g.ticket.owner==s.owner))
      and (IGNORE_POLICY or g.policy==s.policy) and g.epoch==s.epoch
  }
  action Answer(g:Grant,kind:int):bool = {
    val t=s.tools.get(g.call)
    all {s.offers.contains(g),
      s'=if(accepts(g,kind)) s.with("tools",s.tools.set(g.call,t.with("status",answered(kind))))
        .with("approvals",if(kind==0) s.approvals.set(g.call,g) else s.approvals)
        .with("authAccepted",s.authAccepted.append({supplied:g.ticket,expected:t.auth,
          policy:g.policy,expectedPolicy:s.policy,kind:kind})) else s}
  }
  action WaitApproval(g:Grant):bool = Answer(g,1)
  action Deny(g:Grant):bool = Answer(g,2)
  def currentOffers(i:int):Set[Grant] = currentOf(s.offers,i,s.tools.get(i).auth)
  action WaitCurrent(i:int):bool = {
    nondet g=currentOffers(i).oneOf()
    WaitApproval(g)
  }
  action DenyCurrent(i:int):bool = {
    nondet g=currentOffers(i).oneOf()
    Deny(g)
  }
  action PolicyChange = all {s.policy<POLICY_CHANGES,
    s'=s.with("policy",s.policy+1).with("tools",IDS.mapBy(i=>{
      val t=s.tools.get(i)
      if(IGNORE_POLICY) t else reauthorized(t)
    }))}
  // AtomicCommitBeforeObservation: each action commits before returning its effect.
  def canReserve(i:int):bool = {
    val t=s.tools.get(i)
    val running=IDS.filter(j=>s.tools.get(j).status=="running")
    s.phase=="tools" and t.status=="prepared" and not(s.paused) and not(s.cancelled)
      and (IGNORE_EPOCH or t.epoch==s.epoch)
      and (not(ORDERED_BARRIERS) or not(blockedBefore(i)))
      and not(running.exists(j=>s.tools.get(j).exclusive))
      and (not(t.exclusive) or running.size()==0) and s.operation<OPERATION_LIMIT
  }
  action Reserve(i:int):bool = {
    val t=s.tools.get(i)
    val g=s.approvals.get(i)
    val ticket={owner:s.owner,runId:1,operation:s.operation+1}
    val r={call:i,grant:g,epoch:s.epoch,policy:s.policy,owner:s.owner,expected:t.auth,
      before:[s.tools.get(0).status,s.tools.get(1).status],exclusive:t.exclusive,paused:s.pauseAccepted,cancelled:s.cancelled}
    all {canReserve(i),
      s'=s.with("operation",s.operation+1).with("tools",s.tools.set(i,t.with("status","running").with("execution",ticket))).with("reservations",s.reservations.append(r))}
  }
  action Suppress = all {staleWork,
    s'=s.with("tools",IDS.mapBy(i=>{
      val t=s.tools.get(i)
      if(t.epoch!=s.epoch and UNRESERVED.contains(t.status)) t.with("status","suppressed") else t
    }))}
  action Complete(i:int):bool = all {s.tools.get(i).status=="running",
    s'=s.with("tools",s.tools.set(i,s.tools.get(i).with("status","done"))).with("completed",s.completed.union(Set(i)))}
  // The call had a dispatch reservation, and the controller did not start its tool.
  action NotRun(i:int):bool = all {s.tools.get(i).status=="running",
    s'=s.with("tools",s.tools.set(i,s.tools.get(i).with("status","not_run")))}
  // The executor cannot tell whether the tool completed. The call has an
  // unknown result, and only a reconciliation gives it a known one.
  action Lose(i:int):bool = all {s.tools.get(i).status=="running",
    s'=s.with("tools",s.tools.set(i,s.tools.get(i).with("status","uncertain")))}
  action Restart = all {s.owner<3,
    s'=s.with("owner",s.owner+1).with("tools",IDS.mapBy(i=>{
      val t=s.tools.get(i)
      if(t.status=="running") t.with("status","uncertain") else reauthorized(t)
    })).with("phase",if(s.phase=="model") "ready" else s.phase)}
  action Reconcile(i:int):bool = all {s.tools.get(i).status=="uncertain",
    s'=s.with("tools",s.tools.set(i,s.tools.get(i).with("status","done"))).with("completed",s.completed.union(Set(i)))}
  // KnownOrUncertainOutcome: unresolved tools cannot be paired as known results.
  def canPair:bool = s.phase=="tools" and IDS.forall(i=>settled(s.tools.get(i)))
  action Pair = all {canPair,
    s'=s.with("paired",IDS).with("phase","ready")}
  def canRequest:bool = modelEnabled and s.operation<OPERATION_LIMIT
  action NextModel = {
    val useSteer=steerPending
    val useFollow=followPending and s.phase=="finishing" and (not(useSteer) or GLOBAL_FIFO)
    val ctx={steeringPending:steerPending,steeringUsed:useSteer,followUsed:useFollow,
      paired:IDS.forall(i=>s.tools.get(i).status=="absent" or s.paired.contains(i))}
    all {canRequest,
      s'=s.with("phase","model").with("modelEpoch",s.epoch).with("operation",s.operation+1)
        .with("steerApplied",s.steerApplied or useSteer).with("followApplied",s.followApplied or useFollow)
        .with("contexts",s.contexts.append(ctx))}
  }
  // A completed failure with no visible partial output. A barrier defers the
  // next intent; otherwise retry reserves its new identity atomically.
  action RetryModel = {
    val boundary=s.modelEpoch!=s.epoch or s.paused or s.cancelled
    all {s.phase=="model",s.operation<OPERATION_LIMIT,
      s'=if(boundary) s.with("phase","ready") else s.with("operation",s.operation+1)}
  }
  action Idle = s'=s
  action step = {
    nondet i=IDS.oneOf()
    nondet tools=Set(true,false).oneOf()
    nondet offer=s.offers.union(Set(EMPTY_GRANT)).oneOf()
    nondet answer_kind=Set(0,1,2).oneOf()
    any {Steer,FollowUp,Pause,Resume,Cancel,Response(tools),Authorize(i),
      Answer(offer,answer_kind),PolicyChange,Reserve(i),Suppress,
      Complete(i),Lose(i),Restart,Reconcile(i),Pair,NextModel,RetryModel,Idle}
  }
  val NoStaleReservation = s.reservations.listAll(r=>r.grant.epoch==r.epoch)
  val GrantBindsOperation = s.reservations.listAll(r=>r.grant.ticket==r.expected and r.grant.ticket.owner==r.owner and r.grant.policy==r.policy and r.grant.payload==r.call and r.grant.scope==0)
  val OldAuthorizationIsNoOp = s.authAccepted.listAll(a=>a.supplied==a.expected and a.policy==a.expectedPolicy)
  val PauseKeepsEpoch = s.pauseEpochs.listAll(p=>p._1==p._2)
  val ReservationsInCallOrder = s.reservations.indices().forall(i=>s.reservations.indices().forall(j=>i>=j or s.reservations[i].call<s.reservations[j].call))
  val ExclusiveAlone = IDS.forall(i=>s.tools.get(i).status!="running" or not(s.tools.get(i).exclusive) or IDS.forall(j=>j==i or s.tools.get(j).status!="running"))
  val ExclusiveWaitsForEarlier = s.reservations.listAll(r=>exclusiveWaited(r.before,i=>i<r.call,r.exclusive))
  val NoCrossingUnresolved = s.reservations.listAll(r=>noneCrossed(r.before,i=>i<r.call))
  val CallOrder = ReservationsInCallOrder and ExclusiveAlone and ExclusiveWaitsForEarlier and NoCrossingUnresolved
  val SuspensionStopsReservation = s.reservations.listAll(r=>not(r.paused) and not(r.cancelled))
  val CompletedWorkKept = s.completed.forall(i=>s.tools.get(i).status=="done")
  val SuppressedIsPaired = s.contexts.listAll(c=>c.paired)
  val SteerBeforeFollowUp = s.contexts.listAll(c=>not(c.steeringPending and c.followUsed))
  // Enabledness at quiescence, not a wall-clock/fairness theorem.
  val SteeringNotStuck = not(steerPending and s.phase!="model" and not(s.pauseAccepted) and not(s.cancelled) and s.operation<OPERATION_LIMIT
      and IDS.forall(i=>not(Set("authorizing","waiting","running","uncertain").contains(s.tools.get(i).status))))
    or (s.phase=="tools" and (IDS.forall(i=>settled(s.tools.get(i)))
      or IDS.exists(i=>SCHEDULABLE.contains(s.tools.get(i).status))))
    or (atBoundary and not(GLOBAL_FIFO and followPending and s.phase=="ready"))
  val CurrentReservationAuthority = NoStaleReservation and GrantBindsOperation and OldAuthorizationIsNoOp and SuspensionStopsReservation
  val Safe = CurrentReservationAuthority and CallOrder and PauseKeepsEpoch and SuspensionStopsReservation and CompletedWorkKept and SuppressedIsPaired and SteerBeforeFollowUp and SteeringNotStuck
  val NeverHeldGrantResumed = not(s.resumed and s.heldGrant!=NO_TICKET and s.reservations.listAny(r=>r.grant.ticket==s.heldGrant))
  run pauseHoldTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(ReceiveFor(0))
    .then(Pause).then(Resume).then(if(HOLD_ON_PAUSE) Reserve(0) else Suppress)
    .expect(NeverHeldGrantResumed==not(HOLD_ON_PAUSE) and PauseKeepsEpoch==HOLD_ON_PAUSE)
  run secondExclusiveTest = initWith(false,true).then(Response(true))
    .then(Authorize(0)).then(ReceiveFor(0)).then(Reserve(0)).then(Complete(0))
    .then(Authorize(1)).then(ReceiveFor(1)).then(Reserve(1))
    .expect(s.tools.get(1).exclusive and s.tools.get(1).status=="running" and ExclusiveAlone)
  // A call with an unknown result is not paired. A reconciliation ends it.
  run lostResultTest = initWith(false,false).then(Response(true))
    .then(Authorize(0)).then(ReceiveFor(0)).then(Reserve(0)).then(Authorize(1)).then(DenyCurrent(1)).then(Lose(0))
    .expect(Safe and s.tools.get(0).status=="uncertain" and not(IDS.forall(i=>settled(s.tools.get(i)))))
    .then(Reconcile(0)).then(Pair).expect(Safe and s.phase=="ready" and s.completed==Set(0))
  val NeverParallel = IDS.filter(i=>s.tools.get(i).status=="running").size()<2
  val NeverSteered = not(s.steerApplied)
  val NeverFollowed = not(s.followApplied)
  run orderTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(WaitCurrent(0))
    .then(Authorize(1)).then(ReceiveFor(1)).then(if(ORDERED_BARRIERS) DenyCurrent(0) else Idle).then(Reserve(1))
    .then(if(ORDERED_BARRIERS) Idle else ReceiveFor(0)).then(if(ORDERED_BARRIERS) Idle else Reserve(0))
    .expect(ReservationsInCallOrder==ORDERED_BARRIERS)
  run unresolvedDeniedTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(WaitCurrent(0))
    .then(Authorize(1)).then(ReceiveFor(1)).then(if(ORDERED_BARRIERS) DenyCurrent(0) else Reserve(1))
    .then(if(ORDERED_BARRIERS) Reserve(1) else DenyCurrent(0)).expect(NoCrossingUnresolved==ORDERED_BARRIERS)
  run policyTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(ReceiveFor(0))
    .then(PolicyChange).then(if(IGNORE_POLICY) Reserve(0) else Authorize(0))
    .expect(GrantBindsOperation==not(IGNORE_POLICY))
  run oldAuthorizationTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(Restart).then(Authorize(0))
    .then(Answer({call:0,payload:0,scope:0,policy:0,epoch:0,ticket:{owner:1,runId:1,operation:2}},0))
    .expect(OldAuthorizationIsNoOp==not(IGNORE_AUTH_ID))
  pure val OLD_OFFER:Grant = {call:0,payload:0,scope:0,policy:0,epoch:0,ticket:{owner:1,runId:1,operation:2}}
  run deniedReplayTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(Restart).then(Authorize(0))
    .then(Deny(OLD_OFFER)).expect(OldAuthorizationIsNoOp==not(IGNORE_AUTH_ID))
  run waitingReplayTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(Restart).then(Authorize(0))
    .then(WaitApproval(OLD_OFFER)).expect(OldAuthorizationIsNoOp==not(IGNORE_AUTH_ID))
  run latePauseTest = initWith(false,false).then(Response(true)).then(Authorize(0)).then(ReceiveFor(0))
    .then(Pause).then(if(LATE_PAUSE) Reserve(0) else Idle).expect(SuspensionStopsReservation==not(LATE_PAUSE))
  run fifoBoundaryTest = initWith(false,false).then(Response(false)).then(FollowUp).then(Steer).then(NextModel)
    .expect(SteerBeforeFollowUp==not(GLOBAL_FIFO))
  run fifoProgressTest = initWith(false,false).then(FollowUp).then(Steer).then(RetryModel)
    .expect(SteeringNotStuck==not(GLOBAL_FIFO))

}
module scheduling_fixed { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }
module scheduling_old_barrier { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=true,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }
module scheduling_old_order { import scheduling_protocol(ORDERED_BARRIERS=false,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }
module scheduling_old_auth { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=true,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }
module scheduling_old_fifo { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=true,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }

module scheduling_old_policy { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=true,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }
module scheduling_old_pause { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=false,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }

module scheduling_late_pause { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=true,OPERATION_LIMIT=12,POLICY_CHANGES=1).* }
