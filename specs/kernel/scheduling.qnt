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
  pure def settled(t:Tool):bool = t.status=="done" or t.status=="suppressed"
  def atBoundary:bool = s.phase=="ready" or s.phase=="finishing"
  def steerPending:bool = s.steerAccepted and not(s.steerApplied)
  def followPending:bool = s.followAccepted and not(s.followApplied)
  def modelEnabled:bool = s.operation<12 and atBoundary and not(s.pauseAccepted) and not(s.cancelled)
    and (s.phase=="ready" or steerPending or followPending)
    and not(GLOBAL_FIFO and steerPending and followPending and s.phase=="ready")
  def blockedBefore(i:int):bool = IDS.exists(j=>j<i and (
    not(settled(s.tools.get(j))) and (s.tools.get(j).status!="running"
      or s.tools.get(j).exclusive or s.tools.get(i).exclusive)))

  action Steer = all {not(s.steerAccepted),s'=s.with("steerAccepted",true).with("epoch",s.epoch+1)}
  action FollowUp = all {not(s.followAccepted),s'=s.with("followAccepted",true)}
  action Pause = all {not(s.pauseUsed),not(s.cancelled),
    s'=s.with("paused",not(LATE_PAUSE) or atBoundary).with("pauseAccepted",true).with("pauseUsed",true)
      .with("heldGrant",if(s.tools.get(0).status=="prepared") s.tools.get(0).auth else NO_TICKET).with("epoch",if(HOLD_ON_PAUSE) s.epoch else s.epoch+1)
      .with("pauseEpochs",s.pauseEpochs.append((s.epoch,if(HOLD_ON_PAUSE) s.epoch else s.epoch+1)))}
  action Resume = all {s.pauseAccepted,s'=s.with("paused",false).with("pauseAccepted",false).with("resumed",true)}
  action Cancel = all {not(s.cancelled),s'=s.with("cancelled",true).with("epoch",s.epoch+1)}
  action Response(withTools:bool):bool = all {
    s.phase=="model",
    s'=s.with("phase",if(withTools and s.tools.get(0).status=="absent") "tools" else "finishing")
      .with("tools",if(withTools and s.tools.get(0).status=="absent") IDS.mapBy(i=>s.tools.get(i).with("status","pending").with("epoch",s.modelEpoch)) else s.tools),
  }
  action Authorize(i:int):bool = {
    val t=s.tools.get(i)
    val ticket={owner:s.owner,runId:1,operation:s.operation+1}
    val g={call:i,payload:i,scope:0,policy:s.policy,epoch:t.epoch,ticket:ticket}
    all {s.phase=="tools",t.status=="pending",t.epoch==s.epoch,
      not(s.paused),not(s.cancelled),s.operation<12,
      s'=s.with("operation",s.operation+1).with("tools",s.tools.set(i,t.with("status","authorizing").with("auth",ticket))).with("offers",s.offers.union(Set(g)))}
  }
  // All three asynchronous answers bind the same historical offer. Old
  // waiting/denied answers cannot alter a replacement authorization either.
  action Answer(g:Grant,kind:int):bool = {
    val t=s.tools.get(g.call)
    val valid=(t.status=="authorizing" or (t.status=="waiting" and kind!=1) or IGNORE_AUTH_ID)
      and (IGNORE_AUTH_ID or (g.ticket==t.auth and g.ticket.owner==s.owner))
      and (IGNORE_POLICY or g.policy==s.policy) and g.epoch==s.epoch
    val status=if(kind==0) "prepared" else if(kind==1) "waiting" else "suppressed"
    all {s.offers.contains(g),
      s'=if(valid) s.with("tools",s.tools.set(g.call,t.with("status",status)))
        .with("approvals",if(kind==0) s.approvals.set(g.call,g) else s.approvals)
        .with("authAccepted",s.authAccepted.append({supplied:g.ticket,expected:t.auth,
          policy:g.policy,expectedPolicy:s.policy,kind:kind})) else s}
  }
  action WaitApproval(g:Grant):bool = Answer(g,1)
  action Deny(g:Grant):bool = Answer(g,2)
  action WaitCurrent(i:int):bool = {
    nondet g=s.offers.filter(g=>g.call==i and g.ticket==s.tools.get(i).auth).oneOf()
    WaitApproval(g)
  }
  action DenyCurrent(i:int):bool = {
    nondet g=s.offers.filter(g=>g.call==i and g.ticket==s.tools.get(i).auth).oneOf()
    Deny(g)
  }
  action PolicyChange = all {s.policy<1,
    s'=s.with("policy",s.policy+1).with("tools",IDS.mapBy(i=>{
      val t=s.tools.get(i)
      if(not(IGNORE_POLICY) and Set("authorizing","waiting","prepared").contains(t.status)) t.with("status","pending").with("auth",NO_TICKET) else t
    }))}
  // AtomicCommitBeforeObservation: each action commits before returning its effect.
  action Reserve(i:int):bool = {
    val t=s.tools.get(i)
    val g=s.approvals.get(i)
    val running=IDS.filter(j=>s.tools.get(j).status=="running")
    val ticket={owner:s.owner,runId:1,operation:s.operation+1}
    val r={call:i,grant:g,epoch:s.epoch,policy:s.policy,owner:s.owner,expected:t.auth,
      before:[s.tools.get(0).status,s.tools.get(1).status],exclusive:t.exclusive,paused:s.pauseAccepted,cancelled:s.cancelled}
    all {s.phase=="tools",t.status=="prepared",not(s.paused),not(s.cancelled),
      IGNORE_EPOCH or t.epoch==s.epoch,
      not(ORDERED_BARRIERS) or not(blockedBefore(i)),
      not(running.exists(j=>s.tools.get(j).exclusive)),
      not(t.exclusive) or running.size()==0,s.operation<12,
      s'=s.with("operation",s.operation+1).with("tools",s.tools.set(i,t.with("status","running").with("execution",ticket))).with("reservations",s.reservations.append(r))}
  }
  action Suppress = all {s.phase=="tools",
    IDS.exists(i=>s.tools.get(i).epoch!=s.epoch and Set("pending","authorizing","waiting","prepared").contains(s.tools.get(i).status)),
    s'=s.with("tools",IDS.mapBy(i=>{
      val t=s.tools.get(i)
      if(t.epoch!=s.epoch and Set("pending","authorizing","waiting","prepared").contains(t.status)) t.with("status","suppressed") else t
    }))}
  action Complete(i:int):bool = all {s.tools.get(i).status=="running",
    s'=s.with("tools",s.tools.set(i,s.tools.get(i).with("status","done"))).with("completed",s.completed.union(Set(i)))}
  action Restart = all {s.owner<3,
    s'=s.with("owner",s.owner+1).with("tools",IDS.mapBy(i=>{
      val t=s.tools.get(i)
      if(t.status=="running") t.with("status","uncertain")
      else if(Set("authorizing","waiting","prepared").contains(t.status)) t.with("status","pending").with("auth",NO_TICKET) else t
    })).with("phase",if(s.phase=="model") "ready" else s.phase)}
  action Reconcile(i:int):bool = all {s.tools.get(i).status=="uncertain",
    s'=s.with("tools",s.tools.set(i,s.tools.get(i).with("status","done"))).with("completed",s.completed.union(Set(i)))}
  // KnownOrUncertainOutcome: unresolved tools cannot be paired as known results.
  action Pair = all {s.phase=="tools",IDS.forall(i=>settled(s.tools.get(i))),
    s'=s.with("paired",IDS).with("phase","ready")}
  action NextModel = {
    val useSteer=steerPending
    val useFollow=followPending and s.phase=="finishing" and (not(useSteer) or GLOBAL_FIFO)
    val ctx={steeringPending:steerPending,steeringUsed:useSteer,followUsed:useFollow,
      paired:IDS.forall(i=>s.tools.get(i).status=="absent" or s.paired.contains(i))}
    all {modelEnabled,s.operation<12,
      s'=s.with("phase","model").with("modelEpoch",s.epoch).with("operation",s.operation+1)
        .with("steerApplied",s.steerApplied or useSteer).with("followApplied",s.followApplied or useFollow)
        .with("contexts",s.contexts.append(ctx))}
  }
  // A completed failure with no visible partial output. A barrier defers the
  // next intent; otherwise retry reserves its new identity atomically.
  action RetryModel = {
    val boundary=s.modelEpoch!=s.epoch or s.paused or s.cancelled
    all {s.phase=="model",s.operation<12,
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
      Complete(i),Restart,Reconcile(i),Pair,NextModel,RetryModel,Idle}
  }
  val NoStaleReservation = s.reservations.listAll(r=>r.grant.epoch==r.epoch)
  val GrantBindsOperation = s.reservations.listAll(r=>r.grant.ticket==r.expected and r.grant.ticket.owner==r.owner and r.grant.policy==r.policy and r.grant.payload==r.call and r.grant.scope==0)
  val OldAuthorizationIsNoOp = s.authAccepted.listAll(a=>a.supplied==a.expected and a.policy==a.expectedPolicy)
  val PauseKeepsEpoch = s.pauseEpochs.listAll(p=>p._1==p._2)
  val ReservationsInCallOrder = s.reservations.indices().forall(i=>s.reservations.indices().forall(j=>i>=j or s.reservations[i].call<s.reservations[j].call))
  val ExclusiveAlone = IDS.forall(i=>s.tools.get(i).status!="running" or not(s.tools.get(i).exclusive) or IDS.forall(j=>j==i or s.tools.get(j).status!="running"))
  val ExclusiveWaitsForEarlier = s.reservations.listAll(r=>not(r.exclusive) or r.before.indices().forall(i=>i>=r.call or Set("done","suppressed").contains(r.before[i])))
  val NoCrossingUnresolved = s.reservations.listAll(r=>r.before.indices().forall(i=>i>=r.call or Set("done","suppressed","running").contains(r.before[i])))
  val CallOrder = ReservationsInCallOrder and ExclusiveAlone and ExclusiveWaitsForEarlier and NoCrossingUnresolved
  val SuspensionStopsReservation = s.reservations.listAll(r=>not(r.paused) and not(r.cancelled))
  val CompletedWorkKept = s.completed.forall(i=>s.tools.get(i).status=="done")
  val SuppressedIsPaired = s.contexts.listAll(c=>c.paired)
  val SteerBeforeFollowUp = s.contexts.listAll(c=>not(c.steeringPending and c.followUsed))
  // Enabledness at quiescence, not a wall-clock/fairness theorem.
  val SteeringNotStuck = not(steerPending and s.phase!="model" and not(s.pauseAccepted) and not(s.cancelled) and s.operation<12
      and IDS.forall(i=>not(Set("authorizing","waiting","running","uncertain").contains(s.tools.get(i).status))))
    or (s.phase=="tools" and (IDS.forall(i=>settled(s.tools.get(i)))
      or IDS.exists(i=>Set("pending","prepared").contains(s.tools.get(i).status))))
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
module scheduling_fixed { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false).* }
module scheduling_old_barrier { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=true,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false).* }
module scheduling_old_order { import scheduling_protocol(ORDERED_BARRIERS=false,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false).* }
module scheduling_old_auth { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=true,GLOBAL_FIFO=false,LATE_PAUSE=false).* }
module scheduling_old_fifo { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=true,LATE_PAUSE=false).* }

module scheduling_old_policy { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=true,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false).* }
module scheduling_old_pause { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=false,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false).* }

module scheduling_late_pause { import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=true).* }
