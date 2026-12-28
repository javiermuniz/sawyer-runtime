// Nested tool calls: the calls that a running call of the model makes.
//
// This model does not describe the round on its own. It imports
// scheduling.qnt as the instance `top`: the two calls of the model, the epoch,
// pause, cancel, steer, the policy revision, the owner, restart, and the order
// rule. Each of the two model calls can be a parent, and each can end with an
// unknown result. This model adds the nested records and their rules only.
//
// Mapping to the checkpoint: `top::s.tools` is the list `tools`. `n.children`
// is the separate list `nested`, in the order of the calls. Slot `c` is the
// record with index `c`. The status `done` is the receipt of a nested call.
// It has no result value in the model and none in the checkpoint.
//
// The checkpoint does not store the start gate `sealed`. `closing` and `aborted`
// are facts of the controller: the tool of a parent ended, and a nested call
// has an abort request. `lost` is a ghost: the tool of that nested call gave
// no known outcome. The replay on the checkpoint does not read them. The
// controller tests check their rules.
//
// Each action that the kernel can refuse is total here: it changes nothing
// when the kernel refuses it. Thus a replay also checks each refusal.
module nested_protocol {
  import runtime_types.* from "./types"
  const SKIP_GRANT: bool         // a dispatch reservation with no committed grant
  const RUN_DENIED: bool         // a denial returns the call to authorization
  const IGNORE_BARRIER: bool     // a call behind a steer or cancel barrier is made or starts
  const IGNORE_PAUSE: bool       // a call starts while the run is paused
  const IGNORE_PARENT: bool      // a call is made or starts after the end of its parent
  const KEEP_UNSTARTED: bool     // the end of the parent keeps calls that did not start
  const END_WITH_RUNNING: bool   // a known parent result commits while a nested call runs
  const KEEP_PARENT: bool        // a parent result commits as known after an unknown nested result
  const EARLY_UNKNOWN: bool      // an unknown nested result ends the parent while its tool runs
  const IGNORE_UNKNOWN: bool     // a nested call is made or starts after an unknown nested result
  const WAIT_FOR_SIBLING: bool   // the scheduler starts no nested call while a different model call is unknown
  const REPLAY_ON_RESTART: bool  // recovery returns a nested call to authorization
  const ACCEPT_STALE: bool       // an answer changes a call that is not current
  const IGNORE_ORDER: bool       // no order rule, no exclusive rule and no capacity between nested calls
  const PARENT_SCOPE: bool       // the exclusive rule and the capacity see the nested calls of one parent only
  const WAIT_EXCLUSIVE: bool     // an exclusive nested call waits for each other model call, also for one that waits
  const NO_NEST_LIMIT: bool      // one parent makes nested calls with no limit
  const EARLY_RECONCILE: bool    // a reconciliation ends a parent while its nested call runs
  const CLOSE_WAITS: bool        // the end of a parent tool sends no abort request to its nested calls
  const ABORT_IS_DONE: bool      // a nested call with an abort request always gets a known receipt
  const SILENT_RECOVERY: bool    // recovery gives a nested call an unknown result with no event
  const RECONCILE_PARENT: bool   // a reconciliation ends a parent whose nested call has an unknown result
  const DROP_HELD: bool          // the known result of a parent is dropped when a nested call is unknown
  const ABORT_BEFORE_CLOSE: bool // the controller ends the family of a tool before the close commits
  const RECONCILE_RUNNING: bool  // a nested call is reconciled while its parent runs
  const LIST_BY_TOOL: bool       // the tool of a parent gives the list of its nested calls in its own result
  const LIST_FROM_LOG: bool      // a reader makes the list of the nested calls from the records and the events
  const REFUSE_EXCLUSIVE: bool   // an exclusive nested call of a parallel parent is suppressed
  const INHERIT_MODE: bool       // a nested call of an exclusive parent gets an exclusive grant
  const BESIDE_NESTED: bool      // an exclusive nested call starts while a nested call of a different parent runs
  const BESIDE_MODEL: bool       // an exclusive nested call starts beside a different model call that does not wait
  const START_NESTED_BESIDE: bool // a nested call starts while an exclusive nested call of a different parent runs
  const START_MODEL_BESIDE: bool // a call of the model starts while an exclusive nested call runs
  const START_BESIDE_UNKNOWN: bool // a call starts while an exclusive nested call has an unknown result
  const WAITS_UNGRANTED: bool    // a parent waits when its exclusive nested call has no grant yet
  const LATER_FIRST: bool        // the scheduler takes the last call with an effect, and not the first one
  const BESIDE_CLOSED: bool      // an exclusive nested call starts beside a model call that closed its nested calls and still runs
  const ABORT_ON_SEAL: bool      // a seal sends an abort request before the close
  const LIST_AT_CLOSE: bool      // the answer of a close has the list before each nested call has its end
  const NOT_RUN_AS_ERROR: bool   // a call that did not run gets the end of a tool error
  // Not an old rule: the number of changes of the policy revision in one
  // run. scheduling.qnt has the constant.
  const POLICY_CHANGES: int
  import scheduling_protocol(ORDERED_BARRIERS=true,HOLD_ON_PAUSE=true,IGNORE_EPOCH=false,IGNORE_POLICY=false,IGNORE_AUTH_ID=false,GLOBAL_FIFO=false,LATE_PAUSE=false,OPERATION_LIMIT=20,POLICY_CHANGES=POLICY_CHANGES) as top from "./scheduling"
  // The kernel limit for the nested records of one parent (`Limits::nested`).
  pure val NEST_LIMIT = 2
  // The capacity of the round for nested calls that run (`Limits::parallel`).
  pure val PARALLEL = 2
  // One slot more than two parents can fill. Thus only the kernel limit
  // refuses a call in the correct model, and never the size of the model.
  pure val SLOTS = 0.to(4)
  pure val UNSTARTED = top::UNRESERVED
  pure val OFFERED = top::OFFERED
  type NGrant = {call:int, policy:int, epoch:int, ticket:Ticket}
  type Child = {parent:int, status:str, auth:Ticket, exclusive:bool, grant:NGrant}
  // One dispatch reservation of a nested call, with the facts of that commit.
  // `orphan`: the controller had ended the family of the parent tool, so
  // the dispatch finds no live parent. `passed`: the scheduler made the
  // reservation while an earlier record had an effect.
  type Start = {call:int, grant:NGrant, expected:Ticket, policy:int, epoch:int, current:int, owner:int,
    parent:str, paused:bool, cancelled:bool, denied:bool, unknown:bool, before:List[str], exclusive:bool,
    orphan:bool, passed:bool, alone:bool}
  type Accepted = {supplied:Ticket, expected:Ticket, policy:int, expectedPolicy:int,
    epoch:int, current:int, parent:str, kind:int}
  // One recorded call: the state of the parent, and the records that the
  // parent had before it.
  type Made = {owner:int, parent:str, stale:bool, unknown:bool}
  // One committed result of a parent that its tool gave. `unknown`: a nested
  // call of the parent had an unknown result at that commit.
  // `saw`: a nested call of the parent had an unknown result at some time
  // before, also if a reconciliation gave that call a known receipt later.
  type End = {parent:int, known:bool, saw:bool}
  // One receipt of a nested call, with the state of its parent at that commit.
  type Receipt = {call:int, parent:str}
  // One reconciliation of a model call. `gave`: the tool of that call gave
  // a known result before. `held`: the kernel had that result.
  type Reconciled = {parent:int, gave:bool, held:bool}
  // One nested call in the result message of its parent, with its end.
  type Listed = {call:int, end:str}
  // ended: how a model call left the running state. "none", "tool" (its own
  // result), "restart", or "nested" (the result of a nested call).
  type State = {made:int, children:int -> Child, offers:Set[NGrant], starts:List[Start],
    accepted:List[Accepted], denied:Set[int], nests:List[Made], ends:List[End], ended:int -> str,
    sealed:Set[int], closing:Set[int], aborted:Set[int], lost:Set[int], announced:Set[int], dropped:Set[int],
    gave:Set[int], held:Set[int], reconciled:List[Reconciled],
    // History for the invariants. `saw`: the parents with a nested call that
    // had an unknown result at some time. `executing`: the model calls with
    // a dispatch, no result of their tool, and no restart since. `ending`
    // and `orphaned` are facts of the controller: the tool of the call
    // ended, and the family of abort signals of the call is gone.
    saw:Set[int], receipts:List[Receipt], executing:Set[int], ending:Set[int], orphaned:Set[int],
    // The model calls with a result message, and the list of the nested
    // calls in each message. `log`: the tool records, the nested records
    // and the events of the round are in the checkpoint.
    messages:Set[int], results:int -> List[Listed], log:bool,
    // The mode of a nested call. `sequential` is a fact of the controller:
    // the nested calls whose own tool is exclusive. `refused`: the nested
    // calls that the kernel suppressed because of the mode of their grant.
    // `waited`: for each nested call, the number of dispatch reservations
    // of other calls while it had an exclusive grant and waited.
    sequential:Set[int], refused:Set[int], waited:int -> int,
    // The answers of the closes. `answered`: the tool of the call asked for
    // the end of its nested calls, and it got the answer. `closed`: the
    // list of the nested calls in that answer. `unknownStarts`: the model
    // calls that started while an exclusive nested call had an unknown result.
    // `notRun` and `notRunParents`: the nested calls and model calls that had
    // a dispatch reservation and did not enter their tool.
    answered:Set[int], closed:int -> List[Listed], unknownStarts:Set[int],
    notRun:Set[int], notRunParents:Set[int]}
  pure val EMPTY_GRANT:NGrant = {call:0,policy:0,epoch:0,ticket:NO_TICKET}
  pure val ABSENT:Child = {parent:0,status:"absent",auth:NO_TICKET,exclusive:false,grant:EMPTY_GRANT}
  pure val EMPTY:State = {made:0,children:SLOTS.mapBy(_=>ABSENT),offers:Set(),starts:[],accepted:[],
    denied:Set(),nests:[],ends:[],ended:Set(0,1).mapBy(_=>"none"),sealed:Set(),closing:Set(),aborted:Set(),lost:Set(),announced:Set(),dropped:Set(),gave:Set(),held:Set(),reconciled:[],
    saw:Set(),receipts:[],executing:Set(),ending:Set(),orphaned:Set(),
    messages:Set(),results:Set(0,1).mapBy(_=>[]),log:true,
    sequential:Set(),refused:Set(),waited:SLOTS.mapBy(_=>0),answered:Set(),closed:Set(0,1).mapBy(_=>[]),unknownStarts:Set(),
    notRun:Set(),notRunParents:Set()}
  var n: State
  action initWith(exclusive0:bool,exclusive1:bool):bool = all {top::initWith(exclusive0,exclusive1),n'=EMPTY}
  action init = all {top::init,n'=EMPTY}
  // An initial state for a search of a model that imports this one: a seed.
  // Such a model cannot write the state of the round.
  action initAt(seed:{top:top::State,nested:State}):bool = all {top::s'=seed.top,n'=seed.nested}

  // The names of the round, for a module that imports this one. Such a
  // module does not see the instance `top`.
  // The record type `Grant` of scheduling.qnt. An alias of a qualified type
  // does not parse.
  type ModelGrant = {call:int, payload:int, scope:int, policy:int, epoch:int, ticket:Ticket}
  pure val EMPTY_MODEL_GRANT:ModelGrant = top::EMPTY_GRANT
  pure val CALLS = top::IDS
  def round:top::State = top::s
  // The condition of each step of the round that needs no input of a host.
  // A model that imports this one replays a real run with them: it takes
  // these steps before it takes an input. scheduling.qnt has each condition,
  // and its action reads the same definition.
  def canRespond:bool = top::canRespond
  def canModelAuthorize(p:int):bool = top::canAuthorize(p)
  def canModelReserve(p:int):bool = top::canReserve(p) and not(modelHeld)
  def canPair:bool = top::canPair
  def canRequest:bool = top::canRequest
  def modelAccepts(g:top::Grant,kind:int):bool = top::accepts(g,kind)
  def child(c:int):Child = n.children.get(c)
  def status(c:int):str = child(c).status
  def tool(p:int):top::Tool = top::s.tools.get(p)
  def runs(p:int):bool = tool(p).status=="running"
  // A nested call has the epoch of its parent.
  def stale(p:int):bool = tool(p).epoch!=top::s.epoch
  def kids(p:int):Set[int] = SLOTS.filter(c=>status(c)!="absent" and child(c).parent==p)
  def unknownOf(p:int):bool = kids(p).exists(c=>status(c)=="uncertain")
  def running:Set[int] = SLOTS.filter(c=>status(c)=="running")
  def runningOf(p:int):Set[int] = running.filter(c=>child(c).parent==p)
  def statuses:List[str] = [status(0),status(1),status(2),status(3),status(4)]
  // The order rule of scheduling.qnt, between the nested calls of one parent.
  def blockedBefore(c:int):bool = kids(child(c).parent).exists(d=>d<c
    and top::orderBlocks(status(d),child(d).exclusive,child(c).exclusive))
  def suppressed(which:Set[int]):int -> Child = SLOTS.mapBy(c=>
    if(which.contains(c) and UNSTARTED.contains(status(c))) child(c).with("status","suppressed") else child(c))
  // The nested calls of `p` in `records`, in the order of the calls,
  // with the end of each one.
  pure val ORDER = [0,1,2,3,4]
  pure def listed(p:int,records:int -> Child):List[Listed] = ORDER.select(c=>records.get(c).status!="absent" and records.get(c).parent==p)
    .foldl([],(l,c)=>l.append({call:c,end:records.get(c).status}))
  action keepTop = top::s'=top::s
  action Idle = all {keepTop,n'=n}

  // A running call makes one more call. The kernel refuses the call, and
  // records nothing, in four cases: after the end of the parent, behind a
  // control barrier, after an unknown result of an earlier nested call of
  // the parent, and at the limit for the records of one parent. Thus a tool
  // that continues to make calls adds no record. The model has no bound of
  // its own for this action. A tool that ended makes no call: the controller
  // takes no call from it.
  // The kernel records a call of `p`. A model that imports this one reads
  // this answer: the caller gets it at once.
  def admits(p:int):bool = (runs(p) or IGNORE_PARENT) and (not(stale(p)) or IGNORE_BARRIER)
    and (not(unknownOf(p)) or IGNORE_UNKNOWN) and (kids(p).size()<NEST_LIMIT or NO_NEST_LIMIT)
  // `exclusive` is the mode of the tool of the nested call. The controller
  // gives the grant that mode. The mode of the parent has no effect: the
  // old rule gave each nested call of an exclusive parent an exclusive grant.
  action Nest(p:int,exclusive:bool):bool = {
    val c=n.made
    val earlier=kids(p).size()
    val recorded=admits(p)
    val mode=exclusive or (INHERIT_MODE and tool(p).exclusive)
    all {SLOTS.contains(c),tool(p).execution!=NO_TICKET,not(n.closing.contains(p)),not(n.ending.contains(p)),keepTop,
      n'=if(recorded) n.with("made",c+1)
        .with("children",n.children.set(c,ABSENT.with("parent",p).with("status","pending").with("exclusive",mode)))
        .with("nests",n.nests.append({owner:p,parent:tool(p).status,stale:stale(p),unknown:unknownOf(p)}))
        .with("sequential",if(exclusive) n.sequential.union(Set(c)) else n.sequential)
        else n}
  }
  def canAuthorize(c:int):bool = status(c)=="pending" and runs(child(c).parent) and not(stale(child(c).parent))
    and not(top::s.paused) and not(top::s.cancelled) and top::s.operation<top::OPERATION_LIMIT
  action Authorize(c:int):bool = {
    val ticket={owner:top::s.owner,runId:1,operation:top::s.operation+1}
    val g={call:c,policy:top::s.policy,epoch:tool(child(c).parent).epoch,ticket:ticket}
    if(canAuthorize(c)) all {top::s'=top::s.with("operation",top::s.operation+1),
      n'=n.with("children",n.children.set(c,child(c).with("status","authorizing").with("auth",ticket)))
        .with("offers",n.offers.union(Set(g)))}
    else Idle
  }
  // Each answer binds one historical offer. An answer for an offer that is
  // not current changes nothing: after a barrier, after a policy change,
  // after the end of the parent, and after a restart.
  //
  // A grant for an exclusive call does not need a parent with an exclusive
  // grant. The call gets its grant, and its dispatch waits: see
  // `canReserve`. The old rule suppressed the call of a parallel parent.
  // The kernel takes the answer `kind` to the offer `g` of a nested call:
  // the offer still binds its call.
  def accepts(g:NGrant,kind:int):bool = {
    val k=child(g.call)
    val current=g.ticket==k.auth and g.ticket.owner==top::s.owner and g.policy==top::s.policy
      and g.epoch==top::s.epoch and runs(k.parent)
    top::answerable(k.status,kind) and (current or ACCEPT_STALE)
  }
  action Answer(g:NGrant,kind:int):bool = {
    val k=child(g.call)
    val p=k.parent
    val valid=accepts(g,kind)
    val alone=not(k.exclusive) or tool(p).exclusive or not(REFUSE_EXCLUSIVE)
    val answered=if(kind==0 and not(alone)) "suppressed" else if(kind==2 and RUN_DENIED) "pending"
      else top::answered(kind)
    all {n.offers.contains(g),keepTop,
      n'=if(valid) n.with("children",n.children.set(g.call,k.with("status",answered)
          .with("grant",if(kind==0 and alone) g else k.grant)))
        .with("refused",if(kind==0 and not(alone)) n.refused.union(Set(g.call)) else n.refused)
        .with("denied",if(kind==2) n.denied.union(Set(g.call)) else n.denied)
        .with("accepted",n.accepted.append({supplied:g.ticket,expected:k.auth,policy:g.policy,
          expectedPolicy:top::s.policy,epoch:g.epoch,current:top::s.epoch,parent:tool(p).status,kind:kind})) else n}
  }
  def currentOffers(c:int):Set[NGrant] = top::currentOf(n.offers,c,child(c).auth)
  action AnswerCurrent(c:int,kind:int):bool = {
    nondet g=currentOffers(c).oneOf()
    Answer(g,kind)
  }
  action PolicyChange = all {top::PolicyChange,
    n'=n.with("children",SLOTS.mapBy(c=>top::reauthorized(child(c))))}
  // The exclusive rule of the round for nested calls. An exclusive nested
  // call runs alone: no other nested call runs beside it, of each parent,
  // and no call of the model works beside it.
  //
  // A call of the model that waits does not work. `queued(j)`: call `j` has
  // a nested call with an exclusive grant and no dispatch. The tool of `j`
  // asked for that call, and it waits for the scheduler. Without this
  // exception, two parallel parents that each ask for an exclusive nested
  // call never end: each nested call waits for the end of the other parent,
  // and each parent waits for its nested call. See the fault WAIT_EXCLUSIVE.
  //
  // The exception needs the grant. Before the grant, the kernel does not
  // know the mode of the call, and the host can deny the call: the tool then
  // continues. See the fault WAITS_UNGRANTED.
  def queued(j:int):bool = kids(j).exists(d=>child(d).exclusive and status(d)=="prepared")
  // Call `j` asked for an exclusive nested call that has no dispatch and no end.
  def asks(j:int):bool = kids(j).exists(d=>child(d).exclusive and UNSTARTED.contains(status(d)))
  def waits(j:int):bool = queued(j) or (WAITS_UNGRANTED and asks(j))
  def exclusiveRuns:bool = running.exists(d=>child(d).exclusive)
  def exclusiveUnknown:bool = SLOTS.exists(d=>child(d).exclusive and status(d)=="uncertain")
  // An exclusive nested call holds later starts while it runs or has an
  // unknown result. The old rule held only while it ran.
  def holdsExclusive(d:int):bool = child(d).exclusive
    and (status(d)=="running" or (status(d)=="uncertain" and not(START_BESIDE_UNKNOWN)))
  def exclusiveHolds:bool = SLOTS.exists(d=>holdsExclusive(d))
  // A different model call runs and works: an exclusive nested call of `p`
  // waits for its end, or for its next exclusive nested call.
  def working(p:int):bool = top::IDS.exists(j=>j!=p and runs(j) and (not(waits(j)) or WAIT_EXCLUSIVE)
    and not(BESIDE_CLOSED and toolEnded(j)))
  def canReserve(c:int):bool = {
    val k=child(c)
    val p=k.parent
    val granted=(k.status=="prepared" and k.grant.policy==top::s.policy)
      or (SKIP_GRANT and UNSTARTED.contains(k.status))
    val siblings=runningOf(p)
    val ordered=not(blockedBefore(c)) and not(siblings.exists(d=>child(d).exclusive))
      and (not(k.exclusive) or siblings.size()==0)
    val capacity=(if(PARENT_SCOPE) siblings else running).size()<PARALLEL
    // The nested calls of the other parents that run.
    val strangers=running.filter(d=>child(d).parent!=p)
    // No call starts while an exclusive nested call of a different parent runs
    // or has an unknown result.
    val behind=SLOTS.exists(d=>child(d).parent!=p and holdsExclusive(d)) and not(START_NESTED_BESIDE)
    val beside=(strangers.size()>0 and not(BESIDE_NESTED)) or (working(p) and not(BESIDE_MODEL))
    val alone=PARENT_SCOPE or (not(behind) and not(k.exclusive and beside))
    granted and (runs(p) or IGNORE_PARENT)
      and ((not(stale(p)) and not(top::s.cancelled)) or IGNORE_BARRIER)
      and (not(top::s.paused) or IGNORE_PAUSE) and ((ordered and capacity) or IGNORE_ORDER)
      and alone and top::s.operation<top::OPERATION_LIMIT
  }
  // One more dispatch reservation of a call of `p`, or of the model call
  // `p`. Each nested call of a different parent that has an exclusive
  // grant and waits for the scheduler counts it.
  def overtaken(p:int):int -> int = SLOTS.mapBy(x=>n.waited.get(x)
    + (if(status(x)=="prepared" and child(x).exclusive and child(x).parent!=p and runs(child(x).parent)) 1 else 0))
  // `scheduler`: the scheduler chose the call. A host can also reserve the
  // dispatch of one call that it names.
  action reserve(c:int,scheduler:bool):bool = {
    val k=child(c)
    val p=k.parent
    val start={call:c,grant:k.grant,expected:k.auth,policy:top::s.policy,epoch:tool(p).epoch,
      current:top::s.epoch,owner:top::s.owner,parent:tool(p).status,paused:top::s.paused,
      cancelled:top::s.cancelled,denied:n.denied.contains(c),unknown:unknownOf(p),before:statuses,
      exclusive:k.exclusive,orphan:n.orphaned.contains(p),
      passed:scheduler and SLOTS.exists(d=>d<c and (canAuthorize(d) or canReserve(d))),
      // An observation of the state before the commit. It does not read
      // the guard: no nested call of a different parent runs, and each
      // other call of the model that runs has an exclusive nested call
      // with a grant and no dispatch.
      alone:running.forall(d=>child(d).parent==p) and top::IDS.forall(j=>j==p or not(runs(j)) or queued(j))}
    if(canReserve(c)) all {top::s'=top::s.with("operation",top::s.operation+1),
      n'=n.with("children",n.children.set(c,k.with("status","running"))).with("starts",n.starts.append(start))
        .with("waited",overtaken(p))}
    else Idle
  }
  action Reserve(c:int):bool = reserve(c,false)
  // The scheduler invalidates each call with no dispatch reservation behind
  // a barrier: the calls of the model, and their nested calls.
  def staleKids:Set[int] = SLOTS.filter(c=>UNSTARTED.contains(status(c)) and stale(child(c).parent))
  action Suppress = all {
    if(top::staleWork) top::Suppress else keepTop,
    n'=n.with("children",suppressed(staleKids))}

  // One step of the production scheduler while a call of the model runs.
  // It invalidates stale calls. If none is stale, it takes the first effect
  // of a nested call, in the order of the records: an authorization or a
  // dispatch reservation. The nested calls come before each wait for the
  // calls of the model. Thus an unknown result of a different model call
  // does not stop them. The guard leaves out the states where the scheduler
  // can take an effect for a call of the model, which scheduling.qnt owns.
  def effect(c:int):bool = canAuthorize(c) or canReserve(c)
  def hasEffect:bool = SLOTS.exists(c=>effect(c))
  // The order rule of the scheduler: the first record with an effect. Thus
  // two exclusive nested calls that can both start have a fixed order: the
  // order in which the kernel recorded the calls.
  def first:int = SLOTS.filter(c=>effect(c)).fold(if(LATER_FIRST) -1 else 5,(a,b)=>if((b<a)==not(LATER_FIRST)) b else a)
  def modelUnknown:bool = top::IDS.exists(i=>tool(i).status=="uncertain")
  def siblingBlocks:bool = WAIT_FOR_SIBLING and modelUnknown
  def staleAny:bool = top::staleWork or staleKids.size()>0
  // While an exclusive nested call runs or has an unknown result, the
  // scheduler takes no effect for a call of the model.
  def noModelEffect:bool = modelUnknown or top::s.paused or top::s.cancelled or exclusiveHolds
    or top::IDS.forall(i=>not(top::SCHEDULABLE.contains(tool(i).status)))
  // What one step of the scheduler does. The action and the progress
  // invariant read this one definition.
  def scheduled:str = if(staleAny) "suppress" else if(siblingBlocks or not(hasEffect)) "wait"
    else if(canAuthorize(first)) "authorize" else "reserve"
  // The scheduler takes this step. `canSchedule` is a step with an effect.
  def scheduling:bool = top::s.phase=="tools" and top::IDS.exists(i=>runs(i))
    and (staleAny or hasEffect or noModelEffect)
  def canSchedule:bool = scheduling and scheduled!="wait"
  action Schedule = all {scheduling,
    if(scheduled=="suppress") Suppress
    else if(scheduled=="wait") Idle
    else if(scheduled=="authorize") Authorize(first) else reserve(first,true)}

  // The receipt of a nested call. An unknown result ends the nested calls
  // of the parent: each one that did not start is suppressed. The parent
  // still runs, because its tool still executes.
  //
  // `gave` is the outcome that the tool gave. An abort request does not
  // change it: a tool that stops in the middle of an effect gives no known
  // outcome, and the receipt is then an unknown result. This is the rule
  // for a tool at a cancel of the run too.
  action Complete(c:int,gave:bool):bool = {
    val p=child(c).parent
    val known=gave or (ABORT_IS_DONE and n.aborted.contains(c))
    val ends=not(known) and runs(p)
    val rest=if(ends and not(IGNORE_UNKNOWN)) suppressed(kids(p)) else n.children
    val early=ends and EARLY_UNKNOWN
    all {status(c)=="running",
      if(early) top::Lose(p) else keepTop,
      n'=n.with("children",rest.set(c,child(c).with("status",if(known) "done" else "uncertain")))
        .with("ended",if(early) n.ended.set(p,"nested") else n.ended)
        .with("saw",if(known) n.saw else n.saw.union(Set(p)))
        .with("receipts",n.receipts.append({call:c,parent:tool(p).status}))
        .with("lost",if(gave) n.lost else n.lost.union(Set(c)))
        .with("announced",if(known) n.announced else n.announced.union(Set(c)))}
  }
  // A nested call had a dispatch reservation, and the controller did not start
  // its tool (list changed, interrupted, parent ended, parent sealed, or
  // mismatch). The call gets a known end "not_run", different from an error of
  // a tool that ran.
  action NotRunNested(c:int):bool = {
    val p=child(c).parent
    all {status(c)=="running",
      keepTop,
      n'=n.with("children",n.children.set(c,child(c).with("status",if(NOT_RUN_AS_ERROR) "done" else "not_run")))
        .with("receipts",n.receipts.append({call:c,parent:tool(p).status}))
        .with("notRun",n.notRun.union(Set(c)))}
  }
  // The tool of a parent ended. Its result waits for the receipt of each
  // nested call that runs. The controller sends an abort request to each of
  // them, so that the wait does not depend on a cancel of the run. A nested
  // call with no dispatch is suppressed.
  def abortRequests(p:int):Set[int] = if(CLOSE_WAITS) n.aborted else n.aborted.union(runningOf(p))
  // Only the controller sees the seal. A later call on the handle is refused
  // locally. Nest is kernel admission, so it can still receive an earlier
  // request. A reservation is not entry. BeginNested in tool_list.qnt checks
  // this gate after reservation and before it starts the tool.
  def sealed(p:int):bool = n.sealed.contains(p)
  def startAllowed(c:int):bool = not(sealed(child(c).parent))
  action Seal(p:int):bool = all {runs(p),not(n.closing.contains(p)),not(n.ending.contains(p)),keepTop,
    n'=n.with("sealed",n.sealed.union(Set(p)))
      .with("aborted",if(ABORT_ON_SEAL) abortRequests(p) else n.aborted)}
  // The close is the kernel commit. The controller ends the family of abort
  // signals after that commit: the commit suppresses each call with no
  // dispatch, so no call of this parent starts with no family.
  action Close(p:int):bool = all {runs(p),not(n.closing.contains(p)),keepTop,
    n'=n.with("sealed",n.sealed.exclude(Set(p))).with("children",suppressed(kids(p))).with("closing",n.closing.union(Set(p)))
      .with("aborted",abortRequests(p)).with("orphaned",n.orphaned.union(Set(p)))}
  // A tool can close its nested calls before its own end, and wait for the
  // answer: a script that stopped, and that gives the list of its calls in
  // its result. The close is the action `Close`. The answer comes when each
  // nested call of the parent has its end: a call with no dispatch was
  // suppressed at the close, and a call that runs gives its receipt after
  // its abort request. The answer has the list of the nested calls of the
  // parent, each with its end. Only a tool that executes gets an answer.
  // A tool that does not ask gets none, and the close is then the close of
  // today.
  // The old rule gave the list at the close, when a call can still run.
  pure val ENDS = Set("done","not_run","suppressed","uncertain")
  def closeReady(p:int):bool = n.closing.contains(p) and n.executing.contains(p)
    and (kids(p).forall(c=>ENDS.contains(status(c))) or LIST_AT_CLOSE)
  // The list in the answer of a close of `p` in this state.
  def closeList(p:int):List[Listed] = listed(p,n.children)
  // The action is total: before each call has its end, the tool gets no
  // answer, and nothing changes.
  action CloseAnswer(p:int):bool = all {keepTop,
    n'=if(closeReady(p) and not(n.answered.contains(p)))
      n.with("answered",n.answered.union(Set(p))).with("closed",n.closed.set(p,closeList(p))) else n}
  // The tool of a parent ended, and the close did not commit yet. This is a
  // step of the controller. A nested call of the parent that had its grant
  // can still start in this window, and the close then sends its abort
  // request. The old order ended the family here, before the commit.
  action ToolEnds(p:int):bool = all {runs(p),not(n.closing.contains(p)),not(n.ending.contains(p)),keepTop,
    n'=n.with("ending",n.ending.union(Set(p)))
      .with("aborted",if(ABORT_BEFORE_CLOSE) abortRequests(p) else n.aborted)
      .with("orphaned",if(ABORT_BEFORE_CLOSE) n.orphaned.union(Set(p)) else n.orphaned)}
  // The result that the tool of a model call gives. A known result cannot
  // commit while a nested call of that call has a dispatch with no receipt.
  // The result is not known if the result of one of the nested calls is not
  // known. The kernel then holds the known result that the tool gave: a
  // reconciliation of the call uses it, so the host invents no value. The
  // commit is the transition of scheduling.qnt: `Complete` for a known
  // result, and `Lose` for an unknown one.
  action ParentEnd(p:int,known:bool):bool = {
    val refused=known and runningOf(p).size()>0 and not(END_WITH_RUNNING)
    val asKnown=known and (not(unknownOf(p)) or KEEP_PARENT)
    all {runs(p),
      if(refused) Idle
      else all {if(asKnown) top::Complete(p) else top::Lose(p),
        n'=n.with("sealed",n.sealed.exclude(Set(p))).with("children",if(KEEP_UNSTARTED) n.children else suppressed(kids(p)))
          .with("ended",n.ended.set(p,"tool")).with("aborted",abortRequests(p))
          .with("gave",if(known) n.gave.union(Set(p)) else n.gave)
          .with("held",if(known and not(asKnown) and not(DROP_HELD)) n.held.union(Set(p)) else n.held)
          .with("ends",n.ends.append({parent:p,known:asKnown,saw:n.saw.contains(p)}))
          .with("executing",n.executing.exclude(Set(p))).with("orphaned",n.orphaned.union(Set(p)))
          // The old rule: the list is a part of the result that the tool
          // gives. A cancelled tool, and a tool with no known result, give
          // no list.
          .with("results",if(LIST_BY_TOOL and known and not(top::s.cancelled))
            n.results.set(p,listed(p,suppressed(kids(p)))) else n.results)}}
  }
  // A call of the model had a dispatch reservation, and the controller did not
  // start its tool. Because the tool never ran, it made no nested call.
  action NotRunParent(p:int):bool = all {runs(p),kids(p).size()==0,not(n.sealed.contains(p)),
    not(n.closing.contains(p)),not(n.ending.contains(p)),
    if(NOT_RUN_AS_ERROR) top::Complete(p) else top::NotRun(p),
    n'=n.with("ended",n.ended.set(p,"tool"))
      .with("ends",n.ends.append({parent:p,known:true,saw:n.saw.contains(p)}))
      .with("executing",n.executing.exclude(Set(p)))
      .with("orphaned",n.orphaned.union(Set(p)))
      .with("notRunParents",n.notRunParents.union(Set(p)))}
  // A reconciliation gives a model call with an unknown result a known one.
  // It waits for the receipt of each nested call of that call. It is
  // refused while a nested call of that call has an unknown result: the
  // host reconciles that nested call first. Thus a nested call with an
  // unknown result always has a parent with no known result, and the
  // records of its round stay in the checkpoint.
  action Reconcile(p:int):bool = all {tool(p).status=="uncertain",
    if((runningOf(p).size()>0 and not(EARLY_RECONCILE)) or (unknownOf(p) and not(RECONCILE_PARENT))) Idle
    else all {top::Reconcile(p),
      n'=n.with("held",n.held.exclude(Set(p)))
        .with("reconciled",n.reconciled.append({parent:p,gave:n.gave.contains(p),held:n.held.contains(p)}))}}
  // A reconciliation gives a nested call with an unknown result a known
  // receipt. The host decides this, so the outcome of the tool does not
  // bind it.
  //
  // It waits for the end of the parent. While the parent runs, an unknown
  // nested result must stay an unknown result: if not, the parent makes new
  // calls, and its own result commits as a known result.
  action ReconcileNested(c:int):bool = all {keepTop,
    n'=if(status(c)=="uncertain" and (not(runs(child(c).parent)) or RECONCILE_RUNNING)) n.with("children",n.children.set(c,child(c).with("status","done")))
      .with("lost",n.lost.exclude(Set(c))) else n}
  // Recovery replays no nested call. A nested call that ran has an unknown
  // result. One that did not start ended with its parent, because the tool
  // of the parent does not execute after a restart.
  action Restart = all {top::Restart,
    n'=n.with("sealed",Set()).with("children",SLOTS.mapBy(c=>{
        val k=child(c)
        if(k.status=="running") k.with("status","uncertain")
        else if(not(UNSTARTED.contains(k.status))) k
        else if(REPLAY_ON_RESTART) top::reauthorized(k)
        else k.with("status","suppressed")
      })).with("ended",top::IDS.mapBy(i=>if(runs(i)) "restart" else n.ended.get(i)))
      .with("announced",if(SILENT_RECOVERY) n.announced else n.announced.union(running))
      .with("saw",n.saw.union(running.map(c=>child(c).parent))).with("executing",Set())
      // A reopen removes each round whose calls are all paired. Its nested
      // records go with it.
      .with("dropped",if(top::s.paired==top::IDS)
        n.dropped.union(SLOTS.filter(c=>status(c)=="uncertain")) else n.dropped)
      .with("log",n.log and top::s.paired!=top::IDS)}
  // The transitions of scheduling.qnt that change no nested record.
  action Response(tools:bool):bool = all {top::Response(tools),n'=n}
  action ModelAuthorize(i:int):bool = all {top::Authorize(i),n'=n}
  action ModelAnswer(g:top::Grant,kind:int):bool = all {top::Answer(g,kind),n'=n}
  def modelOffers(i:int):Set[ModelGrant] = top::currentOffers(i)
  action ModelCurrent(i:int,kind:int):bool = {
    nondet g=modelOffers(i).oneOf()
    ModelAnswer(g,kind)
  }
  // No call of the model starts while an exclusive nested call runs or has an
  // unknown result. The kernel refuses the reservation, so the action changes
  // nothing then.
  def modelHeld:bool = exclusiveHolds and not(START_MODEL_BESIDE)
  action ModelReserve(i:int):bool = if(modelHeld) Idle
    else all {top::Reserve(i),n'=n.with("executing",n.executing.union(Set(i))).with("waited",overtaken(i))
      .with("unknownStarts",if(exclusiveUnknown) n.unknownStarts.union(Set(i)) else n.unknownStarts)}
  action Steer = all {top::Steer,n'=n}
  action FollowUp = all {top::FollowUp,n'=n}
  action Pause = all {top::Pause,n'=n}
  action Resume = all {top::Resume,n'=n}
  action Cancel = all {top::Cancel,n'=n}
  // The result messages of the round. The kernel writes the list of the
  // nested calls of a call into the result message of that call, in the
  // commit that writes the message: for a result, for an error, after a
  // cancel, and after a reconciliation. Thus the list has the life of the
  // message. It does not depend on the tool, on the records of the round, or
  // on the events.
  action Pair = all {top::Pair,
    n'=n.with("messages",top::IDS.filter(i=>tool(i).status!="absent"))
      .with("results",if(LIST_BY_TOOL or LIST_FROM_LOG) n.results else top::IDS.mapBy(p=>listed(p,n.children)))}
  // An edit of the history between two runs: a Retract of a later turn. It
  // keeps the result messages of this round. It removes the tool records,
  // the nested records and the events of the round. edits.qnt has the rules
  // of the edit. This model has only its effect on the list.
  action Edit = all {top::s.phase=="ready",top::s.paired==top::IDS,n.log,keepTop,n'=n.with("log",false)}
  // The list that a reader gets for the result message of `p`: a resumed
  // session, or a replay of the history for a client.
  def shown(p:int):List[Listed] = if(not(LIST_FROM_LOG)) n.results.get(p)
    else if(n.log) listed(p,n.children) else []
  action NextModel = all {top::NextModel,n'=n}
  // Each branch draws only its own parameters, so a checker makes no copy
  // of a transition for a parameter that the transition does not read.
  action step = any {
    {nondet p=top::IDS.oneOf(); nondet flag=Set(true,false).oneOf(); any {Nest(p,flag),ParentEnd(p,flag)}},
    {nondet c=SLOTS.oneOf(); any {Authorize(c),Reserve(c),NotRunNested(c)}},
    {nondet c=SLOTS.oneOf(); nondet flag=Set(true,false).oneOf(); Complete(c,flag)},
    {nondet offer=n.offers.oneOf(); nondet kind=Set(0,1,2).oneOf(); Answer(offer,kind)},
    {nondet p=top::IDS.oneOf(); any {Seal(p),Close(p),CloseAnswer(p),ToolEnds(p),NotRunParent(p),Reconcile(p),ModelAuthorize(p),ModelReserve(p)}},
    {nondet c=SLOTS.oneOf(); ReconcileNested(c)},
    {nondet offer=top::s.offers.oneOf(); nondet kind=Set(0,1,2).oneOf(); ModelAnswer(offer,kind)},
    {nondet flag=Set(true,false).oneOf(); Response(flag)},
    PolicyChange,Suppress,Schedule,Restart,Steer,FollowUp,Pause,Resume,Cancel,Pair,NextModel,Edit,Idle
  }

  // A nested call starts only with the committed grant of its current
  // authorization, from the current owner and of the current policy.
  val GrantBeforeStart = n.starts.listAll(r=>r.grant.ticket!=NO_TICKET and r.grant.ticket==r.expected
    and r.grant.ticket.owner==r.owner and r.grant.policy==r.policy and r.grant.call==r.call)
  val DeniedNeverStarts = n.starts.listAll(r=>not(r.denied))
    and n.denied.forall(c=>status(c)=="suppressed")
  val NoStartBehindBarrier = n.starts.listAll(r=>r.epoch==r.current and not(r.cancelled))
  val NoStartWhilePaused = n.starts.listAll(r=>not(r.paused))
  val NoStartAfterParentEnd = n.starts.listAll(r=>r.parent=="running")
  val NoNestAfterParentEnd = n.nests.listAll(m=>m.parent=="running")
  val NoNestBehindBarrier = n.nests.listAll(m=>not(m.stale))
  // One parent has a bounded number of nested records.
  // It counts the records, and the history of the recorded calls. It does
  // not read the guard of `Nest`.
  val NestBound = top::IDS.forall(p=>kids(p).size()<=NEST_LIMIT
    and n.nests.select(m=>m.owner==p).length()<=NEST_LIMIT)
  // A call that can still start needs a parent that runs. A call that runs
  // needs a parent with no known end.
  val LiveNeedsParent = SLOTS.forall(c=>(not(UNSTARTED.contains(status(c))) or runs(child(c).parent))
    and (status(c)!="running" or not(Set("done","not_run").contains(tool(child(c).parent).status))))
  // The tool of a parent never gives a known result after an unknown
  // nested result, and never while a nested call runs.
  // Both read history. A parent that saw an unknown nested result at some
  // time never ends with a known result of its tool. No receipt of a nested
  // call comes for a parent that has a known result.
  val UnknownPropagates = n.ends.listAll(e=>not(e.known) or not(e.saw))
  val NoKnownEndWhileNestedRuns = n.receipts.listAll(r=>not(Set("done","not_run").contains(r.parent)))
  // A model call leaves the running state only with its own result or at a
  // restart. Thus a call with an unknown result has no tool that executes.
  // `executing` is history: a dispatch, no result of the tool, no restart.
  val ParentRunsUntilItsEnd = n.executing.forall(p=>runs(p))
  // No nested call starts for a parent whose family of abort signals is
  // gone: such a call has no live parent, and no abort request reaches it.
  val NoStartWithoutFamily = n.starts.listAll(r=>not(r.orphan))
  // An unknown nested result ends the nested calls of that parent.
  val UnknownEndsNested = top::IDS.forall(p=>not(unknownOf(p)) or kids(p).forall(c=>not(UNSTARTED.contains(status(c)))))
    and n.starts.listAll(r=>not(r.unknown)) and n.nests.listAll(m=>not(m.unknown))
  // An accepted answer was for the current authorization and policy, before
  // each barrier, and while the parent ran. Thus a cancel request and the end
  // of the parent dismiss each pending approval.
  val DismissedAtBarrier = n.accepted.listAll(a=>a.supplied==a.expected and a.policy==a.expectedPolicy
    and a.epoch==a.current and a.parent=="running")
  // An exclusive call runs alone in the round.
  //
  // An exclusive call of the model: the only calls beside it are its own
  // nested calls.
  //
  // An exclusive nested call: no other nested call runs beside it, of each
  // parent. A call of the model beside it is its own parent, or a call that
  // asked for an exclusive nested call of its own and has no answer: that
  // call waits. Thus no call of the model starts beside it.
  //
  // The second part holds until a control or a policy change. `calm(c)`: the
  // dispatch of `c` was at the current epoch and policy, and the run has no
  // cancel request. A steer and a cancel suppress the call that a parent
  // waits for, and a policy change returns it to authorization. The tool of
  // that parent can then continue beside `c`. It starts no nested call until
  // `c` ends, so only an effect that the tool makes itself runs beside `c`.
  // The kernel cannot see such an effect: a tool that makes nested calls
  // must make each effect through a nested call.
  //
  // This is a state invariant. It does not read the guard of a dispatch.
  def toolEnded(p:int):bool = n.closing.contains(p) or n.ended.get(p)=="tool"
  def calm(c:int):bool = not(top::s.cancelled)
    and n.starts.listAny(r=>r.call==c and r.current==top::s.epoch and r.policy==top::s.policy)
  val ExclusiveAlone = top::IDS.forall(i=>not(runs(i) and tool(i).exclusive)
      or (top::IDS.forall(j=>j==i or not(runs(j))) and running.forall(c=>child(c).parent==i)))
    and running.forall(c=>not(child(c).exclusive) or (running.forall(d=>d==c)
      and (not(calm(c)) or top::IDS.forall(j=>j==child(c).parent or not(runs(j)) or asks(j) or toolEnded(j)))))
  // The exclusive rule at the dispatch, on the history of the dispatch
  // reservations. `ExclusiveAlone` reads a state, so it must leave out a
  // call of the model whose wait ended after the dispatch: its tool ended
  // or closed its calls, or the host denied its call. This invariant reads
  // the state at the dispatch itself, so it has no such exception: an
  // exclusive nested call starts only when no nested call of a different
  // parent runs, and each other call of the model that runs waits with a
  // grant. See the faults WAITS_UNGRANTED, BESIDE_MODEL and BESIDE_CLOSED.
  val ExclusiveAtDispatch = n.starts.listAll(r=>not(r.exclusive) or r.alone)
  // The grant of a nested call has the mode of the tool of that call. The
  // mode of the parent does not change it.
  val GrantModeIsToolMode = SLOTS.forall(c=>status(c)=="absent" or child(c).exclusive==n.sequential.contains(c))
  // The kernel suppresses no nested call because of the mode of its grant.
  val NoModeRefusal = n.refused.size()==0
  // The scheduler takes the first record with an effect. Thus the order of
  // two exclusive nested calls that can both start is the order of the
  // records, and no later record passes an earlier one.
  val ScheduleOrder = n.starts.listAll(r=>not(r.passed))
  // Progress, with a number. While a nested call has an exclusive grant and
  // waits, the other calls get a bounded number of dispatch reservations:
  // each other parent has at most NEST_LIMIT nested records, and the round
  // has one other call of the model. The kernel gives no bound on the time
  // that a different call of the model works.
  pure val WAIT_BOUND = NEST_LIMIT*(top::IDS.size()-1)+top::IDS.size()-1
  val BoundedWait = SLOTS.forall(c=>n.waited.get(c)<=WAIT_BOUND)
  // The capacity of the round, for all parents.
  val Capacity = running.size()<=PARALLEL
  def sameParent(r:Start,i:int):bool = i<r.call and status(i)!="absent" and child(i).parent==child(r.call).parent
  val NoCrossingUnresolved = n.starts.listAll(r=>top::noneCrossed(r.before,i=>sameParent(r,i)))
  val ExclusiveWaitsForEarlier = n.starts.listAll(r=>top::exclusiveWaited(r.before,i=>sameParent(r,i),r.exclusive))
  val CallOrder = ExclusiveAlone and ExclusiveAtDispatch and Capacity and NoCrossingUnresolved and ExclusiveWaitsForEarlier
  // Progress, as enabledness. A nested call that waits for the scheduler is
  // not stuck: the scheduler has an effect, or a nested call runs and its
  // receipt follows, or an earlier call of the same parent waits for the
  // host. A pause holds each call. This is not a fairness theorem.
  //
  // Two more cases are not stuck.
  // 1. The call, or an earlier call of the same parent, has an exclusive
  //    grant, and a different call of the model runs and does not wait for
  //    an exclusive nested call of its own. The end of that call follows, or
  //    its next exclusive nested call. This reads `queued`, and not the guard
  //    of the dispatch: a parent that waits for the scheduler has no end of
  //    its own.
  // 2. The call has a grant and waits while an exclusive nested call of a
  //    different parent has an unknown result. The other parent is held until
  //    the reconciliation, a cancel, or its own limit. A host reconciles a
  //    nested call only after the end of its parent.
  def heldByUnknown(c:int):bool = status(c)=="prepared"
    and SLOTS.exists(d=>child(d).parent!=child(c).parent and child(d).exclusive and status(d)=="uncertain")
  def held(c:int):bool = (top::IDS.exists(j=>j!=child(c).parent and runs(j) and not(queued(j)))
      and kids(child(c).parent).exists(d=>d<=c and child(d).exclusive and status(d)=="prepared"))
    or heldByUnknown(c)
  def stuck(c:int):bool = top::SCHEDULABLE.contains(status(c)) and runs(child(c).parent)
    and not(top::s.paused) and top::s.operation<top::OPERATION_LIMIT and scheduled=="wait" and running.size()==0
    and not(kids(child(c).parent).exists(d=>d<c and OFFERED.contains(status(d)))) and not(held(c))
  val NestedNotStuck = SLOTS.forall(c=>not(stuck(c)))
  // Progress for a parent whose tool ended, as enabledness. Each nested call
  // of that parent that still runs has an abort request, so its tool ends
  // and gives a receipt. No cancel of the run is necessary.
  val EndedParentAborts = running.forall(c=>not(toolEnded(child(c).parent)) or n.aborted.contains(c))
  // The receipt of a nested call is the outcome that its tool gave, also
  // after an abort request.
  val LostStaysUnknown = n.lost.forall(c=>status(c)=="uncertain")
  // Each unknown result of a nested call has a recovery event with the
  // identity of the call: at its receipt, and at a restart. A reader of the
  // events sees the end of each call that it saw start.
  val UnknownIsAnnounced = SLOTS.forall(c=>status(c)!="uncertain" or n.announced.contains(c))
  // A nested call with an unknown result has a parent with no known result.
  // The rules for an unknown result of a model call then keep its identity:
  // the round stays, a successor archives it, and an edit audits it.
  val UnknownHasUnknownParent = SLOTS.forall(c=>status(c)!="uncertain"
    or Set("running","uncertain").contains(tool(child(c).parent).status))
  // No record of a nested call with an unknown result leaves the checkpoint
  // with the retention of a round.
  val NoUnknownDropped = n.dropped.size()==0
  // The known result that the tool of a parent gave is not lost when a
  // nested call has an unknown result. The kernel holds it while the call
  // has an unknown result, and the reconciliation of the call uses it.
  val KnownResultHeld = top::IDS.forall(p=>not(n.gave.contains(p) and tool(p).status=="uncertain") or n.held.contains(p))
    and n.reconciled.listAll(r=>not(r.gave) or r.held)
  // The result message of a call shows each nested call of that call, in
  // the order of the calls, with its end. This reads history: `nests` has
  // each call that the kernel recorded, and `starts` has each dispatch
  // reservation. A call with a reservation ended with a receipt. A call with
  // none was suppressed. The rule holds while the message exists: after a
  // reopen, and after an edit that keeps the message.
  def recorded(p:int):List[Listed] = ORDER.select(c=>c<n.nests.length() and n.nests[c].owner==p)
    .foldl([],(l,c)=>l.append({call:c,end:if(n.notRun.contains(c)) "not_run" else if(n.starts.select(r=>r.call==c).length()>0) "done" else "suppressed"}))
  val ResultListsEachCall = n.messages.forall(p=>shown(p)==recorded(p))
  // Progress, as enabledness. When the round can pair, each nested call has
  // its end. Thus the commit that writes the result messages writes each
  // list in full, and it waits for no receipt and for no decision.
  val ListIsReadyAtPair = not(canPair)
    or SLOTS.forall(c=>Set("absent","done","not_run","suppressed").contains(status(c)))
  // The answer of a close is the list of the result message of that call:
  // the same calls, in the same order, with the same ends. This reads
  // history: `closed` is the list that the tool got, and the tool wrote its
  // result from it. One difference is possible. A call with an unknown
  // result in the answer can have a known end later: the host reconciled it
  // after the end of the parent. Each other end is final at the answer.
  def agrees(answer:List[Listed],later:List[Listed]):bool = answer.length()==later.length()
    and answer.indices().forall(i=>answer[i].call==later[i].call
      and (answer[i].end==later[i].end or answer[i].end=="uncertain"))
  // `answer` is a list of the nested calls of `p` that a tool can write in
  // its result: each call has an end, and the records and the result message
  // of `p` agree with it. A model that imports this one uses the same rule
  // for the list that its tool wrote.
  def isResultList(p:int,answer:List[Listed]):bool =
    answer.indices().forall(i=>ENDS.contains(answer[i].end))
    and agrees(answer,listed(p,n.children))
    and (not(n.messages.contains(p)) or agrees(answer,n.results.get(p)))
  val CloseListIsResultList = n.answered.forall(p=>isResultList(p,n.closed.get(p)))
  // Progress, as enabledness. After a close, the answer waits only for the
  // receipt of a call that runs, and each such call has an abort request.
  // Thus the answer needs no decision of the host and no cancel of the run.
  val CloseAnswerComes = top::IDS.forall(p=>not(n.closing.contains(p) and n.executing.contains(p))
    or kids(p).forall(c=>ENDS.contains(status(c)) or (status(c)=="running" and n.aborted.contains(c))))
  // No call starts while an exclusive nested call of a different parent has
  // an unknown result: no nested call of another parent, and no call of the
  // model.
  val NoStartWithUnknownExclusive = n.unknownStarts.size()==0
    and n.starts.listAll(r=>r.before.indices().forall(d=>
      not(r.before[d]=="uncertain" and child(d).exclusive and child(d).parent!=child(r.call).parent)))
  // A call that did not run after dispatch has the known end "not_run", not
  // the end "done" of a tool that ran.
  val NotRunHasOwnEnd = n.notRun.forall(c=>status(c)=="not_run")
    and n.notRunParents.forall(p=>tool(p).status=="not_run")
  // A seal alone never aborts a tool. Only a close or parent exit can do so.
  val SealDoesNotAbort = n.aborted.forall(c=>toolEnded(child(c).parent))
  val NestedSafe = SealDoesNotAbort and CloseListIsResultList and CloseAnswerComes and EndedParentAborts and LostStaysUnknown and UnknownIsAnnounced and UnknownHasUnknownParent
    and KnownResultHeld and NoStartWithoutFamily and ResultListsEachCall and ListIsReadyAtPair
    and NoUnknownDropped and GrantBeforeStart and DeniedNeverStarts and NoStartBehindBarrier and NoStartWhilePaused
    and NoStartAfterParentEnd and NoNestAfterParentEnd and NoNestBehindBarrier and NestBound
    and LiveNeedsParent and UnknownPropagates and NoKnownEndWhileNestedRuns and ParentRunsUntilItsEnd
    and UnknownEndsNested and DismissedAtBarrier and CallOrder and NestedNotStuck
    and GrantModeIsToolMode and NoModeRefusal and ScheduleOrder and BoundedWait
    and NoStartWithUnknownExclusive and NotRunHasOwnEnd
  // The rules of the round still hold with nested calls.
  val Safe = top::Safe and NestedSafe

  val view = {top:top::s,nested:n}
  // Reachability, and one fixed run for each rule. A run with a fault
  // constant states the invariant that the fault breaks.
  val NeverStarted = n.starts.length()==0
  val NeverParallel = running.size()<2
  // The first model call runs, and the second one waits: operations 2 and 3.
  action firstRuns(a:bool,b:bool):bool = initWith(a,b).then(Response(true)).then(ModelAuthorize(0))
    .then(ModelCurrent(0,0)).then(ModelReserve(0))
  // Both model calls run: operations 2 to 5.
  action bothRun = initWith(false,false).then(Response(true)).then(ModelAuthorize(0)).then(ModelCurrent(0,0))
    .then(ModelAuthorize(1)).then(ModelCurrent(1,0)).then(ModelReserve(0)).then(ModelReserve(1))
  action granted(c:int):bool = Authorize(c).then(AnswerCurrent(c,0))
  action started(c:int):bool = granted(c).then(Reserve(c))
  // Two parents run, and each one has a nested call that runs.
  run twoParentsTest = bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(started(1))
    .expect(Safe and not(NeverParallel) and child(0).parent==0 and child(1).parent==1)
    .then(Complete(0,true)).then(Complete(1,true)).then(Close(0)).then(ParentEnd(0,true)).then(ParentEnd(1,true))
    .then(Pair).then(NextModel).expect(Safe and top::s.phase=="model" and top::s.completed==Set(0,1))
  run allowTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Complete(0,true))
    .then(Close(0)).then(ParentEnd(0,true))
    .expect(Safe and not(NeverStarted) and tool(0).status=="done" and status(0)=="done")
  run parallelTest = bothRun.then(Nest(0,false)).then(Nest(0,false)).then(started(0)).then(started(1))
    .expect(Safe and not(NeverParallel))
  // An exclusive parent runs alone, and so do its exclusive nested calls.
  run exclusiveTest = firstRuns(true,false).then(Nest(0,false)).then(Nest(0,true)).then(started(0)).then(started(1))
    .expect(Safe and status(1)=="prepared").then(Complete(0,true)).then(Reserve(1))
    .expect(Safe and status(1)=="running" and tool(1).status=="pending")
  // The nested calls of an exclusive parent have the mode of their own
  // tool: two calls of parallel tools run together. The old rule gave each
  // one an exclusive grant, so each one ran alone.
  run inheritModeTest = firstRuns(true,false).then(Nest(0,false)).then(Nest(0,false)).then(started(0)).then(started(1))
    .expect(GrantModeIsToolMode==not(INHERIT_MODE) and NeverParallel==INHERIT_MODE)
  // The capacity of the round holds for the nested calls of all parents.
  run capacityTest = bothRun.then(Nest(0,false)).then(Nest(1,false)).then(Nest(1,false)).then(started(0))
    .then(started(1)).then(started(2)).expect(Capacity==not(PARENT_SCOPE) and (status(2)=="prepared")==not(PARENT_SCOPE))
    .then(Complete(0,true)).then(Reserve(2)).expect(status(2)=="running")
  // An exclusive nested call of a parallel parent gets its grant. The old
  // rule suppressed it.
  run refuseExclusiveTest = bothRun.then(Nest(0,true)).then(granted(0))
    .expect(NoModeRefusal==not(REFUSE_EXCLUSIVE) and (status(0)=="prepared")==not(REFUSE_EXCLUSIVE))
  // An exclusive nested call waits for a different call of the model that
  // works. It starts after the end of that call. One old rule saw the
  // nested calls of one parent only. One fault does not see the calls of
  // the model.
  run exclusiveNestedTest = bothRun.then(Nest(0,true)).then(granted(0)).expect(status(0)=="prepared").then(Reserve(0))
    .expect(ExclusiveAlone==not(PARENT_SCOPE or BESIDE_MODEL) and (status(0)=="running")==(PARENT_SCOPE or BESIDE_MODEL)
      and ExclusiveAtDispatch==not(PARENT_SCOPE or BESIDE_MODEL) and NestedNotStuck)
    .then(ParentEnd(1,true)).then(Reserve(0)).expect(ExclusiveAlone and status(0)=="running")
  // The first parent has an exclusive nested call with a grant. The second
  // call of the model has its grant, and it does not run.
  action alone = firstRuns(false,false).then(Nest(0,true)).then(granted(0)).then(ModelAuthorize(1)).then(ModelCurrent(1,0))
  // No call of the model starts while an exclusive nested call runs. It
  // starts after the receipt of that call.
  run startModelBesideTest = alone.then(Reserve(0)).expect(Safe and status(0)=="running" and modelHeld==not(START_MODEL_BESIDE))
    .then(ModelReserve(1)).expect(ExclusiveAlone==not(START_MODEL_BESIDE) and runs(1)==START_MODEL_BESIDE)
    .then(Complete(0,true)).then(if(START_MODEL_BESIDE) Idle else ModelReserve(1)).expect(ExclusiveAlone and runs(1))
  // The second parent has a nested call of a parallel tool and then an
  // exclusive one. The first parent has an exclusive one. Each one has
  // its grant.
  action beside = bothRun.then(Nest(1,false)).then(Nest(1,true)).then(Nest(0,true)).then(granted(0)).then(granted(1))
    .then(granted(2))
  // An exclusive nested call does not start while a nested call of a
  // different parent runs.
  run besideNestedTest = beside.then(Reserve(0)).then(Reserve(2))
    .expect(ExclusiveAlone==not(BESIDE_NESTED) and (status(2)=="prepared")==not(BESIDE_NESTED) and status(0)=="running")
  // No nested call starts while an exclusive nested call of a different
  // parent runs. This is the rule of runtime issue #9 for each mode of the
  // second call.
  run startNestedBesideTest = beside.then(Reserve(2)).expect(Safe and status(2)=="running").then(Reserve(0))
    .expect(ExclusiveAlone==not(START_NESTED_BESIDE) and (status(0)=="prepared")==not(START_NESTED_BESIDE))
  // The scheduler takes the three calls in the order of the records, one
  // after the other: the parallel call, then the exclusive call of the
  // same parent, and then the exclusive call of the other parent.
  run besideOrderTest = beside.then(Schedule).expect(Safe and status(0)=="running" and NeverParallel)
    .then(Schedule).expect(NeverParallel).then(Complete(0,true)).then(Schedule)
    .expect(Safe and status(1)=="running" and status(2)=="prepared").then(Complete(1,true)).then(Schedule)
    .expect(Safe and status(2)=="prepared").then(ParentEnd(1,true)).then(Schedule).expect(Safe and status(2)=="running")
  // Two parallel parents each ask for an exclusive nested call, and each
  // call has its grant. Both parents wait, so the scheduler starts the
  // first record. The strict rule has no exception for a parent that
  // waits: each nested call waits for the end of the other parent, and each
  // parent waits for its nested call.
  action writers = bothRun.then(Nest(0,true)).then(Nest(1,true)).then(granted(0)).then(granted(1))
  run exclusiveWaitTest = writers.expect(NestedNotStuck==not(WAIT_EXCLUSIVE)).then(Schedule)
    .expect(NeverStarted==WAIT_EXCLUSIVE and (status(0)=="running")==not(WAIT_EXCLUSIVE))
  // The two calls run one after the other. The second one waits for the
  // receipt of the first one, and then for the first parent: that parent
  // works again after its call. It starts when the first parent ends.
  // The seal preserves the running tool of the other parent. The exclusive
  // call gets a reservation after that tool ends. Its known "not_run" end
  // frees the scheduler. The controller model checks the refusal at entry.
  run sealedExclusiveTest = writers.then(Reserve(0)).then(Seal(1)).then(Reserve(1))
    .expect(Safe and status(0)=="running" and status(1)=="prepared" and startAllowed(0) and not(startAllowed(1)))
    .then(Complete(0,true)).then(ParentEnd(0,true)).then(Schedule)
    .expect(Safe and status(1)=="running" and not(startAllowed(1)))
    .then(NotRunNested(1)).then(Close(1)).then(CloseAnswer(1))
    .expect(NotRunHasOwnEnd==not(NOT_RUN_AS_ERROR) and running==Set()
      and (n.closed.get(1)==[{call:1,end:"not_run"}])==not(NOT_RUN_AS_ERROR))
  // A nested call that did not run after dispatch gets the end "not_run" in
  // both CloseAnswer and the result message. The old rule gave it "done".
  run notRunNestedTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(NotRunNested(0))
    .expect(NotRunHasOwnEnd==not(NOT_RUN_AS_ERROR) and (status(0)=="not_run")==not(NOT_RUN_AS_ERROR))
    .then(Close(0)).then(CloseAnswer(0))
    .expect((n.closed.get(0)==[{call:0,end:"not_run"}])==not(NOT_RUN_AS_ERROR))
    .then(ParentEnd(0,true)).then(ModelAuthorize(1)).then(ModelCurrent(1,2)).then(Pair)
    .expect(ResultListsEachCall==not(NOT_RUN_AS_ERROR)
      and (n.results.get(0)==[{call:0,end:"not_run"}])==not(NOT_RUN_AS_ERROR))
  // A call of the model that did not run after dispatch gets the end
  // "not_run", and the round can pair. The old rule gave it "done".
  run notRunParentTest = firstRuns(false,false).then(NotRunParent(0))
    .expect(NotRunHasOwnEnd==not(NOT_RUN_AS_ERROR) and (tool(0).status=="not_run")==not(NOT_RUN_AS_ERROR))
    .then(ModelAuthorize(1)).then(ModelCurrent(1,2)).then(Pair)
    .expect(NotRunHasOwnEnd==not(NOT_RUN_AS_ERROR) and top::s.phase=="ready")
  // A nested call reserved before the close of its parent can get "not_run"
  // when the parent family ends before entry.
  run notRunAfterCloseTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Close(0))
    .then(NotRunNested(0)).then(CloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"not_run"}])
    .then(ParentEnd(0,true)).then(ModelAuthorize(1)).then(ModelCurrent(1,2)).then(Pair)
    .expect(Safe and n.results.get(0)==[{call:0,end:"not_run"}])
  run sealTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Seal(0)).then(Seal(0))
    .expect(sealed(0) and status(0)=="running" and SealDoesNotAbort==not(ABORT_ON_SEAL))
    .then(Close(0)).expect(Safe and n.aborted==Set(0)).then(Complete(0,true)).then(CloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"done"}])
  run writersTest = writers.then(Schedule).then(Schedule).expect(Safe and status(0)=="running" and status(1)=="prepared")
    .then(Complete(0,true)).then(Schedule).expect(Safe and status(1)=="prepared" and NestedNotStuck)
    .then(ParentEnd(0,true)).then(Schedule).expect(Safe and status(1)=="running")
    .then(Complete(1,true)).then(ParentEnd(1,true)).then(Pair).expect(Safe and top::s.completed==Set(0,1))
  // The first parent asks again while the second one waits. Both parents
  // wait, and the second call is the earlier record: it starts first.
  run writersAgainTest = writers.then(Schedule).then(Complete(0,true)).then(Nest(0,true)).then(granted(2)).then(Schedule)
    .expect(Safe and status(1)=="running" and status(2)=="prepared").then(Complete(1,true)).then(Schedule)
    .expect(Safe and status(2)=="prepared").then(ParentEnd(1,true)).then(Schedule).expect(Safe and status(2)=="running")
  // The order of two exclusive nested calls that can both start is the
  // order of the records. A direct reservation of the later record is a
  // decision of the host, and not of the scheduler.
  run orderExclusiveTest = writers.then(Schedule)
    .expect(ScheduleOrder==not(LATER_FIRST) and (status(0)=="running")==not(LATER_FIRST) and not(NeverStarted))
  // The wait of the second parent ends while the first exclusive nested
  // call runs: a policy change returns its call to authorization, and the
  // host denies it. The tool of the second parent continues. Its next nested
  // call does not start until the first exclusive nested call ends.
  run waitEndsTest = writers.then(Reserve(0)).expect(Safe and status(0)=="running")
    .then(PolicyChange).then(Authorize(1)).then(AnswerCurrent(1,2)).expect(Safe and status(1)=="suppressed" and runs(1))
    .then(Nest(1,false)).then(granted(2)).then(Reserve(2)).expect(Safe and status(2)=="prepared")
    .then(Complete(0,true)).then(Reserve(2)).expect(Safe and status(2)=="running")
  // The same with a cancel of the run. The kernel records no later call of
  // the second parent.
  run waitEndsCancelTest = writers.then(Reserve(0)).then(Cancel).then(Suppress)
    .expect(Safe and status(0)=="running" and status(1)=="suppressed" and runs(1)).then(Nest(1,false))
    .expect(Safe and n.made==2)
  // The exclusive nested call of the first parent waits for an approval,
  // and the one of the second parent has its grant. The first parent has
  // no grant, so it does not wait: the second call does not start.
  action approval = bothRun.then(Nest(0,true)).then(Nest(1,true)).then(Authorize(0)).then(AnswerCurrent(0,1)).then(granted(1))
  // The approval comes. Both parents wait, and the first record starts.
  run approvalTest = approval.then(Reserve(1)).expect(Safe and status(0)=="waiting" and status(1)=="prepared")
    .then(AnswerCurrent(0,0)).then(Schedule).expect(Safe and status(0)=="running" and status(1)=="prepared")
  // The host denies the call. Its parent continues, so the second call
  // waits for the end of that parent.
  run approvalDeniedTest = approval.then(AnswerCurrent(0,2)).then(Reserve(1))
    .expect(Safe and status(0)=="suppressed" and status(1)=="prepared").then(ParentEnd(0,true)).then(Reserve(1))
    .expect(Safe and status(1)=="running")
  // A cancel of the run suppresses both calls.
  run approvalCancelTest = approval.then(Cancel).then(Suppress)
    .expect(Safe and status(0)=="suppressed" and status(1)=="suppressed" and NeverStarted)
  // A parent that asked for an exclusive nested call and has no grant does
  // not count as a parent that waits. If it does, the second call starts,
  // the host denies the first call, and the first parent continues beside
  // the second call with no control and no policy change.
  // `ExclusiveAtDispatch` is false at the dispatch itself. `ExclusiveAlone`
  // is false only after the denial.
  run waitsUngrantedTest = approval.then(Reserve(1))
    .expect(ExclusiveAtDispatch==not(WAITS_UNGRANTED) and ExclusiveAlone and (status(1)=="running")==WAITS_UNGRANTED)
    .then(AnswerCurrent(0,2))
    .expect(ExclusiveAlone==not(WAITS_UNGRANTED) and (status(1)=="running")==WAITS_UNGRANTED)
  // A call of the model that closed its nested calls still runs: its tool
  // did not end. It does not wait, so an exclusive nested call of a
  // different parent does not start beside it. `ExclusiveAlone` cannot see
  // this start, because it leaves out a call whose tool closed.
  run besideClosedTest = bothRun.then(Nest(0,true)).then(granted(0)).then(Close(1)).then(Reserve(0))
    .expect(ExclusiveAtDispatch==not(BESIDE_CLOSED) and ExclusiveAlone and (status(0)=="running")==BESIDE_CLOSED
      and runs(1) and NestedNotStuck)
    .then(ParentEnd(1,true)).then(Reserve(0)).expect(ExclusiveAlone and status(0)=="running")
  run nestLimitTest = bothRun.then(Nest(0,false)).then(Nest(0,false)).then(Nest(0,false))
    .expect(NestBound==not(NO_NEST_LIMIT) and (n.made==2)==not(NO_NEST_LIMIT)).then(Nest(1,false))
    .expect(kids(1).size()==1)
  run parentEndTest = firstRuns(false,false).then(Nest(0,false)).then(Authorize(0)).then(AnswerCurrent(0,1))
    .then(ParentEnd(0,true)).then(AnswerCurrent(0,0)).then(Reserve(0))
    .expect(Safe and status(0)=="suppressed" and NeverStarted)
  run skipGrantTest = firstRuns(false,false).then(Nest(0,false)).then(Authorize(0)).then(Reserve(0))
    .expect(GrantBeforeStart==not(SKIP_GRANT))
  run deniedTest = firstRuns(false,false).then(Nest(0,false)).then(Authorize(0)).then(AnswerCurrent(0,2))
    .then(Authorize(0)).then(if(RUN_DENIED) AnswerCurrent(0,0) else Idle).then(Reserve(0))
    .expect(DeniedNeverStarts==not(RUN_DENIED))
  run cancelTest = firstRuns(false,false).then(Nest(0,false)).then(granted(0)).then(Cancel).then(Reserve(0))
    .expect(NoStartBehindBarrier==not(IGNORE_BARRIER))
  run steerTest = firstRuns(false,false).then(Steer).then(Nest(0,false))
    .expect(NoNestBehindBarrier==not(IGNORE_BARRIER))
  run pauseTest = firstRuns(false,false).then(Nest(0,false)).then(granted(0)).then(Pause).then(Reserve(0))
    .expect(NoStartWhilePaused==not(IGNORE_PAUSE))
  run parentTest = firstRuns(false,false).then(ParentEnd(0,true)).then(Nest(0,false))
    .expect(NoNestAfterParentEnd==not(IGNORE_PARENT))
  run keepUnstartedTest = firstRuns(false,false).then(Nest(0,false)).then(ParentEnd(0,true))
    .expect(LiveNeedsParent==not(KEEP_UNSTARTED))
  // The history shows the defect one step later: the receipt of the nested
  // call comes for a parent that has a known result.
  run endWithRunningTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(ParentEnd(0,true))
    .expect(LiveNeedsParent==not(END_WITH_RUNNING)).then(Complete(0,true))
    .expect(NoKnownEndWhileNestedRuns==not(END_WITH_RUNNING))
  run keepParentTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .expect(Safe and runs(0)).then(ParentEnd(0,true))
    .expect(UnknownPropagates==not(KEEP_PARENT) and (tool(0).status=="uncertain")==not(KEEP_PARENT))
  // The tool of the parent runs after an unknown nested result. The parent
  // has an unknown result only when its own result commits.
  run earlyUnknownTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .expect(ParentRunsUntilItsEnd==not(EARLY_UNKNOWN) and runs(0)==not(EARLY_UNKNOWN))
  // An unknown nested result ends the nested calls of that parent: the one
  // that waits is suppressed, and the kernel refuses a later one.
  run ignoreUnknownTest = firstRuns(false,false).then(Nest(0,false)).then(Nest(0,false)).then(started(0))
    .then(granted(1)).then(Complete(0,false)).then(Reserve(1)).expect(UnknownEndsNested==not(IGNORE_UNKNOWN))
  run refusedAfterUnknownTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .then(Nest(0,false)).expect(UnknownEndsNested==not(IGNORE_UNKNOWN))
  // The nested calls of the other parent continue.
  run otherParentTest = bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(Complete(0,false))
    .then(started(1)).then(Nest(1,false)).expect(Safe and status(1)=="running" and status(2)=="pending")
  // A different model call has an unknown result. The nested calls of the
  // call that runs are not stuck, and the scheduler starts them.
  run siblingTest = bothRun.then(ParentEnd(1,false)).then(Nest(0,false))
    .expect(tool(1).status=="uncertain" and NestedNotStuck==not(WAIT_FOR_SIBLING)).then(Schedule)
    .expect((status(0)=="authorizing")==not(WAIT_FOR_SIBLING))
  run siblingRunTest = bothRun.then(ParentEnd(1,false)).then(Nest(0,false)).then(Schedule)
    .then(if(WAIT_FOR_SIBLING) Idle else AnswerCurrent(0,0)).then(Schedule)
    .expect((status(0)=="running")==not(WAIT_FOR_SIBLING) and NeverStarted==WAIT_FOR_SIBLING)
  // The scheduler takes the nested calls in the order of the records, and
  // before a call of the model that waits.
  run scheduleTest = firstRuns(false,false).then(Nest(0,false)).then(Nest(0,false)).then(Schedule).then(Schedule)
    .expect(status(0)=="authorizing" and status(1)=="authorizing" and tool(1).status=="pending")
    .then(ModelAuthorize(1)).then(AnswerCurrent(1,0)).then(Schedule).expect(Safe and status(1)=="prepared" and NeverStarted)
    .then(AnswerCurrent(0,0)).then(Schedule).then(Schedule).expect(Safe and not(NeverParallel))
    .then(Cancel).then(Schedule).expect(Safe and tool(1).status=="suppressed")
  run announceTest = firstRuns(false,false).then(Nest(0,false)).then(Nest(0,false)).then(started(0)).then(started(1))
    .then(Complete(1,false)).expect(Safe and n.announced==Set(1)).then(Restart)
    .expect(UnknownIsAnnounced==not(SILENT_RECOVERY) and status(0)=="uncertain")
  run replayTest = firstRuns(false,false).then(Nest(0,false)).then(Restart)
    .expect(LiveNeedsParent==not(REPLAY_ON_RESTART))
  run staleAnswerTest = firstRuns(false,false).then(Nest(0,false)).then(Authorize(0)).then(Cancel).then(AnswerCurrent(0,0))
    .expect(DismissedAtBarrier==not(ACCEPT_STALE))
  run orderTest = firstRuns(false,false).then(Nest(0,false)).then(Nest(0,false)).then(Authorize(0)).then(AnswerCurrent(0,1))
    .then(granted(1)).then(Reserve(1)).expect(CallOrder==not(IGNORE_ORDER))
  // A parent ends with no known result while its nested call runs. The
  // reconciliation waits for the receipt of that call.
  run reconcileTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(ParentEnd(0,false))
    .expect(Safe and tool(0).status=="uncertain" and status(0)=="running").then(Reconcile(0))
    .expect(LiveNeedsParent==not(EARLY_RECONCILE) and (tool(0).status=="uncertain")==not(EARLY_RECONCILE))
  // A parent tool ends while its nested call runs: a script at its time
  // limit. The nested call gets an abort request, and the parent result
  // waits for the receipt only.
  //
  // The runner follows this same run for a known result that comes with no
  // close frame: the close, the refused result, the receipt, the result.
  run closeTest = bothRun.then(Nest(0,false)).then(Nest(0,false)).then(started(0)).then(Close(0))
    .expect(EndedParentAborts==not(CLOSE_WAITS) and status(1)=="suppressed" and status(0)=="running")
    .then(ParentEnd(0,true)).expect(runs(0) and n.made==2)
    .then(Complete(0,true)).then(ParentEnd(0,true)).expect(tool(0).status=="done" and LostStaysUnknown)
  // The aborted tool stopped in the middle of an effect. Its receipt is an
  // unknown result, and so is the result of the parent.
  run abortedLostTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Close(0))
    .then(Complete(0,false)).expect(LostStaysUnknown==not(ABORT_IS_DONE)).then(ParentEnd(0,true))
    .expect((tool(0).status=="uncertain")==not(ABORT_IS_DONE))
  // A parent tool that ends with no result sends the abort request too.
  run lostParentTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(ParentEnd(0,false))
    .expect(EndedParentAborts==not(CLOSE_WAITS) and tool(0).status=="uncertain")
  // The parent of a nested call with an unknown result is not reconciled
  // before that nested call. If it is, the round can pair, and a reopen
  // then removes the record of the nested call.
  run reconcileParentTest = bothRun.then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).then(Reconcile(0))
    .expect(UnknownHasUnknownParent==not(RECONCILE_PARENT) and (tool(0).status=="uncertain")==not(RECONCILE_PARENT))
    .then(if(RECONCILE_PARENT) Pair else Idle).then(Restart)
    .expect(NoUnknownDropped==not(RECONCILE_PARENT))
  // The tool of the parent gave a known result. The kernel holds it, and
  // the reconciliation of the parent uses it.
  run heldResultTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .then(ParentEnd(0,true))
    .expect(KnownResultHeld==not(DROP_HELD) and tool(0).status=="uncertain" and n.held.contains(0)==not(DROP_HELD))
    .then(ReconcileNested(0)).then(Reconcile(0))
    .expect(KnownResultHeld==not(DROP_HELD) and tool(0).status=="done" and n.held.size()==0)
  // A restart gives no result of the tool, so the kernel holds nothing,
  // and the host gives the outcome.
  run restartHoldsNothingTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Restart)
    .then(ReconcileNested(0)).then(Reconcile(0))
    .expect(Safe and tool(0).status=="done" and n.reconciled==[{parent:0,gave:false,held:false}])
  // The tool of a parent ends while one of its nested calls has a grant and
  // waits for the capacity of the round. The old order ended the family of
  // the parent at once. A receipt of a different parent then frees the
  // capacity, and the call starts with no family.
  run closeOrderTest = bothRun.then(Nest(1,false)).then(Nest(0,false)).then(Nest(0,false)).then(started(0))
    .then(started(1)).then(granted(2)).expect(status(2)=="prepared").then(ToolEnds(0)).then(Complete(0,true))
    .then(Reserve(2)).expect(status(2)=="running" and NoStartWithoutFamily==not(ABORT_BEFORE_CLOSE))
    .then(Close(0)).expect(EndedParentAborts and n.aborted.contains(2))
  // While the parent runs, the host cannot reconcile its nested call. If
  // it can, the parent makes a new call, and its result commits as known.
  run reconcileRunningTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .then(ReconcileNested(0)).expect((status(0)=="uncertain")==not(RECONCILE_RUNNING)).then(Nest(0,false))
    .expect((n.made==1)==not(RECONCILE_RUNNING)).then(Close(0)).then(ParentEnd(0,true))
    .expect(UnknownPropagates==not(RECONCILE_RUNNING) and (tool(0).status=="uncertain")==not(RECONCILE_RUNNING))
  run reconcileNestedTest = bothRun.then(Nest(0,false)).then(started(0)).then(Complete(0,false))
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).then(ReconcileNested(0)).then(Reconcile(0))
    .expect(Safe and status(0)=="done" and tool(0).status=="done").then(Pair).then(Restart)
    .expect(Safe and NoUnknownDropped)
  run reconcileAfterReceiptTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(ParentEnd(0,false))
    .then(Complete(0,true)).then(Reconcile(0)).expect(Safe and tool(0).status=="done" and status(0)=="done")
  // The result message of each call has the list of its nested calls: one
  // that ran, and one that the host denied. A reopen removes the records of
  // the paired round, and an edit removes the events. The list stays.
  action listRun = bothRun.then(Nest(0,false)).then(Nest(0,false)).then(Nest(1,false)).then(started(0))
    .then(Authorize(1)).then(AnswerCurrent(1,2)).then(Complete(0,true)).then(ParentEnd(0,true)).then(ParentEnd(1,true))
    .then(Pair)
  pure val LISTS = Map(0->[{call:0,end:"done"},{call:1,end:"suppressed"}],1->[{call:2,end:"suppressed"}])
  run listTest = listRun.expect(Safe and n.messages==Set(0,1) and n.results==LISTS)
  run listReopenTest = listRun.then(Restart)
    .expect(ResultListsEachCall==not(LIST_FROM_LOG) and not(n.log) and (shown(0)==LISTS.get(0))==not(LIST_FROM_LOG))
  run listEditTest = listRun.then(Edit)
    .expect(ResultListsEachCall==not(LIST_FROM_LOG) and not(n.log) and (shown(1)==LISTS.get(1))==not(LIST_FROM_LOG))
  // A cancel of the run while a nested call runs. The tool of the parent
  // ends with an error, and its result message still has the list.
  run listCancelTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Cancel).then(Suppress)
    .then(Complete(0,true)).then(ParentEnd(0,true)).then(Pair)
    .expect(ResultListsEachCall==not(LIST_BY_TOOL) and (n.results.get(0)==[{call:0,end:"done"}])==not(LIST_BY_TOOL))
  // The tool of the parent gives no known result. The host reconciles the
  // call, and the result message has the list.
  run listUnknownTest = bothRun.then(Nest(0,false)).then(started(0)).then(Complete(0,true)).then(ParentEnd(0,false))
    .then(ParentEnd(1,true)).then(Reconcile(0)).then(Pair)
    .expect(ResultListsEachCall==not(LIST_BY_TOOL) and tool(0).status=="done")
  // The round cannot pair while a nested call has no end.
  run listReadyTest = bothRun.then(Nest(0,false)).then(ParentEnd(0,true)).then(ParentEnd(1,true))
    .expect(ListIsReadyAtPair==not(KEEP_UNSTARTED))
  // A script stops while one of its calls runs, and it closes its calls. The
  // answer waits for the receipt of the call that runs. It has each call
  // with its end, and the result message has the same list. The old rule
  // gave the list at the close: the call that runs had no end in it.
  run closeListTest = bothRun.then(Nest(0,false)).then(Nest(0,false)).then(started(0)).then(Close(0))
    .expect(closeReady(0)==LIST_AT_CLOSE and CloseAnswerComes and status(1)=="suppressed")
    .then(if(LIST_AT_CLOSE) CloseAnswer(0) else Idle).expect(CloseListIsResultList==not(LIST_AT_CLOSE))
    .then(Complete(0,true)).then(if(LIST_AT_CLOSE) Idle else CloseAnswer(0))
    .expect(CloseListIsResultList==not(LIST_AT_CLOSE)
      and (n.closed.get(0)==[{call:0,end:"done"},{call:1,end:"suppressed"}])==not(LIST_AT_CLOSE))
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).then(Pair)
    .expect((n.results.get(0)==n.closed.get(0))==not(LIST_AT_CLOSE) and tool(0).status=="done")
  // The call that runs at the close stops in the middle of an effect: its
  // result is not known. The answer says so, and the result of the parent
  // is not known. The host reconciles the nested call and then the parent.
  // The message then has the known end of that reconciliation.
  run closeListUnknownTest = bothRun.then(Nest(0,false)).then(started(0)).then(Close(0)).then(Complete(0,false))
    .then(CloseAnswer(0)).expect(Safe and n.closed.get(0)==[{call:0,end:"uncertain"}])
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).expect(Safe and tool(0).status=="uncertain")
    .then(ReconcileNested(0)).then(Reconcile(0)).then(Pair)
    .expect(Safe and n.results.get(0)==[{call:0,end:"done"}])
  // A cancel of the run between the close and its answer. The answer still
  // waits for the receipt, and the list is the list of the message.
  run closeListCancelTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Close(0)).then(Cancel)
    .then(Suppress).expect(Safe and not(closeReady(0))).then(CloseAnswer(0)).expect(n.answered==Set())
    .then(Complete(0,true)).then(CloseAnswer(0))
    .then(ParentEnd(0,true)).then(Pair).expect(Safe and n.results.get(0)==n.closed.get(0)
      and n.closed.get(0)==[{call:0,end:"done"}])
  // A restart between the close and its answer: the tool does not execute,
  // so no answer comes.
  run closeListRestartTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Close(0)).then(Restart)
    .expect(Safe and not(closeReady(0)) and n.answered==Set())
  // A close while no call runs. The close suppresses the call with no
  // dispatch, so the answer is ready at once. After a close, the controller
  // takes no call from the tool: `Nest` is not enabled.
  run closeListUnstartedTest = firstRuns(false,false).then(Nest(0,false)).then(Close(0))
    .expect(Safe and closeReady(0)).then(CloseAnswer(0))
    .expect(Safe and n.closed.get(0)==[{call:0,end:"suppressed"}] and n.made==1)
  // An exclusive nested call that waits, at the close of its parent. The
  // call has its grant, and it waits because the second call of the model
  // works. The close suppresses it, as each call with no dispatch. The
  // answer is ready at once. It has the call with the end "suppressed": the
  // call did not run. The result message has the same list. The parent
  // does not wait from the close.
  run closeListWaitingTest = bothRun.then(Nest(0,true)).then(granted(0)).then(Reserve(0))
    .expect(Safe and status(0)=="prepared" and waits(0) and NeverStarted)
    .then(Close(0)).expect(Safe and status(0)=="suppressed" and not(waits(0)) and closeReady(0))
    .then(CloseAnswer(0)).expect(Safe and n.closed.get(0)==[{call:0,end:"suppressed"}])
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).then(Pair)
    .expect(Safe and NeverStarted and n.results.get(0)==n.closed.get(0) and tool(0).status=="done")
  // Two parents each wait for an exclusive nested call, and the call of the
  // first parent runs. The second parent closes its calls. The close
  // suppresses the call that waits, and its answer does not wait for the
  // call of the first parent, which runs to its end.
  run closeListWritersTest = writers.then(Reserve(0)).expect(Safe and status(0)=="running" and status(1)=="prepared")
    .then(Close(1)).expect(Safe and status(1)=="suppressed" and closeReady(1))
    .then(CloseAnswer(1)).expect(Safe and n.closed.get(1).length()==1 and n.closed.get(1)[0].end=="suppressed"
      and status(0)=="running")
    .then(Complete(0,true)).expect(Safe and status(0)=="done" and n.starts.length()==1)
  // An exclusive nested call with an unknown result holds each later start
  // until the host reconciles it: a call of the model, and a nested call of
  // a different parent. The host reconciles a nested call only after the end
  // of its parent. The old rule held only while the call ran.
  run unknownExclusiveModelTest = alone.then(Reserve(0)).then(Complete(0,false))
    .expect(Safe and status(0)=="uncertain" and runs(0) and modelHeld==not(START_BESIDE_UNKNOWN))
    .then(ModelReserve(1))
    .expect(NoStartWithUnknownExclusive==not(START_BESIDE_UNKNOWN) and runs(1)==START_BESIDE_UNKNOWN)
    .then(if(START_BESIDE_UNKNOWN) Idle else ParentEnd(0,true).then(ReconcileNested(0)).then(Reconcile(0)).then(ModelReserve(1)))
    .expect(START_BESIDE_UNKNOWN or (Safe and runs(1) and status(0)=="done"))
  run unknownExclusiveWriterTest = writers.then(Reserve(0)).then(Complete(0,false))
    .expect(Safe and status(0)=="uncertain" and status(1)=="prepared" and NestedNotStuck)
    .then(Reserve(1)).expect(Safe and status(1)=="prepared" and runs(0))
    .then(ParentEnd(0,true)).expect(Safe and tool(0).status=="uncertain" and NestedNotStuck)
    .then(Reserve(1))
    .expect(NoStartWithUnknownExclusive==not(START_BESIDE_UNKNOWN) and (status(1)=="running")==START_BESIDE_UNKNOWN)
    .then(if(START_BESIDE_UNKNOWN) Idle else ReconcileNested(0).then(Reserve(1)))
    .expect(START_BESIDE_UNKNOWN or (Safe and status(1)=="running" and status(0)=="done"))
  // A cancel suppresses the held nested call of the other parent while the
  // exclusive nested call stays unknown.
  run unknownExclusiveCancelTest = writers.then(Reserve(0)).then(Complete(0,false))
    .then(ParentEnd(0,true)).then(Reserve(1)).expect(Safe and status(1)=="prepared" and NestedNotStuck)
    .then(Cancel).then(Schedule).expect(Safe and status(1)=="suppressed" and status(0)=="uncertain")
  // A close with no abort request: the answer waits for a call that no
  // request ends.
  run closeAnswerWaitsTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(Close(0))
    .expect(CloseAnswerComes==not(CLOSE_WAITS) and not(closeReady(0)))
  // BEGIN SEEDS (nested_gen.py writes this part)
  // Seeds for the search. A search from `init` needs seven steps before
  // both model calls run. Each seed test shows that the real actions reach
  // the seed, so a search from a seed is a search of reachable states.
  // Two parents run, and each one has a nested call that waits for its authorization.
  pure val SEED_PARENTS = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:5,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"running"})},
    nested:{aborted:Set(),accepted:[],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"pending"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:1,status:"pending"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0,1),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:1,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set(),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initParents = all {top::s'=SEED_PARENTS.top,n'=SEED_PARENTS.nested}
  run seedParentsTest = bothRun.then(Nest(0,false)).then(Nest(1,false))
    .expect(view==SEED_PARENTS and Safe)
  // Two parents run, and each one has a nested call that runs.
  pure val SEED_RUNNING = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:9,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"running"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:6,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:6,owner:1,runId:1}},{current:0,epoch:0,expected:{operation:8,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:8,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:6,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},parent:0,status:"running"},1->{auth:{operation:8,owner:1,runId:1},exclusive:false,grant:{call:1,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}},parent:1,status:"running"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0,1),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:1,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},{call:1,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[{alone:false,before:["prepared","pending","absent","absent","absent"],call:0,cancelled:false,current:0,denied:false,epoch:0,exclusive:false,expected:{operation:6,owner:1,runId:1},grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},orphan:false,owner:1,parent:"running",passed:false,paused:false,policy:0,unknown:false},{alone:false,before:["running","prepared","absent","absent","absent"],call:1,cancelled:false,current:0,denied:false,epoch:0,exclusive:false,expected:{operation:8,owner:1,runId:1},grant:{call:1,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}},orphan:false,owner:1,parent:"running",passed:false,paused:false,policy:0,unknown:false}],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initRunning = all {top::s'=SEED_RUNNING.top,n'=SEED_RUNNING.nested}
  run seedRunningTest = bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(started(1))
    .expect(view==SEED_RUNNING and Safe)
  // The second model call has an unknown result. The first one runs and has a nested call.
  pure val SEED_SIBLING = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:5,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"uncertain"})},
    nested:{aborted:Set(),accepted:[],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"pending"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"tool"),ending:Set(),ends:[{known:false,parent:1,saw:false}],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:1,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set(),orphaned:Set(1),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initSibling = all {top::s'=SEED_SIBLING.top,n'=SEED_SIBLING.nested}
  run seedSiblingTest = bothRun.then(ParentEnd(1,false)).then(Nest(0,false))
    .expect(view==SEED_SIBLING and Safe)
  // One nested call waits for an approval, and the host decides the next one. The second model call waits.
  pure val SEED_WAITING = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}}),operation:5,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:0,owner:0,runId:0},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"pending"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:1,parent:"running",policy:0,supplied:{operation:4,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:4,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"waiting"},1->{auth:{operation:5,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"authorizing"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}},{call:1,epoch:0,policy:0,ticket:{operation:5,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initWaiting = all {top::s'=SEED_WAITING.top,n'=SEED_WAITING.nested}
  run seedWaitingTest = firstRuns(false,false).then(Nest(0,false)).then(Nest(0,false)).then(Authorize(0)).then(AnswerCurrent(0,1)).then(Authorize(1))
    .expect(view==SEED_WAITING and Safe)
  // An exclusive parent has an exclusive nested call with a grant, and one more nested call.
  pure val SEED_EXCLUSIVE = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}}),operation:4,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:true,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:true,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:0,owner:0,runId:0},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"pending"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:4,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:4,owner:1,runId:1},exclusive:true,grant:{call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}},parent:0,status:"prepared"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"pending"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(0),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initExclusive = all {top::s'=SEED_EXCLUSIVE.top,n'=SEED_EXCLUSIVE.nested}
  run seedExclusiveTest = firstRuns(true,false).then(Nest(0,true)).then(Nest(0,false)).then(granted(0))
    .expect(view==SEED_EXCLUSIVE and Safe)
  // A parent ended with no known result while its nested call runs.
  pure val SEED_DETACHED = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}}),operation:5,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"uncertain"},1->{auth:{operation:0,owner:0,runId:0},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"pending"})},
    nested:{aborted:Set(0),accepted:[{current:0,epoch:0,expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:4,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:4,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}},parent:0,status:"running"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"tool",1->"none"),ending:Set(),ends:[{known:false,parent:0,saw:false}],executing:Set(),gave:Set(),held:Set(),log:true,lost:Set(),made:1,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}}),orphaned:Set(0),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[{alone:true,before:["prepared","absent","absent","absent","absent"],call:0,cancelled:false,current:0,denied:false,epoch:0,exclusive:false,expected:{operation:4,owner:1,runId:1},grant:{call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}},orphan:false,owner:1,parent:"running",passed:false,paused:false,policy:0,unknown:false}],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initDetached = all {top::s'=SEED_DETACHED.top,n'=SEED_DETACHED.nested}
  run seedDetachedTest = firstRuns(false,false).then(Nest(0,false)).then(started(0)).then(ParentEnd(0,false))
    .expect(view==SEED_DETACHED and Safe)
  // The tool of the first parent ended while its nested call runs. That call has an abort request.
  pure val SEED_CLOSING = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:9,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"running"})},
    nested:{aborted:Set(0),accepted:[{current:0,epoch:0,expected:{operation:6,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:6,owner:1,runId:1}},{current:0,epoch:0,expected:{operation:8,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:8,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:6,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},parent:0,status:"running"},1->{auth:{operation:8,owner:1,runId:1},exclusive:false,grant:{call:1,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}},parent:1,status:"running"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(0),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0,1),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:1,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},{call:1,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}}),orphaned:Set(0),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[{alone:false,before:["prepared","pending","absent","absent","absent"],call:0,cancelled:false,current:0,denied:false,epoch:0,exclusive:false,expected:{operation:6,owner:1,runId:1},grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},orphan:false,owner:1,parent:"running",passed:false,paused:false,policy:0,unknown:false},{alone:false,before:["running","prepared","absent","absent","absent"],call:1,cancelled:false,current:0,denied:false,epoch:0,exclusive:false,expected:{operation:8,owner:1,runId:1},grant:{call:1,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}},orphan:false,owner:1,parent:"running",passed:false,paused:false,policy:0,unknown:false}],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initClosing = all {top::s'=SEED_CLOSING.top,n'=SEED_CLOSING.nested}
  run seedClosingTest = bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(started(1)).then(Close(0))
    .expect(view==SEED_CLOSING and Safe)
  // A nested call has an unknown result. Its parent runs, and the other parent has a nested call.
  pure val SEED_NESTED_UNKNOWN = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:7,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"running"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:6,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:6,owner:1,runId:1}}],announced:Set(0),answered:Set(),children:Map(0->{auth:{operation:6,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},parent:0,status:"uncertain"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:1,status:"pending"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0,1),gave:Set(),held:Set(),log:true,lost:Set(0),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:1,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}}),orphaned:Set(),receipts:[{call:0,parent:"running"}],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(0),sealed:Set(),sequential:Set(),starts:[{alone:false,before:["prepared","pending","absent","absent","absent"],call:0,cancelled:false,current:0,denied:false,epoch:0,exclusive:false,expected:{operation:6,owner:1,runId:1},grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},orphan:false,owner:1,parent:"running",passed:false,paused:false,policy:0,unknown:false}],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initNestedUnknown = all {top::s'=SEED_NESTED_UNKNOWN.top,n'=SEED_NESTED_UNKNOWN.nested}
  run seedNestedUnknownTest = bothRun.then(Nest(0,false)).then(Nest(1,false)).then(started(0)).then(Complete(0,false))
    .expect(view==SEED_NESTED_UNKNOWN and Safe)
  // A parent has an exclusive nested call with a grant. The second model call has its grant and does not run.
  pure val SEED_ALONE = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:5,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:5,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:5,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:5,owner:1,runId:1}}),operation:5,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:5,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"prepared"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:4,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:4,owner:1,runId:1},exclusive:true,grant:{call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}},parent:0,status:"prepared"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:1,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(0),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initAlone = all {top::s'=SEED_ALONE.top,n'=SEED_ALONE.nested}
  run seedAloneTest = alone
    .expect(view==SEED_ALONE and Safe)
  // A parent has a parallel nested call and then an exclusive one. The other parent has an exclusive one. Each one has its grant.
  pure val SEED_BESIDE = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:8,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"running"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:6,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:6,owner:1,runId:1}},{current:0,epoch:0,expected:{operation:7,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:7,owner:1,runId:1}},{current:0,epoch:0,expected:{operation:8,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:8,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:6,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},parent:1,status:"prepared"},1->{auth:{operation:7,owner:1,runId:1},exclusive:true,grant:{call:1,epoch:0,policy:0,ticket:{operation:7,owner:1,runId:1}},parent:1,status:"prepared"},2->{auth:{operation:8,owner:1,runId:1},exclusive:true,grant:{call:2,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}},parent:0,status:"prepared"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0,1),gave:Set(),held:Set(),log:true,lost:Set(),made:3,messages:Set(),nests:[{owner:1,parent:"running",stale:false,unknown:false},{owner:1,parent:"running",stale:false,unknown:false},{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},{call:1,epoch:0,policy:0,ticket:{operation:7,owner:1,runId:1}},{call:2,epoch:0,policy:0,ticket:{operation:8,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(1,2),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initBeside = all {top::s'=SEED_BESIDE.top,n'=SEED_BESIDE.nested}
  run seedBesideTest = beside
    .expect(view==SEED_BESIDE and Safe)
  // Two parallel parents each have an exclusive nested call. The first one waits for an approval, and the second one has its grant.
  pure val SEED_APPROVAL = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:3,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:3,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}}),operation:7,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","prepared"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0},{before:["running","prepared"],call:1,cancelled:false,epoch:0,exclusive:false,expected:{operation:3,owner:1,runId:1},grant:{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:3,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:4,owner:1,runId:1},status:"running"},1->{auth:{operation:3,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:5,owner:1,runId:1},status:"running"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:6,owner:1,runId:1},expectedPolicy:0,kind:1,parent:"running",policy:0,supplied:{operation:6,owner:1,runId:1}},{current:0,epoch:0,expected:{operation:7,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:7,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:6,owner:1,runId:1},exclusive:true,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"waiting"},1->{auth:{operation:7,owner:1,runId:1},exclusive:true,grant:{call:1,epoch:0,policy:0,ticket:{operation:7,owner:1,runId:1}},parent:1,status:"prepared"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0,1),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:1,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:6,owner:1,runId:1}},{call:1,epoch:0,policy:0,ticket:{operation:7,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(0,1),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)}}
  action initApproval = all {top::s'=SEED_APPROVAL.top,n'=SEED_APPROVAL.nested}
  run seedApprovalTest = approval
    .expect(view==SEED_APPROVAL and Safe)
  // END SEEDS
}
// BEGIN MODULES (nested_gen.py writes this part)
module nested_fixed { import nested_protocol(SKIP_GRANT=false,RUN_DENIED=false,IGNORE_BARRIER=false,IGNORE_PAUSE=false,IGNORE_PARENT=false,KEEP_UNSTARTED=false,END_WITH_RUNNING=false,KEEP_PARENT=false,EARLY_UNKNOWN=false,IGNORE_UNKNOWN=false,WAIT_FOR_SIBLING=false,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,IGNORE_ORDER=false,PARENT_SCOPE=false,WAIT_EXCLUSIVE=false,NO_NEST_LIMIT=false,EARLY_RECONCILE=false,CLOSE_WAITS=false,ABORT_IS_DONE=false,SILENT_RECOVERY=false,RECONCILE_PARENT=false,DROP_HELD=false,ABORT_BEFORE_CLOSE=false,RECONCILE_RUNNING=false,LIST_BY_TOOL=false,LIST_FROM_LOG=false,REFUSE_EXCLUSIVE=false,INHERIT_MODE=false,BESIDE_NESTED=false,BESIDE_MODEL=false,START_NESTED_BESIDE=false,START_MODEL_BESIDE=false,START_BESIDE_UNKNOWN=false,WAITS_UNGRANTED=false,LATER_FIRST=false,BESIDE_CLOSED=false,ABORT_ON_SEAL=false,LIST_AT_CLOSE=false,NOT_RUN_AS_ERROR=false,POLICY_CHANGES=1).* }
