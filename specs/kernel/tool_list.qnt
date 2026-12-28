// The tool list of a live run: the tools that a host gives to a run, and a
// change of that list while the run is live.
//
// This model does not describe the round or the nested calls. It imports
// nested.qnt as the instance `rt`, and nested.qnt imports scheduling.qnt.
// Thus each call of the model, each nested call, each barrier, the policy
// revision, and each restart are the ones of those two models. This model
// adds the lists of the controller and their rules only.
//
// The kernel has no tool list. It has the policy revision: a commit of a new
// revision returns each call with no dispatch reservation to authorization,
// and it makes each older grant and each older answer void. The rules of
// this model:
// - One policy revision names one list. A change of the list is one commit
//   of a new revision. That commit is the point of the change. A run can
//   have two changes: to a second list, and back to a list that is equal to
//   the first one. That list has a new revision.
// - The controller finds the list of each effect by the revision of that
//   effect: the model request by its snapshot, the authorization by its
//   offer, and the dispatch by its grant.
// - A call to a tool that the list of its offer does not have is refused. A
//   call to a tool that the list has gets the decision of the policy. The
//   refusal has one of two causes: the list withholds the tool, or no list
//   has a tool with that name.
// - An answer binds the list of its offer. After a change, each call with
//   no dispatch reservation is asked again, also a call that the user
//   allowed, and also a call to a tool that the new list has.
// - The label of the list is in the stored policy revision. Thus a new
//   owner after a restart has the list of the last change.
// - A call with a dispatch reservation starts at most one time, with the
//   implementation that checked it. A change does not stop a tool that
//   started, and it does not start it again.
// - The controller reads the session before it starts a tool. The tool
//   starts only while the grant of its dispatch binds the session at that
//   read: the policy revision and the epoch of the grant are those of the
//   session. Thus no tool starts under a list that is not the list of its
//   grant. A change of the list, a steer, or a cancel can commit between
//   the dispatch reservation and that read. The call then does not start.
//   The controller gives it the result "not run", so the call has its end.
// - A model request has the tools and the system text of one list.
//
// Mapping to the code: `l.version` is the number of the lists that the host
// gave after the first one. `rt::round.policy` is `Checkpoint::policy_revision`.
// `used` is the lookup of the controller in its lists. Each history below is
// an observation: of a committed checkpoint, or of a result of the
// controller.
module tool_list_protocol {
  import runtime_types.* from "./types"
  // "none", or the name of an old rule: see tool_list_faults.qnt.
  const FAULT: str
  // Each constant of the nested model is one old rule. All are off here.
  // `nested_gen.py` writes this list, and the gate checks it.
  import nested_protocol(SKIP_GRANT=false,RUN_DENIED=false,IGNORE_BARRIER=false,IGNORE_PAUSE=false,IGNORE_PARENT=false,KEEP_UNSTARTED=false,END_WITH_RUNNING=false,KEEP_PARENT=false,EARLY_UNKNOWN=false,IGNORE_UNKNOWN=false,WAIT_FOR_SIBLING=false,REPLAY_ON_RESTART=false,ACCEPT_STALE=false,IGNORE_ORDER=false,PARENT_SCOPE=false,WAIT_EXCLUSIVE=false,NO_NEST_LIMIT=false,EARLY_RECONCILE=false,CLOSE_WAITS=false,ABORT_IS_DONE=false,SILENT_RECOVERY=false,RECONCILE_PARENT=false,DROP_HELD=false,ABORT_BEFORE_CLOSE=false,RECONCILE_RUNNING=false,LIST_BY_TOOL=false,LIST_FROM_LOG=false,REFUSE_EXCLUSIVE=false,INHERIT_MODE=false,BESIDE_NESTED=false,BESIDE_MODEL=false,START_NESTED_BESIDE=false,START_MODEL_BESIDE=false,START_BESIDE_UNKNOWN=false,WAITS_UNGRANTED=false,LATER_FIRST=false,BESIDE_CLOSED=false,ABORT_ON_SEAL=false,LIST_AT_CLOSE=false,NOT_RUN_AS_ERROR=false,POLICY_CHANGES=2) as rt from "./nested"
  // The tools. "kept": each list has it, with one implementation. "removed":
  // only the complete list has it, and the reduced list withholds it.
  // "swapped": each list has a tool with this name, and each list has its
  // own implementation. "wrong": no list has a tool with this name.
  pure val NAMES = Set("kept","removed","swapped","wrong")
  // The implementation of a name in a list. 0: the list has no such tool.
  // List 0 is the complete list, and list 1 is the reduced list.
  pure def entry(list:int,name:str):int =
    if(name=="wrong") 0 else if(list==0 or name=="kept") 1 else if(name=="removed") 0 else 2
  // The names that a list withholds: the host knows the tool, and this list
  // does not have it.
  pure def withholds(list:int,name:str):bool = list==1 and name=="removed"
  // The changes of the list in one run.
  pure val CHANGES = 2
  // One model request. version: the list of the host at its commit. tools
  // and text: the list of its tool declarations and of its system text.
  type Request = {version:int, tools:int, text:int}
  // One answer of the controller that the kernel took. revision: the policy revision
  // of the offer. cause: "policy" for a decision of the policy. A refusal
  // because the list has no such tool has the cause "withheld" or "unknown".
  type Answered = {nested:bool, call:int, name:str, revision:int, kind:int, cause:str}
  // One dispatch reservation of the kernel. grant: the policy revision of
  // its grant. checked: the implementation that checked the call for that
  // grant. version: the list of the host at that commit.
  type Reserved = {nested:bool, call:int, name:str, grant:int, checked:int, version:int}
  // One start of a tool by the controller. impl: the implementation that
  // started. checked: the implementation that checked the call for its grant.
  // grant and epoch: the policy revision and the epoch of the grant.
  // revision and at: the policy revision and the epoch of the session at the
  // read of the controller before the start.
  type Began = {nested:bool, call:int, name:str, impl:int, checked:int,
    grant:int, revision:int, epoch:int, at:int}
  // One check of a call for a grant, by the ticket of its offer.
  type Checked = {ticket:Ticket, impl:int}
  // first: the list of the start of the run. version: the changes of the
  // host. text: the changes that the system text has, for an old rule.
  // names and kids: the tool of each call of the model and of each nested
  // call. dispatched: the policy revision at the dispatch of a call of the
  // model. begun and kidsBegun: the calls whose tool started. beganAt: the
  // version at the last start of a call of the model. unrun and kidsUnrun:
  // the calls with a dispatch reservation that the controller did not
  // start. gates: the actual seal state at each nested entry with a valid grant.
  // early: reservations that the faulty controller checked before the seal.
  type State = {first:int, version:int, text:int, names:int->str, kids:int->str,
    dispatched:int->int, begun:Set[int], kidsBegun:Set[int], beganAt:int->int,
    unrun:Set[int], kidsUnrun:Set[int], unrunCauses:int->str, kidsUnrunCauses:int->str,
    unrunEnded:Set[{nested:bool, call:int}],
    gates:Set[{call:int, sealed:bool}], early:Set[int],
    requests:List[Request], answers:List[Answered], reserved:List[Reserved],
    starts:List[Began], checks:List[Checked]}
  var l: State
  pure def empty(first:int):State = {first:first,version:0,text:0,names:rt::CALLS.mapBy(_=>"kept"),
    kids:rt::SLOTS.mapBy(_=>"kept"),dispatched:rt::CALLS.mapBy(_=>0),begun:Set(),kidsBegun:Set(),
    beganAt:rt::CALLS.mapBy(_=>0),unrun:Set(),kidsUnrun:Set(),
    unrunCauses:rt::CALLS.mapBy(_=>""),kidsUnrunCauses:rt::SLOTS.mapBy(_=>""),unrunEnded:Set(),
    gates:Set(),early:Set(),requests:[{version:0,tools:first,text:first}],answers:[],reserved:[],
    starts:[],checks:[]}
  // The run starts with a model request. It has the first list.
  action initWith(first:int,exclusive0:bool,exclusive1:bool):bool = all {rt::initWith(exclusive0,exclusive1),l'=empty(first)}
  action init = {
    nondet first=Set(0,1).oneOf()
    nondet exclusive0=Set(false,true).oneOf()
    nondet exclusive1=Set(false,true).oneOf()
    initWith(first,exclusive0,exclusive1)
  }
  action keep = l'=l
  // The names of the round and of the nested calls, for a module that
  // imports this one. Such a module does not see the instance `rt`.
  pure val CALLS = rt::CALLS
  pure val SLOTS = rt::SLOTS
  pure val NO_OFFER = rt::EMPTY_GRANT
  pure val NO_MODEL_OFFER = rt::EMPTY_MODEL_GRANT
  def round = rt::round
  def nested = rt::n
  def tool(p) = rt::tool(p)
  def runs(p:int):bool = rt::runs(p)
  def child(c) = rt::child(c)
  def status(c:int):str = rt::status(c)
  def canPair:bool = rt::canPair

  // The list of a policy revision: the first list, then the other list,
  // then a list that is equal to the first one. The choice of the first
  // list gives both directions.
  def listOf(revision:int):int = if(revision%2==0) l.first else 1-l.first
  // The list of the host now.
  def current:int = listOf(l.version)
  // The list that the controller uses for an effect with this policy
  // revision. `parent` is the call that made a nested call.
  // Old rules: the controller kept the list of its start. It gave a nested
  // call the list at the dispatch of its parent. It changed its list with
  // no commit of the kernel, and then it had only the last list. A new
  // owner after a restart had the first list.
  def used(revision:int,nested:bool,parent:int):int =
    if(FAULT=="first_list" or (FAULT=="restart_first_list" and rt::round.owner>1)) l.first
    else if(FAULT=="parent_list" and nested) listOf(l.dispatched.get(parent))
    else if(FAULT=="unfenced") current
    else listOf(revision)
  // What the controller does with an offer. "refuse": the list of the offer
  // has no such tool. "answer": the policy decides. "none": the controller
  // gives no answer. The actions and the progress invariant read this one
  // definition.
  // Old rules: a name that an earlier list did not have stayed refused. A
  // call to a tool that the list did not have waited for a list with it.
  def decision(revision:int,nested:bool,parent:int,name:str):str = {
    val missing=entry(used(revision,nested,parent),name)==0
      or (FAULT=="sticky_removal" and 0.to(l.version-1).exists(v=>entry(listOf(v),name)==0))
    if(not(missing)) "answer" else if(FAULT=="hold_absent") "none" else "refuse"
  }
  def checkedBy(ticket:Ticket):int = l.checks.foldl(0,(found,c)=>if(c.ticket==ticket) c.impl else found)
  // The answer of the controller, with its record. `kind` is the decision
  // of the policy: 0 is a grant, 1 is a wait, and 2 is a denial. `taken`:
  // the kernel takes the answer, because the offer still binds its call.
  // An answer that the kernel does not take changes no checkpoint, so it
  // has no record.
  def given(kind:int,revision:int,nested:bool,parent:int,name:str):int =
    if(decision(revision,nested,parent,name)=="refuse") 2 else kind
  def answered(taken:bool,kind:int,revision:int,ticket:Ticket,nested:bool,parent:int,call:int,name:str):State = {
    val refused=decision(revision,nested,parent,name)=="refuse"
    val answer=given(kind,revision,nested,parent,name)
    // An old rule: each refusal of the list had the cause of a wrong name.
    val cause=if(not(refused)) "policy"
      else if(FAULT!="unknown_cause" and withholds(used(revision,nested,parent),name)) "withheld" else "unknown"
    if(not(taken)) l
    else l.with("answers",l.answers.append({nested:nested,call:call,name:name,revision:revision,kind:answer,cause:cause}))
      .with("checks",if(answer==0) l.checks.append({ticket:ticket,impl:entry(used(revision,nested,parent),name)}) else l.checks)
  }

  // The host gives a new list. The commit of the new policy revision is the
  // point of the change: `rt::PolicyChange` returns each call with no
  // dispatch reservation to authorization.
  action Change = all {l.version<CHANGES,
    if(FAULT=="unfenced") rt::Idle else rt::PolicyChange,
    l'=l.with("version",l.version+1).with("text",if(FAULT=="split_text") l.text else l.version+1)}
  // An old rule: the system text changed in a second call of the host.
  action ChangeText = all {FAULT=="split_text",l.text<l.version,rt::Idle,l'=l.with("text",l.version)}
  // The model answers. `first` and `second` are the tools of its two calls.
  action Response(tools:bool,first:str,second:str):bool = all {rt::Response(tools),
    l'=if(tools and rt::tool(0).status=="absent") l.with("names",Map(0->first,1->second)) else l}
  // The next model request. It has the list of the policy revision of its
  // snapshot: the tool declarations and the system text.
  // An old rule: each request had the declarations of the first list.
  action NextModel = all {rt::NextModel,
    l'=l.with("requests",l.requests.append({version:l.version,
      tools:if(FAULT=="old_declarations") l.first else used(rt::round.policy,false,0),
      text:if(FAULT=="split_text") listOf(l.text) else used(rt::round.policy,false,0)}))}
  action ModelAuthorize(p:int):bool = all {rt::ModelAuthorize(p),keep}
  // The controller answers the offer `g` for a call of the model.
  action ModelAnswer(g:rt::ModelGrant,kind:int):bool = {
    val name=l.names.get(g.call)
    val d=decision(g.policy,false,0,name)
    all {rt::round.offers.contains(g),
      if(d=="none") all {rt::Idle,keep}
      else all {rt::ModelAnswer(g,given(kind,g.policy,false,0,name)),
        l'=answered(rt::modelAccepts(g,given(kind,g.policy,false,0,name)),kind,g.policy,g.ticket,false,0,g.call,name)}}
  }
  action ModelCurrent(p:int,kind:int):bool = {
    nondet g=rt::modelOffers(p).oneOf()
    ModelAnswer(g,kind)
  }
  // The kernel refuses the reservation while an exclusive nested call runs or
  // has an unknown result: `rt::ModelReserve` changes nothing then, and the
  // lists keep their state.
  action ModelReserve(p:int):bool = all {rt::ModelReserve(p),
    l'=if(not(rt::canModelReserve(p))) l else l.with("dispatched",l.dispatched.set(p,rt::round.policy))
      .with("reserved",l.reserved.append({nested:false,call:p,name:l.names.get(p),
        grant:rt::round.approvals.get(p).policy,checked:checkedBy(rt::round.approvals.get(p).ticket),version:l.version}))}
  // The controller reads the session, and it starts the tool of a call
  // with a dispatch reservation. It finds the tool in the list of the
  // grant. A change of the list, a steer, or a cancel can come between the
  // reservation and this step. The grant then does not bind the session:
  // the controller starts no tool, and it gives the call the result "not
  // run".
  // Old rules: the controller found the tool in its last list. After a
  // change, it started a call that ran one more time, with the new list.
  // The controller started a call with a grant that did not bind the
  // session.
  def late(policy:int,epoch:int):bool = (policy!=rt::round.policy or epoch!=rt::round.epoch)
    and not(Set("stale_start","latest_at_start","restart_on_change").contains(FAULT))
  def begins(p:int):bool = rt::runs(p) and not(l.unrun.contains(p))
    and (not(l.begun.contains(p)) or (FAULT=="restart_on_change" and l.beganAt.get(p)!=l.version))
  action Begin(p:int):bool = {
    val name=l.names.get(p)
    val grant=rt::round.approvals.get(p)
    val list=if(FAULT=="latest_at_start") current else used(grant.policy,false,0)
    val cause=if(grant.policy!=rt::round.policy) "list_changed" else "interrupted"
    all {begins(p),rt::Idle,
      l'=if(late(grant.policy,grant.epoch)) l.with("unrun",l.unrun.union(Set(p)))
          .with("unrunCauses",l.unrunCauses.set(p,cause))
        else l.with("begun",l.begun.union(Set(p))).with("beganAt",l.beganAt.set(p,l.version))
          .with("starts",l.starts.append({nested:false,call:p,name:name,impl:entry(list,name),checked:checkedBy(grant.ticket),
            grant:grant.policy,revision:rt::round.policy,epoch:grant.epoch,at:rt::round.epoch}))}
  }
  // A tool that started makes a nested call. `name` is its tool.
  action Nest(p:int,exclusive:bool,name:str):bool = all {l.begun.contains(p),rt::Nest(p,exclusive),
    l'=if(rt::admits(p)) l.with("kids",l.kids.set(rt::n.made,name)) else l}
  action Authorize(c:int):bool = all {rt::Authorize(c),keep}
  // The controller answers the offer `g` for a nested call. This is the
  // same step as for a call of the model, with the same lookup.
  action Answer(g:rt::NGrant,kind:int):bool = {
    val name=l.kids.get(g.call)
    val parent=rt::child(g.call).parent
    val d=decision(g.policy,true,parent,name)
    all {rt::n.offers.contains(g),
      if(d=="none") all {rt::Idle,keep}
      else all {rt::Answer(g,given(kind,g.policy,true,parent,name)),
        l'=answered(rt::accepts(g,given(kind,g.policy,true,parent,name)),kind,g.policy,g.ticket,true,parent,g.call,name)}}
  }
  action AnswerCurrent(c:int,kind:int):bool = {
    nondet g=rt::currentOffers(c).oneOf()
    Answer(g,kind)
  }
  def reservedKid(c:int):State = l.with("reserved",l.reserved.append({nested:true,call:c,name:l.kids.get(c),
    grant:rt::child(c).grant.policy,checked:checkedBy(rt::child(c).grant.ticket),version:l.version}))
  action Reserve(c:int):bool = all {rt::Reserve(c),l'=if(rt::canReserve(c)) reservedKid(c) else l}
  // A seal stops entry, not reservation. The faulty controller checks the
  // gate only at reservation. It lets those reservations through later.
  action Seal(p:int):bool = all {l.begun.contains(p),rt::Seal(p),
    l'=if(FAULT=="reserve_only" and not(rt::sealed(p))) l.with("early",l.early.union(rt::runningOf(p))) else l}
  def kidBegins(c:int):bool = rt::status(c)=="running" and not(l.kidsBegun.contains(c))
    and not(l.kidsUnrun.contains(c)) and not(rt::n.orphaned.contains(rt::child(c).parent))
  action BeginNested(c:int):bool = {
    val name=l.kids.get(c)
    val k=rt::child(c)
    val list=if(FAULT=="latest_at_start") current else used(k.grant.policy,true,k.parent)
    // The tool of the parent call executes: the controller still has the
    // abort signals of that tool. After the end of the tool, a nested call
    // with a dispatch reservation gets the receipt of a call that did not
    // run. That rule is in nested.qnt.
    val stale=late(k.grant.policy,k.grant.epoch)
    val checked=if(stale) l else l.with("gates",l.gates.union(Set({call:c,sealed:rt::sealed(k.parent)})))
    val allowed=rt::startAllowed(c) or FAULT=="ignore_seal" or l.early.contains(c)
    val cause=if(k.grant.policy!=rt::round.policy) "list_changed"
      else if(k.grant.epoch!=rt::round.epoch) "interrupted"
      else "parent_sealed"
    all {kidBegins(c),rt::Idle,
      l'=if(stale or not(allowed)) checked.with("kidsUnrun",l.kidsUnrun.union(Set(c)))
          .with("kidsUnrunCauses",l.kidsUnrunCauses.set(c,cause))
        else checked.with("kidsBegun",l.kidsBegun.union(Set(c)))
          .with("starts",l.starts.append({nested:true,call:c,name:name,impl:entry(list,name),checked:checkedBy(k.grant.ticket),
            grant:k.grant.policy,revision:rt::round.policy,epoch:k.grant.epoch,at:rt::round.epoch}))}
  }
  // The scheduler of the kernel. One of its steps is a dispatch reservation
  // of a nested call.
  action Schedule = all {rt::Schedule,l'=if(rt::scheduled=="reserve") reservedKid(rt::first) else l}
  // The controller gives the result "not run" to a call that it did not
  // start. The result is a known result. The action and the progress
  // invariant read this one definition.
  // Old rules: the controller gave no result, or gave the end of a tool error.
  def ends(p:int):bool = l.unrun.contains(p) and rt::runs(p) and FAULT!="hold_unrun"
  def kidEnds(c:int):bool = l.kidsUnrun.contains(c) and rt::status(c)=="running" and FAULT!="hold_unrun"
    and not(FAULT=="lose_sealed" and l.gates.contains({call:c,sealed:true}))
  // The steps of a tool that started, and the end of a call that the
  // controller did not start.
  action Complete(c:int,gave:bool):bool = all {
    l.kidsBegun.contains(c) or (gave and kidEnds(c)),
    if(l.kidsBegun.contains(c)) all {rt::Complete(c,gave),keep}
    else all {
      if(FAULT=="not_run_as_error") rt::Complete(c,true) else rt::NotRunNested(c),
      l'=l.with("unrunEnded",l.unrunEnded.union(Set({nested:true,call:c})))
    }
  }
  action Close(p:int):bool = all {l.begun.contains(p),rt::Close(p),keep}
  action ToolEnds(p:int):bool = all {l.begun.contains(p),rt::ToolEnds(p),keep}
  action ParentEnd(p:int,known:bool):bool = all {
    l.begun.contains(p) or (known and ends(p)),
    if(l.begun.contains(p)) all {rt::ParentEnd(p,known),keep}
    else all {
      if(FAULT=="not_run_as_error") rt::ParentEnd(p,true) else rt::NotRunParent(p),
      l'=l.with("unrunEnded",l.unrunEnded.union(Set({nested:false,call:p})))
    }
  }
  // The steps of nested.qnt that read no list.
  action Reconcile(p:int):bool = all {rt::Reconcile(p),keep}
  action ReconcileNested(c:int):bool = all {rt::ReconcileNested(c),keep}
  action Suppress = all {rt::Suppress,keep}
  action Restart = all {rt::Restart,keep}
  action Steer = all {rt::Steer,keep}
  action FollowUp = all {rt::FollowUp,keep}
  action Pause = all {rt::Pause,keep}
  action Resume = all {rt::Resume,keep}
  action Cancel = all {rt::Cancel,keep}
  action Pair = all {rt::Pair,keep}
  action Edit = all {rt::Edit,keep}
  action Idle = all {rt::Idle,keep}
  // The steps that a real run takes with no input of a host: the model
  // answers, the controller asks for the decision of each call and answers
  // each offer, the kernel gives each dispatch reservation, the controller
  // starts each tool or gives the result "not run", the round pairs its
  // results, and the next model request goes out. A model that imports this one replays a real run with
  // them: it takes these steps before it takes an input, and it compares
  // the real run only in a state with no such step. Each condition is the
  // condition that its action reads, so no model has a copy of one.
  def autoCalls:Set[int] = CALLS.filter(p=>rt::canModelAuthorize(p) or rt::tool(p).status=="authorizing"
    or rt::canModelReserve(p) or begins(p) or ends(p))
  def autoKids:Set[int] = SLOTS.filter(c=>rt::canAuthorize(c) or rt::status(c)=="authorizing"
    or rt::canReserve(c) or kidBegins(c) or kidEnds(c))
  def anyAuto:bool = rt::canRespond or autoCalls.size()>0 or autoKids.size()>0 or rt::canPair or rt::canRequest
  // One automatic step. `first` and `second`: the tools of the two calls
  // that the model gives. `kind`: the decision of the policy for each offer.
  action Automatic(first:str,second:str,kind:int):bool =
    if(rt::canRespond) Response(rt::tool(0).status=="absent",first,second)
    else if(autoCalls.size()>0) {
      nondet p=autoCalls.oneOf()
      if(rt::canModelAuthorize(p)) ModelAuthorize(p) else if(rt::tool(p).status=="authorizing") ModelCurrent(p,kind)
      else if(rt::canModelReserve(p)) ModelReserve(p) else if(begins(p)) Begin(p) else ParentEnd(p,true)
    }
    else if(autoKids.size()>0) {
      nondet c=autoKids.oneOf()
      if(rt::canAuthorize(c)) Authorize(c) else if(rt::status(c)=="authorizing") AnswerCurrent(c,kind)
      else if(rt::canReserve(c)) Reserve(c) else if(kidBegins(c)) BeginNested(c) else Complete(c,true)
    }
    else if(rt::canPair) Pair else NextModel
  // An input of such a replay. A real host has no low limit for the tools
  // that run, and a high limit for the nested calls of one call. This model
  // has a low limit for each. Thus a tool of the replay makes a nested call
  // only below those limits.
  def canNest(p:int):bool = rt::kids(p).size()<rt::NEST_LIMIT
    and SLOTS.filter(c=>rt::UNSTARTED.contains(rt::status(c)) or rt::status(c)=="running").size()<rt::PARALLEL
  // The tool of the call `p` can end with a known result: each nested call
  // of `p` that started has its receipt.
  def canEnd(p:int):bool = l.begun.contains(p) and rt::runs(p) and rt::runningOf(p).size()==0
  // The nested calls, in the order of their records. After the pair of the
  // round: the nested calls in the result message of the call `p`.
  def slots:List[{parent:int,status:str}] = rt::ORDER.select(c=>rt::status(c)!="absent")
    .foldl([],(list,c)=>list.append({parent:rt::child(c).parent,status:rt::status(c)}))
  def listed(p:int):List[{call:int,end:str}] = rt::n.results.get(p)
  action step = any {
    {nondet p=rt::CALLS.oneOf(); nondet flag=Set(true,false).oneOf(); nondet name=NAMES.oneOf(); any {Nest(p,flag,name),ParentEnd(p,flag)}},
    {nondet c=rt::SLOTS.oneOf(); any {Authorize(c),Reserve(c),BeginNested(c),ReconcileNested(c)}},
    {nondet c=rt::SLOTS.oneOf(); nondet flag=Set(true,false).oneOf(); Complete(c,flag)},
    {nondet offer=rt::n.offers.oneOf(); nondet kind=Set(0,1,2).oneOf(); Answer(offer,kind)},
    {nondet p=rt::CALLS.oneOf(); any {Seal(p),Close(p),ToolEnds(p),Reconcile(p),ModelAuthorize(p),ModelReserve(p),Begin(p)}},
    {nondet offer=rt::round.offers.oneOf(); nondet kind=Set(0,1,2).oneOf(); ModelAnswer(offer,kind)},
    {nondet flag=Set(true,false).oneOf(); nondet first=NAMES.oneOf(); nondet second=NAMES.oneOf(); Response(flag,first,second)},
    Change,ChangeText,Suppress,Schedule,Restart,Steer,FollowUp,Pause,Resume,Cancel,Pair,NextModel,Edit,Idle
  }

  // Each invariant reads a history.
  // From the commit of a change, each dispatch reservation is for a tool of
  // the list of the host, and the implementation of that list checked the
  // call. No call to a tool that the list does not have gets a reservation:
  // not a call of the model that waited, and not a nested call of a tool
  // that runs.
  val DispatchInCurrentList = l.reserved.listAll(r=>r.checked!=0 and r.checked==entry(listOf(r.version),r.name))
  // An answer binds the list of its offer: each dispatch reservation has a
  // grant from the list of the host at that commit. Thus a grant from
  // before a change starts no call, and the call is asked again.
  val GrantOfCurrentList = l.reserved.listAll(r=>r.grant==r.version)
  // The implementation that checked a call for its grant is the one that
  // starts. The call does not end as a call with no tool.
  val StartedAsChecked = l.starts.listAll(b=>b.impl!=0 and b.impl==b.checked)
  // A tool starts only while the grant of its dispatch binds the session:
  // the policy revision and the epoch of the grant are those of the session
  // at the read of the controller. Thus no tool starts under a list that is
  // not the list of its grant.
  val StartWhileGrantBinds = l.starts.listAll(b=>b.grant==b.revision and b.epoch==b.at)
  // Progress, as enabledness. A call that the controller did not start
  // still gets its end: the controller gives its result, so the step that
  // takes the result is enabled while the call has no end. This is not a
  // fairness theorem.
  val UnrunGetsEnd = l.unrun.forall(p=>not(rt::runs(p)) or ends(p))
    and l.kidsUnrun.forall(c=>rt::status(c)!="running" or kidEnds(c))
  // A call with a dispatch reservation starts at most one time. A change of
  // the list does not start it again: a tool that started runs to its end.
  val OneStartPerDispatch = l.starts.indices().forall(i=>l.starts.indices().forall(j=>
    i==j or l.starts[i].nested!=l.starts[j].nested or l.starts[i].call!=l.starts[j].call))
  // Each model request has the tool declarations of the list of the host
  // at its commit.
  val RequestShowsItsList = l.requests.listAll(r=>r.tools==listOf(r.version))
  // Each model request has the system text of the list of its declarations.
  val RequestIsOneList = l.requests.listAll(r=>r.text==r.tools)
  // Progress for a tool that a new list has: the controller refuses a call
  // only if the list of its offer has no such tool.
  val RefusedOnlyIfAbsent = l.answers.listAll(a=>a.cause=="policy" or entry(listOf(a.revision),a.name)==0)
  // The cause of a refusal tells a tool that the list withholds from a name
  // that no list has.
  val CauseTellsWithheld = l.answers.listAll(a=>a.cause=="policy"
    or (a.cause=="withheld")==withholds(listOf(a.revision),a.name))
  // A grant is for a tool that the list of its offer has.
  val GrantedOnlyIfPresent = l.answers.listAll(a=>a.kind!=0 or entry(listOf(a.revision),a.name)!=0)
  // Progress, as enabledness. The controller gives an answer to each offer
  // that still binds a call. Thus a call to a tool that the list does not
  // have gets its end, and the round can pair. This is not a fairness
  // theorem.
  val OfferedGetsAnswer = rt::CALLS.forall(p=>rt::tool(p).status!="authorizing"
      or rt::modelOffers(p).forall(g=>decision(g.policy,false,0,l.names.get(p))!="none"))
    and rt::SLOTS.forall(c=>rt::status(c)!="authorizing"
      or rt::currentOffers(c).forall(g=>decision(g.policy,true,rt::child(c).parent,l.kids.get(c))!="none"))
  // Only the seal of this parent can block entry with a valid grant.
  // A later seal cannot change the decision at an earlier entry.
  val NoStartAfterSeal = l.gates.forall(g=>not(g.sealed) or l.kidsUnrun.contains(g.call))
  val SealIsLocal = l.gates.forall(g=>g.sealed or l.kidsBegun.contains(g.call))
  // A call that the controller did not start gets the known end "not_run",
  // not the end "done" of a tool that ran.
  val UnrunHasOwnEnd = l.unrunEnded.forall(e=>
    if(e.nested) rt::status(e.call)=="not_run" else rt::tool(e.call).status=="not_run")
  val ListSafe = NoStartAfterSeal and SealIsLocal and UnrunHasOwnEnd and DispatchInCurrentList and GrantOfCurrentList and StartedAsChecked and OneStartPerDispatch
    and StartWhileGrantBinds and UnrunGetsEnd
    and RequestShowsItsList and RequestIsOneList and RefusedOnlyIfAbsent and CauseTellsWithheld
    and GrantedOnlyIfPresent and OfferedGetsAnswer
  // The rules of the round and of the nested calls still hold.
  val Safe = ListSafe and rt::Safe

  val view = {top:rt::round,nested:rt::n,lists:l}
  // A start with the tool only, for a fixed run.
  def brief(b:Began):{nested:bool,call:int,name:str,impl:int,checked:int} =
    {nested:b.nested,call:b.call,name:b.name,impl:b.impl,checked:b.checked}
  def lastStart = brief(l.starts[l.starts.length()-1])
  def lastAnswer:Answered = l.answers[l.answers.length()-1]
  def lastRequest:Request = l.requests[l.requests.length()-1]
  // The model made two calls, with the tools `a` and `b`.
  action called(first:int,a:str,b:str):bool = initWith(first,false,false).then(Response(true,a,b))
  action granted(p:int):bool = ModelAuthorize(p).then(ModelCurrent(p,0))
  action begun(p:int):bool = granted(p).then(ModelReserve(p)).then(Begin(p))
  action kidGranted(c:int):bool = Authorize(c).then(AnswerCurrent(c,0))
  action kidBegun(c:int):bool = kidGranted(c).then(Reserve(c)).then(BeginNested(c))
  // A seal between reservation and entry must refuse the tool. The known
  // "not_run" receipt releases the exclusive reservation for the next model call.
  pure val MISSED_SEAL = Set("ignore_seal","reserve_only").contains(FAULT)
  run sealReservedTest = called(0,"kept","kept").then(begun(0)).then(Nest(0,true,"kept"))
    .then(kidGranted(0)).then(Reserve(0)).then(Seal(0)).then(BeginNested(0))
    .expect(NoStartAfterSeal==not(MISSED_SEAL) and UnrunGetsEnd==(FAULT!="lose_sealed")
      and l.kidsBegun.contains(0)==MISSED_SEAL
      and (MISSED_SEAL or l.kidsUnrunCauses.get(0)=="parent_sealed"))
    .then(if(FAULT=="lose_sealed") Idle else Complete(0,true).then(ParentEnd(0,true)).then(begun(1)))
    .expect(FAULT=="lose_sealed" or (UnrunHasOwnEnd==(FAULT!="not_run_as_error")
      and (MISSED_SEAL or FAULT=="not_run_as_error" or status(0)=="not_run") and l.begun.contains(1)))
  // A second parent can start a tool after the seal. The sealed parent
  // can still get a dispatch after approval, but its tool does not start.
  run sealLocalTest = called(0,"kept","kept").then(begun(0)).then(begun(1))
    .then(Nest(0,false,"kept")).then(Authorize(0)).then(Seal(0)).then(AnswerCurrent(0,0))
    .then(Reserve(0)).then(BeginNested(0)).then(Nest(1,false,"kept")).then(kidBegun(1))
    .expect(Safe and l.kidsUnrun==Set(0) and l.kidsUnrunCauses.get(0)=="parent_sealed" and l.kidsBegun==Set(1))
    .then(Complete(0,true)).expect(Safe and status(0)=="not_run" and status(1)=="running")
  // The automatic steps take a run to each state in which it waits for an
  // input: the two tools run, the list refuses a nested call, and the run
  // ends after the last answer of the model.
  action auto = Automatic("kept","swapped",0)
  action auto3 = auto.then(auto).then(auto)
  run automaticTest = initWith(1,false,false).expect(anyAuto).then(auto3).then(auto3).then(auto3)
    .expect(Safe and not(anyAuto) and runs(0) and runs(1) and l.starts.length()==2 and canNest(0) and canEnd(0) and canEnd(1))
    .then(Nest(0,false,"removed")).expect(anyAuto).then(auto).then(auto)
    .expect(Safe and not(anyAuto) and slots==[{parent:0,status:"suppressed"}] and lastAnswer.cause=="withheld" and canEnd(0))
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).expect(anyAuto).then(auto3)
    .expect(Safe and not(anyAuto) and round.phase=="finishing" and lastRequest=={version:0,tools:1,text:1}
      and listed(0)==[{call:0,end:"suppressed"}] and listed(1)==[])
  // A fixed run with a fault name states the invariant that the old rule
  // breaks. tool_list_cases.tsv has the runs of each old rule.
  //
  // The tools of the complete list run. This is a run with no change.
  run completeTest = called(0,"removed","swapped").then(begun(0)).then(begun(1))
    .expect(Safe and l.starts.length()==2 and brief(l.starts[0])=={nested:false,call:0,name:"removed",impl:1,checked:1}
      and lastStart=={nested:false,call:1,name:"swapped",impl:1,checked:1})
  // The reduced list from the start of the run. A call to a tool that the
  // list does not have is refused, and the other tools run.
  run reducedTest = called(1,"removed","swapped").then(granted(0))
    .expect(Safe and rt::tool(0).status=="suppressed" and lastAnswer.cause=="withheld")
    .then(begun(1)).expect(Safe and lastStart.impl==2)
  // The reduced list starts while a call waits with a grant. The grant is
  // void. The call gets a new authorization with the new list, and that one
  // refuses it. The call that runs keeps its tool, and the round can pair.
  pure val KEEPS = Set("first_list","unfenced")
  run queuedTest = called(0,"kept","removed").then(begun(0)).then(granted(1))
    .expect(Safe and rt::tool(1).status=="prepared").then(Change)
    .expect(Safe and rt::runs(0) and (rt::tool(1).status=="pending")==(FAULT!="unfenced"))
    .then(if(FAULT=="unfenced") Idle else granted(1))
    .expect((rt::tool(1).status=="suppressed")==(not(KEEPS.contains(FAULT)) and FAULT!="hold_absent")
      and OfferedGetsAnswer==(FAULT!="hold_absent"))
    .then(if(KEEPS.contains(FAULT)) ModelReserve(1) else Idle)
    .expect(DispatchInCurrentList==not(KEEPS.contains(FAULT)) and GrantOfCurrentList==(FAULT!="unfenced"))
    .then(ParentEnd(0,true)).expect(rt::canPair==(not(KEEPS.contains(FAULT)) and FAULT!="hold_absent"))
  // The complete list starts while a call waits. The first authorization
  // refused no call yet: the call was behind an earlier call. The new list
  // has the tool, and the call runs.
  run returnedTest = called(1,"kept","removed").then(begun(0)).then(Change).then(granted(1))
    .expect(RefusedOnlyIfAbsent==(FAULT!="sticky_removal") and (rt::tool(1).status=="prepared")==(FAULT!="sticky_removal"))
    .then(if(FAULT=="sticky_removal") Idle else ModelReserve(1).then(Begin(1)))
    .expect(FAULT=="sticky_removal" or (Safe and lastStart=={nested:false,call:1,name:"removed",impl:1,checked:1}))
  // A change between the dispatch reservation and the start of the tool.
  // The tool has the same name in each list. The call has its grant from
  // the complete list and its dispatch reservation. The reduced list starts
  // before the controller reads the session. The grant does not bind the
  // session: no tool starts, and the call gets the result "not run".
  // Old rules: the controller started the tool of the grant, or the tool of
  // its last list. It gave no result for a call that it did not start.
  pure val STARTS_LATE = Set("stale_start","latest_at_start")
  run swappedTest = called(0,"swapped","kept").then(granted(0)).then(ModelReserve(0)).then(Change).then(Begin(0))
    .expect(StartWhileGrantBinds==not(STARTS_LATE.contains(FAULT)) and StartedAsChecked==(FAULT!="latest_at_start")
      and (l.starts.length()==0 and l.unrun==Set(0))==not(STARTS_LATE.contains(FAULT))
      and (STARTS_LATE.contains(FAULT) or l.unrunCauses.get(0)=="list_changed")
      and UnrunGetsEnd==(FAULT!="hold_unrun") and ends(0)==(not(STARTS_LATE.contains(FAULT)) and FAULT!="hold_unrun"))
    .then(if(ends(0)) ParentEnd(0,true) else Idle)
    .expect(UnrunHasOwnEnd==(FAULT!="not_run_as_error")
      and (FAULT!="none" or (Safe and rt::tool(0).status=="not_run" and not(begins(0)))))
  // The same order for a tool that the reduced list does not have. The
  // result "not run" is a known result: the other call runs with the new
  // list, the round pairs, and the next model request has the new list.
  run reservedTest = called(0,"removed","kept").then(granted(0)).then(ModelReserve(0)).then(Change).then(Begin(0))
    .expect(DispatchInCurrentList and StartWhileGrantBinds==not(STARTS_LATE.contains(FAULT))
      and StartedAsChecked==(FAULT!="latest_at_start") and (l.starts.length()==0)==not(STARTS_LATE.contains(FAULT)))
    .then(if(FAULT=="none") ParentEnd(0,true).then(begun(1)).then(ParentEnd(1,true)) else Idle)
    .expect(FAULT!="none" or (Safe and rt::tool(0).status=="not_run" and rt::canPair))
    .then(if(FAULT=="none") Pair.then(NextModel) else Idle)
    .expect(FAULT!="none" or (Safe and lastRequest=={version:1,tools:1,text:1}))
  // A steer between the dispatch reservation and the start. The epoch of
  // the grant is not the epoch of the session, so the tool does not start.
  run steeredTest = called(0,"kept","kept").then(granted(0)).then(ModelReserve(0)).then(Steer).then(Begin(0))
    .expect(StartWhileGrantBinds==(FAULT!="stale_start") and (l.unrun==Set(0))==(FAULT!="stale_start")
      and (FAULT=="stale_start" or l.unrunCauses.get(0)=="interrupted"))
    .then(if(ends(0)) ParentEnd(0,true) else Idle).expect(FAULT!="none" or (Safe and rt::tool(0).status=="not_run"))
  // A change between the dispatch reservation and the start of a nested
  // call. The tool of the nested call does not start. The script gets the
  // result "not run" for that call, and it runs on.
  run scriptReservedTest = called(0,"kept","kept").then(begun(0)).then(Nest(0,false,"swapped")).then(kidGranted(0))
    .then(Reserve(0)).then(Change).then(BeginNested(0))
    .expect(StartWhileGrantBinds==(FAULT!="stale_start") and (l.kidsUnrun==Set(0))==(FAULT!="stale_start")
      and (FAULT=="stale_start" or l.kidsUnrunCauses.get(0)=="list_changed")
      and UnrunGetsEnd==(FAULT!="hold_unrun") and kidEnds(0)==(FAULT!="stale_start" and FAULT!="hold_unrun"))
    .then(if(kidEnds(0)) Complete(0,true) else Idle).then(if(FAULT=="none") ParentEnd(0,true) else Idle)
    .expect(UnrunHasOwnEnd==(FAULT!="not_run_as_error")
      and (FAULT!="none" or (Safe and rt::status(0)=="not_run" and rt::tool(0).status=="done")))
  // A call that waits behind a change gets the implementation of the new
  // list: the check and the start.
  run swappedQueuedTest = called(0,"kept","swapped").then(begun(0)).then(granted(1)).then(Change)
    .expect(Safe and rt::tool(1).status=="pending").then(begun(1))
    .expect(Safe and lastStart=={nested:false,call:1,name:"swapped",impl:2,checked:2})
  // A change does not start a call that runs one more time.
  run runsOnTest = called(0,"swapped","kept").then(begun(0)).then(Change)
    .expect(Safe and rt::runs(0) and begins(0)==(FAULT=="restart_on_change"))
    .then(if(begins(0)) Begin(0) else Idle).expect(OneStartPerDispatch==(FAULT!="restart_on_change"))
    .then(ParentEnd(0,true)).expect(rt::tool(0).status=="done")
  // A tool that runs makes nested calls: a script. The reduced list starts
  // during the script. A nested call to a tool that the list does not have
  // is refused, also a call with a grant from before the change.
  pure val OLD_LIST = Set("first_list","parent_list")
  run scriptTest = called(0,"kept","kept").then(begun(0)).then(Nest(0,false,"removed")).then(kidGranted(0))
    .expect(Safe and rt::status(0)=="prepared").then(Change)
    .expect(Safe and rt::status(0)=="pending" and rt::runs(0)).then(kidGranted(0))
    .expect((rt::status(0)=="suppressed")==not(OLD_LIST.contains(FAULT))
      and (lastAnswer.cause=="withheld")==not(OLD_LIST.contains(FAULT)))
    .then(if(OLD_LIST.contains(FAULT)) Reserve(0) else Idle)
    .expect(DispatchInCurrentList==not(OLD_LIST.contains(FAULT)))
    .then(if(OLD_LIST.contains(FAULT)) Idle else ParentEnd(0,true))
    .expect(OLD_LIST.contains(FAULT) or (Safe and rt::tool(0).status=="done"))
  // A nested call to the tool with two implementations gets the one of the
  // new list. The script runs to its end.
  run scriptSwappedTest = called(0,"kept","kept").then(begun(0)).then(Nest(0,false,"swapped")).then(Change)
    .then(kidBegun(0)).expect(Safe and lastStart=={nested:true,call:0,name:"swapped",impl:2,checked:2})
    .then(Complete(0,true)).then(ParentEnd(0,true)).expect(Safe and rt::tool(0).status=="done" and rt::status(0)=="done")
  // The complete list starts during a script of a run with the reduced list.
  // A later nested call reaches the tool that the old list did not have.
  run scriptReturnedTest = called(1,"kept","kept").then(begun(0)).then(Nest(0,false,"removed")).then(kidGranted(0))
    .expect(Safe and rt::status(0)=="suppressed" and lastAnswer.cause=="withheld").then(Change)
    .then(Nest(0,false,"removed")).then(kidGranted(1))
    .expect(RefusedOnlyIfAbsent==(FAULT!="sticky_removal") and (rt::status(1)=="prepared")==(FAULT!="sticky_removal"))
    .then(if(FAULT=="sticky_removal") Idle else Reserve(1).then(BeginNested(1)))
    .expect(FAULT=="sticky_removal" or (Safe and lastStart=={nested:true,call:1,name:"removed",impl:1,checked:1}))
  // An exclusive nested call that waits, at a change of the list. Two
  // parallel calls of the model run. The first one has an exclusive nested
  // call with a grant. That call waits, because the second call works: see
  // `canReserve` in nested.qnt. The change is a new policy revision, so the
  // call returns to authorization, and its parent does not wait from that
  // commit. The change itself gives the call no end.
  action waiting(name:str):bool = called(0,"kept","kept").then(begun(0)).then(begun(1))
    .then(Nest(0,true,name)).then(kidGranted(0))
  // The new list withholds the tool. The controller refuses the call at its
  // second authorization, with the cause "withheld". The call never starts.
  run waitingWithheldTest = waiting("removed").expect(Safe and rt::status(0)=="prepared" and rt::waits(0))
    .then(Reserve(0)).expect(Safe and rt::status(0)=="prepared" and l.reserved.length()==2)
    .then(Change).expect(Safe and rt::status(0)=="pending" and not(rt::waits(0)))
    .then(kidGranted(0)).expect(Safe and rt::status(0)=="suppressed" and lastAnswer.cause=="withheld" and lastAnswer.nested)
    .then(ParentEnd(1,true)).then(Reserve(0)).expect(Safe and rt::status(0)=="suppressed" and l.reserved.length()==2)
    .then(ParentEnd(0,true)).expect(Safe and rt::tool(0).status=="done")
  // The new list has the tool. The call gets a grant of the new list, and it
  // waits again. It starts after the end of the second call, with the
  // implementation of the new list.
  run waitingSwappedTest = waiting("swapped").then(Change).expect(Safe and rt::status(0)=="pending")
    .then(kidGranted(0)).expect(Safe and rt::status(0)=="prepared" and rt::waits(0))
    .then(Reserve(0)).expect(Safe and rt::status(0)=="prepared")
    .then(ParentEnd(1,true)).then(Reserve(0)).then(BeginNested(0))
    .expect(Safe and lastStart=={nested:true,call:0,name:"swapped",impl:2,checked:2})
    .then(Complete(0,true)).then(ParentEnd(0,true)).expect(Safe and rt::status(0)=="done" and rt::tool(0).status=="done")
  // A nested call with a dispatch reservation runs to its end with its tool.
  run scriptRunsOnTest = called(0,"kept","kept").then(begun(0)).then(Nest(0,false,"removed")).then(kidBegun(0)).then(Change)
    .expect(Safe and rt::status(0)=="running").then(Complete(0,true)).then(ParentEnd(0,true))
    .expect(Safe and rt::status(0)=="done" and rt::tool(0).status=="done")
  // The next model request has the tool declarations and the system text of
  // the new list. A request that runs at the change is not stopped, and
  // its calls go through the new list.
  run requestTest = initWith(0,false,false).then(Change).then(Response(true,"removed","kept")).then(granted(0))
    .expect(rt::tool(0).status=="suppressed" and lastAnswer.cause=="withheld")
    .then(begun(1)).then(ParentEnd(1,true)).then(Pair).then(NextModel)
    .expect(RequestShowsItsList==(FAULT!="old_declarations") and RequestIsOneList==(FAULT=="none")
      and (lastRequest=={version:1,tools:1,text:1})==(FAULT=="none"))
  // A call that waits for an approval at the change gets a new
  // authorization. An answer to the old offer changes nothing.
  run approvalTest = called(0,"removed","kept").then(ModelAuthorize(0)).then(ModelCurrent(0,1))
    .expect(Safe and rt::tool(0).status=="waiting").then(Change)
    .expect(Safe and rt::tool(0).status=="pending")
    .then({nondet g=rt::round.offers.oneOf(); ModelAnswer(g,0)})
    .expect(Safe and rt::tool(0).status=="pending").then(granted(0))
    .expect(Safe and rt::tool(0).status=="suppressed")
  // A restart after a change. The policy revision is in the checkpoint, and
  // it has the label of the list. Thus the new owner has the list of the
  // last change.
  run restartTest = called(0,"removed","kept").then(Change).then(Restart).then(granted(0))
    .expect((rt::tool(0).status=="suppressed")==(FAULT!="restart_first_list")
      and (lastAnswer.cause=="withheld")==(FAULT!="restart_first_list"))
    .then(if(FAULT=="restart_first_list") ModelReserve(0) else Idle)
    .expect(DispatchInCurrentList==(FAULT!="restart_first_list"))
  // The user allowed a call. The reduced list starts before the call has
  // its dispatch reservation. The answer is void, also for a tool that the
  // new list has: the call is asked again, and the implementation of the new
  // list checks it. With no commit of the kernel, the implementation of the
  // old list starts.
  run answeredTest = called(0,"kept","swapped").then(begun(0)).then(ModelAuthorize(1)).then(ModelCurrent(1,1))
    .then(ModelCurrent(1,0)).expect(Safe and rt::tool(1).status=="prepared").then(Change)
    .expect((rt::tool(1).status=="pending")==(FAULT!="unfenced"))
    .then(if(FAULT=="unfenced") Idle else granted(1)).then(ModelReserve(1))
    .expect(GrantOfCurrentList==(FAULT!="unfenced") and DispatchInCurrentList==(FAULT!="unfenced"))
    .then(Begin(1)).expect(StartedAsChecked==(FAULT!="unfenced") and lastStart.checked==(if(FAULT=="unfenced") 1 else 2))
  // A name that no list has. The refusal has a different cause than the
  // refusal of a tool that the list withholds.
  run causeTest = called(1,"wrong","removed").then(granted(0)).then(granted(1))
    .expect(rt::tool(0).status=="suppressed" and rt::tool(1).status=="suppressed"
      and l.answers[0].cause=="unknown" and (lastAnswer.cause=="withheld")==(FAULT!="unknown_cause")
      and CauseTellsWithheld==(FAULT!="unknown_cause"))
  // Two changes in one run: the reduced list starts, and then a list that
  // is equal to the first one, with the third revision. A call of the model
  // waits with a grant, and it returns to authorization two times. A nested
  // call to the tool that the reduced list withholds is refused under that
  // list. That call has its end. After the second change, the call that
  // waited runs, and a new nested call to the same tool runs.
  run thereAndBackTest = called(0,"kept","removed").then(begun(0)).then(Nest(0,false,"removed")).then(granted(1))
    .expect(Safe and rt::tool(1).status=="prepared").then(Change)
    .expect(Safe and rt::tool(1).status=="pending" and current==1).then(kidGranted(0))
    .expect(Safe and rt::status(0)=="suppressed" and lastAnswer.cause=="withheld").then(ModelAuthorize(1))
    .expect(Safe and rt::tool(1).status=="authorizing").then(Change)
    .expect(Safe and rt::tool(1).status=="pending" and l.version==2 and current==0 and rt::status(0)=="suppressed")
    .then(Nest(0,false,"removed")).then(kidGranted(1))
    .expect(RefusedOnlyIfAbsent==(FAULT!="sticky_removal") and (rt::status(1)=="prepared")==(FAULT!="sticky_removal"))
    .then(if(FAULT=="sticky_removal") Idle else Reserve(1).then(BeginNested(1)))
    .expect(FAULT=="sticky_removal" or (Safe and lastStart=={nested:true,call:1,name:"removed",impl:1,checked:1}))
    .then(if(FAULT=="sticky_removal") Idle else begun(1))
    .expect(FAULT=="sticky_removal" or (Safe and lastStart=={nested:false,call:1,name:"removed",impl:1,checked:1}))
  // The tool with two implementations, with two changes. Each list checks
  // the call that waits, and the last one starts it.
  run twiceTest = called(0,"kept","swapped").then(begun(0)).then(granted(1)).then(Change).then(granted(1))
    .expect(Safe and rt::tool(1).status=="prepared" and checkedBy(rt::round.approvals.get(1).ticket)==2).then(Change)
    .expect(Safe and rt::tool(1).status=="pending").then(begun(1))
    .expect(Safe and lastStart=={nested:false,call:1,name:"swapped",impl:1,checked:1} and l.answers.length()==4)
    .then(ParentEnd(0,true)).then(ParentEnd(1,true)).then(Pair).then(NextModel)
    .expect(Safe and lastRequest=={version:2,tools:0,text:0})
  // BEGIN SEEDS (tool_list_gen.py writes this part)
  // Seeds for the search: see specs/seeds.py. Each seed test shows that the
  // real actions reach the seed.
  // The complete list. The first call runs. The second call has a grant, and its tool is not in the reduced list.
  pure val SEED_QUEUED = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:4,owner:1,runId:1}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:4,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:4,owner:1,runId:1}}),operation:4,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:4,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"prepared"})},
    nested:{aborted:Set(),accepted:[],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:0,messages:Set(),nests:[],notRun:Set(),notRunParents:Set(),offers:Set(),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)},
    lists:{answers:[{call:0,cause:"policy",kind:0,name:"kept",nested:false,revision:0},{call:1,cause:"policy",kind:0,name:"removed",nested:false,revision:0}],beganAt:Map(0->0,1->0),begun:Set(0),checks:[{impl:1,ticket:{operation:2,owner:1,runId:1}},{impl:1,ticket:{operation:4,owner:1,runId:1}}],dispatched:Map(0->0,1->0),early:Set(),first:0,gates:Set(),kids:Map(0->"kept",1->"kept",2->"kept",3->"kept",4->"kept"),kidsBegun:Set(),kidsUnrun:Set(),kidsUnrunCauses:Map(0->"",1->"",2->"",3->"",4->""),names:Map(0->"kept",1->"removed"),requests:[{text:0,tools:0,version:0}],reserved:[{call:0,checked:1,grant:0,name:"kept",nested:false,version:0}],starts:[{at:0,call:0,checked:1,epoch:0,grant:0,impl:1,name:"kept",nested:false,revision:0}],text:0,unrun:Set(),unrunCauses:Map(0->"",1->""),unrunEnded:Set(),version:0}}
  action initQueued = all {rt::initAt({top:SEED_QUEUED.top,nested:SEED_QUEUED.nested}),l'=SEED_QUEUED.lists}
  run seedQueuedTest = called(0,"kept","removed").then(begun(0)).then(granted(1))
    .expect(view==SEED_QUEUED and Safe)
  // The complete list. The tool of that list runs, and it has two nested calls: one with a grant, and one that waits. The second call waits.
  pure val SEED_SCRIPT = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}}),operation:4,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:0,owner:0,runId:0},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"pending"})},
    nested:{aborted:Set(),accepted:[{current:0,epoch:0,expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:0,parent:"running",policy:0,supplied:{operation:4,owner:1,runId:1}}],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:4,owner:1,runId:1},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}},parent:0,status:"prepared"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"pending"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:2,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false},{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set({call:0,epoch:0,policy:0,ticket:{operation:4,owner:1,runId:1}}),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)},
    lists:{answers:[{call:0,cause:"policy",kind:0,name:"swapped",nested:false,revision:0},{call:0,cause:"policy",kind:0,name:"removed",nested:true,revision:0}],beganAt:Map(0->0,1->0),begun:Set(0),checks:[{impl:1,ticket:{operation:2,owner:1,runId:1}},{impl:1,ticket:{operation:4,owner:1,runId:1}}],dispatched:Map(0->0,1->0),early:Set(),first:0,gates:Set(),kids:Map(0->"removed",1->"swapped",2->"kept",3->"kept",4->"kept"),kidsBegun:Set(),kidsUnrun:Set(),kidsUnrunCauses:Map(0->"",1->"",2->"",3->"",4->""),names:Map(0->"swapped",1->"removed"),requests:[{text:0,tools:0,version:0}],reserved:[{call:0,checked:1,grant:0,name:"swapped",nested:false,version:0}],starts:[{at:0,call:0,checked:1,epoch:0,grant:0,impl:1,name:"swapped",nested:false,revision:0}],text:0,unrun:Set(),unrunCauses:Map(0->"",1->""),unrunEnded:Set(),version:0}}
  action initScript = all {rt::initAt({top:SEED_SCRIPT.top,nested:SEED_SCRIPT.nested}),l'=SEED_SCRIPT.lists}
  run seedScriptTest = called(0,"swapped","removed").then(begun(0)).then(Nest(0,false,"removed")).then(Nest(0,false,"swapped")).then(kidGranted(0))
    .expect(view==SEED_SCRIPT and Safe)
  // The reduced list. The first call runs and has a nested call. The second call waits, and its tool is not in the list.
  pure val SEED_REDUCED = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}}),operation:3,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:0,owner:0,runId:0},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"pending"})},
    nested:{aborted:Set(),accepted:[],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"pending"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:1,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set(),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)},
    lists:{answers:[{call:0,cause:"policy",kind:0,name:"swapped",nested:false,revision:0}],beganAt:Map(0->0,1->0),begun:Set(0),checks:[{impl:2,ticket:{operation:2,owner:1,runId:1}}],dispatched:Map(0->0,1->0),early:Set(),first:1,gates:Set(),kids:Map(0->"removed",1->"kept",2->"kept",3->"kept",4->"kept"),kidsBegun:Set(),kidsUnrun:Set(),kidsUnrunCauses:Map(0->"",1->"",2->"",3->"",4->""),names:Map(0->"swapped",1->"removed"),requests:[{text:1,tools:1,version:0}],reserved:[{call:0,checked:2,grant:0,name:"swapped",nested:false,version:0}],starts:[{at:0,call:0,checked:2,epoch:0,grant:0,impl:2,name:"swapped",nested:false,revision:0}],text:0,unrun:Set(),unrunCauses:Map(0->"",1->""),unrunEnded:Set(),version:0}}
  action initReduced = all {rt::initAt({top:SEED_REDUCED.top,nested:SEED_REDUCED.nested}),l'=SEED_REDUCED.lists}
  run seedReducedTest = called(1,"swapped","removed").then(begun(0)).then(Nest(0,false,"removed"))
    .expect(view==SEED_REDUCED and Safe)
  // The reduced list. The tool of that list runs, and it has a nested call to a tool of that list. The second call waits, and its tool is not in the list.
  pure val SEED_LIMITED = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}}],cancelled:false,completed:Set(),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}}),operation:3,owner:1,paired:Set(),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"tools",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"running"},1->{auth:{operation:0,owner:0,runId:0},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"pending"})},
    nested:{aborted:Set(),accepted:[],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"pending"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"none",1->"none"),ending:Set(),ends:[],executing:Set(0),gave:Set(),held:Set(),log:true,lost:Set(),made:1,messages:Set(),nests:[{owner:0,parent:"running",stale:false,unknown:false}],notRun:Set(),notRunParents:Set(),offers:Set(),orphaned:Set(),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)},
    lists:{answers:[{call:0,cause:"policy",kind:0,name:"swapped",nested:false,revision:0}],beganAt:Map(0->0,1->0),begun:Set(0),checks:[{impl:2,ticket:{operation:2,owner:1,runId:1}}],dispatched:Map(0->0,1->0),early:Set(),first:1,gates:Set(),kids:Map(0->"swapped",1->"kept",2->"kept",3->"kept",4->"kept"),kidsBegun:Set(),kidsUnrun:Set(),kidsUnrunCauses:Map(0->"",1->"",2->"",3->"",4->""),names:Map(0->"swapped",1->"removed"),requests:[{text:1,tools:1,version:0}],reserved:[{call:0,checked:2,grant:0,name:"swapped",nested:false,version:0}],starts:[{at:0,call:0,checked:2,epoch:0,grant:0,impl:2,name:"swapped",nested:false,revision:0}],text:0,unrun:Set(),unrunCauses:Map(0->"",1->""),unrunEnded:Set(),version:0}}
  action initLimited = all {rt::initAt({top:SEED_LIMITED.top,nested:SEED_LIMITED.nested}),l'=SEED_LIMITED.lists}
  run seedLimitedTest = called(1,"swapped","removed").then(begun(0)).then(Nest(0,false,"swapped"))
    .expect(view==SEED_LIMITED and Safe)
  // The complete list. Each call of the round has its end, and the round has its result messages.
  pure val SEED_PAIRED = {top:{approvals:Map(0->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},1->{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:0,owner:0,runId:0}}),authAccepted:[{expected:{operation:2,owner:1,runId:1},expectedPolicy:0,kind:0,policy:0,supplied:{operation:2,owner:1,runId:1}},{expected:{operation:4,owner:1,runId:1},expectedPolicy:0,kind:2,policy:0,supplied:{operation:4,owner:1,runId:1}}],cancelled:false,completed:Set(0),contexts:[],epoch:0,followAccepted:false,followApplied:false,heldGrant:{operation:0,owner:0,runId:0},modelEpoch:0,offers:Set({call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},{call:1,epoch:0,payload:1,policy:0,scope:0,ticket:{operation:4,owner:1,runId:1}}),operation:4,owner:1,paired:Set(0,1),pauseAccepted:false,pauseEpochs:[],pauseUsed:false,paused:false,phase:"ready",policy:0,reservations:[{before:["prepared","pending"],call:0,cancelled:false,epoch:0,exclusive:false,expected:{operation:2,owner:1,runId:1},grant:{call:0,epoch:0,payload:0,policy:0,scope:0,ticket:{operation:2,owner:1,runId:1}},owner:1,paused:false,policy:0}],resumed:false,steerAccepted:false,steerApplied:false,tools:Map(0->{auth:{operation:2,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:3,owner:1,runId:1},status:"done"},1->{auth:{operation:4,owner:1,runId:1},epoch:0,exclusive:false,execution:{operation:0,owner:0,runId:0},status:"suppressed"})},
    nested:{aborted:Set(),accepted:[],announced:Set(),answered:Set(),children:Map(0->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},1->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},2->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},3->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"},4->{auth:{operation:0,owner:0,runId:0},exclusive:false,grant:{call:0,epoch:0,policy:0,ticket:{operation:0,owner:0,runId:0}},parent:0,status:"absent"}),closed:Map(0->[],1->[]),closing:Set(),denied:Set(),dropped:Set(),ended:Map(0->"tool",1->"none"),ending:Set(),ends:[{known:true,parent:0,saw:false}],executing:Set(),gave:Set(0),held:Set(),log:true,lost:Set(),made:0,messages:Set(0,1),nests:[],notRun:Set(),notRunParents:Set(),offers:Set(),orphaned:Set(0),receipts:[],reconciled:[],refused:Set(),results:Map(0->[],1->[]),saw:Set(),sealed:Set(),sequential:Set(),starts:[],unknownStarts:Set(),waited:Map(0->0,1->0,2->0,3->0,4->0)},
    lists:{answers:[{call:0,cause:"policy",kind:0,name:"kept",nested:false,revision:0},{call:1,cause:"policy",kind:2,name:"removed",nested:false,revision:0}],beganAt:Map(0->0,1->0),begun:Set(0),checks:[{impl:1,ticket:{operation:2,owner:1,runId:1}}],dispatched:Map(0->0,1->0),early:Set(),first:0,gates:Set(),kids:Map(0->"kept",1->"kept",2->"kept",3->"kept",4->"kept"),kidsBegun:Set(),kidsUnrun:Set(),kidsUnrunCauses:Map(0->"",1->"",2->"",3->"",4->""),names:Map(0->"kept",1->"removed"),requests:[{text:0,tools:0,version:0}],reserved:[{call:0,checked:1,grant:0,name:"kept",nested:false,version:0}],starts:[{at:0,call:0,checked:1,epoch:0,grant:0,impl:1,name:"kept",nested:false,revision:0}],text:0,unrun:Set(),unrunCauses:Map(0->"",1->""),unrunEnded:Set(),version:0}}
  action initPaired = all {rt::initAt({top:SEED_PAIRED.top,nested:SEED_PAIRED.nested}),l'=SEED_PAIRED.lists}
  run seedPairedTest = called(0,"kept","removed").then(begun(0)).then(ParentEnd(0,true)).then(ModelAuthorize(1)).then(ModelCurrent(1,2)).then(Pair)
    .expect(view==SEED_PAIRED and Safe)
  // END SEEDS
}
// END PROTOCOL
module tool_list_fixed { import tool_list_protocol(FAULT="none").* }
