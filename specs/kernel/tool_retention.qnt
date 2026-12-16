// Narrow refinement of lane.Release and effects terminal outcomes. The effects
// and scheduling owners prove dispatch/settlement; here three records may belong
// to different rounds, so one can be paired while the other is unresolved.
// No payload representation, authority, or new kernel transition is proposed.
module tool_retention_protocol {
  const FAULT: str
  pure val IDS = Set(0, 1, 2)
  pure val TWO = Set(0, 1)
  type Image = {terminal:bool,ownerActive:bool,generation:int,retained:Set[int],
    status:int -> str,paired:Set[int],messages:Set[int],round:int -> int,rounds:int,modelActive:bool}
  pure val EMPTY:Image = {terminal:false,ownerActive:true,generation:1,
    retained:TWO,status:IDS.mapBy(_=>"pending"),paired:Set(),messages:Set(),
    round:IDS.mapBy(_=>1),rounds:1,modelActive:false}
  type Removal = {kind:str,neededOnReopen:bool,current:bool,terminal:bool,before:Set[int],after:Set[int],
    paired:Set[int],status:int -> str,round:int -> int,messagesBefore:Set[int],messagesAfter:Set[int]}
  pure val NO_REMOVAL:Removal = {kind:"none",neededOnReopen:false,current:false,terminal:false,before:Set(),after:Set(),
    paired:Set(),status:IDS.mapBy(_=>"pending"),round:IDS.mapBy(_=>1),messagesBefore:Set(),messagesAfter:Set()}
  var disk:Image
  var memory:Image
  var alive:bool
  var fenced:bool
  var observation:Set[int]
  var removal:Removal
  pure def settled(s:Image):Set[int] = s.retained.filter(i=>Set("done","suppressed").contains(s.status.get(i)))
  pure def eligible(s:Image):bool = s.terminal and s.retained.subseteq(s.paired) and settled(s)==s.retained
  pure def group(s:Image,i:int):Set[int] = s.retained.filter(j=>s.round.get(j)==s.round.get(i))
  pure def remove(s:Image):Image = {
    val qualified = s.retained.filter(i=>
      (s.paired.contains(i) or FAULT=="unpaired") and
      (Set("done","suppressed").contains(s.status.get(i)) or FAULT=="uncertain"))
    val whole = s.retained.filter(i=>group(s,i).subseteq(qualified))
    val candidates = if(FAULT=="legacy_rule" and not(s.terminal)) Set()
      else if(FAULT=="partial") qualified else whole
    s.with("retained",s.retained.exclude(candidates))
      .with("messages",if(FAULT=="message_loss") s.messages.exclude(candidates) else s.messages)
  }
  // Existing recovery: a pending model request has no tool side effect and
  // rewinds the reserved round. Recovery itself never collects records.
  pure def recovered(s:Image):Image = s.with("ownerActive",false)
    .with("rounds",if(s.modelActive) s.rounds-1 else s.rounds).with("modelActive",false)
  pure def audit(kind:str,before:Image,after:Image,current:bool):Removal = {
    kind:kind,neededOnReopen:Set("read","reopen").contains(kind) and (before.ownerActive or before.modelActive or
      before.retained.exists(i=>group(before,i).subseteq(before.paired.intersect(settled(before))))),
    current:current,terminal:before.terminal,before:before.retained,after:after.retained,
    paired:before.paired,status:before.status,round:before.round,messagesBefore:before.messages,messagesAfter:after.messages}
  // Native starts: 0 two paired Done, 1 unpaired Done+Uncertain in one
  // round, 2 earlier paired Done plus current Uncertain, 3 paired Suppressed+
  // Done, 4 two earlier paired rounds plus current Pending, 5 one same-round
  // paired Done+Suppressed group plus current Pending, 6 two paired rounds and
  // an outstanding third Model. The driver builds these with real calls.
  pure def setup(kind:int):Image = {
    val old = EMPTY
      .with("status",Map(0->(if(kind==3) "suppressed" else "done"),1->(if(kind==1 or kind==2) "uncertain" else "done"),2->"pending"))
      .with("paired",if(kind==0 or kind==3) TWO else if(kind==2) Set(0) else Set())
      .with("messages",if(kind==0 or kind==3) TWO else if(kind==2) Set(0) else Set())
      .with("round",if(kind==2) Map(0->1,1->2,2->2) else IDS.mapBy(_=>1))
      .with("rounds",if(kind==2) 2 else 1)
    if(kind<4) old else EMPTY.with("retained",if(kind==6) TWO else IDS)
      .with("status",Map(0->"done",1->(if(kind==5) "suppressed" else "done"),2->"pending"))
      .with("paired",TWO).with("messages",TWO)
      .with("round",if(kind==5) Map(0->1,1->1,2->2) else Map(0->1,1->2,2->3))
      .with("rounds",if(kind==5) 2 else 3).with("modelActive",kind==6)
  }
  action initImage(s:Image):bool = all {disk'=s,memory'=s,alive'=true,fenced'=false,observation'=Set(),removal'=NO_REMOVAL}
  action initWith(kind:int):bool = initImage(setup(kind))
  action init = {nondet kind=Set(0,1,2,3,4,5,6).oneOf(); initWith(kind)}
  // Structural safety superset only. Atomic native pairing cannot make these
  // half-paired/paired-uncertain groups; no quint-connect start uses this init.
  pure def structural(pairedUnknown:bool):Image = setup(1)
    .with("paired",if(pairedUnknown) TWO else Set(0))
    .with("messages",if(pairedUnknown) TWO else Set(0))
  action initStructural = {nondet pairedUnknown=Set(false,true).oneOf(); initImage(structural(pairedUnknown))}
  def available:bool = alive and not(fenced)
  action Reconcile(i:int):bool = {
    val updated=memory.with("status",memory.status.set(i,"done"))
    all {available,memory.terminal,memory.retained.contains(i),memory.status.get(i)=="uncertain",
      disk'=updated,memory'=updated,alive'=alive,fenced'=fenced,observation'=observation,removal'=removal}
  }
  action Close = {
    val closed=memory.with("terminal",true)
    val updated=if(FAULT=="early") remove(closed) else closed
    all {available,memory.ownerActive,not(memory.terminal),not(memory.modelActive),memory.retained.forall(i=>memory.status.get(i)!="pending"),
      disk'=updated,memory'=updated,alive'=alive,fenced'=fenced,observation'=updated.retained,
      removal'=if(updated.retained!=memory.retained) audit("close",memory,updated,true) else removal}
  }
  // Same atomic fault classes as lane.transact: 0 fails before write, 1 succeeds,
  // 2 saves then reports failure. A stale release is a successful no-op.
  action Release(cookie:int,outcome:int):bool = {
    val current=memory.ownerActive and cookie==memory.generation
    val updated=if(current or FAULT=="owner") remove(recovered(memory)) else memory
    val changed=updated!=memory
    val saved=changed and outcome!=0
    val ok=not(changed) or outcome==1
    all {available,Set(0,1,2).contains(outcome),
      disk'=if(saved) updated else disk,memory'=if(ok) updated else memory,
      alive'=alive,fenced'=not(ok),observation'=observation,
      removal'=if(saved) audit("release",memory,updated,current) else removal}
  }
  action Crash = all {alive,alive'=false,fenced'=false,disk'=disk,memory'=EMPTY,
    observation'=Set(),removal'=removal}
  // Open writes once when recovery or collection changes the image. No observer exists.
  // Pure Checkpoint::recover still only resets ownership/model intent.
  action Reopen = {
    val updated=if(FAULT=="reopen_skip") recovered(disk) else remove(recovered(disk))
    val write=(updated!=disk or FAULT=="clean_write") and FAULT!="skip_write"
    val opened=if(write) updated else disk
    all {not(alive),disk'=opened,memory'=opened,alive'=true,fenced'=false,
      observation'=Set(),removal'=audit(if(write) "reopen" else "read",disk,opened,false)}
  }
  action Claim = {
    val updated=memory.with("ownerActive",true).with("generation",memory.generation+1)
    all {available,not(memory.ownerActive),memory.generation<2,disk'=updated,memory'=updated,
      alive'=alive,fenced'=fenced,observation'=observation,removal'=removal}
  }
  // A fresh observer takes the retained terminal image before owner release.
  action Observe = all {available,memory.ownerActive,
    observation'=memory.retained,disk'=disk,memory'=memory,alive'=alive,fenced'=fenced,removal'=removal}
  action DropObservation = all {observation.size()>0,observation'=Set(),disk'=disk,memory'=memory,
    alive'=alive,fenced'=fenced,removal'=removal}
  // The existing successor path drops settled records after checking/pairing.
  // Its messages remain. Unknown continuation is owned by unknown_successor.
  action Successor = {
    val updated=memory.with("terminal",false).with("retained",Set()).with("paired",Set()).with("rounds",0).with("modelActive",false)
    all {available,memory.ownerActive,memory.terminal,eligible(memory),
      disk'=updated,memory'=updated,alive'=alive,fenced'=fenced,observation'=observation,removal'=removal}
  }
  action step = {
    nondet i=IDS.oneOf()
    nondet cookie=Set(0,1,2).oneOf()
    nondet outcome=Set(0,1,2).oneOf()
    any {Reconcile(i),Close,Release(cookie,outcome),Crash,Reopen,Claim,Observe,DropObservation,Successor}
  }
  val RemovedOnlyAtSafeBoundary = removal.before==removal.after or ((removal.kind=="release" and removal.current) or removal.kind=="reopen")
  val UnpairedRetained = removal.before.exclude(removal.after).subseteq(removal.paired)
  val UnsettledRetained = removal.before.exclude(removal.after).forall(i=>Set("done","suppressed").contains(removal.status.get(i)))
  val WholeRounds = removal.before.exclude(removal.after).forall(i=>
    removal.before.filter(j=>removal.round.get(i)==removal.round.get(j)).intersect(removal.after)==Set())
  // Memory obligation as well as safety: a successful release cannot retain
  // an eligible group. This oracle reads raw pre-write status/pairing fields.
  val EligibleGroupsCollected = not((removal.kind=="release" and removal.current) or removal.kind=="reopen") or
    removal.before.forall(i=>
      not(removal.before.filter(j=>removal.round.get(i)==removal.round.get(j)).forall(j=>
        removal.paired.contains(j) and Set("done","suppressed").contains(removal.status.get(j)))) or
      not(removal.after.contains(i)))
  val PairedMessagesRetained = removal.messagesBefore==removal.messagesAfter
  val StoreAgreement = not(available) or memory==disk
  val ReopenWritesExactlyWhenNeeded = not(Set("read","reopen").contains(removal.kind)) or
    ((removal.kind=="reopen")==removal.neededOnReopen)
  val Safe = ReopenWritesExactlyWhenNeeded and RemovedOnlyAtSafeBoundary and UnpairedRetained and UnsettledRetained and WholeRounds and EligibleGroupsCollected and PairedMessagesRetained and StoreAgreement

  pure val CLOSED=setup(0).with("terminal",true)
  pure val UNPAIRED=setup(1).with("terminal",true).with("status",Map(0->"done",1->"done",2->"pending"))
  pure val MIXED=setup(2).with("terminal",true)
  action initClosed = all {disk'=CLOSED,memory'=CLOSED,alive'=true,fenced'=false,observation'=TWO,removal'=NO_REMOVAL}
  action initUnpaired = all {disk'=UNPAIRED,memory'=UNPAIRED,alive'=true,fenced'=false,observation'=TWO,removal'=NO_REMOVAL}
  action initMixed = all {disk'=MIXED,memory'=MIXED,alive'=true,fenced'=false,observation'=TWO,removal'=NO_REMOVAL}
  run closedPrefixTest = initWith(0).then(Close)
    .expect(memory==CLOSED and disk==CLOSED and observation==TWO and removal==NO_REMOVAL)
  run unpairedPrefixTest = initWith(1).then(Close).then(Reconcile(1))
    .expect(memory==UNPAIRED and disk==UNPAIRED and observation==TWO and removal==NO_REMOVAL)
  run mixedPrefixTest = initWith(2).then(Close)
    .expect(memory==MIXED and disk==MIXED and observation==TWO and removal==NO_REMOVAL)
  run suppressedTest = initWith(3).then(Close).then(Release(1,1)).expect(memory.retained==Set() and Safe)
  run nonterminalReleaseTest = initWith(0).then(Release(1,1)).expect(memory.retained==Set() and not(memory.ownerActive) and Safe)
  run releaseKeepsObservationTest = initClosed.then(Release(1,1)).expect(memory.retained==Set() and observation==TWO and Safe)
  run staleOwnerTest = initClosed.then(Release(0,1)).expect(memory==CLOSED and disk==CLOSED and Safe)
  run failedReleaseTest = initClosed.then(Release(1,0)).expect(fenced and disk==CLOSED and memory==CLOSED and Safe)
  run lostReplyTest = initClosed.then(Release(1,2)).expect(fenced and disk.retained==Set() and memory==CLOSED and Safe)
    .then(Crash).then(Reopen).expect(memory.retained==Set() and Safe)
  run crashBeforeReleaseTest = initClosed.then(Crash).then(Reopen).then(Claim).expect(memory.retained==Set() and Safe)
    .then(Release(2,1)).expect(memory.retained==Set() and Safe)
  run successorTest = initClosed.then(Release(1,1)).then(Claim).then(Successor).expect(memory.messages==TWO and memory.retained==Set() and Safe)
  run earlyWitness = initWith(0).then(Close).expect(not(RemovedOnlyAtSafeBoundary))
  run unpairedWitness = initUnpaired.then(Release(1,1)).expect(not(UnpairedRetained))
  run earlierRoundsTest = initWith(4).then(Release(1,1))
    .expect(memory.retained==Set(2) and memory.messages==TWO and memory.rounds==3 and Safe)
  run groupedRoundTest = initWith(5).then(Release(1,1)).expect(memory.retained==Set(2) and Safe)
  run modelDropTest = initWith(6).then(Release(1,1))
    .expect(memory.retained==Set() and memory.rounds==2 and not(memory.modelActive) and Safe)
  run modelReopenTest = initWith(6).then(Crash).then(Reopen)
    .expect(memory.retained==Set() and memory.rounds==2 and not(memory.modelActive) and Safe)
    .then(Claim).then(Release(2,1)).expect(memory.retained==Set() and Safe)
  run reopenMixedTest = initWith(2).then(Crash).then(Reopen).expect(memory.retained==Set(1) and Safe)
  run structuralWholeRoundTest = initImage(structural(false)).then(Release(1,1)).expect(memory.retained==TWO and Safe)
  run uncertainWitness = initImage(structural(true)).then(Release(1,1)).expect(not(UnsettledRetained))
  run partialWitness = initImage(structural(false)).then(Release(1,1)).expect(not(WholeRounds))
  run terminalMixedRoundTest = initMixed.then(Release(1,1)).expect(memory.retained==Set(1) and Safe)
  run ownerWitness = initClosed.then(Release(0,1)).expect(not(RemovedOnlyAtSafeBoundary))
  run legacy_ruleWitness = initWith(4).then(Release(1,1)).expect(not(EligibleGroupsCollected))

  run message_lossWitness = initClosed.then(Release(1,1)).expect(not(PairedMessagesRetained))
  run clean_writeWitness = initClosed.then(Release(1,1)).then(Crash).then(Reopen).expect(not(ReopenWritesExactlyWhenNeeded))
  run skip_writeWitness = initClosed.then(Crash).then(Reopen).expect(not(ReopenWritesExactlyWhenNeeded))
  run reopen_skipWitness = initWith(4).then(Crash).then(Reopen).expect(not(EligibleGroupsCollected))

}
module tool_retention_fixed { import tool_retention_protocol(FAULT="none").* }
module tool_retention_early { import tool_retention_protocol(FAULT="early").* }
module tool_retention_unpaired { import tool_retention_protocol(FAULT="unpaired").* }
module tool_retention_uncertain { import tool_retention_protocol(FAULT="uncertain").* }
module tool_retention_partial { import tool_retention_protocol(FAULT="partial").* }
module tool_retention_owner { import tool_retention_protocol(FAULT="owner").* }
module tool_retention_legacy_rule { import tool_retention_protocol(FAULT="legacy_rule").* }

module tool_retention_message_loss { import tool_retention_protocol(FAULT="message_loss").* }
module tool_retention_reopen_skip { import tool_retention_protocol(FAULT="reopen_skip").* }
module tool_retention_clean_write { import tool_retention_protocol(FAULT="clean_write").* }
module tool_retention_skip_write { import tool_retention_protocol(FAULT="skip_write").* }
