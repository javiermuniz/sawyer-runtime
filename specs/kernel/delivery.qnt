// Ordered projection of committed kernel events to a single-writer host log.
// Complete visible JSONL writes need not be fsynced. The checkpoint's cursor
// can therefore survive a power loss that removes the log's unsynced suffix.
module delivery_protocol {
  const TRUST_CURSOR: bool
  const NO_DEDUP: bool
  const IGNORE_FENCE: bool
  const ACCEPT_CONFLICT: bool
  type Record = {id:int,payload:int}
  // Compared meaning excludes the host parent link. The host chooses a current
  // descendant leaf at append and validates the stored lineage before reread.
  type Kernel = {events:List[Record],log:List[Record],stable:int,tail:bool,
    cursor:int,owner:int,opened:bool,fenced:bool,plan:int}
  type Write = {record:Record,unsafe:bool}
  type Ghost = {accepted:List[Record],writes:List[Write],needsReopen:bool}
  var k:Kernel
  var g:Ghost
  pure val EMPTY:Record = {id:0,payload:0}
  pure val INITIAL:Kernel = {events:[],log:[],stable:0,tail:false,cursor:0,
    owner:1,opened:true,fenced:false,plan:-3}
  pure val GHOST:Ghost = {accepted:[],writes:[],needsReopen:false}
  action init = all {k'=INITIAL,g'=GHOST}
  // -3 unread, -2 explicit tail recovery, -1 conflict, 0 caught up, N next ID.
  def prefix:bool = k.log.length()<=k.events.length() and k.log.indices().forall(i=>k.log[i]==k.events[i])
  def nextPlan:int = if(k.tail) -2 else if(not(prefix)) -1
    else if(TRUST_CURSOR) (if(k.cursor>=k.events.length()) 0 else k.cursor+1)
    else if(k.log.length()==k.events.length()) 0 else k.log.length()+1
  action Commit(payload:int):bool = all {k.events.length()<3,
    k'=k.with("events",k.events.append({id:k.events.length()+1,payload:payload})).with("plan",-3),g'=g}
  action Reconcile = all {k.opened,not(k.fenced),
    k'=k.with("plan",nextPlan),g'=g}
  // Result 0: success; 1: known failure before write; 2: written but error;
  // 3: partial tail. No failure is treated as permission to append again.
  action Append(result:int):bool = {
    val record=if(k.plan>0 and k.plan<=k.events.length()) k.events[k.plan-1] else EMPTY
    val wrote=result==0 or result==2
    val log=if(wrote) k.log.append(record) else k.log
    all {k.opened,k.plan>0,k.plan<=k.events.length(),not(k.fenced) or IGNORE_FENCE,
      k'=k.with("log",log).with("tail",k.tail or result==3)
        .with("cursor",if(result==0) k.plan else k.cursor)
        .with("fenced",result!=0 and not(IGNORE_FENCE)).with("plan",-3),
      g'=g.with("accepted",if(wrote) g.accepted.append(record) else g.accepted)
        .with("writes",if(result!=1) g.writes.append({record:record,unsafe:g.needsReopen or k.tail}) else g.writes)
        .with("needsReopen",g.needsReopen or result!=0)}
  }
  // Repeat a caller's old append, possibly from an obsolete writer. Stable ID
  // and immutable payload bind retries; parent/timestamp binding is a host duty.
  action Replay(owner:int,index:int,conflict:bool):bool = {
    val original=if(index>=0 and index<k.events.length()) k.events[index] else EMPTY
    val record=original.with("payload",if(conflict) 1-original.payload else original.payload)
    val existing=k.log.indices().exists(i=>k.log[i].id==record.id)
    val valid=owner==k.owner and k.opened and not(k.fenced) and not(k.tail)
      and (not(conflict) or ACCEPT_CONFLICT)
    val willAppend=valid and ((existing and NO_DEDUP) or (not(existing) and index==k.log.length()))
    val log=if(willAppend) k.log.append(record)
      else if(valid and conflict and existing) k.log.append(record) else k.log
    all {index>=0,index<k.events.length(),
      k'=k.with("log",log).with("cursor",if(log!=k.log) log.length() else k.cursor)
        .with("plan",if(log!=k.log) -3 else k.plan),
      g'=g.with("accepted",if(willAppend or (valid and existing)) g.accepted.append(record) else g.accepted)
        .with("writes",if(willAppend or log!=k.log) g.writes.append({record:record,unsafe:g.needsReopen}) else g.writes)}
  }
  action Sync = all {k.opened,not(k.fenced),not(k.tail),k'=k.with("stable",k.log.length()),g'=g}
  action Crash(keep:int,torn:bool):bool = all {k.opened,k.owner<3,keep>=k.stable,keep<=k.log.length(),
    not(torn) or k.tail or keep<k.log.length(),
    k'=k.with("log",k.log.slice(0,keep)).with("tail",torn).with("opened",false).with("fenced",true).with("plan",-3),g'=g}
  action Reopen = all {not(k.opened),k.owner<3,
    k'=k.with("opened",true).with("owner",k.owner+1).with("fenced",k.tail).with("plan",if(k.tail) -2 else -3),
    g'=g.with("needsReopen",k.tail)}
  // Explicit recovery preserves the complete prefix and creates a clean log.
  // Production Sawyer uses its existing recovery-to-new-file workflow.
  action Recover = all {k.opened,k.tail,
    k'=k.with("tail",false).with("stable",k.log.length()).with("fenced",false).with("plan",-3),
    g'=g.with("needsReopen",false)}
  action ReopenAfterError = all {k.opened,k.fenced,not(k.tail),k.owner<3,
    k'=k.with("owner",k.owner+1).with("fenced",false).with("plan",-3),g'=g.with("needsReopen",false)}
  action Idle = all {k'=k,g'=g}
  action step = {
    nondet payload=Set(0,1).oneOf()
    nondet result=0.to(3).oneOf()
    nondet keep=0.to(k.log.length()).oneOf()
    nondet torn=Set(false,true).oneOf()
    nondet owner=1.to(3).oneOf()
    nondet index=0.to(2).oneOf()
    nondet conflict=Set(false,true).oneOf()
    any {Commit(payload),Reconcile,Append(result),Replay(owner,index,conflict),Sync,Crash(keep,torn),Reopen,Recover,ReopenAfterError,Idle}
  }
  val OrderedPrefix = prefix
  val CommittedOnly = k.log.indices().forall(i=>k.events.indices().exists(j=>k.log[i]==k.events[j]))
  val OneMeaning = g.accepted.indices().forall(i=>g.accepted.indices().forall(j=>
    g.accepted[i].id!=g.accepted[j].id or g.accepted[i].payload==g.accepted[j].payload))
  val CompleteWhenCaughtUp = not(k.opened and not(k.fenced) and k.plan==0) or k.log==k.events
  val FenceBeforeMoreWrites = g.writes.indices().forall(i=>not(g.writes[i].unsafe))
  val Safe = OrderedPrefix and CommittedOnly and OneMeaning and CompleteWhenCaughtUp and FenceBeforeMoreWrites

  run cursorLossTest = init.then(Commit(0)).then(Reconcile).then(Append(0)).then(Crash(0,false)).then(Reopen).then(Reconcile)
    .expect(CompleteWhenCaughtUp==not(TRUST_CURSOR))
  run unknownWriteTest = init.then(Commit(0)).then(Reconcile).then(Append(2))
    .then(if(IGNORE_FENCE) Idle else ReopenAfterError).then(Replay(2,0,false))
    .expect(OrderedPrefix==not(NO_DEDUP))
  run fenceTest = init.then(Commit(0)).then(Commit(1)).then(Reconcile).then(Append(2))
    .then(if(IGNORE_FENCE) Reconcile else Idle).then(if(IGNORE_FENCE) Append(0) else Idle)
    .expect(FenceBeforeMoreWrites==not(IGNORE_FENCE))
  run conflictTest = init.then(Commit(0)).then(Reconcile).then(Append(0)).then(Replay(1,0,true))
    .expect(OneMeaning==not(ACCEPT_CONFLICT) and CommittedOnly==not(ACCEPT_CONFLICT))
  run partialRecoveryTest = init.then(Commit(0)).then(Reconcile).then(Append(3)).then(Crash(0,true)).then(Reopen)
    .expect(k.fenced and k.plan== -2).then(Recover).then(Reconcile).then(Append(0)).then(Reconcile)
    .expect(Safe and k.plan==0)
  run fullPrefixTest = init.then(Commit(0)).then(Commit(1)).then(Commit(0))
    .then(Reconcile).then(Append(0)).then(Reconcile).then(Append(0)).then(Reconcile).then(Append(0)).then(Reconcile)
    .expect(Safe and k.plan==0 and k.log.length()==3)
  run oldOwnerTest = init.then(Commit(0)).then(Reconcile).then(Append(1)).then(ReopenAfterError).then(Replay(1,0,false))
    .expect(k.log.length()==0 and Safe)
  run syncedPrefixTest = init.then(Commit(0)).then(Reconcile).then(Append(0)).then(Sync).then(Crash(1,false)).then(Reopen).then(Reconcile)
    .expect(Safe and k.plan==0 and k.log.length()==1)
}
module delivery_fixed { import delivery_protocol(TRUST_CURSOR=false,NO_DEDUP=false,IGNORE_FENCE=false,ACCEPT_CONFLICT=false).* }
module delivery_cursor { import delivery_protocol(TRUST_CURSOR=true,NO_DEDUP=false,IGNORE_FENCE=false,ACCEPT_CONFLICT=false).* }
module delivery_duplicate { import delivery_protocol(TRUST_CURSOR=false,NO_DEDUP=true,IGNORE_FENCE=false,ACCEPT_CONFLICT=false).* }
module delivery_unfenced { import delivery_protocol(TRUST_CURSOR=false,NO_DEDUP=false,IGNORE_FENCE=true,ACCEPT_CONFLICT=false).* }
module delivery_conflict { import delivery_protocol(TRUST_CURSOR=false,NO_DEDUP=false,IGNORE_FENCE=false,ACCEPT_CONFLICT=true).* }
