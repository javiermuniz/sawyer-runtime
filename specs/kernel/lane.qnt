// Atomic fault-store calls, durable closed receipts, owner/run fencing and the
// host's read/register/sleep race. One live store handle is an OS-lease assumption.
module lane_protocol {
  import runtime_types.* from "./types"
  const LATE_SUSPENSION_CLOSED: bool // D3, proposed true
  const REQUIRE_RENEWAL: bool // strict-policy mutation witness
  const FRESH_BUDGET: bool // approved chat D5, new run only
  const CONTINUE_UNKNOWN: bool // approved chat decision 7
  const OBSERVATION_AS_MESSAGE: bool // chat opt-in; false for neutral hosts
  const LEAK_OBSERVATION_RIGHTS: bool // mutation: protocol rights exceed strict policy
  const OBSERVATION_BUMPS_EPOCH: bool // mutation: mail must not steer
  const REUSE_BUDGET_MESSAGE: bool
  const ALLOW_OLD_MESSAGE: bool
  const EARLY_ACK: bool
  const NO_RECHECK: bool
  const TRUST_STALE_OWNER: bool
  const NO_FENCE: bool
  const SILENT_FENCE: bool // mutation: leave observers asleep after a failed commit
  const FOLLOW_BATCH: int // 0 = all, 1 = one follow-up per model round
  const CONTROL_IDS: Set[int]
  // The payload denotes the full value, not a message ID. History and the
  // applied control can share that value. Reopen must preserve sameMeaning.
  type Control = {id:int,kind:int,payload:int,sequence:int,admission:int,target:int,disposition:str}
  type OwnerWrite = {suppliedOwner:int,owner:int,ownerActive:bool,suppliedRun:int,runId:int}
  type Application = {id:int,ticket:Ticket}
  type Durable = {epoch:int,runId:int,owner:int,ownerActive:bool,operation:int,rounds:int,limit:int,phase:str,budgetBlocked:bool,
    unresolved:bool,archivedUnknown:bool,closeSequence:int,controls:int -> Control,active:Ticket}
  pure val NO_CONTROL:Control = {id:0,kind:0,payload:0,sequence:0,admission:0,target:0,disposition:"none"}
  pure val EMPTY:Durable = {epoch:0,runId:1,owner:0,ownerActive:false,operation:0,rounds:0,limit:1,phase:"ready",budgetBlocked:false,
    unresolved:false,archivedUnknown:false,closeSequence:-1,controls:CONTROL_IDS.mapBy(_=>NO_CONTROL),active:NO_TICKET}
  type Volatile = {released:Set[int],childReceipts:Set[int],alive:bool,fenced:bool,failure:bool,held:int,cookies:Set[int],replies:List[Control],
    returned:List[Ticket],worker:str,revision:int,seenRevision:int,sawWork:bool,notified:bool,reopened:bool}
  pure val LIVE:Volatile = {released:Set(),childReceipts:Set(),alive:true,fenced:false,failure:false,held:0,cookies:Set(),replies:[],returned:[],
    worker:"awake",revision:0,seenRevision:0,sawWork:false,notified:false,reopened:false}
  type Ghost = {observationEpochs:List[bool],receipts:List[Control],accepted:int -> Control,intents:List[Ticket],
    publications:List[Ticket],owners:List[OwnerWrite],applications:int -> int,contexts:int -> Ticket,
    renewals:Set[int],budgetCloses:Set[int],successorUnknown:List[bool],successorLate:List[bool],budgetSuccessors:List[bool],successorMessages:List[bool]}
  pure val HISTORY:Ghost = {observationEpochs:[],receipts:[],accepted:CONTROL_IDS.mapBy(_=>NO_CONTROL),intents:[],publications:[],owners:[],
    applications:CONTROL_IDS.mapBy(_=>0),contexts:CONTROL_IDS.mapBy(_=>NO_TICKET),renewals:Set(),budgetCloses:Set(),successorUnknown:[],successorLate:[],budgetSuccessors:[],successorMessages:[]}
  var disk:Durable
  var memory:Durable
  var v:Volatile
  var g:Ghost
  action initWith(limit:int):bool = all {disk'=EMPTY.with("limit",limit),memory'=EMPTY.with("limit",limit),v'=LIVE,g'=HISTORY}
  action init = {nondet limit=Set(0,1).oneOf();initWith(limit)}
  def available:bool = v.alive and not(v.fenced)
  pure def entries(d:Durable):Set[Control] = CONTROL_IDS.map(id=>d.controls.get(id)).filter(c=>c.id!=0)
  pure def contextInput(kind:int):bool = isMessage(kind) or kind==OBSERVATION
  pure def messageRights(kind:int):bool = isMessage(kind) or ((OBSERVATION_AS_MESSAGE or LEAK_OBSERVATION_RIGHTS) and kind==OBSERVATION)
  // Only the live supervisor can add an observation here. Unknown tool
  // continuation still requires the ordinary late-message authority below.
  pure def childRight(c:Control,children:Set[int]):bool = c.kind==OBSERVATION and children.contains(c.id)
  pure def wanted(d:Durable,children:Set[int]):bool = entries(d).exists(c=>c.disposition=="pending" and (messageRights(c.kind) or childRight(c,children)))
  pure def boundary(d:Durable):bool = Set("ready","finishing").contains(d.phase)
  pure def pending(d:Durable):Set[Control] = entries(d).filter(c=>c.target==d.runId and c.disposition=="pending")
  pure def cancelled(d:Durable):bool = pending(d).exists(c=>c.kind==CANCEL)
  pure def paused(d:Durable):bool = pending(d).exists(c=>c.kind==PAUSE and not(pending(d).exists(r=>r.kind==RESUME and r.sequence>c.sequence)))
  pure def selectedMessages(d:Durable,oneAtATime:bool,released:Set[int]):Set[Control] = pending(d).filter(c=>c.kind==STEER or
    (c.kind==FOLLOW_UP and d.phase=="finishing" and not(pending(d).exists(r=>r.kind==STEER))
      and ((FOLLOW_BATCH==0 and not(oneAtATime)) or not(pending(d).exists(r=>r.kind==FOLLOW_UP and not(released.contains(r.id)) and r.sequence<c.sequence)))))
  // Strict observations enter an already-needed request. Chat observations also
  // continue at Finishing; they never interrupt an active operation.
  pure def selectedWithObservation(d:Durable,take:bool,oneAtATime:bool,children:Set[int],released:Set[int]):Set[Control] = selectedMessages(d,oneAtATime,released).union(pending(d).filter(c=>
    c.kind==OBSERVATION and ((d.phase=="ready" and take) or ((OBSERVATION_AS_MESSAGE or LEAK_OBSERVATION_RIGHTS or pending(d).exists(p=>childRight(p,children))) and d.phase=="finishing") or selectedMessages(d,oneAtATime,released).size()>0)))
  def selected(d:Durable):Set[Control] = selectedWithObservation(d,true,false,v.childReceipts,v.released)
  pure def lateMessage(d:Durable):bool = entries(d).exists(c=>c.target==d.runId+1 and c.disposition=="pending" and messageRights(c.kind) and c.sequence>d.closeSequence)
  pure def authorizedLateMessage(d:Durable):bool = entries(d).exists(c=>c.target==d.runId+1 and c.disposition=="pending" and (isMessage(c.kind) or (OBSERVATION_AS_MESSAGE and c.kind==OBSERVATION)) and c.sequence>d.closeSequence)
  pure def authorizedBudgetInput(d:Durable,children:Set[int]):bool = entries(d).exists(c=>c.target==d.runId+1 and c.disposition=="pending" and (isMessage(c.kind) or (OBSERVATION_AS_MESSAGE and c.kind==OBSERVATION) or childRight(c,children)) and c.admission==d.runId)
  pure def unknownMayContinue(d:Durable):bool = not(d.unresolved) or
    (CONTINUE_UNKNOWN and d.phase=="closed" and (lateMessage(d) or ALLOW_OLD_MESSAGE))
  // A transferred, unapplied message must not fund another fresh budget.
  pure def fundsBudget(d:Durable,children:Set[int]):bool = entries(d).exists(c=>c.target==d.runId+1 and c.disposition=="pending" and (messageRights(c.kind) or childRight(c,children)) and c.admission==d.runId)
  pure def budgetMayContinue(d:Durable,children:Set[int]):bool = not(d.budgetBlocked) or (FRESH_BUDGET and (fundsBudget(d,children) or REUSE_BUDGET_MESSAGE))
  pure def eligible(d:Durable):bool = wanted(d,Set()) and d.phase!="model"
    and (not(d.budgetBlocked) or (d.phase=="closed" and budgetMayContinue(d,Set())))
    and unknownMayContinue(d) and not(paused(d)) and not(cancelled(d))
  pure def recovered(d:Durable):Durable = d.with("ownerActive",false).with("active",NO_TICKET)
    .with("phase",if(d.phase=="model") "ready" else d.phase).with("rounds",if(d.phase=="model") d.rounds-1 else d.rounds)
  def authorized(cookie:int,runId:int):bool = v.cookies.contains(cookie) and ((memory.ownerActive and v.held>0 and cookie==v.held and cookie==memory.owner and runId==memory.runId) or TRUST_STALE_OWNER)
  pure def sameMeaning(a:Control,b:Control):bool = a.id==b.id and a.kind==b.kind and a.payload==b.payload and a.sequence==b.sequence and a.admission==b.admission

  // One production transaction, with the fault configured before the call.
  // Unchanged state never invokes Store::commit. 0 fails before write, 1 succeeds,
  // 2 writes but returns error, 3 succeeds with a lost client answer.
  action transactWithRelease(updated:Durable,outcome:int,receipt:Control,kind:str,cookie:int,runId:int,released:Set[int]):bool = {
    val changed=updated!=memory
    val saved=changed and outcome!=0
    val ok=not(changed) or outcome==1 or outcome==3
    val durable=updated
    val signal=(ok and changed) or (not(ok) and not(SILENT_FENCE))
    val ownerMutation=Set("model","model-end","close","successor","uncertain","release").contains(kind)
    val newlyApplied=CONTROL_IDS.filter(id=>updated.controls.get(id).disposition=="applied" and memory.controls.get(id).disposition!="applied" and contextInput(updated.controls.get(id).kind))
    all {available,
      disk'=if(saved) durable else disk,memory'=if(ok and changed) durable else memory,
      v'=v.with("released",if(not(ok) or kind=="release" or kind=="claim") Set() else if(kind=="successor") released else v.released)
        .with("childReceipts",if(ok and changed and kind=="child") v.childReceipts.union(Set(receipt.id)) else v.childReceipts)
        .with("fenced",not(ok) and not(NO_FENCE)).with("failure",v.failure or not(ok))
        .with("revision",v.revision+(if(signal) 1 else 0))
        .with("held",if(ok and kind=="claim") updated.owner else if(not(ok) or kind=="release") 0 else v.held)
        .with("cookies",if(ok and kind=="claim") v.cookies.union(Set(updated.owner)) else v.cookies)
        .with("replies",if(receipt.id!=0 and ((ok and (not(changed) or outcome!=3)) or EARLY_ACK)) v.replies.append(receipt) else v.replies)
        .with("returned",if(ok and kind=="model") v.returned.append(updated.active) else v.returned)
        .with("notified",v.notified or (signal and v.worker=="sleeping")),
      g'=if(saved) g.with("observationEpochs",if(Set("admit","child").contains(kind) and receipt.kind==OBSERVATION) g.observationEpochs.append(updated.epoch==disk.epoch) else g.observationEpochs).with("accepted",CONTROL_IDS.mapBy(id=>if(g.accepted.get(id).id==0) updated.controls.get(id) else g.accepted.get(id)))
        .with("intents",if(kind=="model") g.intents.append(updated.active) else g.intents)
        .with("owners",if(ownerMutation) g.owners.append({suppliedOwner:cookie,owner:disk.owner,ownerActive:disk.ownerActive,suppliedRun:runId,runId:disk.runId}) else g.owners)
        .with("applications",CONTROL_IDS.mapBy(id=>g.applications.get(id)+(if(newlyApplied.contains(id)) 1 else 0)))
        .with("contexts",CONTROL_IDS.mapBy(id=>if(newlyApplied.contains(id)) updated.active else g.contexts.get(id)))
        .with("renewals",if(kind=="renew") g.renewals.union(Set(updated.runId+1)) else g.renewals)
        .with("budgetCloses",if(kind=="close" and updated.budgetBlocked) g.budgetCloses.union(Set(updated.runId)) else g.budgetCloses)
        .with("successorUnknown",if(kind=="successor") g.successorUnknown.append(disk.unresolved) else g.successorUnknown)
        .with("successorMessages",if(kind=="successor") g.successorMessages.append(entries(disk).exists(c=>c.disposition=="pending" and (isMessage(c.kind) or (OBSERVATION_AS_MESSAGE and c.kind==OBSERVATION) or childRight(c,v.childReceipts)))) else g.successorMessages)
        .with("successorLate",if(kind=="successor") g.successorLate.append(authorizedLateMessage(disk)) else g.successorLate)
        .with("budgetSuccessors",if(kind=="successor" and disk.budgetBlocked and FRESH_BUDGET) g.budgetSuccessors.append(authorizedBudgetInput(disk,v.childReceipts)) else g.budgetSuccessors)
        else g}
  }
  action transact(updated:Durable,outcome:int,receipt:Control,kind:str,cookie:int,runId:int):bool =
    transactWithRelease(updated,outcome,receipt,kind,cookie,runId,Set())
  action AdmitAs(id:int,kind:int,payload:int,outcome:int,source:str):bool = {
    val found=memory.controls.get(id)
    val meaning=if(contextInput(kind)) payload else 0
    val late=memory.phase=="closed"
    val closed=late and not(contextInput(kind)) and LATE_SUSPENSION_CLOSED
    val c={id:id,kind:kind,payload:meaning,sequence:entries(memory).size()+1,
      admission:memory.runId,target:if(late and not(closed)) memory.runId+1 else memory.runId,
      disposition:if(closed) "closed" else "pending"}
    val same=found.id!=0 and found.kind==kind and found.payload==meaning
    val updated=if(found.id==0) memory.with("controls",memory.controls.set(id,c)).with("epoch",memory.epoch+(if(OBSERVATION_BUMPS_EPOCH and kind==OBSERVATION) 1 else 0)) else memory
    val receipt=if(found.id==0) c else if(same) found else NO_CONTROL
    transact(updated,outcome,receipt,source,0,0)
  }
  action Admit(id:int,kind:int,payload:int,outcome:int):bool = AdmitAs(id,kind,payload,outcome,"admit")
  // One fresh, supervised delivery. Duplicate observation/replayed child
  // reports cannot mint another continuation; child_delivery owns that path.
  action DeliverChild(id:int,outcome:int):bool = all {memory.controls.get(id).id==0,
    AdmitAs(id,OBSERVATION,1,outcome,"child")}
  // Open/release perform recovery; claim commits only its new generation.
  action Claim(outcome:int):bool = all {v.held==0,not(memory.ownerActive),memory.owner<3,
    transact(memory.with("owner",memory.owner+1).with("ownerActive",true),outcome,NO_CONTROL,"claim",0,0)}
  action Release(cookie:int,runId:int,outcome:int):bool = all {available,cookie==v.held,v.held>0,runId==memory.runId,
    transact(recovered(memory),outcome,NO_CONTROL,"release",cookie,runId)}
  // The broad protocol permits deferral for a kept partial (effects.qnt owns
  // that slot). The no-slot trace refinement uses Model with take=true.
  // The successor owner supplies captured follow-ups. The composition model
  // covers capture, delivery order, release on owner loss and recapture.
  action ModelWithReleased(cookie:int,runId:int,outcome:int,take:bool,oneAtATime:bool,released:Set[int]):bool = {
    val early=pending(memory).filter(c=>c.kind==FOLLOW_UP and released.contains(c.id))
    val chosen=selectedWithObservation(memory,take,oneAtATime,v.childReceipts,released).union(early)
    val ticket={owner:cookie,runId:runId,operation:memory.operation+1}
    val updated=memory.with("epoch",memory.epoch+(if(chosen.exists(c=>c.kind==STEER)) 1 else 0)).with("operation",memory.operation+1).with("rounds",memory.rounds+1).with("phase","model").with("active",ticket)
      .with("controls",CONTROL_IDS.mapBy(id=>{val c=memory.controls.get(id);if(chosen.contains(c) or (pending(memory).contains(c) and not(contextInput(c.kind)))) c.with("disposition","applied") else c}))
    all {boundary(memory),not(memory.unresolved),memory.operation<4,memory.rounds<memory.limit,
      not(paused(memory)),not(cancelled(memory)),memory.phase=="ready" or chosen.size()>0,
      not(memory.budgetBlocked) or not(REQUIRE_RENEWAL),
      transact(if(authorized(cookie,runId)) updated else memory,outcome,NO_CONTROL,
        if(authorized(cookie,runId)) "model" else "ignored",cookie,runId)}
  }
  action ModelChoice(cookie:int,runId:int,outcome:int,take:bool,oneAtATime:bool):bool =
    ModelWithReleased(cookie,runId,outcome,take,oneAtATime,v.released)
  action Model(cookie:int,runId:int,outcome:int):bool = ModelChoice(cookie,runId,outcome,true,false)
  action ModelEnd(cookie:int,runId:int,withTools:bool,outcome:int):bool = all {
    memory.phase=="model",g.publications.listAny(t=>t==memory.active),
    transact(if(authorized(cookie,runId)) memory.with("phase",if(withTools) "ready" else "finishing").with("active",NO_TICKET) else memory,
      outcome,NO_CONTROL,if(authorized(cookie,runId)) "model-end" else "ignored",cookie,runId)}
  pure def closed(d:Durable,budget:bool,failure:bool):Durable = d.with("closeSequence",if(d.unresolved) entries(d).size() else -1).with("phase","closed").with("active",NO_TICKET).with("budgetBlocked",budget)
    .with("controls",CONTROL_IDS.mapBy(id=>{
      val c=d.controls.get(id)
      if(c.disposition!="pending" or c.target!=d.runId) c
      else if(not(contextInput(c.kind)) and LATE_SUSPENSION_CLOSED) c.with("disposition",if(failure) "closed" else "applied")
      else c.with("target",d.runId+1)
    }))
  action Close(cookie:int,runId:int,budget:bool,outcome:int):bool = {
    val cause=if(cancelled(memory)) not(budget)
      else if(paused(memory)) false
      else if(memory.phase=="finishing" and selected(memory).size()==0) not(budget)
      else memory.rounds>=memory.limit and budget
    all {boundary(memory),cause,
      transact(if(authorized(cookie,runId)) closed(memory,budget,false) else memory,
        outcome,NO_CONTROL,if(authorized(cookie,runId)) "close" else "ignored",cookie,runId)}
  }
  action CloseFailure(cookie:int,runId:int,outcome:int):bool = all {
    memory.phase=="model",g.publications.listAny(t=>t==memory.active),
    not(paused(memory)),not(cancelled(memory)),not(pending(memory).exists(c=>c.kind==STEER)),
    transact(if(authorized(cookie,runId)) closed(memory,false,true) else memory,
      outcome,NO_CONTROL,if(authorized(cookie,runId)) "close" else "ignored",cookie,runId)}
  // KnownOrUncertainOutcome, imported from effects. Authenticated reconciliation
  // is the only environment action that resolves the unknown external outcome.
  action Uncertain(cookie:int,runId:int,outcome:int):bool = all {memory.phase=="ready",not(memory.unresolved),
    transact(if(authorized(cookie,runId)) memory.with("unresolved",true) else memory,
      outcome,NO_CONTROL,if(authorized(cookie,runId)) "uncertain" else "ignored",cookie,runId)}
  action Reconcile(outcome:int):bool = all {memory.unresolved,
    transact(memory.with("unresolved",false),outcome,NO_CONTROL,"reconcile",0,0)}
  action Renew(outcome:int):bool = all {memory.phase=="closed",memory.budgetBlocked,
    transact(memory.with("budgetBlocked",false).with("limit",1),outcome,NO_CONTROL,"renew",0,0)}
  action SuccessorWithReleased(cookie:int,runId:int,outcome:int,released:Set[int]):bool = all {
    released.forall(id => {val c=memory.controls.get(id)
      c.target==memory.runId+1 and c.disposition=="pending" and c.kind==FOLLOW_UP}),
    memory.phase=="closed",memory.runId<(if(FRESH_BUDGET) 3 else 2),wanted(memory,v.childReceipts),unknownMayContinue(memory),
    budgetMayContinue(memory,v.childReceipts) or not(REQUIRE_RENEWAL),
    transactWithRelease(if(authorized(cookie,runId)) memory.with("runId",memory.runId+1).with("phase","finishing").with("rounds",0)
      .with("budgetBlocked",if(FRESH_BUDGET) false else memory.budgetBlocked)
      .with("archivedUnknown",memory.archivedUnknown or memory.unresolved).with("unresolved",false) else memory,
      outcome,NO_CONTROL,if(authorized(cookie,runId)) "successor" else "ignored",cookie,runId,released)}
  action Successor(cookie:int,runId:int,outcome:int):bool = SuccessorWithReleased(cookie,runId,outcome,Set())
  action TrySuccessor(cookie:int,runId:int):bool = all {
    available,memory.phase=="closed",memory.ownerActive,cookie==v.held,cookie==memory.owner,runId==memory.runId,
    not(wanted(memory,v.childReceipts)) or not(unknownMayContinue(memory)) or (not(budgetMayContinue(memory,v.childReceipts)) and REQUIRE_RENEWAL),
    disk'=disk,memory'=memory,v'=v,g'=g}
  action ObserveReceipt = all {v.replies.length()>0,disk'=disk,memory'=memory,
    v'=v.with("replies",v.replies.tail()),g'=g.with("receipts",g.receipts.append(v.replies[0]))}
  action PublishEffect = all {available,v.returned.length()>0,disk'=disk,memory'=memory,
    v'=v.with("returned",v.returned.tail()),g'=g.with("publications",g.publications.append(v.returned[0]))}
  action Crash = all {v.alive,disk'=disk,memory'=EMPTY,g'=g,
    v'=LIVE.with("alive",false).with("cookies",v.cookies).with("reopened",v.reopened)}
  // A certified clean image needs no commit. Fault outcomes apply only to a recovery write.
  // An error returns no usable Runtime; an ambiguous write remains on disk.
  action Reopen(outcome:int):bool = {
    val r=recovered(disk)
    val opened=r==disk or outcome==1
    all {not(v.alive) or v.fenced,Set(0,1,2).contains(outcome),
      disk'=if(outcome!=0) r else disk,memory'=if(opened) r else EMPTY,g'=g,
      v'=LIVE.with("alive",opened).with("cookies",v.cookies).with("reopened",true)}
  }

  // Runtime::revision/changed: an unregistered notification may be lost. The
  // revision recheck between registering and sleeping closes that exact race.
  action WorkerRead = all {available,v.worker!="sleeping",disk'=disk,memory'=memory,g'=g,
    v'=v.with("worker","observed").with("seenRevision",v.revision).with("sawWork",eligible(memory))}
  action WorkerSleep = all {available,v.worker=="observed",not(v.sawWork),
    NO_RECHECK or v.seenRevision==v.revision,disk'=disk,memory'=memory,g'=g,
    v'=v.with("worker","sleeping").with("notified",false)}
  action WorkerWake = all {v.alive,v.worker=="sleeping",v.notified,disk'=disk,memory'=memory,g'=g,
    v'=v.with("worker","awake").with("notified",false)}
  action Idle = all {disk'=disk,memory'=memory,v'=v,g'=g}
  action step = {
    nondet id=CONTROL_IDS.oneOf()
    nondet kind=Set(STEER,FOLLOW_UP,PAUSE,RESUME,CANCEL,OBSERVATION).oneOf()
    nondet payload=Set(0,1).oneOf()
    nondet outcome=Set(0,1,2,3).oneOf()
    nondet cookie=CONTROL_IDS.oneOf()
    nondet runId=(if(FRESH_BUDGET) Set(1,2,3) else Set(1,2)).oneOf()
    nondet budget=Set(false,true).oneOf()
    nondet withTools=Set(false,true).oneOf()
    nondet take=Set(false,true).oneOf()
    // The caller can change pacing between reservations without a store write.
    nondet oneAtATime=Set(false,true).oneOf()
    any {Admit(id,kind,payload,outcome),DeliverChild(id,outcome),Claim(outcome),Release(cookie,runId,outcome),ModelChoice(cookie,runId,outcome,take,oneAtATime),
      ModelEnd(cookie,runId,withTools,outcome),Close(cookie,runId,budget,outcome),CloseFailure(cookie,runId,outcome),Uncertain(cookie,runId,outcome),
      Reconcile(outcome),Renew(outcome),Successor(cookie,runId,outcome),SuccessorWithReleased(cookie,runId,outcome,Set(id)),TrySuccessor(cookie,runId),ObserveReceipt,PublishEffect,
      Crash,Reopen(outcome),WorkerRead,WorkerSleep,WorkerWake,Idle}
  }
  // Imported uncertain-effect summaries are traced in effects and composition.
  action traceStep = {
    nondet id=CONTROL_IDS.oneOf()
    nondet kind=Set(STEER,FOLLOW_UP,PAUSE,RESUME,CANCEL,OBSERVATION).oneOf()
    nondet payload=Set(0,1).oneOf()
    nondet outcome=Set(0,1,2,3).oneOf()
    nondet cookie=CONTROL_IDS.oneOf()
    nondet runId=(if(FRESH_BUDGET) Set(1,2,3) else Set(1,2)).oneOf()
    nondet budget=Set(false,true).oneOf()
    nondet withTools=Set(false,true).oneOf()
    nondet oneAtATime=Set(false,true).oneOf()
    any {Admit(id,kind,payload,outcome),DeliverChild(id,outcome),Claim(outcome),Release(cookie,runId,outcome),ModelChoice(cookie,runId,outcome,true,oneAtATime),
      ModelEnd(cookie,runId,withTools,outcome),Close(cookie,runId,budget,outcome),CloseFailure(cookie,runId,outcome),
      Renew(outcome),Successor(cookie,runId,outcome),SuccessorWithReleased(cookie,runId,outcome,Set(id)),TrySuccessor(cookie,runId),ObserveReceipt,PublishEffect,
      Crash,Reopen(outcome),WorkerRead,WorkerSleep,WorkerWake,Idle}
  }
  // A weighted step for the trace corpus. Each step of ownerStep is also a
  // step of traceStep. The caller is the live owner of the current run, if
  // there is one. The store call succeeds, or it loses only its answer.
  // Thus the store accepts most calls of the owner. In traceStep, the caller
  // is the owner in 1 of 6 calls, and the store call fails in 2 of 4.
  action ownerStep = {
    nondet id=CONTROL_IDS.oneOf()
    nondet kind=Set(STEER,FOLLOW_UP,PAUSE,RESUME,CANCEL,OBSERVATION).oneOf()
    nondet payload=Set(0,1).oneOf()
    nondet outcome=Set(1,3).oneOf()
    nondet cookie=(if(v.held>0) Set(v.held) else CONTROL_IDS).oneOf()
    nondet runId=Set(memory.runId).oneOf()
    nondet budget=Set(false,true).oneOf()
    nondet withTools=Set(false,true).oneOf()
    nondet oneAtATime=Set(false,true).oneOf()
    any {Admit(id,kind,payload,outcome),DeliverChild(id,outcome),Claim(outcome),Release(cookie,runId,outcome),ModelChoice(cookie,runId,outcome,true,oneAtATime),
      ModelEnd(cookie,runId,withTools,outcome),Close(cookie,runId,budget,outcome),CloseFailure(cookie,runId,outcome),
      Renew(outcome),Successor(cookie,runId,outcome),SuccessorWithReleased(cookie,runId,outcome,Set(id)),TrySuccessor(cookie,runId),ObserveReceipt,PublishEffect,
      Crash,Reopen(outcome),WorkerRead,WorkerSleep,WorkerWake,Idle}
  }
  val ReceiptIsDurable = g.receipts.listAll(r=>entries(disk).exists(c=>sameMeaning(c,r)))
  val OneMeaningPerId = CONTROL_IDS.forall(id=>g.accepted.get(id).id==0 or sameMeaning(disk.controls.get(id),g.accepted.get(id)))
    and CONTROL_IDS.forall(a=>CONTROL_IDS.forall(b=>a==b or g.accepted.get(a).id==0 or g.accepted.get(b).id==0 or g.accepted.get(a).sequence!=g.accepted.get(b).sequence))
  val AppliedOnceInContext = entries(disk).forall(c=>not(contextInput(c.kind)) or (g.applications.get(c.id)==(if(c.disposition=="applied") 1 else 0) and (c.disposition!="applied" or g.intents.listAny(t=>t==g.contexts.get(c.id)))))
  val ClosedControlHasOwner = disk.phase!="closed" or entries(disk).forall(c=>c.disposition!="pending" or (contextInput(c.kind) and c.target==disk.runId+1))
  val SuspensionNeverTransfers = entries(disk).forall(c=>contextInput(c.kind) or c.target==c.admission)
  val ClosedReceiptStaysClosed = g.receipts.listAll(r=>r.disposition!="closed" or entries(disk).exists(c=>sameMeaning(c,r) and c.disposition=="closed"))
  val WakeFromDurableState = not(v.alive and not(v.fenced) and v.worker=="sleeping" and not(v.notified) and eligible(disk))
  val FencedWaiterNotStranded = not(v.alive and v.fenced and v.worker=="sleeping" and not(v.notified))
  val StaleOwnerRejected = g.owners.listAll(w=>w.ownerActive and w.suppliedOwner==w.owner and w.suppliedRun==w.runId)
  val OneLiveOwner = (v.held==0 or (v.held==disk.owner and disk.ownerActive and v.alive and not(v.fenced)))
    and (not(v.alive and not(v.fenced) and disk.ownerActive) or v.held==disk.owner)
  val NoSuccessorWithUncertain = g.successorUnknown.indices().forall(i=>not(g.successorUnknown[i]) or (CONTINUE_UNKNOWN and g.successorLate[i]))
  val SuccessorRequiresAuthorizedInput = g.successorMessages.listAll(ok=>ok)
  val ObservationCannotStartRun = OBSERVATION_AS_MESSAGE or SuccessorRequiresAuthorizedInput
  val ObservationDoesNotSteer = g.observationEpochs.listAll(unchanged=>unchanged)
  val NoModelWithUncertain = not(disk.unresolved and disk.phase=="model")
  val BudgetMessageFundsOnce = g.budgetSuccessors.listAll(ok=>ok)
  val RenewalBeforeSuccessor = FRESH_BUDGET or g.intents.listAll(t=>t.runId==1 or not(g.budgetCloses.contains(t.runId-1)) or g.renewals.contains(t.runId))
  val PublishedIntentWasCommitted = g.publications.listAll(t=>g.intents.listAny(i=>i==t))
  val AmbiguousCommitFences = not(v.failure) or v.fenced
  val AtomicCommitBeforeObservation = AmbiguousCommitFences and ReceiptIsDurable and OneMeaningPerId and PublishedIntentWasCommitted and OneLiveOwner
  val DurableContinuation = ClosedControlHasOwner and WakeFromDurableState and FencedWaiterNotStranded and ClosedReceiptStaysClosed
  val ReleaseOwnedBySuccessor = v.released.forall(id => {val c=memory.controls.get(id)
    v.held>0 and c.kind==FOLLOW_UP and c.admission<memory.runId})
  val Safe = Set(ReleaseOwnedBySuccessor,AtomicCommitBeforeObservation,DurableContinuation,AppliedOnceInContext,SuspensionNeverTransfers,StaleOwnerRejected,NoSuccessorWithUncertain,NoModelWithUncertain,RenewalBeforeSuccessor,BudgetMessageFundsOnce,SuccessorRequiresAuthorizedInput,ObservationCannotStartRun,ObservationDoesNotSteer).forall(ok=>ok)
  val NeverReceipt = g.receipts.length()==0
  val NeverSuccessor = disk.runId==1
  val NeverRecoveredReceipt = not(v.alive and v.reopened and g.receipts.length()>0)

  run strictObservationSuccessorLeakTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(CloseFailure(1,1,1)).then(Admit(1,OBSERVATION,1,1))
    .then(if(LEAK_OBSERVATION_RIGHTS or OBSERVATION_AS_MESSAGE) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(SuccessorRequiresAuthorizedInput==not(LEAK_OBSERVATION_RIGHTS and not(OBSERVATION_AS_MESSAGE)))
  run strictObservationBudgetLeakTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1)).then(Admit(1,OBSERVATION,1,1))
    .then(if(FRESH_BUDGET and (LEAK_OBSERVATION_RIGHTS or OBSERVATION_AS_MESSAGE)) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(BudgetMessageFundsOnce==not(FRESH_BUDGET and LEAK_OBSERVATION_RIGHTS and not(OBSERVATION_AS_MESSAGE)))
  run strictObservationUnknownLeakTest = initUnknownClosed.then(Admit(3,OBSERVATION,1,1))
    .then(if(CONTINUE_UNKNOWN and (LEAK_OBSERVATION_RIGHTS or OBSERVATION_AS_MESSAGE)) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(NoSuccessorWithUncertain==not(CONTINUE_UNKNOWN and LEAK_OBSERVATION_RIGHTS and not(OBSERVATION_AS_MESSAGE)))
  run observationEpochTest = initWith(1).then(Admit(1,OBSERVATION,1,1))
    .expect(ObservationDoesNotSteer==not(OBSERVATION_BUMPS_EPOCH))
  run mailBudgetFundsOnceTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1))
    .then(Admit(1,OBSERVATION,1,1))
    .then(if(FRESH_BUDGET and OBSERVATION_AS_MESSAGE) Successor(1,1,1) else Idle)
    .then(if(FRESH_BUDGET and OBSERVATION_AS_MESSAGE) Close(1,2,true,1) else Idle)
    .then(if(FRESH_BUDGET and OBSERVATION_AS_MESSAGE and REUSE_BUDGET_MESSAGE) Successor(1,2,1) else Idle)
    .expect(BudgetMessageFundsOnce==not(FRESH_BUDGET and OBSERVATION_AS_MESSAGE and REUSE_BUDGET_MESSAGE))
  run appliedInputRestartTest = initWith(1).then(Admit(1,STEER,1,1)).then(ObserveReceipt)
    .then(Claim(1)).then(Model(1,1,1)).then(Crash).then(Reopen(1))
    .then(Admit(1,STEER,0,1)).expect(v.replies.length()==0)
    .then(Admit(1,FOLLOW_UP,1,1)).expect(v.replies.length()==0)
    .then(Admit(1,STEER,1,1))
    .expect(Safe and v.replies==[disk.controls.get(1)] and g.applications.get(1)==1)
  run observationAckRestartTest = initWith(1).then(Admit(1,OBSERVATION,1,1)).then(ObserveReceipt)
    .then(Crash).then(Reopen(1)).then(Claim(1)).then(Model(1,1,1))
    .expect(Safe and g.applications.get(1)==1 and g.contexts.get(1)!=NO_TICKET)
  run observationTransfersTest = initWith(2).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(Admit(1,OBSERVATION,1,1)).then(if(OBSERVATION_AS_MESSAGE) CloseFailure(1,1,1) else ModelEnd(1,1,false,1))
    .then(if(OBSERVATION_AS_MESSAGE) Idle else Close(1,1,false,1))
    .expect(Safe and disk.controls.get(1).target==2 and disk.controls.get(1).disposition=="pending")
    .then(if(OBSERVATION_AS_MESSAGE) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(Safe and disk.runId==(if(OBSERVATION_AS_MESSAGE) 2 else 1))
  run observationLateTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1)).then(Admit(1,OBSERVATION,1,1))
    .expect(disk.controls.get(1).disposition=="pending" and disk.controls.get(1).target==2)
    .then(if(OBSERVATION_AS_MESSAGE and FRESH_BUDGET) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(Safe and disk.runId==(if(OBSERVATION_AS_MESSAGE and FRESH_BUDGET) 2 else 1))
  run observationDoesNotFundBudgetTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1)).then(Admit(1,OBSERVATION,1,1))
    .expect(fundsBudget(disk,v.childReceipts)==OBSERVATION_AS_MESSAGE)
  run observationDoesNotOpenUnknownTest = initWith(1).then(Claim(1)).then(Uncertain(1,1,1))
    .then(Admit(1,CANCEL,0,1)).then(Close(1,1,false,1)).then(Admit(2,OBSERVATION,1,1))
    .expect(lateMessage(disk)==OBSERVATION_AS_MESSAGE)
    .then(if(CONTINUE_UNKNOWN and OBSERVATION_AS_MESSAGE) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(Safe and disk.runId==(if(CONTINUE_UNKNOWN and OBSERVATION_AS_MESSAGE) 2 else 1))
  run observationBeforeSteerTest = initWith(1).then(Admit(1,OBSERVATION,1,1)).then(Admit(2,STEER,0,1))
    .then(Claim(1)).then(Model(1,1,1)).then(Admit(1,OBSERVATION,1,1))
    .expect(Safe and g.applications.get(1)==1 and g.applications.get(2)==1)
  run observationWaitsAtFinishingTest = initWith(2).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,false,1)).then(Admit(1,OBSERVATION,1,1))
    .expect(selected(disk).size()==(if(OBSERVATION_AS_MESSAGE) 1 else 0))
    .then(if(OBSERVATION_AS_MESSAGE) Model(1,1,1) else Idle).expect(Safe)

  // Exact reachable prefixes move the two long completion races into a four-
  // transition bounded check. Prefix tests below compare every modeled field.
  pure val BUDGET_CONTROL:Control = {id:1,kind:STEER,payload:0,sequence:1,admission:1,target:2,disposition:"pending"}
  pure val BUDGET_DISK = EMPTY.with("owner",1).with("ownerActive",true).with("limit",0).with("phase","closed").with("budgetBlocked",true)
    .with("controls",EMPTY.controls.set(1,BUDGET_CONTROL))
  pure val BUDGET_V = LIVE.with("held",1).with("cookies",Set(1)).with("revision",3)
    .with("replies",if(EARLY_ACK) [BUDGET_CONTROL] else [])
  pure val CLOSE_WRITE:OwnerWrite = {suppliedOwner:1,owner:1,ownerActive:true,suppliedRun:1,runId:1}
  pure val BUDGET_G = HISTORY.with("accepted",HISTORY.accepted.set(1,BUDGET_CONTROL))
    .with("owners",[CLOSE_WRITE]).with("budgetCloses",Set(1))
  action initBudgetPending = all {disk'=BUDGET_DISK,memory'=BUDGET_DISK,v'=BUDGET_V,g'=BUDGET_G}
  pure val TRANSFERRED_DISK = BUDGET_DISK.with("runId",2).with("controls",BUDGET_DISK.controls.set(1,BUDGET_CONTROL.with("target",3)))
  pure val TRANSFERRED_V = BUDGET_V.with("revision",5)
  pure val TRANSFERRED_G = BUDGET_G.with("owners",BUDGET_G.owners.concat([CLOSE_WRITE,CLOSE_WRITE.with("suppliedRun",2).with("runId",2)]))
    .with("budgetCloses",Set(1,2)).with("successorUnknown",[false]).with("successorLate",[true]).with("budgetSuccessors",[true]).with("successorMessages",[true])
  action initBudgetTransferred = all {disk'=TRANSFERRED_DISK,memory'=TRANSFERRED_DISK,v'=TRANSFERRED_V,g'=TRANSFERRED_G}
  run transferredBudgetPrefixTest = initBudgetPending.then(if(FRESH_BUDGET) Successor(1,1,1) else Idle)
    .then(if(FRESH_BUDGET) Close(1,2,true,1) else Idle)
    .expect(not(FRESH_BUDGET) or (disk==TRANSFERRED_DISK and memory==TRANSFERRED_DISK and v==TRANSFERRED_V and g==TRANSFERRED_G))
  run transferredBudgetTest = initBudgetTransferred
    .then(if(FRESH_BUDGET and REUSE_BUDGET_MESSAGE) Successor(1,2,1) else Idle)
    .expect(BudgetMessageFundsOnce==not(FRESH_BUDGET and REUSE_BUDGET_MESSAGE))
  run observationCannotFundTransferredMessageTest = initBudgetTransferred.then(Admit(2,OBSERVATION,1,1))
    .then(if(FRESH_BUDGET and OBSERVATION_AS_MESSAGE) Successor(1,2,1) else TrySuccessor(1,2))
    .expect(Safe and disk.runId==(if(FRESH_BUDGET and OBSERVATION_AS_MESSAGE) 3 else 2))
  run freshMessageAfterBudgetTest = initBudgetTransferred.then(Admit(2,STEER,1,1))
    .then(if(FRESH_BUDGET) Successor(1,2,1) else Idle)
    .expect(Safe and (not(FRESH_BUDGET) or disk.runId==3))
  pure val CLOSED_CONTROL:Control = {id:1,kind:CANCEL,payload:0,sequence:1,admission:1,
    target:if(LATE_SUSPENSION_CLOSED) 1 else 2,disposition:if(LATE_SUSPENSION_CLOSED) "closed" else "pending"}
  pure val CLOSED_DISK = EMPTY.with("owner",1).with("ownerActive",true).with("operation",1).with("rounds",1).with("phase","closed").with("controls",EMPTY.controls.set(1,CLOSED_CONTROL))
  pure val CLOSED_V = LIVE.with("held",1).with("cookies",Set(1)).with("revision",4)
  pure val CLOSED_G = HISTORY.with("accepted",HISTORY.accepted.set(1,CLOSED_CONTROL))
    .with("owners",[CLOSE_WRITE,CLOSE_WRITE]).with("receipts",[CLOSED_CONTROL])
    .with("intents",[{owner:1,runId:1,operation:1}]).with("publications",[{owner:1,runId:1,operation:1}])
  action initClosedReceipt = all {disk'=CLOSED_DISK,memory'=CLOSED_DISK,v'=CLOSED_V,g'=CLOSED_G}
  pure val UNKNOWN_MESSAGE:Control = {id:1,kind:STEER,payload:0,sequence:1,admission:1,target:1,disposition:"pending"}
  pure val UNKNOWN_CANCEL:Control = {id:2,kind:CANCEL,payload:0,sequence:2,admission:1,target:1,disposition:"pending"}
  pure val UNKNOWN_DISK = EMPTY.with("owner",1).with("ownerActive",true).with("unresolved",true)
    .with("phase","closed").with("closeSequence",2)
    .with("controls",EMPTY.controls.set(1,UNKNOWN_MESSAGE.with("target",2)).set(2,UNKNOWN_CANCEL.with("disposition","applied")))
  pure val UNKNOWN_V = LIVE.with("held",1).with("cookies",Set(1)).with("revision",5).with("replies",[UNKNOWN_MESSAGE,UNKNOWN_CANCEL])
  pure val UNKNOWN_G = HISTORY.with("accepted",HISTORY.accepted.set(1,UNKNOWN_MESSAGE).set(2,UNKNOWN_CANCEL))
    .with("owners",[CLOSE_WRITE,CLOSE_WRITE])
  action initUnknownClosed = all {disk'=UNKNOWN_DISK,memory'=UNKNOWN_DISK,v'=UNKNOWN_V,g'=UNKNOWN_G}
  run observationCannotMakeOldMessageLateTest = initUnknownClosed.then(Admit(3,OBSERVATION,1,1))
    .then(if(CONTINUE_UNKNOWN and OBSERVATION_AS_MESSAGE) Successor(1,1,1) else TrySuccessor(1,1))
    .expect(Safe and disk.runId==(if(CONTINUE_UNKNOWN and OBSERVATION_AS_MESSAGE) 2 else 1))
  run unknownPrefixTest = initWith(1).then(Claim(1)).then(Admit(1,STEER,0,1))
    .then(Uncertain(1,1,1)).then(Admit(2,CANCEL,0,1)).then(Close(1,1,false,1))
    .expect(disk==UNKNOWN_DISK and memory==UNKNOWN_DISK and v==UNKNOWN_V and g==UNKNOWN_G)
  run budgetPrefixTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1)).then(Admit(1,STEER,0,3))
    .expect(disk==BUDGET_DISK and memory==BUDGET_DISK and v==BUDGET_V and g==BUDGET_G)
  run closedPrefixTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect).then(CloseFailure(1,1,1)).then(Admit(1,CANCEL,0,1)).then(ObserveReceipt)
    .expect(disk==CLOSED_DISK and memory==CLOSED_DISK and v==CLOSED_V and g==CLOSED_G)
  // Three seeds for the trace corpus. Random steps from `init` reach these
  // states in very few runs. Each prefix test compares each modeled field.
  pure val PUBLISHED_TICKET:Ticket = {owner:1,runId:1,operation:1}
  // The model request has its intent in the store, and the caller does not
  // have the effect: PublishEffect is possible in the next step.
  pure val INTENT_V = LIVE.with("held",1).with("cookies",Set(1)).with("revision",2).with("returned",[PUBLISHED_TICKET])
  pure val INTENT_G = HISTORY.with("owners",[CLOSE_WRITE]).with("intents",[PUBLISHED_TICKET])
  action initModelIntent = all {disk'=PUBLISHED_DISK,memory'=PUBLISHED_DISK,v'=INTENT_V,g'=INTENT_G}
  run modelIntentPrefixTest = initWith(1).then(Claim(1)).then(Model(1,1,1))
    .expect(disk==PUBLISHED_DISK and memory==PUBLISHED_DISK and v==INTENT_V and g==INTENT_G)
  // The caller also has the effect: ModelEnd and CloseFailure are possible
  // in the next step.
  pure val PUBLISHED_DISK = EMPTY.with("owner",1).with("ownerActive",true).with("operation",1).with("rounds",1).with("phase","model").with("active",PUBLISHED_TICKET)
  pure val PUBLISHED_V = LIVE.with("held",1).with("cookies",Set(1)).with("revision",2)
  pure val PUBLISHED_G = HISTORY.with("owners",[CLOSE_WRITE]).with("intents",[PUBLISHED_TICKET]).with("publications",[PUBLISHED_TICKET])
  action initPublished = all {disk'=PUBLISHED_DISK,memory'=PUBLISHED_DISK,v'=PUBLISHED_V,g'=PUBLISHED_G}
  run publishedPrefixTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .expect(disk==PUBLISHED_DISK and memory==PUBLISHED_DISK and v==PUBLISHED_V and g==PUBLISHED_G)
  // The run is closed, and a late follow-up waits for run 2. The owner can
  // release that follow-up: SuccessorWithReleased is possible in the next step.
  pure val LATE_FOLLOW_UP:Control = {id:1,kind:FOLLOW_UP,payload:0,sequence:1,admission:1,target:2,disposition:"pending"}
  pure val LATE_FOLLOW_UP_DISK = EMPTY.with("owner",1).with("ownerActive",true).with("operation",1).with("rounds",1).with("phase","closed")
    .with("controls",EMPTY.controls.set(1,LATE_FOLLOW_UP))
  pure val LATE_FOLLOW_UP_V = LIVE.with("held",1).with("cookies",Set(1)).with("revision",5).with("replies",[LATE_FOLLOW_UP])
  pure val LATE_FOLLOW_UP_G = PUBLISHED_G.with("accepted",HISTORY.accepted.set(1,LATE_FOLLOW_UP)).with("owners",[CLOSE_WRITE,CLOSE_WRITE,CLOSE_WRITE])
  action initLateFollowUp = all {disk'=LATE_FOLLOW_UP_DISK,memory'=LATE_FOLLOW_UP_DISK,v'=LATE_FOLLOW_UP_V,g'=LATE_FOLLOW_UP_G}
  run lateFollowUpPrefixTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,false,1)).then(Close(1,1,false,1)).then(Admit(1,FOLLOW_UP,0,1))
    .expect(disk==LATE_FOLLOW_UP_DISK and memory==LATE_FOLLOW_UP_DISK and v==LATE_FOLLOW_UP_V and g==LATE_FOLLOW_UP_G)
  run acknowledgedRestartTest = init.then(Admit(1,STEER,0,1)).then(ObserveReceipt).then(Crash).then(Reopen(1))
    .expect(ReceiptIsDurable and not(NeverRecoveredReceipt))
  run budgetTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect).then(ModelEnd(1,1,true,1)).then(Close(1,1,true,1)).then(Admit(1,STEER,0,3))
    .then(if(REQUIRE_RENEWAL and not(FRESH_BUDGET)) Renew(1) else Idle).then(Successor(1,1,1)).then(Model(1,2,1))
    .expect(RenewalBeforeSuccessor==(REQUIRE_RENEWAL or FRESH_BUDGET) and not(NeverSuccessor))
  run pendingSuspensionCloseTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect).then(Admit(1,RESUME,0,3))
    .then(CloseFailure(1,1,1)).expect(SuspensionNeverTransfers==LATE_SUSPENSION_CLOSED)
  run closedControlTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect).then(CloseFailure(1,1,1))
    .then(Admit(1,CANCEL,0,1)).then(ObserveReceipt).then(Admit(2,STEER,0,3))
    .then(Successor(1,1,1)).then(Admit(1,CANCEL,0,1))
    .expect(ClosedReceiptStaysClosed and (SuspensionNeverTransfers==LATE_SUSPENSION_CLOSED)
      and (entries(disk).exists(c=>c.id==1 and c.disposition=="closed")==LATE_SUSPENSION_CLOSED))
  run earlyAckTest = init.then(Admit(1,STEER,0,0))
    .then(if(EARLY_ACK) ObserveReceipt else Idle).expect(ReceiptIsDurable==not(EARLY_ACK))
  run failedCommitWakeTest = initClosedReceipt.then(WorkerRead).then(WorkerSleep).then(Admit(2,STEER,0,0))
    .expect(v.fenced and v.replies.length()==0 and FencedWaiterNotStranded==not(SILENT_FENCE))
    .then(if(SILENT_FENCE) Idle else WorkerWake)
    .expect(SILENT_FENCE or (v.worker=="awake" and v.fenced and not(available)))
  run ambiguousCommitWakeTest = initClosedReceipt.then(WorkerRead).then(WorkerSleep).then(Admit(2,STEER,0,2))
    .expect(v.fenced and disk.controls.get(2).id==2 and v.replies.length()==0 and FencedWaiterNotStranded==not(SILENT_FENCE))
    .then(if(SILENT_FENCE) Idle else WorkerWake)
    .expect(SILENT_FENCE or (v.worker=="awake" and v.fenced and not(available)))
  run lostWakeTest = init.then(WorkerRead).then(Admit(1,STEER,0,3))
    .then(if(NO_RECHECK) WorkerSleep else WorkerRead).expect(WakeFromDurableState==not(NO_RECHECK))
  run staleOwnerTest = initWith(1).then(Claim(1)).then(Release(1,1,1)).then(Claim(1)).then(Model(1,1,1))
    .expect(StaleOwnerRejected==not(TRUST_STALE_OWNER))
  run noFenceTest = init.then(Admit(1,STEER,0,2))
    .then(if(NO_FENCE) Admit(1,FOLLOW_UP,0,1) else Reopen(1)).expect(OneMeaningPerId==not(NO_FENCE))

  run cleanReopenWithPendingWriteErrorTest = init.then(Crash).then(Reopen(0)).expect(v.alive and memory==disk)
  run reopenCommitErrorTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(Crash)
    .then(Reopen(2)).then(Reopen(1)).expect(disk==EMPTY.with("owner",1).with("operation",1) and memory==disk and v.alive)
  run reopenSuccessTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(Crash)
    .then(Reopen(1)).expect(disk==EMPTY.with("owner",1).with("operation",1) and memory==disk and v.alive)
  run followBatchTest = initWith(3).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(Admit(1,FOLLOW_UP,0,1)).then(Admit(2,FOLLOW_UP,1,1)).then(ModelEnd(1,1,false,1))
    .then(Model(1,1,1)).then(PublishEffect)
    .expect(memory.controls.get(1).disposition=="applied" and
      memory.controls.get(2).disposition==(if(FOLLOW_BATCH==1) "pending" else "applied") and memory.phase=="model")
    .then(ModelEnd(1,1,false,1))
    .then(if(FOLLOW_BATCH==1) Model(1,1,1) else Idle)
    .then(if(FOLLOW_BATCH==1) PublishEffect else Idle)
    .expect(memory.controls.get(2).disposition=="applied" and g.applications.get(1)==1 and g.applications.get(2)==1)
    .then(if(FOLLOW_BATCH==1) ModelEnd(1,1,false,1) else Idle)
    .then(Close(1,1,false,1)).expect(Safe and memory.phase=="closed")
  run successorReleasePacingTest = initWith(3).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,false,1)).then(Close(1,1,false,1))
    .then(Admit(1,FOLLOW_UP,0,1)).then(Admit(2,FOLLOW_UP,1,1))
    .then(SuccessorWithReleased(1,1,1,Set(1))).then(ModelChoice(1,2,1,true,true))
    .expect(Safe and g.applications.get(1)==1 and g.applications.get(2)==1)
  run successorReleaseWithSteerTest = initWith(3).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,false,1)).then(Close(1,1,false,1))
    .then(Admit(1,FOLLOW_UP,0,1)).then(Admit(2,FOLLOW_UP,1,1)).then(Admit(3,STEER,0,1))
    .then(SuccessorWithReleased(1,1,1,Set(2))).then(ModelChoice(1,2,1,true,true))
    .expect(Safe and g.applications.get(1)==0 and g.applications.get(2)==1 and g.applications.get(3)==1)
  run successorReleaseLostAtCrashTest = initWith(3).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,false,1)).then(Close(1,1,false,1))
    .then(Admit(1,FOLLOW_UP,0,1)).then(Admit(2,STEER,1,1))
    .then(SuccessorWithReleased(1,1,1,Set(1))).then(Crash).then(Reopen(1)).then(Claim(1))
    .then(ModelChoice(2,2,1,true,true))
    .expect(Safe and v.released==Set() and g.applications.get(1)==0 and g.applications.get(2)==1)
  run capturedFollowUpTest = initWith(3).then(Claim(1)).then(Admit(1,FOLLOW_UP,0,1))
    .then(Admit(2,FOLLOW_UP,0,1)).then(Admit(3,STEER,0,1))
    .then(ModelWithReleased(1,1,1,true,true,Set(1)))
    .expect(Safe and g.applications.get(1)==1 and g.applications.get(2)==0 and g.applications.get(3)==1)
    .then(Crash).then(Reopen(1)).then(Claim(1)).then(Model(2,1,1))
    .expect(Safe and g.applications.get(1)==1 and g.applications.get(2)==0)
  run liveFollowUpPacingTest = initWith(3).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(Admit(1,FOLLOW_UP,0,1)).then(Admit(2,FOLLOW_UP,0,1)).then(Admit(3,FOLLOW_UP,0,1))
    .then(ModelEnd(1,1,false,1)).then(ModelChoice(1,1,1,true,true)).then(PublishEffect)
    .expect(Safe and memory.controls.get(1).disposition=="applied" and
      memory.controls.get(2).disposition=="pending" and memory.controls.get(3).disposition=="pending")
    .then(ModelEnd(1,1,false,1)).then(ModelChoice(1,1,1,true,false)).then(PublishEffect)
    .expect(Safe and memory.controls.get(2).disposition=="applied" and
      memory.controls.get(3).disposition==(if(FOLLOW_BATCH==1) "pending" else "applied"))
  run oldCookieBeforeClaimTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(Crash)
    .then(Reopen(1)).then(Model(1,1,1)).expect(StaleOwnerRejected==not(TRUST_STALE_OWNER))
  // Imported mixed-tool uncertainty is refined by unknown_successor.qnt. The
  // host's stable policy Cancel is an ordinary deduplicated admission here.
  run unknownOldMessageTest = initWith(1).then(Claim(1)).then(Admit(1,FOLLOW_UP,0,1))
    .then(Uncertain(1,1,1)).then(Admit(2,CANCEL,0,1)).then(Close(1,1,false,1))
    .then(if(CONTINUE_UNKNOWN and ALLOW_OLD_MESSAGE) Successor(1,1,1) else Idle)
    .expect(NoSuccessorWithUncertain==not(CONTINUE_UNKNOWN and ALLOW_OLD_MESSAGE))
  run unknownFreshMessageTest = initWith(1).then(Claim(1)).then(Admit(1,FOLLOW_UP,0,1))
    .then(Uncertain(1,1,1)).then(Admit(2,CANCEL,0,1)).then(Close(1,1,false,1))
    .then(if(CONTINUE_UNKNOWN) Admit(3,STEER,1,1) else Reconcile(1))
    .then(Successor(1,1,1)).then(Model(1,2,1)).expect(Safe and disk.archivedUnknown==CONTINUE_UNKNOWN)
  run unknownDuplicateDoesNotOpenTest = initWith(1).then(Claim(1)).then(Admit(1,STEER,0,1))
    .then(Uncertain(1,1,1)).then(Admit(2,CANCEL,0,1)).then(Close(1,1,false,1))
    .then(Admit(1,STEER,0,1)).expect(not(lateMessage(disk)) and disk.runId==1 and Safe)
  run unknownAckRestartTest = initWith(1).then(Claim(1)).then(Uncertain(1,1,1))
    .then(Admit(1,CANCEL,0,1)).then(Close(1,1,false,1)).then(Admit(2,STEER,1,1)).then(ObserveReceipt).then(ObserveReceipt)
    .then(Crash).then(Reopen(1)).then(Claim(1)).then(if(CONTINUE_UNKNOWN) Idle else Reconcile(1))
    .then(Successor(2,1,1)).then(Model(2,2,1)).expect(Safe and disk.runId==2)
  run freshBudgetRestartTest = initWith(1).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,true,1)).then(Close(1,1,true,1)).then(Admit(1,STEER,0,1))
    .then(Crash).then(Reopen(1)).then(Claim(1))
    .then(if(FRESH_BUDGET) Idle else Renew(1)).then(Successor(2,1,1)).then(Model(2,2,1))
    .expect(Safe and disk.rounds==1 and disk.runId==2)

}
module lane_fixed { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
module lane_early_ack { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=true,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
module lane_lost_wake { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=true,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
module lane_stale_owner { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=true,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
module lane_old_budget { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=false,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
module lane_old_late { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=false,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
module lane_no_fence { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=true,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }

module lane_child { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=1,FRESH_BUDGET=true,CONTINUE_UNKNOWN=true,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).*
  run childFundsOnlyOneBudgetTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1))
    .then(DeliverChild(1,1)).then(Successor(1,1,1)).then(Close(1,2,true,1))
    .then(TrySuccessor(1,2)).expect(Safe and disk.runId==2)
  run childAppliedOnceTest = initWith(2).then(Claim(1)).then(Model(1,1,1)).then(PublishEffect)
    .then(DeliverChild(1,1)).then(ModelEnd(1,1,false,1)).then(Model(1,1,1)).then(PublishEffect)
    .then(ModelEnd(1,1,false,1)).then(Close(1,1,false,1)).then(TrySuccessor(1,1))
    .expect(Safe and g.applications.get(1)==1 and disk.runId==1)
  run childReopenDropsWakeTest = initWith(0).then(Claim(1)).then(Close(1,1,true,1))
    .then(DeliverChild(1,1)).then(Crash).then(Reopen(1)).then(Claim(1)).then(TrySuccessor(2,1))
    .expect(Safe and v.childReceipts==Set() and disk.controls.get(1).disposition=="pending")
  run childCannotRepeatUnknownTest = initUnknownClosed.then(DeliverChild(3,1)).then(TrySuccessor(1,1))
    .expect(Safe and disk.unresolved and disk.runId==1)
}

module lane_observation_epoch { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=true,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=true,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=true,CONTINUE_UNKNOWN=true,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }

module lane_bounded { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }

module lane_strict_observation_leak { import lane_protocol(SILENT_FENCE=false,LEAK_OBSERVATION_RIGHTS=true,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=true,CONTINUE_UNKNOWN=true,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }

module lane_silent_fence { import lane_protocol(SILENT_FENCE=true,LEAK_OBSERVATION_RIGHTS=false,OBSERVATION_BUMPS_EPOCH=false,CONTROL_IDS=Set(1,2,3),OBSERVATION_AS_MESSAGE=false,LATE_SUSPENSION_CLOSED=true,REQUIRE_RENEWAL=true,EARLY_ACK=false,NO_RECHECK=false,TRUST_STALE_OWNER=false,NO_FENCE=false,FOLLOW_BATCH=0,FRESH_BUDGET=false,CONTINUE_UNKNOWN=false,ALLOW_OLD_MESSAGE=false,REUSE_BUDGET_MESSAGE=false).* }
