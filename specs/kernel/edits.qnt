// D14 protocol linked to the packet-1 Rust candidate; not cut over to production.
// Atomic durable transactions/failed-store fencing are supplied by lane.qnt.
// This model owns edit/claim/mail/successor composition, not provider execution.
module edit_protocol {
  const EDIT_OWNED: bool
  const IGNORE_TARGET: bool
  const RESET_COUNTERS: bool
  const KEEP_ERASED: bool
  const DROP_MAIL_DEDUP: bool
  const DROP_PENDING_MAIL: bool
  const REPLAY_RETRY: bool
  const ACCEPT_LATE: bool
  const ACCEPT_LATE_TOOL: bool
  const WIDEN_AUTHORITY: bool
  const CUT_COMPACTED: bool
  const IGNORE_TAIL_GUARD: bool
  const KEEP_PENDING_USER: bool
  const TRUNCATE_PENDING: bool
  const DUPLICATE_PENDING_RETRY: bool
  const IGNORE_MAIL_BOUNDARY: bool
  const KEEP_UNKNOWN_TAIL: bool
  const KEEP_FROZEN: bool
  const KEEP_ANSWER_FROZEN: bool
  const KEEP_RETRACT_FROZEN: bool
  const USER_NO_STAMP: bool
  const REOPEN_OWNED: bool
  const REDACT_RETAINED_UNKNOWN: bool
  const EARLY_MAIL_CONTINUES: bool
  const CUT_BY_PROVIDER_ROLE: bool

  const STALE_ARCHIVE: bool
  const ARCHIVE_AS_ACTIVE: bool
  const DROP_PENDING_ARCHIVE: bool

  // Pending user input is stored as inactive data (J82), not appended to the
  // already-applied messages. The model bounds this queue to one prompt;
  // ordering and full replay metadata are Rust archive-property obligations.
  // The single user identity 401 cannot be admitted again after it is settled.
  // Distinct post-clear user input is a Rust trace obligation; 201 is the only
  // fresh modeled input once 401 is archived. Pending mail keeps its existing
  // transfer policy; J82 decides only the pending user prompt.
  // user=="erased" is a control disposition after Preserve: its prompt remains
  // in the archive. Only Clear records intentional byte removal in g.erased.
  type Branch = {messages:List[int],pending:List[int],summary:Set[int],host:Set[int],unknown:Set[int],cut:int}
  type Preservation = {expected:Branch,actual:Branch,activeAfter:Set[int]}
  type Ticket = {runId:int,owner:int,operation:int}
  type Stamp = {runId:int,epoch:int,control:int,event:int}
  type Counters = {runId:int,epoch:int,owner:int,control:int,event:int,operation:int}
  type Kernel = {runId:int,epoch:int,owner:int,owned:bool,control:int,event:int,operation:int,
    phase:str,active:Ticket,messages:List[int],summary:Set[int],frozen:Set[int],host:Set[int],
    mail:str,mailSequence:int,mailLate:bool,user:str,userSequence:int,userLate:bool,retry:int,unknownTail:bool,unknownAudit:bool,unknownPayload:Set[int],restricted:bool,
    cut:int,archives:List[Branch]}
  type Edit = {kind:str,supplied:Stamp,current:Stamp,owned:bool,phase:str,
    beforeMail:str,afterMail:str,mailSealed:bool,beforeUsers:Set[int],afterUsers:Set[int],unknownTail:bool,afterUnknownTail:bool,
    beforePrefix:List[int],afterPrefix:List[int],beforeUnknown:Set[int],afterUnknown:Set[int]}
  type Answer = {supplied:Ticket,current:Ticket,owned:bool,phase:str}
  type Counts = {before:Counters,after:Counters}
  type Query = {messages:Set[int],erased:Set[int],archived:Set[int]}
  type Ghost = {edits:List[Edit],counts:List[Counts],answers:List[Answer],
    starts:List[int],issued:List[Ticket],controls:List[int],erased:Set[int],queries:List[Query],mailApplications:int,
    hadUnknown:bool,userApplications:int,coalesced:List[{before:Kernel,after:Kernel}],
    reopens:List[bool],lateUnknown:List[bool],captured:Branch,archiveExpected:List[Branch],preserves:List[Preservation]}
  pure val NO_TICKET:Ticket = {runId:0,owner:0,operation:0}
  pure val OLD_TICKET:Ticket = {runId:1,owner:1,operation:1}
  // 1 = user; 2/3 = one complete call/result group; 4 = final answer.
  // 201 = one authenticated external-input message, not a tool group.
  // 503 = an untrusted provider lookalike, never an admitted input.
  // 301 = arguments/reason payload of a previously unknown external operation.
  pure val INITIAL:Kernel = {runId:1,epoch:1,owner:1,owned:false,control:1,event:3,operation:1,
    phase:"closed",active:NO_TICKET,messages:[-1,-2,1,2,3,4],summary:Set(),frozen:Set(),host:Set(-1,-2,1,2,3,4),
    mail:"absent",mailSequence:0,mailLate:false,user:"absent",userSequence:0,userLate:false,retry:0,unknownTail:false,unknownAudit:false,unknownPayload:Set(),restricted:true,
    cut:0,archives:[]}
  pure def stamp(s:Kernel):Stamp = {runId:s.runId,epoch:s.epoch,control:s.control,event:s.event}
  pure def counters(s:Kernel):Counters = {runId:s.runId,epoch:s.epoch,owner:s.owner,
    control:s.control,event:s.event,operation:s.operation}
  pure def ints(xs:List[int]):Set[int] = xs.indices().map(i=>xs[i])
  pure def tickets(xs:List[Ticket]):Set[Ticket] = xs.indices().map(i=>xs[i])
  pure def activePayload(s:Kernel):Set[int] = ints(s.messages).union(s.summary).union(s.frozen)
    .union(s.host).union(s.unknownPayload).union(if(Set("pending","applied").contains(s.mail)) Set(201) else Set())
    .union(if(Set("pending","applied").contains(s.user)) Set(401) else Set())
  // Host record 701 links the pending observation 201 to this branch. Hosts
  // with no link (including chat) request exactly the old preservation policy.
  pure def namedObservations(s:Kernel):Set[int] =
    if(s.mail=="pending" and s.host.contains(701)) Set(201) else Set()
  pure def pendingArchive(s:Kernel):List[int] = {
    val user = s.user=="pending" and not(DROP_PENDING_ARCHIVE)
    if(namedObservations(s).contains(201))
      (if(not(user)) [201] else if(s.userSequence<s.mailSequence) [401,201] else [201,401])
    else if(user) [401] else []
  }
  pure def branch(s:Kernel):Branch = {messages:s.messages,pending:pendingArchive(s),summary:s.summary,host:s.host,unknown:s.unknownPayload,cut:s.cut}
  pure def branchPayload(b:Branch):Set[int] = ints(b.messages).union(ints(b.pending)).union(b.summary).union(b.host).union(b.unknown)
  pure def archivePayload(s:Kernel):Set[int] = s.archives.foldl(Set(),(out,b)=>out.union(branchPayload(b)))
  pure def archivedInputIds(s:Kernel):Set[int] = s.archives.foldl(Set(),(out,b)=>out.union(ints(b.messages)).union(ints(b.pending)).union(b.summary))
  pure def payload(s:Kernel):Set[int] = activePayload(s).union(archivePayload(s))
  pure def users(s:Kernel):Set[int] = ints(s.messages).intersect(Set(-1,1,401))
  // Trusted input provenance is independent of the provider's user role.
  // 501 is a compaction replay row; 502 is an assistant tool-image attachment.
  // Both are provider-user rows, but neither was a real imported user turn.
  pure def trustedCut(s:Kernel):int = s.messages.indices().fold(0,(cut,i)=>
    if(Set(-1,1,201,401).contains(s.messages[i]) and i+1>cut) i+1 else cut)
  pure def inputCut(s:Kernel):int = if(CUT_BY_PROVIDER_ROLE)
    s.messages.indices().fold(0,(cut,i)=>
      if(Set(-1,1,201,401,501,502,503).contains(s.messages[i]) and i+1>cut) i+1 else cut)
    else if(IGNORE_MAIL_BOUNDARY) s.messages.indices().fold(0,(cut,i)=>
      if(Set(-1,1,401).contains(s.messages[i]) and i+1>cut) i+1 else cut)
    else trustedCut(s)
  pure def retryPending(s:Kernel):bool = s.retry!=0 or s.user=="pending"
  pure def lateInput(s:Kernel):bool = (s.user=="pending" and s.userLate) or (s.mail=="pending" and s.mailLate)
  pure def canContinue(s:Kernel):bool = not(s.unknownTail) or lateInput(s) or (EARLY_MAIL_CONTINUES and s.mail=="pending")
  pure def retainedMail(s:Kernel):Set[int] = if(s.mail=="pending") Set(201) else Set()
  pure def mayEdit(s:Kernel):bool = s.phase=="closed" and (not(s.owned) or EDIT_OWNED)
  pure def matchesTarget(s:Kernel,target:Stamp):bool = IGNORE_TARGET or stamp(s)==target
  pure def changed(s:Kernel):Kernel = s.with("epoch",s.epoch+1).with("event",s.event+1)
  var alive:bool
  var k:Kernel
  var g:Ghost
  // Client observations are independent of the current server image.
  var seen:Set[Stamp]

  pure val MAIL_APPLIED:Kernel = INITIAL.with("runId",2).with("epoch",2).with("owner",2)
    .with("control",2).with("event",7).with("operation",2).with("mail","applied").with("mailSequence",2).with("mailLate",true)
    .with("messages",INITIAL.messages.concat([201,102]))
  pure val MAIL_ONLY:Kernel = MAIL_APPLIED.with("epoch",3).with("event",8)
    .with("messages",[201,102]).with("host",Set())
  pure val MID_REPLY_MAIL:Kernel = INITIAL.with("runId",2).with("epoch",3).with("owner",2)
    .with("control",3).with("event",10).with("operation",3).with("mail","applied").with("mailSequence",3)
    .with("messages",[-1,-2,1,102,201,103]).with("host",Set(-1,-2,1))
  pure val RETRY_COMPLETED:Kernel = INITIAL.with("runId",2).with("epoch",3).with("owner",2)
    .with("control",2).with("event",7).with("operation",2).with("messages",[-1,-2,1,102]).with("host",Set(-1,-2,1))
  pure val USER_PENDING:Kernel = INITIAL.with("user","pending").with("userSequence",2)
    .with("userLate",true).with("control",2).with("event",4)
  pure val RETRY_PENDING:Kernel = INITIAL.with("messages",[-1,-2,1]).with("host",Set(-1,-2,1))
    .with("retry",2).with("control",2).with("event",4).with("epoch",2)
  pure val FINISH_OWNED:Kernel = MAIL_APPLIED.with("owned",true)
  pure val IMPORTED:Kernel = INITIAL.with("runId",0).with("epoch",0).with("owner",0)
    .with("operation",0).with("control",0).with("event",0)
  action initFrom(initial:Kernel,issued:List[Ticket],controls:List[int],starts:List[int]):bool = all {
    alive'=true,k'=initial,seen'=Set(stamp(initial)),
    g'={edits:[],counts:[],answers:[],starts:starts,issued:issued,controls:controls,erased:Set(),queries:[],
      mailApplications:if(initial.mail=="applied") 1 else 0,hadUnknown:initial.unknownAudit,
      userApplications:if(initial.user=="applied") 1 else 0,coalesced:[],reopens:[],lateUnknown:[],captured:branch(initial),archiveExpected:initial.archives,preserves:[]}}
  action initWith(unknown:bool,cut:int):bool = initFrom(
    INITIAL.with("unknownTail",unknown).with("unknownAudit",unknown)
      .with("unknownPayload",if(unknown) Set(301) else Set())
      .with("cut",cut).with("summary",ints(INITIAL.messages.slice(0,cut))),[OLD_TICKET],[1],[])
  action init = initWith(false,0)
  action initUnknown = initWith(true,0)
  action initCompacted = initWith(false,5)
  action initSafeCompacted = initWith(false,2)
  action initImported = initFrom(IMPORTED,[],[],[])
  action initImportedAttachments = initFrom(IMPORTED
    .with("messages",[501,-1,-2,1,2,3,502,4])
    .with("host",Set(501,-1,-2,1,2,3,502,4)),[],[],[])
  action initReplayOnly = initFrom(IMPORTED.with("messages",[501,4])
    .with("host",Set(501,4)),[],[],[])
  action initUnknownPendingMail = initFrom(INITIAL.with("unknownTail",true).with("unknownAudit",true).with("unknownPayload",Set(301))
    .with("mail","pending").with("mailSequence",2).with("control",2).with("event",4),[OLD_TICKET],[1,2],[])
  action initPendingUser = initFrom(USER_PENDING,[OLD_TICKET],[1,2],[])
  action initPendingRetry = initFrom(RETRY_PENDING,[OLD_TICKET],[1,2],[])
  action initConsumedMail = initFrom(MAIL_APPLIED,[OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[])
  action initMailOnly = initFrom(MAIL_ONLY,[OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[])
  action initMidReplyMail = initFrom(MID_REPLY_MAIL,[OLD_TICKET,{runId:2,owner:2,operation:2},{runId:2,owner:2,operation:3}],[1,2,3],[2])
  action initMailUnknown = initFrom(MAIL_APPLIED.with("unknownTail",true).with("unknownAudit",true)
    .with("unknownPayload",Set(301)),[OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[])
  action initMailRetainedUnknown = initFrom(MAIL_APPLIED.with("unknownAudit",true)
    .with("unknownPayload",Set(301)),[OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[])
  action initMailLookalike = initFrom(MAIL_APPLIED.with("messages",MAIL_APPLIED.messages.append(503)),
    [OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[])
  action initAfterRetry = initFrom(RETRY_COMPLETED,[OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[2])
  // A schema-valid at-rest image can contain a saved request. Normal release
  // also clears it; the pure edit still must erase every accepted payload field.
  action initFrozen = initFrom(INITIAL.with("frozen",ints(INITIAL.messages)),[OLD_TICKET],[1],[])
  action initBeforeAnswer = initFrom(INITIAL.with("phase","model").with("owned",true)
    .with("active",OLD_TICKET).with("messages",[-1,-2,1]).with("frozen",Set(-1,-2,1)),[OLD_TICKET],[1],[])
  action initRetainedUnknown = initFrom(INITIAL.with("unknownAudit",true).with("unknownPayload",Set(301)),[OLD_TICKET],[1],[])
  action initClosedOwned = initFrom(FINISH_OWNED,[OLD_TICKET,{runId:2,owner:2,operation:2}],[1,2],[])
  pure val PRESERVED:Kernel = changed(INITIAL).with("messages",[]).with("host",Set())
    .with("archives",[branch(INITIAL)])
  action initPreserved = initFrom(PRESERVED,[OLD_TICKET],[1],[])
  action initMetadataOnly = initFrom(INITIAL.with("messages",[]).with("host",Set(601)),[OLD_TICKET],[1],[])
  action initEmpty = initFrom(INITIAL.with("messages",[]).with("host",Set()),[OLD_TICKET],[1],[])
  pure val EMPTY_PENDING:Kernel = USER_PENDING.with("messages",[]).with("host",Set())
  pure val PRESERVED_PENDING:Kernel = changed(EMPTY_PENDING).with("user","erased").with("userLate",false)
    .with("archives",[branch(EMPTY_PENDING)])
  action initPendingOnly = initFrom(EMPTY_PENDING,[OLD_TICKET],[1,2],[])
  action initPreservedPending = initFrom(PRESERVED_PENDING,[OLD_TICKET],[1,2],[])
  action CaptureArchive = all {alive,alive'=alive,k'=k,seen'=seen,g'=g.with("captured",branch(k))}
  action Observe = all {alive,alive'=alive,seen'=seen.union(Set(stamp(k))),k'=k,g'=g}

  // An accepted edit is one transaction, including host seed rebasing and
  // payload scrubbing. No intermediate "pending edit" exists.
  action edit(candidate:Kernel,target:Stamp,kind:str,erased:Set[int]):bool = all {alive,alive'=alive,
    seen.contains(target),mayEdit(k),matchesTarget(k,target),
    k'=candidate,seen'=seen,
    g'=g.with("edits",g.edits.append({kind:kind,supplied:target,current:stamp(k),owned:k.owned,
      phase:k.phase,beforeMail:k.mail,afterMail:candidate.mail,mailSealed:kind=="preserve" and namedObservations(k).contains(201),beforeUsers:users(k),afterUsers:users(candidate),
      unknownTail:k.unknownTail,afterUnknownTail:candidate.unknownTail,
      beforePrefix:k.messages.slice(0,trustedCut(k)),afterPrefix:candidate.messages,
      beforeUnknown:k.unknownPayload,afterUnknown:candidate.unknownPayload}))
      .with("counts",g.counts.append({before:counters(k),after:counters(candidate)}))
      .with("archiveExpected",if(kind=="clear") [] else if(kind=="preserve" and branchPayload(branch(k)).size()>0)
        g.archiveExpected.append(branch(k)) else g.archiveExpected)
      .with("preserves",if(kind=="preserve" and branchPayload(branch(k)).size()>0)
        g.preserves.append({expected:branch(k),actual:candidate.archives[candidate.archives.length()-1],activeAfter:branchPayload(branch(candidate))}) else g.preserves)
      .with("erased",g.erased.union(erased))
      .with("controls",if(kind=="retract") g.controls.append(candidate.control) else g.controls)
  }
  action Clear(target:Stamp):bool = {
    val mail=if(DROP_PENDING_MAIL or (DROP_MAIL_DEDUP and k.mail=="applied")) "absent"
      else if(k.mail=="applied") "erased" else k.mail
    val clean=k.with("archives",[]).with("messages",[]).with("summary",Set()).with("frozen",if(KEEP_FROZEN) k.frozen else Set())
      .with("host",if(KEEP_ERASED) k.host else Set()).with("unknownPayload",Set())
      .with("mail",mail).with("mailLate",if(mail=="pending") k.mailLate else false).with("user",if(KEEP_PENDING_USER and k.user=="pending") k.user else if(k.user=="absent") "absent" else "erased")
      .with("userLate",false).with("retry",0).with("unknownTail",if(KEEP_UNKNOWN_TAIL) k.unknownTail else false).with("cut",0)
      .with("restricted",if(WIDEN_AUTHORITY) false else k.restricted)
    val candidate=if(RESET_COUNTERS) changed(clean).with("runId",1).with("owner",0)
      .with("operation",0).with("control",0).with("event",0).with("epoch",0) else changed(clean)
    all {payload(k).exclude(retainedMail(k)).size()>0 or k.retry!=0,
      edit(candidate,target,"clear",payload(k).exclude(retainedMail(k)))}
  }
  // Archive preparation observes the current image inside the edit transaction.
  // CaptureArchive represents an earlier caller read, used only by the fault.
  action PreserveNamed(target:Stamp,named:Set[int]):bool = {
    val mail=if(DROP_PENDING_MAIL or (DROP_MAIL_DEDUP and k.mail=="applied")) "absent"
      else if(k.mail=="applied" or named.contains(201)) "erased" else k.mail
    val sealed=if(STALE_ARCHIVE) g.captured else branch(k)
    val archives=if(branchPayload(branch(k)).size()>0) k.archives.append(sealed) else k.archives
    val clean=k.with("archives",archives).with("messages",[]).with("summary",Set()).with("frozen",if(KEEP_FROZEN) k.frozen else Set())
      .with("host",Set()).with("unknownPayload",Set())
      .with("mail",mail).with("mailLate",if(mail=="pending") k.mailLate else false).with("user",if(KEEP_PENDING_USER and k.user=="pending") k.user else if(k.user=="absent") "absent" else "erased")
      .with("userLate",false).with("retry",0).with("unknownTail",if(KEEP_UNKNOWN_TAIL) k.unknownTail else false).with("cut",0)
      .with("restricted",if(WIDEN_AUTHORITY) false else k.restricted)
    val candidate=if(RESET_COUNTERS) changed(clean).with("runId",1).with("owner",0)
      .with("operation",0).with("control",0).with("event",0).with("epoch",0) else changed(clean)
    all {named==namedObservations(k),branchPayload(branch(k)).size()==0 or k.archives.length()<2,
      activePayload(k).exclude(retainedMail(k).exclude(named)).size()>0 or k.retry!=0,
      edit(candidate,target,"preserve",Set())}
  }
  action Preserve(target:Stamp):bool = PreserveNamed(target,namedObservations(k))
  action EmptyPreserve(target:Stamp):bool = all {alive,alive'=alive,seen.contains(target),mayEdit(k),
    activePayload(k).exclude(retainedMail(k).exclude(namedObservations(k))).size()==0,k.retry==0,k'=k,g'=g,seen'=seen}
  // Imported history is represented by INITIAL too: no assumption that a
  // kernel ModelResult event exists is used to identify the last input boundary.
  // A cut inside the removed suffix is invalid. The chat planner preserves
  // the last classified input message, so its summaries satisfy this boundary.
  action RetractTail(target:Stamp):bool = {
    val keep=k.messages.slice(0,inputCut(k))
    val erased=ints(k.messages).exclude(ints(keep))
    val candidate=changed(k).with("messages",keep).with("host",ints(keep)).with("frozen",if(KEEP_RETRACT_FROZEN) k.frozen else Set())
      .with("unknownPayload",if(REDACT_RETAINED_UNKNOWN) Set() else k.unknownPayload).with("mail",if(k.mail=="applied" and erased.contains(201)) "erased" else k.mail).with("mailLate",if(k.mail=="applied" and erased.contains(201)) false else k.mailLate)
      .with("retry",k.control+1).with("control",k.control+1)
    all {inputCut(k)>0,(IGNORE_TAIL_GUARD or not(k.unknownTail)),
      k.cut<=keep.length() or CUT_COMPACTED,
      edit(candidate,target,"retract",erased)}
  }
  // Coalesce pending user/retry work without trimming the preceding answer or
  // adding another control. Pending mail alone does not supply user retry intent.
  action RetractPending(target:Stamp):bool = {
    val trimmed=if(TRUNCATE_PENDING) k.with("messages",k.messages.slice(0,inputCut(k))) else k
    val candidate=if(DUPLICATE_PENDING_RETRY) trimmed.with("retry",k.control+1).with("control",k.control+1) else trimmed
    all {alive,alive'=alive,seen.contains(target),mayEdit(k),matchesTarget(k,target),canContinue(k),
      k'=candidate,seen'=seen,g'=g.with("coalesced",g.coalesced.append({before:k,after:candidate}))}
  }
  action Retract(target:Stamp):bool = if(retryPending(k)) RetractPending(target) else RetractTail(target)
  action RefusedNoInputRetract(target:Stamp):bool = all {alive,alive'=alive,
    seen.contains(target),mayEdit(k),matchesTarget(k,target),not(retryPending(k)),inputCut(k)==0,
    k'=k,g'=g,seen'=seen}
  // Empty Clear is semantically unchanged, including a lost reply replay.
  action EmptyClear(target:Stamp):bool = all {alive,alive'=alive,seen.contains(target),mayEdit(k),
    payload(k).exclude(retainedMail(k)).size()==0,k.retry==0,k'=k,g'=g,seen'=seen}
  action RefusedEdit(target:Stamp):bool = all {alive,alive'=alive,seen.contains(target),
    not(mayEdit(k)) or not(matchesTarget(k,target)),k'=k,g'=g,seen'=seen}

  // Stable mailbox ID: consumed payload can be erased, its disposition cannot.
  action MailAdmit = {
    val candidate=if(k.mail=="absent") k.with("mail","pending").with("mailSequence",k.control+1).with("mailLate",k.phase=="closed").with("control",k.control+1)
      .with("event",k.event+1) else k
    all {alive,alive'=alive,k'=candidate,seen'=seen,g'=g.with("counts",g.counts.append({before:counters(k),after:counters(candidate)}))
      .with("controls",if(k.mail=="absent") g.controls.append(candidate.control) else g.controls)}
  }
  // One additional user control, independent of the imported user history.
  // Duplicate identity after erasure returns the old disposition, not new work.
  action UserAdmit = {
    val candidate=if(k.user=="absent") k.with("user","pending").with("userSequence",k.control+1)
      .with("userLate",true).with("control",if(USER_NO_STAMP) k.control else k.control+1)
      .with("event",if(USER_NO_STAMP) k.event else k.event+1) else k
    all {alive,alive'=alive,k.phase=="closed",k'=candidate,seen'=seen,
      g'=g.with("counts",g.counts.append({before:counters(k),after:counters(candidate)}))
        .with("controls",if(k.user=="absent") g.controls.append(candidate.control) else g.controls)}
  }
  action Claim = {
    val candidate=k.with("owned",true).with("owner",k.owner+1)
    all {alive,alive'=alive,not(k.owned),k.owner<5,k'=candidate,seen'=seen,
      g'=g.with("counts",g.counts.append({before:counters(k),after:counters(candidate)}))}
  }
  action Release = all {alive,alive'=alive,k.owned,k.phase=="closed",k'=k.with("owned",false),g'=g,seen'=seen}
  action Successor = {
    val retry=k.retry
    val candidate=k.with("phase","ready").with("runId",k.runId+1).with("epoch",k.epoch+1)
      .with("retry",if(REPLAY_RETRY) retry else 0).with("unknownTail",false)
    all {alive,alive'=alive,k.owned,k.phase=="closed",k.runId<4,canContinue(k),retry!=0 or k.mail=="pending" or k.user=="pending",
      k'=candidate,seen'=seen,g'=g.with("starts",if(retry!=0) g.starts.append(retry) else g.starts)
        .with("lateUnknown",g.lateUnknown.append(not(k.unknownTail) or lateInput(k)))
        .with("counts",g.counts.append({before:counters(k),after:counters(candidate)}))}
  }
  // Application and model intent share a real transaction. This is not a
  // display-only user row and does not implement restart closure by fake I/O.
  action ModelIntent = {
    val pending=if(k.mail=="pending" and k.user=="pending") {
      if(k.mailSequence<k.userSequence) [201,401] else [401,201]
    } else if(k.mail=="pending") [201] else if(k.user=="pending") [401] else []
    val messages=k.messages.concat(pending)
    val ticket={runId:k.runId,owner:k.owner,operation:k.operation+1}
    val context=ints(messages).union(k.summary).union(if(ARCHIVE_AS_ACTIVE) archivedInputIds(k) else Set())
    val candidate=k.with("phase","model").with("active",ticket).with("operation",ticket.operation)
      .with("messages",messages).with("mail",if(k.mail=="pending") "applied" else k.mail)
      .with("user",if(k.user=="pending") "applied" else k.user)
      .with("frozen",context).with("event",k.event+1)
    all {alive,alive'=alive,k.owned,(k.phase=="ready" or (k.phase=="finishing" and k.mail=="pending")),k.operation<5,k'=candidate,seen'=seen,
      g'=g.with("issued",g.issued.append(ticket))
        .with("queries",g.queries.append({messages:context,erased:g.erased,archived:archivedInputIds(k)}))
        .with("mailApplications",g.mailApplications+(if(k.mail=="pending") 1 else 0))
        .with("userApplications",g.userApplications+(if(k.user=="pending") 1 else 0))
        .with("counts",g.counts.append({before:counters(k),after:counters(candidate)}))}
  }
  action ModelAnswer(ticket:Ticket):bool = {
    val accepted=ACCEPT_LATE or (k.owned and k.phase=="model" and k.active==ticket)
    val candidate=if(accepted) k.with("messages",k.messages.append(100+ticket.operation))
      .with("phase","finishing").with("active",NO_TICKET).with("frozen",if(KEEP_ANSWER_FROZEN) k.frozen else Set())
      .with("event",k.event+1) else k
    all {alive,alive'=alive,tickets(g.issued).contains(ticket),k'=candidate,seen'=seen,
      g'=if(accepted) g.with("answers",g.answers.append({supplied:ticket,current:k.active,
        owned:k.owned,phase:k.phase}))
        .with("counts",g.counts.append({before:counters(k),after:counters(candidate)})) else g}
  }
  // A detached external operation may complete after Stop/Clear. Its unknown
  // audit is not an active tool record; the late result must change nothing.
  action LateToolAnswer = all {alive,alive'=alive,g.hadUnknown,
    k'=if(ACCEPT_LATE_TOOL) k.with("unknownAudit",false) else k,g'=g,seen'=seen}
  action Close = all {alive,alive'=alive,k.owned,k.phase=="finishing",k.mail!="pending",
    k'=k.with("phase","closed").with("event",k.event+1),g'=g,seen'=seen}
  action Idle = all {alive,alive'=alive,k'=k,g'=g,seen'=seen}
  // The mailbox may still have an unacknowledged row when the durable edit
  // survived and this process disappeared. Active-run recovery belongs to lane.
  action Crash = all {alive,k.phase=="closed",alive'=false,k'=k,g'=g,seen'=seen}
  action Reopen = {
    val recovered=k.with("owned",if(REOPEN_OWNED) k.owned else false).with("frozen",Set())
    all {not(alive),alive'=true,k'=recovered,g'=g.with("reopens",g.reopens.append(recovered.owned)),seen'=seen}
  }
  action step = {
    nondet target=seen.oneOf()
    nondet ticket=tickets(g.issued).union(Set(OLD_TICKET)).oneOf()
    any {Observe,CaptureArchive,Preserve(target),EmptyPreserve(target),Clear(target),Retract(target),EmptyClear(target),RefusedEdit(target),MailAdmit,UserAdmit,
      Claim,Release,Successor,ModelIntent,ModelAnswer(ticket),LateToolAnswer,Close,Crash,Reopen,Idle}
  }

  // The edit trace isolates closed-lane admission. Active-run mail scheduling
  // is linked separately by the lane/effects/delivery traces; this projection
  // treats Finishing as a close boundary and does not abstract another model
  // round in the same run as a Close.
  action TraceMailAdmit = all {k.phase=="closed",MailAdmit}
  action traceStep = {
    nondet target=seen.oneOf()
    nondet ticket=tickets(g.issued).union(Set(OLD_TICKET)).oneOf()
    any {Observe,CaptureArchive,Preserve(target),EmptyPreserve(target),Clear(target),Retract(target),EmptyClear(target),RefusedEdit(target),TraceMailAdmit,UserAdmit,
      Claim,Release,Successor,ModelIntent,ModelAnswer(ticket),LateToolAnswer,Close,Crash,Reopen,Idle}
  }

  val EditsAtRest = g.edits.indices().forall(i=>not(g.edits[i].owned) and g.edits[i].phase=="closed")
  val EditsMatchSnapshot = g.edits.indices().forall(i=>g.edits[i].supplied==g.edits[i].current)
  val NoErasedPayload = payload(k).intersect(g.erased).size()==0
  val NoErasedContext = g.queries.indices().forall(i=>g.queries[i].messages.intersect(g.queries[i].erased).size()==0)
  val MonotonicCounters = g.counts.indices().forall(i=>{
    val pair=g.counts[i]
    pair.after.runId>=pair.before.runId and pair.after.epoch>=pair.before.epoch
      and pair.after.owner>=pair.before.owner and pair.after.control>=pair.before.control
      and pair.after.event>=pair.before.event and pair.after.operation>=pair.before.operation})
  val UniqueOperations = tickets(g.issued).size()==g.issued.length()
  val NoLateAnswer = g.answers.indices().forall(i=>{
    val answer=g.answers[i]
    answer.owned and answer.phase=="model" and answer.supplied==answer.current})
  val UniqueControls = ints(g.controls).size()==g.controls.length()
  val RetryOnce = ints(g.starts).size()==g.starts.length()
  val PendingRetractUnchanged = g.coalesced.indices().forall(i=>g.coalesced[i].before==g.coalesced[i].after)
  val ClearRemovesTailBlock = g.edits.indices().forall(i=>not(Set("clear","preserve").contains(g.edits[i].kind)) or not(g.edits[i].afterUnknownTail))
  val AnswerClearsRequest = k.phase!="finishing" or k.frozen.size()==0
  val ReopenDropsOwnership = g.reopens.indices().forall(i=>not(g.reopens[i]))
  val UserOnce = g.userApplications<=1
  val MailOnce = g.mailApplications<=1
  val PendingMailSurvives = g.edits.indices().forall(i=>g.edits[i].beforeMail!="pending" or
    (if(g.edits[i].mailSealed) g.edits[i].afterMail=="erased" else g.edits[i].afterMail=="pending"))
  val UnknownStaysUnknown = not(g.hadUnknown) or k.unknownAudit
  val NoInventedUser = g.edits.indices().forall(i=>g.edits[i].kind!="retract" or g.edits[i].beforeUsers==g.edits[i].afterUsers)
  val RetractionHasInput = g.edits.indices().forall(i=>g.edits[i].kind!="retract" or
    (not(g.edits[i].unknownTail) and g.edits[i].beforePrefix.length()>0))
  val RetainedPrefixUnchanged = g.edits.indices().forall(i=>g.edits[i].kind!="retract" or
    (g.edits[i].beforePrefix==g.edits[i].afterPrefix and g.edits[i].beforeUnknown==g.edits[i].afterUnknown))
  val UnknownNeedsFreshInput = g.lateUnknown.indices().forall(i=>g.lateUnknown[i])
  val RestrictionsSurvive = k.restricted
  val PreservedExactly = g.preserves.indices().forall(i=>g.preserves[i].actual==g.preserves[i].expected)
  val PreserveEmptiesActive = g.preserves.indices().forall(i=>g.preserves[i].activeAfter.size()==0)
  val ArchiveSequence = k.archives==g.archiveExpected
  val NoArchivedContext = g.queries.indices().forall(i=>g.queries[i].messages.intersect(g.queries[i].archived).size()==0)
  // Independent of branch(): admitted input must remain in storage or have an
  // explicit erasure record. A shared omission in actual/expected archives
  // cannot make both sides of PreservedExactly hide a lost prompt.
  val InputConserved = (k.user=="absent" or payload(k).union(g.erased).contains(401))
    and (k.mail=="absent" or payload(k).union(g.erased).contains(201))
  val Safe = InputConserved and PreservedExactly and PreserveEmptiesActive and ArchiveSequence and NoArchivedContext and EditsAtRest and EditsMatchSnapshot and NoErasedPayload and NoErasedContext
    and MonotonicCounters and UniqueOperations and UniqueControls and NoLateAnswer and RetryOnce and MailOnce
    and PendingMailSurvives and UnknownStaysUnknown and NoInventedUser and RestrictionsSurvive and RetractionHasInput
    and PendingRetractUnchanged and ClearRemovesTailBlock and AnswerClearsRequest and UserOnce
    and ReopenDropsOwnership and RetainedPrefixUnchanged and UnknownNeedsFreshInput

  run preserveTest = init.then(Preserve(stamp(k)))
    .expect(Safe and k.archives==[branch(INITIAL)] and k.messages.length()==0)
  run repeatPreserveTest = init.then(Preserve(stamp(k))).then(EmptyPreserve(stamp(INITIAL)))
    .expect(Safe and k.archives==[branch(INITIAL)] and k.event==INITIAL.event+1)
  run preserveSeedTest = init.then(Preserve(stamp(k))).expect(k==PRESERVED)
  run emptyPreserveAddsNothingTest = initEmpty.then(EmptyPreserve(stamp(k))).then(EmptyPreserve(stamp(k)))
    .expect(Safe and k.archives.length()==0 and k.event==INITIAL.event)
  run metadataOnlyPreserveTest = initMetadataOnly.then(Preserve(stamp(k)))
    .expect(Safe and k.archives[0].host==Set(601) and k.messages.length()==0)
  run pendingUserPreservedTest = init.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .expect(Safe and archivePayload(k).contains(401) and k.user=="erased" and not(ints(k.messages).contains(401)))
  run pendingOnlyPreservedTest = initEmpty.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .expect(Safe and archivePayload(k).contains(401) and k.archives.length()==1 and k.user=="erased")
  action initRegistered = initFrom(INITIAL.with("host",Set(701)),[OLD_TICKET],[1],[])
  run linkedObservationArchivedOnceTest = initRegistered.then(MailAdmit).then(UserAdmit).then(Observe)
    .then(Preserve(stamp(k))).then(Crash).then(Reopen).then(MailAdmit)
    .expect(Safe and k.mail=="erased" and k.archives[0].pending==[201,401])
  run unnamedObservationSurvivesTest = init.then(MailAdmit).then(Observe).then(PreserveNamed(stamp(k),Set()))
    .expect(Safe and k.mail=="pending" and k.archives[0].pending==[])
  run unlinkedObservationCannotBeNamedTest = init.then(MailAdmit).then(Observe).then(PreserveNamed(stamp(k),Set(201))).fail()
  run missingObservationCannotBeNamedTest = initRegistered.then(PreserveNamed(stamp(k),Set(201))).fail()
  run wrongObservationCannotBeNamedTest = initRegistered.then(MailAdmit).then(Observe).then(PreserveNamed(stamp(k),Set(202))).fail()
  run pendingOnlySeedTest = initEmpty.then(UserAdmit).expect(k==EMPTY_PENDING)
  run preservedPendingSeedTest = initPendingOnly.then(Preserve(stamp(k))).expect(k==PRESERVED_PENDING)
  run pendingPreservationKeepsContextBoundaryTest = init.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .expect(Safe and k.archives[0].messages==INITIAL.messages and k.archives[0].pending==[401])
  run pendingPreservedReopenDedupTest = initEmpty.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .then(Crash).then(Reopen).then(UserAdmit)
    .expect(Safe and k.user=="erased" and k.archives[0].pending==[401] and k.userSequence==2)
  run pendingPreservedNoSuccessorTest = initEmpty.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .then(Crash).then(Reopen).then(UserAdmit).then(Claim).then(Successor).fail()
  run pendingPreservedExcludedFromContextTest = initEmpty.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .expect(Safe and k.frozen==Set(201) and k.archives[0].pending==[401])
  run preserveCompactedTest = initSafeCompacted.then(Preserve(stamp(k)))
    .expect(Safe and k.archives[0].summary==Set(-1,-2) and k.archives[0].cut==2)
  run preserveUnknownTest = initUnknown.then(Preserve(stamp(k))).then(LateToolAnswer)
    .expect(Safe and k.unknownAudit and k.archives[0].unknown==Set(301))
  run preserveReopenTest = init.then(Preserve(stamp(k))).then(Crash).then(Reopen)
    .expect(Safe and k.archives==[branch(INITIAL)] and not(k.owned))
  run eraseArchiveTest = initPreserved.then(Clear(stamp(k)))
    .expect(Safe and k.archives.length()==0 and payload(k).size()==0)
  run preservedContextExcludedTest = initPreserved.then(UserAdmit).then(Claim).then(Successor).then(ModelIntent)
    .expect(Safe and k.frozen==Set(401))
  run appliedMailPreservedTest = init.then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Preserve(stamp(k)))
    .expect(Safe and ints(k.archives[0].messages).contains(201) and k.archives[0].pending.length()==0 and k.mail=="erased")
  run appliedUserPreservedTest = init.then(UserAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Preserve(stamp(k)))
    .expect(Safe and ints(k.archives[0].messages).contains(401) and k.archives[0].pending.length()==0 and k.user=="erased")
  run preserveAfterStaleCaptureTest = init.then(CaptureArchive).then(Retract(stamp(k))).then(Observe).then(Preserve(stamp(k)))
    .expect(Safe and k.archives[0].messages==[-1,-2,1])
  run ownedPreserveRefusedTest = init.then(Claim).then(Preserve(stamp(k))).fail()
  run clearTest = init.then(Clear(stamp(INITIAL))).expect(Safe and k.messages.length()==0)
  run repeatClearTest = init.then(Clear(stamp(INITIAL))).then(EmptyClear(stamp(INITIAL)))
    .expect(Safe and k.messages.length()==0 and k.event==INITIAL.event+1)
  run staleClearAfterNewReplyTest = init.then(Clear(stamp(INITIAL))).then(MailAdmit)
    .then(Claim).then(Successor).then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release)
    .then(RefusedEdit(stamp(INITIAL))).expect(Safe and ints(k.messages).contains(201))
  run importedRetractTest = initImported.then(Retract(stamp(IMPORTED))).expect(Safe and k.messages==[-1,-2,1] and k.retry!=0)
  run importedAttachmentRetractTest = initImportedAttachments.then(Retract(stamp(k)))
    .expect(Safe and k.messages==[501,-1,-2,1] and k.retry!=0)
  run replayOnlyHasNoTurnTest = initReplayOnly.then(RefusedNoInputRetract(stamp(k)))
    .expect(Safe and inputCut(k)==0 and k.messages==[501,4] and k.retry==0)
  run safeCompactedRetractTest = initSafeCompacted.then(Retract(stamp(k)))
    .expect(Safe and k.cut==2 and k.summary==Set(-1,-2) and k.messages==[-1,-2,1])
  run ownerWinsTest = init.then(Claim).then(RefusedEdit(stamp(INITIAL))).expect(Safe and k.messages==INITIAL.messages)
  run staleEditTest = init.then(MailAdmit).then(RefusedEdit(stamp(INITIAL))).expect(Safe and k.mail=="pending")
  run lateModelTest = init.then(Clear(stamp(INITIAL))).then(ModelAnswer(OLD_TICKET)).expect(Safe and k.messages.length()==0)
  run pendingMailClearTest = init.then(MailAdmit).then(Observe).then(Clear(stamp(k)))
    .expect(Safe and k.messages.length()==0 and k.mail=="pending")
  run consumedMailSeedTest = init.then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).expect(k==MAIL_APPLIED)
  run retryCompletedSeedTest = init.then(Retract(stamp(INITIAL))).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).expect(k==RETRY_COMPLETED)
  run pendingUserSeedTest = init.then(UserAdmit).expect(k==USER_PENDING)
  run pendingRetrySeedTest = init.then(Retract(stamp(INITIAL))).expect(k==RETRY_PENDING)
  run closedOwnedSeedTest = init.then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).expect(k==FINISH_OWNED)
  run pendingUserClearTest = initPendingUser.then(Clear(stamp(k)))
    .expect(Safe and k.user=="erased" and not(payload(k).contains(401)))
    .then(UserAdmit).expect(Safe and k.user=="erased")
  run pendingUserRetractTest = initPendingUser.then(Retract(stamp(k))).expect(Safe and k==USER_PENDING)
  run pendingRetryRetractTest = initPendingRetry.then(Retract(stamp(k))).expect(Safe and k==RETRY_PENDING)
  run userStalesTargetTest = init.then(UserAdmit).then(RefusedEdit(stamp(INITIAL))).expect(Safe)
  run retryWithUserTest = initPendingRetry.then(UserAdmit).then(Claim).then(Successor).then(ModelIntent)
    .expect(Safe and g.starts==[2] and g.userApplications==1 and k.retry==0 and k.user=="applied")
    .then(ModelAnswer(k.active)).then(Close).then(Successor).fail()
  run doubleRegenerateTest = initAfterRetry.then(Retract(stamp(k))).then(Claim).then(Successor)
    .then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe)
    .then(Retract(stamp(k))).expect(Safe and k.retry!=0)
  run newUserAfterUnknownTest = initUnknown.then(UserAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Retract(stamp(k)))
    .expect(Safe and k.unknownAudit and k.unknownPayload==Set(301) and ints(k.messages).contains(401))
  run retainedUnknownTest = initRetainedUnknown.then(Retract(stamp(k)))
    .expect(Safe and k.unknownPayload==Set(301) and k.unknownAudit)
  run mailThenUserRetractionTest = init.then(MailAdmit).then(UserAdmit).then(Claim).then(Successor)
    .then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Retract(stamp(k)))
    .expect(Safe and k.mail=="applied" and ints(k.messages).contains(201) and ints(k.messages).contains(401))
  run userThenMailRetractionTest = init.then(UserAdmit).then(MailAdmit).then(Claim).then(Successor)
    .then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Retract(stamp(k)))
    .expect(Safe and k.mail=="applied" and k.messages==INITIAL.messages.concat([401,201]))
  run unknownFreshMailStartsTest = initUnknown.then(MailAdmit).then(Claim).then(Successor).expect(Safe and k.phase=="ready" and k.unknownAudit)
  run unknownOldMailCannotStartTest = initUnknownPendingMail.then(Claim).then(Successor).fail()
  run oldPendingUserCannotBypassUnknownTest = initFrom(USER_PENDING.with("unknownTail",true)
    .with("unknownAudit",true).with("unknownPayload",Set(301)).with("userLate",false),[OLD_TICKET],[1,2],[])
    .then(Retract(stamp(k))).fail()
  run unknownClearUnblocksMailTest = initUnknown.then(MailAdmit).then(Observe).then(Clear(stamp(k)))
    .then(Claim).then(Successor).then(ModelIntent).expect(Safe and k.unknownAudit and not(k.unknownTail))
  run frozenClearTest = initFrozen.then(Clear(stamp(k))).expect(Safe and k.frozen.size()==0)
  run frozenRetractTest = initFrozen.then(Retract(stamp(k))).expect(Safe and k.frozen.size()==0)
  run answerRequestTest = initBeforeAnswer.then(ModelAnswer(k.active)).expect(Safe and k.frozen.size()==0)
  run closedOwnedReopenEditTest = initClosedOwned.then(Crash).then(Reopen).then(Clear(stamp(k)))
    .expect(Safe and not(k.owned) and k.messages.length()==0)
  run consumedMailClearTest = init.then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Clear(stamp(k)))
    .then(Crash).then(Reopen).then(MailAdmit).expect(Safe and k.mail=="erased")
  run mailOnlyRetractTest = init.then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Retract(stamp(k)))
    .expect(Safe and k.messages==INITIAL.messages.concat([201]) and k.mail=="applied" and k.retry!=0)
  run mailOnlySeedTest = init.then(Clear(stamp(k))).then(MailAdmit).then(Claim).then(Successor)
    .then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release).expect(k==MAIL_ONLY)
  run mailWithoutPersonRetractTest = initMailOnly.then(Retract(stamp(k)))
    .expect(Safe and k.messages==[201] and users(k).size()==0 and k.retry!=0)
  run mailRetryTwiceTest = initConsumedMail.then(Retract(stamp(k))).then(Claim).then(Successor)
    .then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release).then(Observe).then(Retract(stamp(k)))
    .expect(Safe and k.messages==INITIAL.messages.concat([201]) and k.retry!=0 and g.mailApplications==1)
  run midReplyMailSeedTest = init.then(Retract(stamp(k))).then(Claim).then(Successor).then(ModelIntent)
    .then(ModelAnswer(k.active)).then(MailAdmit).then(ModelIntent).then(ModelAnswer(k.active))
    .then(Close).then(Release).expect(k==MID_REPLY_MAIL)
  run midReplyMailRetractTest = initMidReplyMail.then(Retract(stamp(k)))
    .expect(Safe and k.messages==[-1,-2,1,102,201] and k.mail=="applied" and k.retry!=0)
  run mailUnknownTailRetractTest = initMailUnknown.then(Retract(stamp(k))).fail()
  run mailRetainsOlderUnknownTest = initMailRetainedUnknown.then(Retract(stamp(k)))
    .expect(Safe and k.unknownAudit and k.unknownPayload==Set(301) and k.messages==INITIAL.messages.concat([201]))
  run mailLookalikeCannotBeInputTest = initMailLookalike.then(Retract(stamp(k)))
    .expect(Safe and k.messages==INITIAL.messages.concat([201]))
  run consumedMailRetryRestartTest = initConsumedMail.then(Retract(stamp(k))).then(Crash).then(Reopen)
    .then(MailAdmit).then(Claim).then(Successor).then(ModelIntent)
    .expect(Safe and g.mailApplications==1 and k.messages==INITIAL.messages.concat([201]))
  run retryOnceTest = init.then(Retract(stamp(INITIAL))).then(Claim).then(Successor)
    .then(ModelIntent).then(ModelAnswer(k.active)).then(Close).then(Release).then(Claim)
    .then(Successor).fail()
  run clearCancelsRetryTest = init.then(Retract(stamp(INITIAL))).then(Observe).then(Clear(stamp(k)))
    .then(Claim).then(Successor).fail()
  run unknownClearTest = initUnknown.then(Clear(stamp(k))).then(LateToolAnswer)
    .expect(Safe and k.unknownAudit and k.unknownPayload.size()==0)
  run unknownRetractTest = initUnknown.then(Retract(stamp(k))).fail()
  run compactedRetractTest = initCompacted.then(Retract(stamp(k))).fail()
}

module edits_fixed { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_edit_owned { import edit_protocol(EDIT_OWNED=true,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_ignore_target { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=true,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_reset_counters { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=true,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_keep_erased { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=true,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_drop_mail_dedup { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=true,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).*
  run counterexampleTest = initConsumedMail.then(Clear(stamp(k))).then(MailAdmit)
    .expect(not(NoErasedPayload))
}

module edits_drop_pending_mail { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=true,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_replay_retry { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=true,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_accept_late { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=true,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_accept_late_tool { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=true,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_widen_authority { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=true,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_cut_compacted { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=true,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_ignore_tail_guard { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=true,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_keep_pending_user { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=true,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_truncate_pending { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=true,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_duplicate_pending_retry { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=true,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_ignore_mail_boundary { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=true,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_keep_unknown_tail { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=true,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_keep_frozen { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=true,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_keep_answer_frozen { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=true,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_keep_retract_frozen { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=true,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_user_no_stamp { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=true,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_reopen_owned { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=true,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_redact_retained_unknown { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=true,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_early_mail_continues { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=true,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_cut_by_provider_role { import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=true,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).* }

module edits_stale_archive {
  import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=true,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).*
  run counterexampleTest = init.then(CaptureArchive).then(Retract(stamp(k))).then(Observe).then(Preserve(stamp(k))).expect(not(PreservedExactly))
}

module edits_archive_as_active {
  import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=true,DROP_PENDING_ARCHIVE=false).*
  run counterexampleTest = initPreserved.then(UserAdmit).then(Claim).then(Successor).then(ModelIntent).expect(not(NoArchivedContext))
}

module edits_drop_pending_archive {
  import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=true).*
  run counterexampleTest = init.then(UserAdmit).then(Observe).then(Preserve(stamp(k)))
    .expect(g.preserves.length()==1 and k.archives.length()==1 and PreservedExactly
      and ArchiveSequence and PreserveEmptiesActive and not(InputConserved))
  run pendingOnlyCounterexampleTest = initPendingOnly.then(Preserve(stamp(k)))
    .expect(not(InputConserved))
}

// Named trace actions expose the two durable admissions, branch edit and
// redelivery to host drivers. They use the same transitions as the owner proof.
module edits_registered_trace {
  import edit_protocol(EDIT_OWNED=false,IGNORE_TARGET=false,RESET_COUNTERS=false,KEEP_ERASED=false,DROP_MAIL_DEDUP=false,DROP_PENDING_MAIL=false,REPLAY_RETRY=false,ACCEPT_LATE=false,ACCEPT_LATE_TOOL=false,WIDEN_AUTHORITY=false,CUT_COMPACTED=false,IGNORE_TAIL_GUARD=false,KEEP_PENDING_USER=false,TRUNCATE_PENDING=false,DUPLICATE_PENDING_RETRY=false,IGNORE_MAIL_BOUNDARY=false,KEEP_UNKNOWN_TAIL=false,KEEP_FROZEN=false,KEEP_ANSWER_FROZEN=false,KEEP_RETRACT_FROZEN=false,USER_NO_STAMP=false,REOPEN_OWNED=false,REDACT_RETAINED_UNKNOWN=false,EARLY_MAIL_CONTINUES=false,CUT_BY_PROVIDER_ROLE=false,STALE_ARCHIVE=false,ARCHIVE_AS_ACTIVE=false,DROP_PENDING_ARCHIVE=false).*
  var taken: {tag: str, value: {argument: str}}
  action tagged(name) = taken' = {tag: name, value: {argument: ""}}
  run registeredReportTraceTest =
    all {initRegistered, tagged("initRegistered")}
    .then(all {MailAdmit, tagged("MailAdmit")})
    .then(all {UserAdmit, tagged("UserAdmit")})
    .then(all {Observe, tagged("Observe")})
    .then(all {Preserve(stamp(k)), tagged("Preserve")})
    .then(all {Crash, tagged("Crash")})
    .then(all {Reopen, tagged("Reopen")})
    .then(all {MailAdmit, tagged("MailAdmit")})
    .expect(Safe and k.mail=="erased" and k.archives[0].pending==[201,401])
}
