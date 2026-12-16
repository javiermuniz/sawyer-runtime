// Prefix projection, asynchronous preparation and bounded overflow recovery.
// Lane owns commit/owner fencing. Effects owns partial presentation and tools.
module context_protocol {
  import runtime_types.* from "./types"
  const ACCEPT_OLD:bool
  const CUT_UNREAD:bool
  const CUT_PAIR:bool
  const RENEW_OVERFLOW:bool
  const KEEP_FALLBACK:bool
  const ACCEPT_WRONG_RANGE:bool
  const DROP_CONTROL:bool
  const RENEW_PREPARATION:bool
  pure val PLAIN=1
  pure val CALL=2
  pure val RESULT=3
  pure val ASSISTANT=4
  pure val CONTROL=5
  pure val NEW_ANSWER=6
  pure val PINNED=7
  pure val SUMMARY=8
  pure val INITIAL=[PLAIN,CALL,RESULT,ASSISTANT]
  pure val NONE=0
  pure val COMPACTED=1
  pure val REQUEST_ONLY=2
  type View={cut:int,kind:int,summary:int,stamp:int}
  type Request={ticket:Ticket,length:int,frontier:int,overflow:bool,start:int,summary:int,finishing:bool}
  type Kernel={owner:int,operation:int,phase:str,active:Request,transcript:List[int],frontier:int,
    view:View,durable:View,prepared:bool,preparationsStarted:int,overflowUsed:int,needsOverflow:bool,
    accepted:bool,applied:bool,cancelled:bool,modelContext:List[int]}
  type Summary={ticket:Ticket,start:int,cut:int,summary:int}
  type Answer={supplied:Request,expected:Request,length:int}
  type Cut={before:int,after:int,frontier:int,transcript:List[int]}
  type Growth={before:List[int],after:List[int]}
  type Ghost={requests:Set[Request],answers:List[Answer],cuts:List[Cut],growth:List[Growth],
    contexts:List[List[int]],summaries:Set[Summary],overflowCounts:List[int],overflowCurrent:int,preparationCounts:List[int],preparationCurrent:int,fallbackExpired:bool}
  var k:Kernel
  var g:Ghost
  var persisted:Set[Summary]
  pure val EMPTY_REQUEST:Request={ticket:NO_TICKET,length:0,frontier:0,overflow:false,start:0,summary:0,finishing:false}
  pure val EMPTY_VIEW:View={cut:0,kind:NONE,summary:0,stamp:4}
  pure val INITIAL_KERNEL:Kernel={owner:1,operation:0,phase:"ready",active:EMPTY_REQUEST,
    transcript:INITIAL,frontier:3,view:EMPTY_VIEW,durable:EMPTY_VIEW,prepared:false,
    preparationsStarted:0,overflowUsed:0,needsOverflow:false,accepted:false,applied:false,cancelled:false,modelContext:[]}
  pure val HISTORY:Ghost={requests:Set(),answers:[],cuts:[],growth:[],contexts:[],summaries:Set(),overflowCounts:[],overflowCurrent:0,preparationCounts:[],preparationCurrent:0,fallbackExpired:false}
  action initWith(unread:bool):bool=all {
    k'=if(unread) INITIAL_KERNEL.with("transcript",[PLAIN,ASSISTANT,CALL,RESULT]).with("frontier",2) else INITIAL_KERNEL,
    g'=HISTORY,persisted'=Set()}
  action initRead=initWith(false)
  action initUnread=initWith(true)
  action init={nondet unread=Set(true,false).oneOf();initWith(unread)}
  def fresh:Ticket={owner:k.owner,runId:1,operation:k.operation+1}
  pure def safeCut(messages:List[int],cut:int):bool = if(cut<0 or cut>messages.length()) false else if(cut==messages.length()) true else messages[cut]!=RESULT
  pure def suffix(messages:List[int],cut:int):List[int] = messages.slice(cut,messages.length())
  pure def projected(s:Kernel):List[int] = [PINNED].concat(if(s.view.kind==COMPACTED) [SUMMARY] else []).concat(suffix(s.transcript,s.view.cut))
  action Admit=all {not(k.accepted),not(Set("closed","completed","failed","budget").contains(k.phase)),k'=k.with("accepted",true),g'=g,persisted'=persisted}
  action Cancel=all {not(k.cancelled),not(Set("closed","completed","failed","budget").contains(k.phase)),k'=k.with("cancelled",true),g'=g,persisted'=persisted}
  action Prepare={
    // Three total preparations: initial, one transient retry and one overflow.
    val exhausted=k.preparationsStarted>=3 or (k.needsOverflow and k.overflowUsed>=1)
    val messages=if(k.phase=="tools") k.transcript.append(RESULT) else k.transcript
    val base=k.with("transcript",messages)
    val history=if(k.phase=="tools") g.with("growth",g.growth.append({before:k.transcript,after:messages})) else g
    val request={ticket:fresh,length:messages.length(),frontier:k.frontier,overflow:k.needsOverflow,start:k.durable.cut,summary:k.durable.summary,finishing:k.phase=="finishing"}
    all {(Set("ready","tools").contains(k.phase) or (k.phase=="finishing" and k.accepted and not(k.applied))),not(k.cancelled),not(k.prepared),k.operation<5,
      k'=if(exhausted) base.with("phase","budget") else base.with("phase","preparing").with("active",request)
        .with("operation",k.operation+1).with("preparationsStarted",k.preparationsStarted+1).with("overflowUsed",k.overflowUsed+(if(k.needsOverflow) 1 else 0)),
      g'=if(exhausted) history else history.with("requests",g.requests.union(Set(request)))
        .with("preparationCounts",g.preparationCounts.append(g.preparationCurrent+1)).with("preparationCurrent",g.preparationCurrent+1)
        .with("overflowCounts",if(k.needsOverflow) g.overflowCounts.append(g.overflowCurrent+1) else g.overflowCounts)
        .with("overflowCurrent",g.overflowCurrent+(if(k.needsOverflow) 1 else 0)).with("fallbackExpired",false),persisted'=persisted}
  }
  action ContextAnswer(request:Request,cut:int,kind:int,summary:int,start:int):bool={
    val current=k.phase=="preparing" and (ACCEPT_OLD or (request==k.active and request.ticket.owner==k.owner and request.length==k.transcript.length()))
    val allowed=cut>=k.view.cut and cut<=k.transcript.length() and (CUT_UNREAD or cut<=k.frontier)
      and (CUT_PAIR or safeCut(k.transcript,cut)) and (kind!=NONE or cut==k.view.cut)
      and (kind!=COMPACTED or (start>=0 and start<=cut and (ACCEPT_WRONG_RANGE or start==k.active.start)))
    val view=if(kind==NONE) k.view.with("stamp",k.transcript.length()) else {cut:cut,kind:kind,summary:if(kind==COMPACTED) summary else 0,stamp:k.transcript.length()}
    all {g.requests.contains(request),
      k'=if(current and allowed) k.with("phase",if(k.active.finishing) "finishing" else "ready").with("active",EMPTY_REQUEST).with("view",view)
        .with("durable",if(kind==COMPACTED) view else k.durable).with("prepared",true).with("needsOverflow",false) else k,
      g'=if(current and allowed) g.with("answers",g.answers.append({supplied:request,expected:k.active,length:k.transcript.length()}))
        .with("cuts",g.cuts.append({before:k.view.cut,after:cut,frontier:k.frontier,transcript:k.transcript}))
        .with("summaries",if(kind==COMPACTED) g.summaries.union(Set({ticket:request.ticket,start:start,cut:cut,summary:summary})) else g.summaries)
        .with("fallbackExpired",false) else g,persisted'=persisted}
  }
  // The host explicitly selects a fatal error or use of the durable view.
  // A cancel closes at the ordinary next boundary, never via a fake summary.
  action PreparationFailure(request:Request,continueOnFailure:bool):bool={
    val current=k.phase=="preparing" and (ACCEPT_OLD or (request==k.active and request.ticket.owner==k.owner and request.length==k.transcript.length()))
    all {g.requests.contains(request),
      k'=if(current) k.with("phase",if(k.cancelled or continueOnFailure) (if(k.active.finishing) "finishing" else "ready") else "failed")
        .with("active",EMPTY_REQUEST).with("view",k.durable).with("prepared",continueOnFailure and not(k.cancelled)).with("needsOverflow",false) else k,
      g'=if(current) g.with("answers",g.answers.append({supplied:request,expected:k.active,length:k.transcript.length()})).with("fallbackExpired",true) else g,
      persisted'=persisted}
  }
  action Model={
    val addControl=k.accepted and not(k.applied)
    val messages=if(addControl and not(DROP_CONTROL)) k.transcript.append(CONTROL) else k.transcript
    val context=projected(k).concat(if(addControl and not(DROP_CONTROL)) [CONTROL] else [])
    all {Set("ready","finishing").contains(k.phase),k.prepared,not(k.cancelled),k.operation<5,
      k'=k.with("phase","model").with("operation",k.operation+1).with("active",{ticket:fresh,length:messages.length(),frontier:0,overflow:false,start:0,summary:0,finishing:false})
        .with("transcript",messages).with("applied",k.accepted).with("modelContext",context)
        .with("view",if(KEEP_FALLBACK) k.view else k.durable),
      g'=g.with("contexts",g.contexts.append(context)).with("growth",g.growth.append({before:k.transcript,after:messages})).with("fallbackExpired",true),persisted'=persisted}
  }
  action ModelAnswer(withTools:bool):bool=all {k.phase=="model",k.transcript.length()<6,
    k'=k.with("phase",if(withTools) "tools" else "finishing").with("active",EMPTY_REQUEST).with("frontier",k.transcript.length()).with("modelContext",[])
      .with("transcript",k.transcript.append(if(withTools) CALL else NEW_ANSWER)).with("prepared",false).with("overflowUsed",0).with("preparationsStarted",0)
      .with("view",if(KEEP_FALLBACK) k.view else k.durable),
    g'=g.with("overflowCurrent",0).with("preparationCurrent",0).with("fallbackExpired",true).with("growth",g.growth.append({before:k.transcript,after:k.transcript.append(if(withTools) CALL else NEW_ANSWER)})),persisted'=persisted}
  action Finish=all {k.phase=="finishing",not(k.cancelled),not(k.accepted) or k.applied,k'=k.with("phase","completed"),g'=g,persisted'=persisted}
  action Overflow=all {k.phase=="model",
    k'=k.with("phase","ready").with("active",EMPTY_REQUEST).with("prepared",false).with("needsOverflow",true).with("modelContext",[]).with("view",if(KEEP_FALLBACK) k.view else k.durable),
    g'=g.with("fallbackExpired",true),persisted'=persisted}
  action Crash=all {k.owner<4,
    k'=k.with("owner",k.owner+1).with("phase",if(k.phase=="model") "ready" else if(k.phase=="preparing") (if(k.active.finishing) "finishing" else "ready") else k.phase)
      .with("active",EMPTY_REQUEST).with("prepared",false).with("view",k.durable).with("modelContext",[])
      .with("overflowUsed",if(RENEW_OVERFLOW) 0 else k.overflowUsed)
      .with("preparationsStarted",if(RENEW_PREPARATION) 0 else k.preparationsStarted),
    g'=g.with("fallbackExpired",true),persisted'=persisted}
  action CloseCancelled=all {k.cancelled,Set("ready","finishing").contains(k.phase),k'=k.with("phase","closed"),g'=g,persisted'=persisted}
  // Imported host duty: persistence consumes the committed event, by its ID.
  action Persist(summary:Summary):bool=all {g.summaries.contains(summary),k'=k,g'=g,persisted'=persisted.union(Set(summary))}
  action Idle=all {k'=k,g'=g,persisted'=persisted}
  action step={
    nondet withTools=Set(true,false).oneOf()
    nondet request=g.requests.union(Set(EMPTY_REQUEST)).oneOf()
    nondet cut=0.to(7).oneOf()
    nondet start=0.to(7).oneOf()
    nondet continueOnFailure=Set(true,false).oneOf()
    nondet kind=Set(NONE,COMPACTED,REQUEST_ONLY).oneOf()
    nondet summary=Set(1,2).oneOf()
    nondet record=g.summaries.union(Set({ticket:NO_TICKET,start:0,cut:0,summary:0})).oneOf()
    any {Admit,Cancel,Prepare,ContextAnswer(request,cut,kind,summary,start),PreparationFailure(request,continueOnFailure),Model,ModelAnswer(withTools),Finish,Overflow,Crash,CloseCancelled,Persist(record),Idle}
  }
  val CurrentContextAnswer=g.answers.listAll(a=>a.supplied==a.expected and a.supplied.length==a.length)
  val ControlConservation=(not(k.accepted) or (not(k.applied) or (k.transcript.indices().filter(i=>k.transcript[i]==CONTROL).size()==1 and g.contexts.indices().exists(ci=>g.contexts[ci].indices().exists(mi=>g.contexts[ci][mi]==CONTROL)))))
    and (k.applied or not(k.transcript.listAny(t=>t==CONTROL)))
  val ProtectedFrontier=g.cuts.listAll(c=>c.after<=c.frontier)
  val CompleteToolGroups=g.cuts.listAll(c=>safeCut(c.transcript,c.after))
  val MonotoneCuts=g.cuts.listAll(c=>c.after>=c.before)
  val TranscriptAppendOnly=g.growth.listAll(c=>c.after.slice(0,c.before.length())==c.before)
  // Only an accepted model answer begins a new logical round, never a crash.
  val OverflowBound=g.overflowCounts.listAll(n=>n<=1)
  val PreparationBound=g.preparationCounts.listAll(n=>n<=3)
  val FallbackExpires=not(g.fallbackExpired) or k.view.kind!=REQUEST_ONLY
  val NoSummaryGap=0.to(k.durable.cut-1).forall(i=>g.summaries.exists(s=>s.start<=i and i<s.cut))
  val PersistedSummaryCommitted=persisted.forall(s=>g.summaries.contains(s))
  val Safe=CurrentContextAnswer and ControlConservation and ProtectedFrontier and CompleteToolGroups and MonotoneCuts and TranscriptAppendOnly and OverflowBound and PreparationBound and FallbackExpires and PersistedSummaryCommitted and NoSummaryGap
  pure val FIRST:Request={ticket:{owner:1,runId:1,operation:1},length:4,frontier:3,overflow:false,start:0,summary:0,finishing:false}
  pure val SECOND:Request={ticket:{owner:2,runId:1,operation:2},length:4,frontier:3,overflow:false,start:0,summary:0,finishing:false}
  pure val OVERFLOW_REQUEST:Request={ticket:{owner:1,runId:1,operation:3},length:4,frontier:3,overflow:true,start:0,summary:0,finishing:false}
  run staleAnswerTest=initRead.then(Prepare).then(Crash).then(Prepare).then(ContextAnswer(FIRST,1,COMPACTED,1,0)).expect(CurrentContextAnswer==not(ACCEPT_OLD))
  run unreadCutTest=initRead.then(Prepare).then(ContextAnswer(FIRST,4,COMPACTED,1,0)).expect(ProtectedFrontier==not(CUT_UNREAD))
  run pairCutTest=initRead.then(Prepare).then(ContextAnswer(FIRST,2,COMPACTED,1,0)).expect(CompleteToolGroups==not(CUT_PAIR))
  run admittedDuringPreparationTest=initRead.then(Prepare).then(Admit).then(ContextAnswer(FIRST,1,COMPACTED,1,0)).then(Model)
    .expect(k.applied and g.contexts[0]==[PINNED,SUMMARY,CALL,RESULT,ASSISTANT,CONTROL] and ControlConservation)
  run fallbackRestartTest=initRead.then(Prepare).then(ContextAnswer(FIRST,3,REQUEST_ONLY,1,0)).then(Crash).expect(k.view==EMPTY_VIEW and FallbackExpires)
  run overflowRestartTest=initRead.then(Prepare).then(ContextAnswer(FIRST,0,NONE,1,0)).then(Model).then(Overflow).then(Prepare).then(Crash).then(Prepare)
    .expect(OverflowBound==not(RENEW_OVERFLOW) and (k.phase=="budget")==not(RENEW_OVERFLOW))
  run cancelledPreparationTest=initRead.then(Prepare).then(Cancel).then(PreparationFailure(FIRST,false)).then(CloseCancelled).expect(k.phase=="closed")
  run committedSummaryTest=initRead.then(Prepare).then(ContextAnswer(FIRST,1,COMPACTED,1,0)).then(Persist({ticket:FIRST.ticket,start:0,cut:1,summary:1}))
    .expect(persisted.size()==1 and PersistedSummaryCommitted)
  run fallbackOneRequestTest=initRead.then(Prepare).then(ContextAnswer(FIRST,3,REQUEST_ONLY,1,0)).then(Model)
    .expect(FallbackExpires==not(KEEP_FALLBACK) and (k.view==EMPTY_VIEW)==not(KEEP_FALLBACK))

  pure val AFTER_FALLBACK:Request={ticket:{owner:1,runId:1,operation:3},length:5,frontier:4,overflow:false,start:0,summary:0,finishing:true}
  run summaryGapTest=initRead.then(Prepare).then(ContextAnswer(FIRST,3,REQUEST_ONLY,1,0)).then(Model).then(ModelAnswer(false)).then(Admit).then(Prepare)
    .then(ContextAnswer(AFTER_FALLBACK,3,COMPACTED,1,3)).expect(NoSummaryGap==not(ACCEPT_WRONG_RANGE))
  run failureUsesDurableTest=initRead.then(Prepare).then(PreparationFailure(FIRST,true)).then(Model).expect(k.modelContext==[PINNED,PLAIN,CALL,RESULT,ASSISTANT])
  run failureIsFatalTest=initRead.then(Prepare).then(PreparationFailure(FIRST,false)).expect(k.phase=="failed")
  run oldFailureTest=initRead.then(Prepare).then(Crash).then(Prepare).then(PreparationFailure(FIRST,false)).expect(CurrentContextAnswer==not(ACCEPT_OLD))
  run unreadToolResultTest=initUnread.then(Prepare).then(ContextAnswer(FIRST.with("frontier",2),3,COMPACTED,1,0)).expect(k.phase=="preparing" and k.frontier==2 and k.view.cut==0)

  pure val LATER_REQUEST:Request={ticket:{owner:1,runId:1,operation:3},length:5,frontier:4,overflow:false,start:0,summary:0,finishing:true}
  run controlInLaterRequestTest=initRead.then(Prepare).then(PreparationFailure(FIRST,true)).then(Model).then(ModelAnswer(false))
    .then(Admit).then(Prepare).then(PreparationFailure(LATER_REQUEST,true)).then(Model).expect(ControlConservation and k.applied)

  run toolRoundPreparationTest=initRead.then(Prepare).then(ContextAnswer(FIRST,0,NONE,1,0)).then(Model).then(ModelAnswer(true)).then(Prepare)
    .expect(k.phase=="preparing" and k.transcript==INITIAL.concat([CALL,RESULT]) and k.frontier==4 and k.active.length==6)
  run completedModelTest=initRead.then(Prepare).then(ContextAnswer(FIRST,0,NONE,1,0)).then(Model).then(ModelAnswer(false)).then(Finish).expect(k.phase=="completed")

  run preparationRestartTest=initRead.then(Prepare).then(Crash).then(Prepare).then(Crash).then(Prepare).then(Crash).then(Prepare)
    .expect(PreparationBound==not(RENEW_PREPARATION) and (k.phase=="budget")==not(RENEW_PREPARATION))

  run droppedControlTest=initRead.then(Admit).then(Prepare).then(ContextAnswer(FIRST,0,NONE,1,0)).then(Model)
    .expect(ControlConservation==not(DROP_CONTROL))

}
module context_fixed {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).*}
module context_old_answer {import context_protocol(ACCEPT_OLD=true,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).*}
module context_cut_unread {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=true,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).*}
module context_cut_pair {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=true,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).*}
module context_renew_overflow {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=true,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).*}

module context_keep_fallback {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=true,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=false).*}

module context_summary_gap {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=true,DROP_CONTROL=false,RENEW_PREPARATION=false).*}

module context_drop_control {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=true,RENEW_PREPARATION=false).*}

module context_renew_preparation {import context_protocol(ACCEPT_OLD=false,CUT_UNREAD=false,CUT_PAIR=false,RENEW_OVERFLOW=false,KEEP_FALLBACK=false,ACCEPT_WRONG_RANGE=false,DROP_CONTROL=false,RENEW_PREPARATION=true).*}
