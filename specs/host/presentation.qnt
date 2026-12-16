// Presentation of one active three-call round, across drop/rebind/successor.
// The world abstracts already-proved kernel commits. It never delegates a
// scheduling decision to this observer. Rust mapping is in the design note.
module host_presentation_protocol {
  const FAULT: str
  const KEEP_LIST: bool
  const RECORD_OFFERS: bool
  type World = { phase:str, runId:int, sequential:bool, calls:Set[int],
    reserved:Set[int], proposed:Set[int], done:Set[int], suppressed:Set[int], uncertain:Set[int],
    failed:Set[int], paired:Set[int] }
  type Observer = { live:bool, generation:int, began:bool, ended:bool, errorReported:bool, baseline:Set[int],
    old:Set[int], oldTruth:Set[int], starts:Set[int], finals:Set[int] }
  type Output = { generation:int, call:int, kind:str, began:bool, uncertain:bool }
  type Monitor = { lastStart:int -> int, lastMessage:int -> int,
    skips:int -> Set[int], starts:int -> Set[int], messages:int -> Set[int], ends:int -> int, errors:Set[int],
    badStarts:bool, badMessages:bool, badFinalStart:bool, badRepeatMessage:bool,
    badRepeatEnd:bool, badFailureEnd:bool }
  type Ghost = { output:List[Output], monitor:Monitor, missedStarts:Set[int],
    badUnbegun:bool, badUncertainStart:bool, badTerminalProgress:bool, badTerminalStart:bool, failureCounts:int -> int,
    startAfterParallelProgress:bool, failureGenerations:Set[int], badCommit:bool, badFailure:bool,
    badOld:bool, badOrder:bool, badParallel:bool, badAgentEnd:bool }
  var k:World
  var o:Observer
  var g:Ghost
  pure val CALLS = Set(0,1,2)
  pure val INITIAL:World = { phase:"fresh",runId:1,sequential:false,calls:Set(),
    reserved:Set(),proposed:Set(),done:Set(),suppressed:Set(),uncertain:Set(),failed:Set(),paired:Set() }
  pure val OBSERVER:Observer = {live:false,generation:0,began:false,ended:false,errorReported:false,baseline:Set(),
    old:Set(),oldTruth:Set(),starts:Set(),finals:Set()}
  pure val GENERATIONS = Set(1,2)
  pure val MONITOR:Monitor = { lastStart:GENERATIONS.mapBy(_ => -1),
    skips:GENERATIONS.mapBy(_ => Set()), lastMessage:GENERATIONS.mapBy(_ => -1), starts:GENERATIONS.mapBy(_ => Set()),
    messages:GENERATIONS.mapBy(_ => Set()), ends:GENERATIONS.mapBy(_ => 0), errors:Set(),
    badStarts:false,badMessages:false,badFinalStart:false,badRepeatMessage:false,
    badRepeatEnd:false,badFailureEnd:false }
  pure val GHOST:Ghost = {output:[],monitor:MONITOR,missedStarts:Set(),
    badUnbegun:false,badUncertainStart:false,badTerminalProgress:false,badTerminalStart:false,failureCounts:GENERATIONS.mapBy(_ => -1),
    startAfterParallelProgress:false,failureGenerations:Set(),badCommit:false,badFailure:false,badOld:false,
    badOrder:false,badParallel:false,badAgentEnd:false}
  type Offered = { start:int, finalCall:int, progress:Set[int], error:bool, end:int }
  var offered:Offered
  pure val NONE_OFFERED:Offered = {start:-1,finalCall:-1,progress:Set(),error:false,end:0}
  pure def least(xs:Set[int]):int = xs.fold(3,(a,b)=>if(a<b) a else b)
  // This is a state observation, not a history or new protocol actor. -1 means
  // no call; end 0 is disabled, 1 is internal NoWork, 2 is public AgentEnd.
  pure def enabledFor(w:World,obs:Observer):Offered = {
    val done = w.done.union(w.suppressed)
    val cs = w.calls.union(w.paired.exclude(obs.baseline)).exclude(obs.old)
    val ready = cs.intersect(done)
    val terminal = w.phase=="terminal"
    val live = obs.live and not(obs.ended)
    val starts = cs.intersect(w.reserved).exclude(w.uncertain).filter(c=>not(terminal) or done.contains(c))
    val start = starts.exclude(obs.starts).filter(c =>
      starts.filter(i=>i<c).subseteq(obs.starts.union(obs.old)) and
      (not(w.sequential) or (cs.filter(i=>i<c).intersect(done).subseteq(obs.finals) and
        (terminal or cs.filter(i=>i<c).subseteq(done)))))
    val finals = ready.exclude(obs.finals).intersect(obs.starts.union(w.suppressed)).filter(c =>
      cs.filter(i=>i<c).intersect(done).subseteq(obs.finals) and
      (if(w.sequential) terminal or cs.filter(i=>i<c).subseteq(done)
       else terminal or w.calls.subseteq(done)))
    val progress = w.calls.intersect(obs.starts).exclude(done).exclude(w.uncertain)
    {
      start:if(FAULT=="wrong_offer" and live and obs.began and w.phase=="tools" and w.sequential and obs.starts==Set()) 2
        else if(live and obs.began and start!=Set()) least(start) else -1,
      finalCall:if(live and obs.began and finals!=Set()) least(finals) else -1,
      progress:if(live and obs.began and w.phase=="tools" and
        (w.sequential or starts.subseteq(obs.starts))) progress else Set(),
      error:live and terminal and w.failed!=Set() and not(obs.errorReported) and ready.subseteq(obs.finals),
      end:if(live and terminal and ready.subseteq(obs.finals) and
        (w.failed==Set() or obs.errorReported)) (if(obs.began) 2 else 1) else 0
    }
  }
  action save(w:World,obs:Observer,ghost:Ghost):bool = all {
    k'=w,o'=obs,g'=ghost,offered'=if(RECORD_OFFERS) enabledFor(w,obs) else NONE_OFFERED
  }
  // Quint cannot translate one state-writing helper used by both init and
  // step. Keep the identical initial assignment separate; enabledFor is pure.
  action initialize(w:World,obs:Observer,ghost:Ghost):bool = all {
    k'=w,o'=obs,g'=ghost,offered'=if(RECORD_OFFERS) enabledFor(w,obs) else NONE_OFFERED
  }
  action init = all {initialize(INITIAL, OBSERVER, GHOST)}
  pure val BOUND:Observer = OBSERVER.with("live",true).with("generation",1).with("began",true)
  pure val PARALLEL:World = INITIAL.with("phase","tools").with("calls",CALLS)
  pure val SEQUENTIAL:World = PARALLEL.with("sequential",true)
  pure val RESUME:World = SEQUENTIAL.with("reserved",Set(0)).with("done",Set(0))
  pure val UNPAIRED:World = PARALLEL.with("reserved",Set(0,1)).with("phase","terminal").with("done",Set(0))
    .with("uncertain",Set(1)).with("suppressed",Set(2))
  pure val DROPPED:Observer = BOUND.with("live",false)
  action initParallel = all {initialize(PARALLEL, BOUND, GHOST)}
  action initSequential = all {initialize(SEQUENTIAL, BOUND, GHOST)}
  action initResume = all {initialize(RESUME, OBSERVER, GHOST)}
  action initUnpaired = all {initialize(UNPAIRED, DROPPED, GHOST)}
  def settled = k.done.union(k.suppressed)
  def candidates = k.calls.union(k.paired.exclude(o.baseline)).exclude(o.old)
  def eligible = candidates.intersect(settled)
  def startable = candidates.intersect(k.reserved).exclude(k.uncertain).filter(c => not(terminal) or settled.contains(c))
  pure def before(c:int):Set[int] = CALLS.filter(i=>i<c)
  def preceding(c:int):Set[int] = before(c).intersect(candidates)
  def precedingStarts(c:int):Set[int] = before(c).intersect(startable)
  def allSettled = k.calls.subseteq(settled)
  def terminal = k.phase=="terminal"
  def active = o.live and not(o.ended)
  def correctOrder(c:int):bool = preceding(c).intersect(settled).subseteq(o.finals)
    and (terminal or preceding(c).subseteq(settled))
  // Fault-free action guards. The independent offer function must match them
  // on every reachable state; fault terms live only in the actions below.
  def canAnnounce(c:int):bool = all {active, o.began,
    startable.contains(c), not(o.starts.contains(c)),
    precedingStarts(c).subseteq(o.starts.union(o.old)),
    not(k.sequential) or correctOrder(c)}
  def canProgress(c:int):bool = all {k.phase=="tools",active,o.began,
    k.calls.contains(c),o.starts.contains(c),not(settled.contains(c)),
    not(k.uncertain.contains(c)),k.sequential or startable.subseteq(o.starts)}
  def canPublish(c:int):bool = all {active,o.began,eligible.contains(c),
    o.starts.contains(c) or k.suppressed.contains(c),not(o.finals.contains(c)),
    (k.sequential and correctOrder(c)) or
      (not(k.sequential) and (allSettled or terminal) and preceding(c).intersect(eligible).subseteq(o.finals))}
  def canReportError = all {active,terminal,k.failed!=Set(),not(o.errorReported),eligible.subseteq(o.finals)}
  def canEnd = all {o.live,terminal,not(o.ended),eligible.subseteq(o.finals),k.failed==Set() or o.errorReported}
  // The monitor reads emitted records only, never the observer's guards/sets.
  // KEEP_LIST enables the independent quadratic oracle outside bounded checks.
  pure def emit(history:Ghost,gen:int,c:int,kind:str,began:bool,uncertain:bool):Ghost = {
    val m = history.monitor
    val start = kind=="start"
    val message = kind=="message"
    val end = kind=="agent_end"
    val monitored = m
      .with("badStarts",m.badStarts or (start and c<=m.lastStart.get(gen)))
      .with("badMessages",m.badMessages or (message and c<=m.lastMessage.get(gen)))
      .with("badFinalStart",m.badFinalStart or
        (kind=="end" and not(m.starts.get(gen).contains(c))) or
        (kind=="skip" and m.starts.get(gen).contains(c)) or
        (message and not(m.starts.get(gen).union(m.skips.get(gen)).contains(c))))
      .with("skips",if(kind=="skip") m.skips.set(gen,m.skips.get(gen).union(Set(c))) else m.skips)
      .with("badRepeatMessage",m.badRepeatMessage or (message and m.messages.get(gen).contains(c)))
      .with("badRepeatEnd",m.badRepeatEnd or (end and m.ends.get(gen)>0))
      .with("badFailureEnd",m.badFailureEnd or
        (end and history.failureGenerations.contains(gen) and not(m.errors.contains(gen))))
      .with("lastStart",if(start) m.lastStart.set(gen,c) else m.lastStart)
      .with("lastMessage",if(message) m.lastMessage.set(gen,c) else m.lastMessage)
      .with("starts",if(start) m.starts.set(gen,m.starts.get(gen).union(Set(c))) else m.starts)
      .with("messages",if(message) m.messages.set(gen,m.messages.get(gen).union(Set(c))) else m.messages)
      .with("ends",if(end) m.ends.set(gen,m.ends.get(gen)+1) else m.ends)
      .with("errors",if(kind=="run_error") m.errors.union(Set(gen)) else m.errors)
    history.with("monitor",monitored)
      .with("badUnbegun",history.badUnbegun or (not(began) and kind!="run_error"))
      .with("badUncertainStart",history.badUncertainStart or (start and uncertain))
      .with("output",if(KEEP_LIST and kind!="progress")
        history.output.append({generation:gen,call:c,kind:kind,began:began,uncertain:uncertain}) else history.output)
  }

  action CommitAssistant(sequential:bool):bool = all {k.phase=="fresh",
    k.runId==1,
    save(k.with("phase","tools").with("calls",CALLS).with("sequential",sequential), o, g)}
  // Bind is Output::Started, after any successor pairing. Capturing settled
  // identities as well as the message cursor covers partly completed recovery.
  action Bind = all {not(o.live),
    o.generation<2,
    k.failed==Set(),
    save(k, OBSERVER.with("live",true).with("generation",o.generation+1)
      .with("began",k.phase!="terminal").with("baseline",k.paired).with("oldTruth",settled)
      .with("old",if(FAULT=="ordinal_only") k.paired else settled), g.with("missedStarts",Set()))}
  action Announce(c:int):bool = all {
    canAnnounce(c) or all {FAULT!="none",
      active,
    o.began or FAULT=="no_begin",
    startable.contains(c) or (FAULT=="unreserved_start" and k.phase=="tools" and candidates.contains(c) and not(k.reserved.contains(c))) or (FAULT=="early_suppression" and k.suppressed.contains(c)) or (FAULT=="uncertain_start" and candidates.contains(c)) or
      (FAULT=="terminal_pending_start" and candidates.contains(c)),
    not(o.starts.contains(c)),
    precedingStarts(c).subseteq(o.starts.union(o.old)) or (FAULT=="early_suppression" and k.suppressed.contains(c)),
    not(k.sequential) or correctOrder(c) or FAULT=="early_sequential_start" or
      (FAULT=="early_suppression" and k.suppressed.contains(c))},
    save(k, o.with("starts",o.starts.union(Set(c))), emit(g,o.generation,c,"start",o.began,k.uncertain.contains(c)).with("badOrder",g.badOrder or
      (k.sequential and not(correctOrder(c))))
      .with("badTerminalStart",g.badTerminalStart or
        (k.phase=="terminal" and not(k.done.contains(c) or k.suppressed.contains(c))))
      .with("startAfterParallelProgress",g.startAfterParallelProgress or
        g.missedStarts.contains(c)))}
  action Progress(c:int):bool = all {
    canProgress(c) or all {FAULT!="none",
      k.phase=="tools" or FAULT=="late_progress",
    active,
    o.began or FAULT=="no_begin",
    k.calls.contains(c),
    o.starts.contains(c),
    not(settled.contains(c)),
    not(k.uncertain.contains(c)),
    k.sequential or startable.subseteq(o.starts) or FAULT=="early_parallel_progress"},
    save(k, o, emit(g,o.generation,c,"progress",o.began,k.uncertain.contains(c)).with("missedStarts",if(k.sequential) g.missedStarts else g.missedStarts.union(k.reserved.exclude(o.starts.union(o.old).union(k.uncertain)))).with("badParallel",
      g.badParallel or (not(k.sequential) and not(startable.subseteq(o.starts))))
      .with("badTerminalProgress",g.badTerminalProgress or k.phase=="terminal"))}
  // Reserve a prefix of the remaining calls. A later batch may follow progress.
  action Reserve(c:int):bool = all {k.phase=="tools", k.calls.contains(c),
    not(k.reserved.union(settled).contains(c)),
    val batch = k.calls.filter(i=>i<=c).exclude(settled)
    save(k.with("reserved",k.reserved.union(batch)),o,g)}
  action ProposeFinal(c:int):bool = all {k.phase=="tools", k.reserved.contains(c),
    k.calls.contains(c),
    not(settled.contains(c)),
    not(k.uncertain.contains(c)),
    not(k.proposed.contains(c)),
    not(k.sequential) or before(c).subseteq(settled),
    save(k.with("proposed",k.proposed.union(Set(c))), o, if(FAULT=="early_final" and active) emit(g,o.generation,c,"message",o.began,k.uncertain.contains(c)).with("badCommit",true) else g)}
  action CommitFinal(c:int):bool = all {k.phase=="tools",
    k.proposed.contains(c),
    save(k.with("done",k.done.union(Set(c))).with("proposed",k.proposed.exclude(Set(c))), o, g)}
  action FailCommit(c:int):bool = all {k.phase=="tools",
    k.proposed.contains(c),
    save(k.with("failed",k.failed.union(Set(c))).with("proposed",k.proposed.exclude(Set(c))).with("phase","terminal"), o, (if(FAULT=="failed_final" and active) emit(g,o.generation,c,"message",o.began,k.uncertain.contains(c))
      .with("badCommit",true).with("badFailure",true) else g)
      .with("failureGenerations",if(active) g.failureGenerations.union(Set(o.generation)) else g.failureGenerations)
      .with("failureCounts",if(active) g.failureCounts.set(o.generation,g.monitor.messages.get(o.generation).size()) else g.failureCounts))}
  // All authorization futures may answer before any execution, including a
  // later sequential call. A denial is not an external tool execution.
  action Suppress(c:int):bool = all {k.phase=="tools", not(k.reserved.contains(c)),
    k.calls.contains(c),
    not(settled.contains(c)),
    not(k.proposed.contains(c)),
    not(k.uncertain.contains(c)),
    save(k.with("suppressed",k.suppressed.union(Set(c))), o, g)}
  action MarkUncertain(c:int):bool = all {k.phase=="tools", k.reserved.contains(c),
    k.calls.contains(c),
    not(settled.contains(c)),
    not(k.uncertain.contains(c)),
    not(k.sequential) or before(c).subseteq(settled),
    save(k.with("uncertain",k.uncertain.union(Set(c))).with("proposed",k.proposed.exclude(Set(c))), o, g)}
  action Pair = all {k.phase=="tools",
    allSettled,
    save(k.with("paired",k.paired.union(settled)).with("phase","terminal"), o, g)}
  action Cancel = all {k.phase=="tools", k.reserved.subseteq(k.done.union(k.uncertain)),
    k.proposed==Set(),
    save(k.with("phase","terminal").with("suppressed",k.suppressed.union(k.calls.exclude(k.done.union(k.uncertain)))), o, g)}
  action Publish(c:int):bool = all {
    canPublish(c) or all {FAULT!="none",
      active,
    o.began or FAULT=="no_begin",
    eligible.contains(c),
    o.starts.contains(c) or k.suppressed.contains(c),
    not(o.finals.contains(c)) or FAULT=="repeat_final",
    (k.sequential and correctOrder(c)) or
      (not(k.sequential) and (allSettled or terminal) and preceding(c).intersect(eligible).subseteq(o.finals)) or
      (FAULT=="early_suppression" and k.suppressed.contains(c))},
    save(k, o.with("finals",o.finals.union(Set(c))), emit(emit(g,o.generation,c,if(k.suppressed.contains(c)) "skip" else "end",o.began,k.uncertain.contains(c)),o.generation,c,"message",o.began,k.uncertain.contains(c))
      .with("badCommit",g.badCommit or not(settled.contains(c)))
      .with("badOld",g.badOld or o.oldTruth.contains(c))
      .with("badOrder",g.badOrder or not(correctOrder(c))))}
  // Terminal parallel flush uses Publish in call order before End. An uncertain
  // call has no end; recovery notices are separately pinned by native fixtures.
  // Wrapper first drops the runner/owner, then flushes last-observed committed
  // results, reports RunError and finally emits AgentEnd if this observer began.
  action ReportError = all {
    canReportError or all {FAULT!="none",
      active,
    terminal,
    k.failed!=Set(),
    not(o.errorReported),
    eligible.subseteq(o.finals)},
    save(k, o.with("errorReported",true), emit(g,o.generation,-1,"run_error",o.began,false))}
  action End = all {
    canEnd or all {FAULT!="none",
      o.live,
    terminal,
    not(o.ended) or FAULT=="repeat_terminal",
    eligible.subseteq(o.finals) or FAULT=="agent_end_only",
    k.failed==Set() or o.errorReported or FAULT=="end_before_error"},
    save(k, o.with("ended",true), (if(o.began or FAULT=="no_begin") emit(g,o.generation,-1,"agent_end",o.began,false) else g).with("badAgentEnd",g.badAgentEnd or
      not(eligible.subseteq(o.finals))))}
  action DropObserver = all {o.live,
    save(k, o.with("live",false), g)}
  action PairAtSuccessor = all {not(o.live),
    terminal,
    k.runId==1,
    k.failed==Set(),
    save(k.with("runId",2).with("phase","fresh").with("paired",k.paired.union(settled)).with("calls",Set()), o, g)}
  action CompleteEmptySuccessor = all {k.runId==2,
    k.phase=="fresh",
    save(k.with("phase","terminal"), o, g)}
  action step = {
    nondet c=CALLS.oneOf()
    nondet sequential=Set(false,true).oneOf()
    any {CommitAssistant(sequential),Bind,Reserve(c),Announce(c),Progress(c),ProposeFinal(c),
      CommitFinal(c),FailCommit(c),Suppress(c),MarkUncertain(c),Pair,Cancel,
      Publish(c),ReportError,End,DropObserver,PairAtSuccessor,CompleteEmptySuccessor}
  }
  // Additional connect coverage for complete rounds. Failure/cancel/drop
  // remain in the general step; this relation samples only completion paths.
  action completionStep = {
    nondet c=CALLS.oneOf()
    nondet sequential=Set(false,true).oneOf()
    any {CommitAssistant(sequential),Bind,Reserve(c),Announce(c),ProposeFinal(c),
      CommitFinal(c),Suppress(c),Pair,Publish(c),End}
  }
  val FinalHasCommit = not(g.badCommit)
  val FailedCommitInvisible = not(g.badFailure)
  val OldResultsStayOld = not(g.badOld)
  val ToolOrder = not(g.badOrder)
  val ParallelStartsBeforeProgress = not(g.badParallel)
  val AgentEndWasPresented = not(g.badAgentEnd)
  val ListFinalOnce = g.output.indices().forall(i=>g.output.indices().forall(j=>
    (i!=j and g.output[i].kind=="message" and g.output[j].kind=="message") implies
    (g.output[i].generation!=g.output[j].generation or g.output[i].call!=g.output[j].call)))
  val ListTerminalOnce = g.output.indices().forall(i=>g.output.indices().forall(j=>
    (i!=j and g.output[i].kind=="agent_end" and g.output[j].kind=="agent_end") implies
    g.output[i].generation!=g.output[j].generation))
  // Independent output-only oracles: no eligibility or ordering helper reused.
  val ListMessagesIncrease = g.output.indices().forall(i=>g.output.indices().forall(j=>
    (i<j and g.output[i].kind=="message" and g.output[j].kind=="message" and
      g.output[i].generation==g.output[j].generation) implies g.output[i].call<g.output[j].call))
  val ListStartsIncrease = g.output.indices().forall(i=>g.output.indices().forall(j=>
    (i<j and g.output[i].kind=="start" and g.output[j].kind=="start" and
      g.output[i].generation==g.output[j].generation) implies g.output[i].call<g.output[j].call))
  val ListFinalsHaveEarlierStart = g.output.indices().forall(i=>
    {
      val earlier=g.output.indices().filter(j=>j<i and g.output[j].generation==g.output[i].generation and g.output[j].call==g.output[i].call)
      val started=earlier.exists(j=>g.output[j].kind=="start")
      val skipped=earlier.exists(j=>g.output[j].kind=="skip")
      (g.output[i].kind=="end" implies started) and (g.output[i].kind=="skip" implies not(started)) and
        (g.output[i].kind=="message" implies (started or skipped))
    })
  val ListFailureEndOrdered = g.output.indices().forall(i=>
    (g.output[i].kind=="agent_end" and g.failureGenerations.contains(g.output[i].generation)) implies
      g.output.indices().exists(j=>j<i and g.output[j].kind=="run_error" and
        g.output[j].generation==g.output[i].generation))
  val FinalOnce = not(g.monitor.badRepeatMessage)
  val TerminalOnce = not(g.monitor.badRepeatEnd)
  val MessagesIncrease = not(g.monitor.badMessages)
  val StartsIncrease = not(g.monitor.badStarts)
  val StartsReserved = o.starts.subseteq(k.reserved)
  val FinalsHaveEarlierStart = not(g.monitor.badFinalStart)
  val FailureEndOrdered = not(g.monitor.badFailureEnd)
  val NoStartAfterParallelProgress = not(g.startAfterParallelProgress)
  val NoRunOutputUnlessBegan = not(g.badUnbegun)
  val NoProgressAfterTerminal = not(g.badTerminalProgress)
  val NoUnsettledStartAfterTerminal = not(g.badTerminalStart)
  val NoUncertainStart = not(g.badUncertainStart)
  val ListNoRunOutputUnlessBegan = g.output.indices().forall(i => g.output[i].began or g.output[i].kind=="run_error")
  val ListNoUncertainStart = g.output.indices().forall(i => g.output[i].kind!="start" or not(g.output[i].uncertain))
  val MonitorEqualsList = not(KEEP_LIST) or all {
    FinalOnce==ListFinalOnce, TerminalOnce==ListTerminalOnce,
    MessagesIncrease==ListMessagesIncrease, StartsIncrease==ListStartsIncrease,
    FinalsHaveEarlierStart==ListFinalsHaveEarlierStart,
    FailureEndOrdered==ListFailureEndOrdered,
    NoRunOutputUnlessBegan==ListNoRunOutputUnlessBegan, NoUncertainStart==ListNoUncertainStart
  }
  // Derived observation only: no protocol decision reads this variable.
  val OfferedMatchesState = not(RECORD_OFFERS) or offered==enabledFor(k,o)
  val MonitorAndOffers = MonitorEqualsList and OfferedMatchesState
  val OffersMatchGuards = not(RECORD_OFFERS) or all {
    CALLS.forall(c => (offered.start==c)==canAnnounce(c)),
    (offered.start == -1) == not(CALLS.exists(c => canAnnounce(c))),
    CALLS.forall(c => (offered.finalCall==c)==canPublish(c)),
    (offered.finalCall == -1) == not(CALLS.exists(c => canPublish(c))),
    CALLS.forall(c => offered.progress.contains(c)==canProgress(c)),
    offered.progress.subseteq(CALLS), offered.error==canReportError,
    offered.end==(if(canEnd) (if(o.began) 2 else 1) else 0)
  }
  val Safe = all {OfferedMatchesState,OffersMatchGuards,FinalHasCommit,FailedCommitInvisible,OldResultsStayOld,ToolOrder,
    ParallelStartsBeforeProgress,AgentEndWasPresented,FinalOnce,TerminalOnce,
    MessagesIncrease,StartsIncrease,StartsReserved,FinalsHaveEarlierStart,FailureEndOrdered,
    NoStartAfterParallelProgress,NoRunOutputUnlessBegan,NoUncertainStart,NoProgressAfterTerminal,NoUnsettledStartAfterTerminal,MonitorEqualsList}

  // Count paths seen in simulation; these are observations, not assumptions.
  def observerEnds = if(o.generation>0) g.monitor.ends.get(o.generation) else 0
  def observerMessages = if(o.generation>0) g.monitor.messages.get(o.generation) else Set()
  val WSequentialEnd = o.ended and o.began and k.sequential and observerMessages==CALLS and observerEnds==1
  val WParallelEnd = o.ended and o.began and not(k.sequential) and observerMessages==CALLS and observerEnds==1
  val WUncertainFlush = o.ended and o.began and k.uncertain!=Set() and observerMessages!=Set() and observerEnds==1
  val WFailedFlush = g.failureGenerations.exists(gen => g.monitor.ends.get(gen)==1 and
    g.monitor.messages.get(gen).size()>g.failureCounts.get(gen))
  val WActiveResumeEnd = o.ended and o.began and o.old!=Set() and observerMessages!=Set() and observerEnds==1
  val WSuccessorEnd = k.runId==2 and o.ended and o.began and observerEnds==1
  val WNoWork = o.ended and not(o.began)

  run parallelCompleteRoundTest = init.then(Bind).then(CommitAssistant(false))
    .then(Reserve(0)).then(Announce(0)).then(Reserve(1)).then(Announce(1)).then(Reserve(2)).then(Announce(2))
    .then(ProposeFinal(2)).then(CommitFinal(2)).then(ProposeFinal(0)).then(CommitFinal(0))
    .then(ProposeFinal(1)).then(CommitFinal(1)).then(Publish(0)).then(Publish(1))
    .then(Publish(2)).then(Pair).then(End).expect(Safe and o.finals==CALLS)

  run partialBatchProgressTest = init.then(Bind).then(CommitAssistant(false))
    .then(Reserve(0)).then(Announce(0)).then(Progress(0)).then(Suppress(1))
    .then(Reserve(2)).then(Announce(2)).then(Progress(2)).expect(Safe and o.starts==Set(0,2))

  run pendingStartAfterFailedCommitRefusedTest = init.then(Bind).then(CommitAssistant(true))
    .then(Reserve(0)).then(Announce(0)).then(ProposeFinal(0)).then(CommitFinal(0)).then(Publish(0))
    .then(Reserve(1)).then(Announce(1)).then(ProposeFinal(1)).then(FailCommit(1))
    .then(Announce(2)).fail()
  run failedObserverCannotRebindTest = init.then(Bind).then(CommitAssistant(false))
    .then(Reserve(0)).then(ProposeFinal(0)).then(FailCommit(0)).then(DropObserver).then(Bind).fail()
  run failedObserverCannotStartSuccessorTest = init.then(Bind).then(CommitAssistant(false))
    .then(Reserve(0)).then(ProposeFinal(0)).then(FailCommit(0)).then(DropObserver).then(PairAtSuccessor).fail()

  run progressAfterFailedCommitRefusedTest = init.expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList)
    .then(Reserve(2)).then(Announce(2)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList)
    .then(FailCommit(0)).expect(MonitorEqualsList and Safe).then(Progress(1)).fail()

  run noWorkRejectsStartTest = initUnpaired.expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Announce(1)).fail()
  run uncertainResumeRejectsStartTest = init.expect(MonitorEqualsList)
    .then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(MarkUncertain(0)).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Announce(0)).fail()
  run parallelResumeSkipsUncertainTest = init.expect(MonitorEqualsList)
    .then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(MarkUncertain(0)).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList)
    .then(Reserve(2)).then(Announce(2)).expect(MonitorEqualsList).then(Progress(1)).expect(MonitorEqualsList)
    .expect(Safe and o.starts==Set(1,2))
  run sequentialTerminalSkipsUncertainTest = init.expect(MonitorEqualsList)
    .then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(MarkUncertain(0)).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Cancel).expect(MonitorEqualsList)
    .expect(MonitorEqualsList).then(Publish(1)).expect(MonitorEqualsList)
    .expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList)
    .then(End).expect(MonitorEqualsList).expect(Safe and o.finals==Set(1,2))
  run secondFailAfterTerminalRefusedTest = init.expect(MonitorEqualsList)
    .then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList)
    .then(Reserve(1)).then(ProposeFinal(1)).expect(MonitorEqualsList).then(FailCommit(0)).expect(MonitorEqualsList)
    .then(FailCommit(1)).fail()
  run terminalNoWorkTest = init.expect(MonitorEqualsList)
    .then(CommitAssistant(false)).expect(MonitorEqualsList).then(Cancel).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList)
    .expect(Safe and not(o.began) and g.monitor.ends.get(1)==0)
  run successorEmptyRunTest = init.expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList)
    .then(CommitFinal(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList)
    .then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(MarkUncertain(1)).expect(MonitorEqualsList)
    .then(Cancel).expect(MonitorEqualsList).expect(MonitorEqualsList)
    .then(Publish(2)).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList)
    .then(DropObserver).expect(MonitorEqualsList).then(PairAtSuccessor).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(CompleteEmptySuccessor).expect(MonitorEqualsList)
    .then(End).expect(MonitorEqualsList)
    .expect(Safe and o.began and o.finals==Set() and
      g.monitor.ends.get(1)==1 and g.monitor.ends.get(2)==1)
  run parallelSeedTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).expect(k==PARALLEL and o==BOUND and g==GHOST)
  run sequentialSeedTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).expect(k==SEQUENTIAL and o==BOUND and g==GHOST)
  run resumeSeedTest = init.expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList)
    .expect(k==RESUME and o==OBSERVER and g==GHOST)
  run unpairedSeedTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList)
    .then(CommitFinal(0)).expect(MonitorEqualsList).then(Reserve(1)).then(MarkUncertain(1)).expect(MonitorEqualsList).then(Cancel).expect(MonitorEqualsList).then(DropObserver).expect(MonitorEqualsList)
    .expect(k==UNPAIRED and o==DROPPED and g==GHOST)
  run failureFlushErrorEndTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(Reserve(2)).then(Announce(2)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList)
    .then(ProposeFinal(1)).expect(MonitorEqualsList).then(FailCommit(1)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList).then(ReportError).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList)
    .expect(Safe and g.output[g.output.length()-2].kind=="run_error" and g.output[g.output.length()-1].kind=="agent_end")
  run parallelStartTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(Reserve(2)).then(Announce(2)).expect(MonitorEqualsList).then(Progress(0)).expect(MonitorEqualsList).expect(Safe)
  run lateSuppressionTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Suppress(2)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList)
    .then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(ProposeFinal(1)).expect(MonitorEqualsList).then(CommitFinal(1)).expect(MonitorEqualsList).then(Publish(1)).expect(MonitorEqualsList)
    .expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(Pair).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(Safe and o.finals==CALLS)
  run sequentialUncertainSuccessorTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList)
    .then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(MarkUncertain(1)).expect(MonitorEqualsList).then(Cancel).expect(MonitorEqualsList)
    .expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).then(DropObserver).expect(MonitorEqualsList)
    .then(PairAtSuccessor).expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList)
    .then(CompleteEmptySuccessor).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(Safe and o.finals==Set())
  run parallelUnpairedFlushTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(Reserve(2)).then(Announce(2)).expect(MonitorEqualsList)
    .then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList).then(MarkUncertain(1)).expect(MonitorEqualsList)
    .then(ProposeFinal(2)).expect(MonitorEqualsList).then(CommitFinal(2)).expect(MonitorEqualsList).then(Cancel).expect(MonitorEqualsList)
    .then(Publish(0)).expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(Safe and o.finals==Set(0,2))
  run activeResumeTest = init.expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).then(ProposeFinal(1)).expect(MonitorEqualsList).then(CommitFinal(1)).expect(MonitorEqualsList).then(Publish(1)).expect(MonitorEqualsList)
    .then(Suppress(2)).expect(MonitorEqualsList).expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(Pair).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList)
    .expect(Safe and o.finals==Set(1,2))
  run pairedMessageNoDuplicateTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList)
    .then(Suppress(1)).expect(MonitorEqualsList).expect(MonitorEqualsList).then(Publish(1)).expect(MonitorEqualsList).then(Suppress(2)).expect(MonitorEqualsList)
    .expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(Pair).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(Safe)
}
module host_presentation_bounded { import host_presentation_protocol(FAULT="none",KEEP_LIST=false,RECORD_OFFERS=true).* }
// Only Apalache projects out the redundant derived observation. TLC checks both.
module host_presentation_projected { import host_presentation_protocol(FAULT="none",KEEP_LIST=false,RECORD_OFFERS=false).* }
module host_presentation_fixed { import host_presentation_protocol(FAULT="none",KEEP_LIST=true,RECORD_OFFERS=true).* }
module host_presentation_unreserved_start {
  import host_presentation_protocol(FAULT="unreserved_start",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.then(Bind).then(CommitAssistant(false)).then(Announce(0)).expect(not(StartsReserved))
}
module host_presentation_early_final {
  import host_presentation_protocol(FAULT="early_final",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).expect(not(FinalHasCommit))
  run independentMissingStartCounterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).expect(not(FinalsHaveEarlierStart))
}
module host_presentation_failed_final {
  import host_presentation_protocol(FAULT="failed_final",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).then(FailCommit(0)).expect(MonitorEqualsList).expect(not(FailedCommitInvisible))
}
module host_presentation_repeat_final {
  import host_presentation_protocol(FAULT="repeat_final",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList)
    .then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList).expect(not(FinalOnce))
}
module host_presentation_early_parallel_progress {
  import host_presentation_protocol(FAULT="early_parallel_progress",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(0)).expect(MonitorEqualsList).then(Progress(0)).expect(MonitorEqualsList).expect(not(ParallelStartsBeforeProgress))
  run independentParallelStartCounterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(1)).then(Announce(0)).expect(MonitorEqualsList).then(Progress(0)).expect(MonitorEqualsList).then(Reserve(2)).then(Announce(1)).expect(MonitorEqualsList).expect(not(NoStartAfterParallelProgress))
}
module host_presentation_early_sequential_start {
  import host_presentation_protocol(FAULT="early_sequential_start",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList).expect(not(ToolOrder))
}
module host_presentation_early_suppression {
  import host_presentation_protocol(FAULT="early_suppression",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Suppress(2)).expect(MonitorEqualsList)
    .then(Announce(2)).expect(not(StartsReserved)).then(Publish(2)).expect(MonitorEqualsList).expect(not(ToolOrder))
  run independentStartOrderCounterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList)
    .then(Suppress(2)).expect(MonitorEqualsList).then(Announce(2)).expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).expect(not(StartsIncrease))
  run independentMessageOrderCounterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList)
    .then(Suppress(2)).expect(MonitorEqualsList).then(Announce(2)).expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList)
    .then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList).expect(not(MessagesIncrease))
}
module host_presentation_ordinal_only {
  import host_presentation_protocol(FAULT="ordinal_only",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Announce(0)).expect(MonitorEqualsList).then(Publish(0)).expect(MonitorEqualsList).expect(not(OldResultsStayOld))
}
module host_presentation_agent_end_only {
  import host_presentation_protocol(FAULT="agent_end_only",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList).then(CommitFinal(0)).expect(MonitorEqualsList)
    .then(Cancel).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(not(AgentEndWasPresented))
}
module host_presentation_repeat_terminal {
  import host_presentation_protocol(FAULT="repeat_terminal",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Cancel).expect(MonitorEqualsList)
    .expect(MonitorEqualsList).expect(MonitorEqualsList).expect(MonitorEqualsList)
    .then(Publish(0)).expect(MonitorEqualsList).then(Publish(1)).expect(MonitorEqualsList).then(Publish(2)).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(not(TerminalOnce))
}

module host_presentation_end_before_error {
  import host_presentation_protocol(FAULT="end_before_error",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList).then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList).then(Reserve(0)).then(ProposeFinal(0)).expect(MonitorEqualsList)
    .then(FailCommit(0)).expect(MonitorEqualsList).then(End).expect(MonitorEqualsList).expect(not(FailureEndOrdered))
}

module host_presentation_no_begin {
  import host_presentation_protocol(FAULT="no_begin",KEEP_LIST=true,RECORD_OFFERS=true).*
  // NoWork has no AgentEnd. Rebinding after a failed commit is outside
  // this observer; ordinary terminal recovery isolates this output fault.
  run counterexampleTest = init.then(CommitAssistant(false)).then(Cancel)
    .then(Bind).then(End).expect(not(NoRunOutputUnlessBegan))
}
module host_presentation_uncertain_start {
  import host_presentation_protocol(FAULT="uncertain_start",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList)
    .then(CommitAssistant(true)).expect(MonitorEqualsList).then(Reserve(0)).then(MarkUncertain(0)).expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(Announce(0)).expect(MonitorEqualsList)
    .expect(not(NoUncertainStart))
}
module host_presentation_tlc_negative {
  import host_presentation_protocol(FAULT="uncertain_start",KEEP_LIST=false,RECORD_OFFERS=true).*
}

module host_presentation_late_progress {
  import host_presentation_protocol(FAULT="late_progress",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.expect(MonitorEqualsList)
    .then(Bind).expect(MonitorEqualsList).then(CommitAssistant(false)).expect(MonitorEqualsList)
    .then(Reserve(0)).then(Announce(0)).expect(MonitorEqualsList).then(Reserve(1)).then(Announce(1)).expect(MonitorEqualsList)
    .then(Reserve(2)).then(Announce(2)).expect(MonitorEqualsList).then(ProposeFinal(0)).expect(MonitorEqualsList)
    .then(FailCommit(0)).expect(MonitorEqualsList).then(Progress(1)).expect(MonitorEqualsList)
    .expect(not(NoProgressAfterTerminal))
}

module host_presentation_terminal_pending_start {
  import host_presentation_protocol(FAULT="terminal_pending_start",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.then(Bind).then(CommitAssistant(true))
    .then(Reserve(0)).then(Announce(0)).then(ProposeFinal(0)).then(CommitFinal(0)).then(Publish(0))
    .then(Reserve(1)).then(Announce(1)).then(ProposeFinal(1)).then(FailCommit(1))
    .then(Announce(2)).expect(not(NoUnsettledStartAfterTerminal))
}

module host_presentation_wrong_offer {
  import host_presentation_protocol(FAULT="wrong_offer",KEEP_LIST=true,RECORD_OFFERS=true).*
  run counterexampleTest = init.then(Bind).then(CommitAssistant(true))
    .expect(OfferedMatchesState and not(OffersMatchGuards))
}

// Complement to tool-output ordering. Kernel reservation can precede the
// presentation drain; AdvanceCursor is an independent observer action.
module host_presentation_round_protocol {
  const FAULT: str
  type Snapshot = { round:int,phase:str,events:int,messages:int,tools:Set[int] }
  type Cursor = { round:int,floor:int,events:int,messages:int,speculative:bool,
    old:Set[int],starts:Set[int],finals:Set[int],recovery:Set[int] }
  var cp:Snapshot
  var cursor:Cursor
  var history:Set[Snapshot]
  var rolled:Set[int]
  var badReject:bool
  var badOld:bool
  var badTools:bool
  var badStructural:bool
  pure val INITIAL:Snapshot = {round:0,phase:"ready",events:0,messages:0,tools:Set()}
  pure val CURSOR:Cursor = {round:0,floor:0,events:0,messages:0,speculative:false,
    old:Set(),starts:Set(),finals:Set(),recovery:Set()}
  pure def rollback(s:Snapshot,c:Cursor):bool = all {
    c.speculative or FAULT=="without_speculative",
    s.round+1==c.round or FAULT=="skip_round",
    Set("ready","terminal").contains(s.phase) or FAULT=="wrong_phase",
    s.tools.size()==c.floor or FAULT=="changed_floor"
  }
  pure def accepts(s:Snapshot,c:Cursor):bool =
    if(FAULT=="accept_any_older" and s.round<c.round) true else all {
      s.events>=c.events,s.messages>=c.messages,s.tools.size()>=c.floor,
      s.round>=c.round or (FAULT!="reject_rollback" and rollback(s,c))
    }
  // Observe a committed snapshot without eagerly leaving a tool round whose
  // finals have not been presented. Equality after a kernel rollback needs no
  // exception when the cursor is still presenting the preceding round.
  pure def mayAdvance(s:Snapshot,c:Cursor):bool = s.round>c.round and
    s.tools.filter(r=>r==c.round and c.floor<s.tools.filter(t=>t<=r).size())
      .subseteq(c.finals.union(c.old))
  pure def observed(s:Snapshot,c:Cursor):Cursor = {
    val lower=if(s.round<c.round) c.with("round",s.round) else c
    val later=s.tools.filter(r=>r>lower.round)
    val r=if(later==Set()) s.round else later.fold(3,(a,b)=>if(a<b) a else b)
    val moved=if(mayAdvance(s,lower)) lower.with("round",r)
      .with("floor",s.tools.filter(t=>t<r).size())
      .with("old",Set()).with("starts",Set()).with("finals",Set()).with("recovery",Set()) else lower
    moved.with("events",s.events).with("messages",s.messages)
      .with("speculative",moved.round==s.round and Set("model","failed").contains(s.phase) and s.tools.size()==moved.floor)
  }
  action init = all {cp'=INITIAL,cursor'=CURSOR,history'=Set(INITIAL),rolled'=Set(),
    badReject'=false,badOld'=false,badTools'=false,badStructural'=false}
  action save(s:Snapshot,c:Cursor,rs:Set[int],reject:bool,old:bool,tools:bool,structural:bool):bool = all {
    cp'=s,cursor'=c,history'=history.union(Set(s)),rolled'=rs,
    badReject'=reject,badOld'=old,badTools'=tools,badStructural'=structural
  }
  action commit(s:Snapshot):bool = save(s,cursor,rolled,badReject,badOld,badTools,badStructural)
  action Reserve = all {cp.phase=="ready",cp.round<2,
    commit(cp.with("round",cp.round+1).with("phase","model").with("events",cp.events+1))}
  action Fail = all {cp.phase=="model",
    commit(cp.with("phase","failed").with("events",cp.events+1))}
  action Rollback(terminal:bool):bool = all {cp.phase=="failed",not(rolled.contains(cp.round)),
    not(cp.tools.contains(cp.round)),
    val s=cp.with("round",cp.round-1).with("phase",if(terminal) "terminal" else "ready")
      .with("events",cp.events+1)
    save(s,cursor,rolled.union(Set(cp.round)),badReject,badOld,badTools,badStructural)
  }
  action CommitTools = all {cp.phase=="model",
    commit(cp.with("phase","tools").with("events",cp.events+1)
      .with("messages",cp.messages+1).with("tools",cp.tools.union(Set(cp.round))))}
  action FinishEmpty = all {cp.phase=="model",
    commit(cp.with("phase","terminal").with("events",cp.events+1).with("messages",cp.messages+1))}
  // Already-proved kernel tool completion/pairing; this action does not require
  // that the observer has emitted those finals. One record represents a batch.
  action PairReserve = all {cp.phase=="tools",cp.round<2,
    commit(cp.with("round",cp.round+1).with("phase","model")
      .with("events",cp.events+2).with("messages",cp.messages+1))}
  action FinishTools = all {cp.phase=="tools",
    commit(cp.with("phase","terminal").with("events",cp.events+1).with("messages",cp.messages+1))}
  action ObserveCurrent = all {
    val c=observed(cp,cursor)
    val lower=cp.round<cursor.round
    save(cp,c,rolled,badReject or not(accepts(cp,cursor)),badOld,
      badTools or (lower and (c.floor!=cursor.floor or c.old!=cursor.old or
        c.starts!=cursor.starts or c.finals!=cursor.finals or c.recovery!=cursor.recovery)),badStructural)
  }
  action Present = all {cp.tools.contains(cursor.round),
    cursor.floor<cp.tools.filter(t=>t<=cursor.round).size(),not(cursor.finals.contains(cursor.round)),
    val c=observed(cp,cursor)
    save(cp,c.with("starts",Set(c.round)).with("finals",Set(c.round)),rolled,
      badReject or not(accepts(cp,cursor)),badOld,badTools,badStructural)}
  action AdvanceCursor = all {mayAdvance(cp,cursor),ObserveCurrent}
  action OfferOld(s:Snapshot):bool = all {history.contains(s),s.events<cursor.events,
    save(cp,cursor,rolled,badReject,badOld or accepts(s,cursor),badTools,badStructural)}
  // Structural adversaries are NOT kernel transitions. Each preserves observed
  // history and violates just its named term of the proposed exception.
  action OfferStructural(kind:str):bool = all {
    cursor.round==cp.round,cursor.round>0,cursor.floor==cp.tools.size(),
    if(kind=="without_speculative") not(cursor.speculative) and cp.phase=="terminal"
      else cursor.speculative,
    kind!="skip_round" or cursor.round==2,
    val s=cp.with("round",cursor.round-(if(kind=="skip_round") 2 else 1))
      .with("phase",if(kind=="wrong_phase") "model" else "ready")
      .with("tools",if(kind=="changed_floor") cp.tools.union(Set(cursor.round)) else cp.tools)
    save(cp,cursor,rolled,badReject,badOld,badTools,badStructural or accepts(s,cursor))}
  action step = {
    nondet terminal=Set(false,true).oneOf()
    nondet old=history.oneOf()
    nondet kind=Set("without_speculative","skip_round","wrong_phase","changed_floor").oneOf()
    any {Reserve,Fail,Rollback(terminal),CommitTools,FinishEmpty,PairReserve,FinishTools,
      Present,ObserveCurrent,AdvanceCursor,OfferOld(old),OfferStructural(kind)}
  }
  val LegitimateRoundObservation = not(badReject)
  val StaleHistoryRefused = not(badOld)
  val RollbackPreservesToolPresentation = not(badTools)
  val StructuralRollbackRefused = not(badStructural)
  val SpeculativeHasNoToolPresentation = cursor.speculative implies
    (cursor.old==Set() and cursor.starts==Set() and cursor.finals==Set() and cursor.recovery==Set())
  val Safe = LegitimateRoundObservation and StaleHistoryRefused and RollbackPreservesToolPresentation
    and StructuralRollbackRefused and SpeculativeHasNoToolPresentation
  run rollbackBeforeToolsTest = init.then(Reserve).then(AdvanceCursor).then(Fail).then(Rollback(false)).then(ObserveCurrent)
    .then(Reserve).then(AdvanceCursor).then(CommitTools).then(ObserveCurrent).then(Present).then(FinishTools).expect(Safe and cp.round==1)
  run rollbackWhilePriorFinalsPendingTest = init.then(Reserve).then(AdvanceCursor).then(CommitTools).then(ObserveCurrent)
    .then(PairReserve).then(Fail).then(Rollback(false)).then(ObserveCurrent).then(Present)
    .expect(Safe and cp.round==1 and cursor.round==1 and cursor.finals==Set(1))
  run rollbackAfterPriorFinalsDrainedTest = init.then(Reserve).then(AdvanceCursor).then(CommitTools).then(ObserveCurrent)
    .then(PairReserve).then(Present).then(AdvanceCursor).then(Fail).then(Rollback(false)).then(ObserveCurrent)
    .expect(Safe and cp.tools==Set(1) and cursor.floor==1 and cursor.round==1)
  run cancelRollbackTest = init.then(Reserve).then(AdvanceCursor).then(Fail).then(Rollback(true)).then(ObserveCurrent)
    .expect(Safe and cp.phase=="terminal" and cursor.round==0)
  run oldReadyRefusedTest = init.then(Reserve).then(AdvanceCursor).then(OfferOld(INITIAL)).expect(Safe)
}
module host_presentation_round_fixed { import host_presentation_round_protocol(FAULT="none").* }
module host_presentation_round_reject_rollback {
  import host_presentation_round_protocol(FAULT="reject_rollback").*
  run counterexampleTest = init.then(Reserve).then(AdvanceCursor).then(Fail).then(Rollback(false)).then(ObserveCurrent)
    .expect(not(LegitimateRoundObservation))
}
module host_presentation_round_accept_any_older {
  import host_presentation_round_protocol(FAULT="accept_any_older").*
  run counterexampleTest = init.then(Reserve).then(AdvanceCursor).then(OfferOld(INITIAL))
    .expect(not(StaleHistoryRefused))
}
module host_presentation_round_without_speculative {
  import host_presentation_round_protocol(FAULT="without_speculative").*
  run counterexampleTest = init.then(Reserve).then(AdvanceCursor).then(FinishEmpty).then(ObserveCurrent)
    .then(OfferStructural("without_speculative")).expect(not(StructuralRollbackRefused))
}
module host_presentation_round_skip_round {
  import host_presentation_round_protocol(FAULT="skip_round").*
  run counterexampleTest = init.then(Reserve).then(AdvanceCursor).then(CommitTools).then(PairReserve)
    .then(Present).then(AdvanceCursor).then(OfferStructural("skip_round")).expect(not(StructuralRollbackRefused))
}
module host_presentation_round_wrong_phase {
  import host_presentation_round_protocol(FAULT="wrong_phase").*
  run counterexampleTest = init.then(Reserve).then(AdvanceCursor)
    .then(OfferStructural("wrong_phase")).expect(not(StructuralRollbackRefused))
}
module host_presentation_round_changed_floor {
  import host_presentation_round_protocol(FAULT="changed_floor").*
  run counterexampleTest = init.then(Reserve).then(AdvanceCursor)
    .then(OfferStructural("changed_floor")).expect(not(StructuralRollbackRefused))
}
