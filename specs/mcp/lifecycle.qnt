// Candidate B: local decision state, not network delivery or scheduler fairness.
module mcp_lifecycle_protocol {
  const SLOTS: Set[int]
  const FAULT: str
  pure val OWNERS = Set(0, 1)
  type Call = {
    owner: int, id: int, used: bool, permitted: bool, posts: int, network: bool,
    selected: str, first: str, delivered: int, live: bool, final: bool,
    progress: int, aborted: bool, cancel: str, reply: str
  }
  type State = {
    owners: int -> str, nextIds: int -> int, calls: int -> Call, deletes: int -> str, deleteRegistrations: int -> int, closing: bool, expired: bool,
    bad: Set[str]
  }
  var k: State
  pure val EMPTY: Call = {
    owner: 0, id: 0, used: false, permitted: false, posts: 0, network: false,
    selected: "none", first: "none", delivered: 0, live: true, final: false,
    progress: 0, aborted: false, cancel: "none", reply: "none"
  }
  pure def activeSend(s: str): bool = Set("registered", "attempted").contains(s)
  pure def selected(c: Call, value: str): Call =
    if (c.selected != "none") c else c.with("selected", value).with("first", value)
      .with("network", false).with("progress", 0).with("final", c.live)
  pure def stopped(c: Call): Call =
    if (not(c.used)) c else selected(c, if (c.permitted) "uncertain" else "not_submitted")
      .with("network", false).with("progress", 0)
  pure def clearedSends(c: Call): Call = c.with("cancel", "none").with("reply", "none")
  pure def flag(bad: Set[str], condition: bool, name: str): Set[str] =
    if (condition) bad.union(Set(name)) else bad
  pure def emissionEligible(c: Call): bool =
    c.used and c.live and c.selected != "none" and c.delivered == 0
  pure def emissionPermitted(c: Call): bool = emissionEligible(c) and
    (FAULT != "emit_waits" or (not(activeSend(c.cancel)) and not(activeSend(c.reply))))
  pure val INITIAL: State = {
    owners: OWNERS.mapBy(_ => "absent"), calls: SLOTS.mapBy(_ => EMPTY),
    nextIds: OWNERS.mapBy(_ => 0), deletes: OWNERS.mapBy(_ => "none"),
    deleteRegistrations: OWNERS.mapBy(_ => 0),
    closing: false, expired: false, bad: Set()
  }
  pure val SUBMITTED: State = INITIAL
    .with("owners", Map(0 -> "open", 1 -> "absent"))
    .with("nextIds", Map(0 -> 2, 1 -> 0))
    .with("calls", SLOTS.mapBy(s => if (Set(0, 1).contains(s))
      EMPTY.with("used", true).with("owner", 0).with("id", s)
        .with("permitted", true).with("posts", 1).with("network", true)
      else EMPTY))
  pure val SELECTED: State = SUBMITTED.with("calls",
    SUBMITTED.calls.set(0, selected(SUBMITTED.calls.get(0), "known")))
  pure val MIXED: State = SUBMITTED.with("calls", SUBMITTED.calls.set(1,
    EMPTY.with("used", true).with("owner", 0).with("id", 1)))
  action initMixed = k' = MIXED
  action init = k' = INITIAL
  action initSubmitted = k' = SUBMITTED
  action initSelected = k' = SELECTED
  action Connect(owner: int): bool = all {
    OWNERS.contains(owner), k.owners.get(owner) == "absent", not(k.closing),
    k' = k.with("owners", k.owners.set(owner, "open"))
  }
  action Register(slot: int, owner: int): bool = {
    val call = EMPTY.with("used", true).with("owner", owner).with("id", k.nextIds.get(owner))
    all {
      SLOTS.contains(slot), OWNERS.contains(owner), not(k.calls.get(slot).used),
      k.owners.get(owner) != "absent",
      k' = k.with("calls", k.calls.set(slot,
        if (k.owners.get(owner) == "open") call else stopped(call)))
        .with("nextIds", k.nextIds.set(owner, k.nextIds.get(owner) + 1))
    }
  }
  action PermitSend(slot: int): bool = {
    val c = k.calls.get(slot)
    val open = k.owners.get(c.owner) == "open"
    all {
      c.used, c.selected == "none", not(c.permitted),
      open or FAULT == "late_permission",
      k' = k.with("calls", k.calls.set(slot, c.with("permitted", true)))
        .with("bad", flag(k.bad, not(open), "late_permission"))
    }
  }
  action StartRequest(slot: int): bool = {
    val c = k.calls.get(slot)
    all {
      c.permitted, c.selected == "none", c.posts == 0,
      k' = k.with("calls", k.calls.set(slot, c.with("posts", 1).with("network", true)))
    }
  }
  action MatchingResponse(slot: int, peer: int, wireId: int): bool = {
    val c = k.calls.get(slot)
    val matches = c.owner == peer and c.id == wireId
    val value = if (matches or FAULT == "cross_owner") "known" else "uncertain"
    val updated = if (not(c.live) and FAULT == "late_retention") c.with("final", true)
      else selected(c, value)
    all {
      OWNERS.contains(peer), c.posts > 0,
      k' = k.with("calls", k.calls.set(slot, updated))
        .with("bad", flag(k.bad,
          c.selected == "none" and not(matches) and value == "known", "cross_owner"))
    }
  }
  action ResponseFailure(slot: int): bool = {
    val c = k.calls.get(slot)
    all { c.network,
      k' = k.with("calls", k.calls.set(slot, selected(c, "uncertain"))) }
  }
  def canCancel(c: Call): bool = c.used and c.posts > 0 and c.selected == "none"
    and Set("open", "retired").contains(k.owners.get(c.owner))
  action Abort(slot: int): bool = {
    val c = k.calls.get(slot)
    val value = if (c.permitted and FAULT != "not_run") "uncertain" else "not_submitted"
    val changed = if (FAULT == "abort_waits" and c.selected == "none") c
      else if (FAULT == "overwrite" and c.selected == "known")
      c.with("selected", "uncertain") else selected(c, value)
    val cancel = canCancel(c) or (FAULT == "unsent_cancel" and c.selected == "none")
    val updated = changed.with("aborted", true).with("network",
      FAULT == "abort_keeps_request" and c.network)
      .with("cancel", if (cancel) "registered" else c.cancel)
    all { c.used,
      k' = k.with("calls", k.calls.set(slot, updated)) }
  }
  action DropSurface(slot: int): bool = {
    val c = k.calls.get(slot)
    all { c.used, c.live,
      k' = k.with("calls", k.calls.set(slot,
        stopped(c).with("live", false).with("final", false).with("progress", 0)
          .with("cancel", if (canCancel(c)) "registered" else c.cancel))) }
  }
  action PublishProgress(slot: int, peer: int, token: int): bool = {
    val c = k.calls.get(slot)
    val matches = peer == c.owner and token == c.id
    val updated = if (not(matches) and FAULT != "cross_owner") c else
      c.with("progress", if (FAULT == "queue_progress") c.progress + 1 else 1)
    all { c.network, c.live, c.selected == "none", c.progress < 2,
      k' = k.with("calls", k.calls.set(slot, updated))
        .with("bad", flag(k.bad, not(matches) and updated.progress != c.progress, "cross_owner")) }
  }
  action TakeProgress(slot: int): bool = {
    val c = k.calls.get(slot)
    all { c.progress > 0,
      k' = k.with("calls", k.calls.set(slot, c.with("progress", 0))) }
  }
  action EmitTerminal(slot: int): bool = {
    val c = k.calls.get(slot)
    all {
      emissionPermitted(c) or (FAULT == "double_final" and c.live and c.delivered == 1),
      k' = k.with("calls", k.calls.set(slot,
        c.with("delivered", c.delivered + 1).with("final", false).with("progress", 0)))
    }
  }
  // Session expiry is independent of any particular request outcome. A 404
  // on a reply or cancellation POST may be the observation that triggers it.
  action Retire(owner: int): bool = {
    val calls = SLOTS.mapBy(s => {
      val c = k.calls.get(s)
      if (c.used and c.owner == owner and c.selected == "none" and
        ((FAULT == "retire_cancels" and s == 1) or (FAULT == "retire_selects" and s == 0)))
        stopped(c) else c
    })
    val retiredState = k.with("owners", k.owners.set(owner, "retired")).with("calls", calls)
    // Restore only the requested owner's phase to compare every other field.
    val phaseOnly = retiredState.with("owners", retiredState.owners.set(owner, k.owners.get(owner))) == k
    all {
      k.owners.get(owner) == "open",
      k' = retiredState.with("bad", flag(k.bad, not(phaseOnly), "retire_changes_state"))
    }
  }
  action RefusedRetire(owner: int): bool = all {
    Set("retired", "closing", "closed").contains(k.owners.get(owner)), k' = k
  }
  // Deliberately broken client behavior: this is still the same invocation,
  // even if it manufactures another request on a freshly connected owner.
  action FaultResend(slot: int, owner: int): bool = {
    val c = k.calls.get(slot)
    all {
      FAULT == "retry", c.used, c.posts == 1, k.owners.get(c.owner) == "retired",
      owner == c.owner or k.owners.get(owner) == "open",
      k' = k.with("calls", k.calls.set(slot,
        c.with("posts", c.posts + 1).with("owner", owner).with("network", true)))
    }
  }
  action RegisterReply(slot: int): bool = {
    val c = k.calls.get(slot)
    all { c.network, not(activeSend(c.reply)), not(k.closing),
      k' = k.with("calls", k.calls.set(slot, c.with("reply", "registered"))) }
  }
  action AttemptSend(slot: int, kind: str): bool = {
    val c = k.calls.get(slot)
    all {
      Set("cancel", "reply").contains(kind),
      (if (kind == "cancel") c.cancel else c.reply) == "registered",
      k' = k.with("calls", k.calls.set(slot,
        if (kind == "cancel") c.with("cancel", "attempted") else c.with("reply", "attempted")))
    }
  }
  action FinishSend(slot: int, kind: str): bool = {
    val c = k.calls.get(slot)
    all {
      Set("cancel", "reply").contains(kind),
      activeSend(if (kind == "cancel") c.cancel else c.reply),
      k' = k.with("calls", k.calls.set(slot,
        if (kind == "cancel") c.with("cancel", "none") else c.with("reply", "none")))
    }
  }
  // FinishSend also models the local per-send timer expiring: no peer response assumed.
  def closingCall(c: Call): Call = stopped(c).with("cancel",
    if (canCancel(c)) "registered" else c.cancel)
  action BeginOwnerClose(owner: int): bool = {
    val calls = SLOTS.mapBy(s => {
      val c = k.calls.get(s)
      if (c.owner == owner or FAULT == "cross_close") closingCall(c) else c
    })
    all {
      Set("open", "retired").contains(k.owners.get(owner)),
      k' = k.with("owners", k.owners.set(owner, "closing"))
        .with("deletes", k.deletes.set(owner, "registered"))
        .with("deleteRegistrations", k.deleteRegistrations.set(owner, k.deleteRegistrations.get(owner) + 1))
        .with("calls", calls)
        .with("bad", flag(k.bad, SLOTS.exists(s => k.calls.get(s).owner != owner
          and calls.get(s) != k.calls.get(s)), "cross_close"))
    }
  }
  action ExpireOwnerClose(owner: int): bool = all {
    k.owners.get(owner) == "closing",
    k' = k.with("owners", k.owners.set(owner, "closed"))
      .with("deletes", k.deletes.set(owner, "none"))
      .with("calls", SLOTS.mapBy(s => {
        val c = k.calls.get(s)
        if (c.owner == owner) clearedSends(c) else c
      }))
  }
  action BeginClose = all {
    not(k.closing),
    k' = k.with("closing", true).with("owners", OWNERS.mapBy(o =>
      if (Set("absent", "closed").contains(k.owners.get(o))) k.owners.get(o) else "closing"))
      .with("deletes", OWNERS.mapBy(o =>
        if (Set("absent", "closed").contains(k.owners.get(o))) "none"
        else if (k.owners.get(o) == "closing" and FAULT != "duplicate_delete") k.deletes.get(o)
        else "registered"))
      .with("deleteRegistrations", OWNERS.mapBy(o =>
        if (Set("absent", "closed").contains(k.owners.get(o))
          or (k.owners.get(o) == "closing" and FAULT != "duplicate_delete")) k.deleteRegistrations.get(o)
        else k.deleteRegistrations.get(o) + 1))
      .with("calls", SLOTS.mapBy(s => {
        val c = k.calls.get(s)
        if (FAULT == "forget_registered" and not(c.permitted)) c else closingCall(c)
      }))
  }
  action ExpireClose = all {
    k.closing, not(k.expired),
    k' = k.with("expired", true).with("owners", OWNERS.mapBy(o =>
      if (k.owners.get(o) == "absent") "absent" else "closed"))
      .with("deletes", if (FAULT == "sequential_close") k.deletes else OWNERS.mapBy(_ => "none"))
      .with("calls", if (FAULT == "sequential_close") k.calls
        else SLOTS.mapBy(s => clearedSends(k.calls.get(s))))
  }
  action DropOwner(owner: int): bool = all {
    OWNERS.contains(owner), not(Set("absent", "closed").contains(k.owners.get(owner))),
    k' = k.with("owners", k.owners.set(owner, "closed"))
      .with("deletes", if (FAULT == "detach_send") k.deletes else k.deletes.set(owner, "none"))
      .with("calls", SLOTS.mapBy(s => {
        val c = k.calls.get(s)
        if (c.owner != owner) c else
          if (FAULT == "detach_send") stopped(c) else clearedSends(stopped(c))
      }))
  }
  action AttemptDelete(owner: int): bool = all {
    k.deletes.get(owner) == "registered",
    k' = k.with("deletes", k.deletes.set(owner, "attempted"))
  }
  action FinishDelete(owner: int): bool = all {
    activeSend(k.deletes.get(owner)),
    k' = k.with("deletes", k.deletes.set(owner, "none"))
  }
  action step = {
    nondet slot = SLOTS.oneOf()
    nondet owner = OWNERS.oneOf()
    nondet kind = Set("cancel", "reply").oneOf()
    nondet wireId = Set(0, 1, 2).oneOf()
    any {
      Connect(owner), Register(slot, owner), PermitSend(slot), StartRequest(slot),
      MatchingResponse(slot, owner, wireId), ResponseFailure(slot), Abort(slot), DropSurface(slot),
      PublishProgress(slot, owner, wireId), TakeProgress(slot), EmitTerminal(slot), Retire(owner), RefusedRetire(owner), FaultResend(slot, owner),
      RegisterReply(slot), AttemptSend(slot, kind), FinishSend(slot, kind),
      BeginOwnerClose(owner), ExpireOwnerClose(owner), BeginClose, ExpireClose, DropOwner(owner), AttemptDelete(owner), FinishDelete(owner)
    }
  }
  // The step of the Rust replay. `step` takes `BeginClose` in most of the
  // first steps, and then each call is stopped. `Abort` and `RefusedRetire`
  // are almost always possible, and they are most of the steps. Thus a run
  // of `step` from `init` does not start a request. This step takes an
  // action that stops a call, an owner, or the client in a small part of
  // its picks. Each run of this step is a run of `step`.
  action traceStep = {
    nondet slot = SLOTS.oneOf()
    nondet owner = OWNERS.oneOf()
    nondet kind = Set("cancel", "reply").oneOf()
    nondet wireId = Set(0, 1, 2).oneOf()
    nondet roll = 0.to(39).oneOf()
    any {
      Connect(owner), Register(slot, owner), PermitSend(slot), StartRequest(slot),
      PublishProgress(slot, owner, wireId), TakeProgress(slot),
      EmitTerminal(slot), FaultResend(slot, owner),
      RegisterReply(slot), AttemptSend(slot, kind), FinishSend(slot, kind),
      ExpireOwnerClose(owner), AttemptDelete(owner), FinishDelete(owner),
      all { roll >= 20, MatchingResponse(slot, owner, wireId) },
      all { roll < 10, ResponseFailure(slot) }, all { roll < 4, Abort(slot) },
      all { roll < 3, DropSurface(slot) }, all { roll < 3, Retire(owner) },
      all { roll < 4, RefusedRetire(owner) }, all { roll == 4, BeginOwnerClose(owner) },
      all { roll == 5, DropOwner(owner) }, all { roll == 6, BeginClose },
      all { roll < 10, ExpireClose }
    }
  }
  val OneTerminal = SLOTS.forall(s => {
    val c = k.calls.get(s)
    c.delivered <= 1 and c.selected == c.first
  })
  val NoNotRunAfterPossibleSend = SLOTS.forall(s => {
    val c = k.calls.get(s)
    c.permitted implies c.selected != "not_submitted"
  })
  val NoAutomaticResend = SLOTS.forall(s => k.calls.get(s).posts <= 1)
  val NoCrossConnection = not(k.bad.contains("cross_owner"))
  val NoPermissionAfterStop = not(k.bad.contains("late_permission"))
  val RetirementChangesOnlyPhase = not(k.bad.contains("retire_changes_state"))
  val SelectedRequestReleased = SLOTS.forall(s => {
    val c = k.calls.get(s)
    c.selected != "none" implies not(c.network)
  })
  val CancelRequiresSubmission = SLOTS.forall(s => {
    val c = k.calls.get(s)
    activeSend(c.cancel) implies (c.permitted and c.posts > 0)
  })
  val OneDeletePerOwner = OWNERS.forall(o => k.deleteRegistrations.get(o) <= 1)
  val LocalClosePreservesOtherOwner = not(k.bad.contains("cross_close"))
  val ClosedOwnerSettled = SLOTS.forall(s => {
    val c = k.calls.get(s)
    (c.used and k.owners.get(c.owner) == "closed") implies c.selected != "none"
  })
  val SelectedTerminalEnabled = SLOTS.forall(s =>
    emissionEligible(k.calls.get(s)) implies emissionPermitted(k.calls.get(s)))
  val DroppedSurfaceReleased = SLOTS.forall(s => {
    val c = k.calls.get(s)
    not(c.live) implies (not(c.network) and not(c.final) and c.progress == 0)
  })
  val BoundedRetainedOutput = SLOTS.forall(s => {
    val c = k.calls.get(s)
    c.progress <= 1 and (c.delivered > 0 implies (not(c.final) and c.progress == 0))
  })
  val CleanupOwned = OWNERS.forall(o => activeSend(k.deletes.get(o)) implies k.owners.get(o) != "closed")
    and SLOTS.forall(s => {
    val c = k.calls.get(s)
    (activeSend(c.cancel) or activeSend(c.reply)) implies k.owners.get(c.owner) != "closed"
  })
  val SingleShutdownDeadline = k.expired implies (OWNERS.forall(o => not(activeSend(k.deletes.get(o))))
    and SLOTS.forall(s => {
    val c = k.calls.get(s)
    not(activeSend(c.cancel)) and not(activeSend(c.reply))
  }))
  val AbortIsLocal = SLOTS.forall(s => {
    val c = k.calls.get(s)
    c.aborted implies c.selected != "none"
  })
  val Safe = all {
    OneTerminal, NoNotRunAfterPossibleSend, NoAutomaticResend, NoCrossConnection,
    NoPermissionAfterStop, RetirementChangesOnlyPhase, LocalClosePreservesOtherOwner, ClosedOwnerSettled,
    SelectedTerminalEnabled, DroppedSurfaceReleased, BoundedRetainedOutput,
    CleanupOwned, SingleShutdownDeadline, AbortIsLocal, SelectedRequestReleased,
    CancelRequiresSubmission, OneDeletePerOwner
  }
  run submittedSeedTest = init.then(Connect(0))
    .then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0))
    .then(Register(1, 0)).then(PermitSend(1)).then(StartRequest(1))
    .expect(k == SUBMITTED and Safe)
  run closeDoesNotRepeatDeleteTest = init.then(Connect(0)).then(BeginOwnerClose(0))
    .then(AttemptDelete(0)).then(FinishDelete(0)).then(BeginClose)
    .expect(Safe and k.deleteRegistrations.get(0) == 1 and k.deletes.get(0) == "none")
  run permittedNotStartedAbortTest = init.then(Connect(0)).then(Register(0, 0))
    .then(PermitSend(0)).then(Abort(0))
    .expect(Safe and k.calls.get(0).selected == "uncertain" and k.calls.get(0).cancel == "none")
  run mixedSeedTest = init.then(Connect(0))
    .then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Register(1, 0))
    .expect(k == MIXED and Safe)
  run known404Test = initSubmitted.then(Retire(0)).then(MatchingResponse(0, 0, 0))
    .expect(Safe and k.calls.get(0).selected == "known" and k.calls.get(1).network
      and k.owners.get(0) == "retired")
  // Connect or whole-response expiry after submission is a transport failure.
  // Progress is not a final result. The sibling keeps its own request.
  run callDeadlineAfterProgressTest = initSubmitted.then(PublishProgress(0,0,0))
    .then(TakeProgress(0)).then(ResponseFailure(0)).then(MatchingResponse(0,0,0))
    .then(EmitTerminal(0)).then(MatchingResponse(1,0,1)).then(EmitTerminal(1))
    .expect(Safe and k.calls.get(0).selected=="uncertain" and k.calls.get(0).posts==1
      and k.calls.get(1).selected=="known" and k.calls.get(1).posts==1 and k.owners.get(0)=="open")
  run responseWinsDeadlineTest = initSubmitted.then(MatchingResponse(0,0,0))
    .then(ResponseFailure(0)).fail()
  run failed404Test = initSubmitted.then(Retire(0)).then(ResponseFailure(0))
    .expect(Safe and k.calls.get(0).selected == "uncertain" and k.calls.get(1).network)
  run abortBetweenRetireAndResponseTest = initSubmitted.then(Retire(0)).then(Abort(0))
    .then(MatchingResponse(0, 0, 0)).expect(Safe and k.calls.get(0).selected == "uncertain")
  run reply404KeepsRequestTest = initSubmitted.then(RegisterReply(0)).then(AttemptSend(0, "reply"))
    .then(Retire(0)).then(FinishSend(0, "reply")).then(MatchingResponse(0, 0, 0))
    .expect(Safe and k.calls.get(0).selected == "known" and k.calls.get(1).network)
  run cancel404KeepsSiblingTest = initSubmitted.then(Abort(0)).then(AttemptSend(0, "cancel"))
    .then(Retire(0)).then(FinishSend(0, "cancel")).then(MatchingResponse(1, 0, 1))
    .expect(Safe and k.calls.get(0).selected == "uncertain" and k.calls.get(1).selected == "known")
  run closing404DoesNothingTest = initSubmitted.then(BeginOwnerClose(0)).then(RefusedRetire(0))
    .expect(Safe and k.owners.get(0) == "closing" and k.deleteRegistrations.get(0) == 1
      and k.deletes.get(0) == "registered" and k.calls.get(0).cancel == "registered")
  run ownerCloseKeepsOtherTest = init.then(Connect(0)).then(Connect(1))
    .then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0))
    .then(Register(1, 1)).then(PermitSend(1)).then(StartRequest(1))
    .then(BeginOwnerClose(0)).then(EmitTerminal(0)).then(ExpireOwnerClose(0))
    .then(MatchingResponse(1, 1, 0)).then(EmitTerminal(1))
    .expect(Safe and k.owners.get(0) == "closed" and k.owners.get(1) == "open"
      and k.calls.get(1).selected == "known")
  run selectedSeedTest = initSubmitted.then(MatchingResponse(0, 0, 0))
    .expect(k == SELECTED and Safe)
  run responseWinsTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0))
    .then(StartRequest(0)).then(MatchingResponse(0, 0, 0)).then(Abort(0)).then(EmitTerminal(0))
    .expect(Safe and k.calls.get(0).selected == "known")
  run abortWinsTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0))
    .then(StartRequest(0)).then(Abort(0)).then(MatchingResponse(0, 0, 0)).then(EmitTerminal(0))
    .expect(Safe and k.calls.get(0).selected == "uncertain" and k.calls.get(0).cancel == "registered")
  run closeRegisteredTest = init.then(Connect(0)).then(Register(0, 0)).then(BeginClose)
    .then(ExpireClose).then(EmitTerminal(0)).expect(Safe and k.calls.get(0).selected == "not_submitted")
  run dropAfterSelectionTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0))
    .then(StartRequest(0)).then(MatchingResponse(0, 0, 0)).then(DropSurface(0))
    .then(MatchingResponse(0, 0, 0)).expect(Safe and not(k.calls.get(0).final))
  run terminalWhileReplyPendingTest = init.then(Connect(0)).then(Register(0, 0))
    .then(PermitSend(0)).then(StartRequest(0)).then(RegisterReply(0))
    .then(MatchingResponse(0, 0, 0)).then(EmitTerminal(0))
    .expect(Safe and k.calls.get(0).reply == "registered")
  run progressReplacedTest = init.then(Connect(0)).then(Register(0, 0))
    .then(PermitSend(0)).then(StartRequest(0))
    .then(PublishProgress(0, 0, 0)).then(PublishProgress(0, 0, 0))
    .then(MatchingResponse(0, 0, 0)).then(EmitTerminal(0)).expect(Safe)
  run oneGroupDeadlineTest = init.then(Connect(0)).then(Connect(1))
    .then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Abort(0))
    .then(Register(1, 1)).then(PermitSend(1)).then(StartRequest(1)).then(RegisterReply(1))
    .then(BeginClose).then(ExpireClose).then(EmitTerminal(0)).then(EmitTerminal(1))
    .expect(Safe and k.calls.get(0).cancel == "none" and k.calls.get(1).reply == "none")
}
module mcp_lifecycle_fixed {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="none").*
}
module mcp_lifecycle_three {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1, 2), FAULT="none").*
  run retiredSiblingAndNewOwnerTest = init.then(Connect(0))
    .then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0))
    .then(Register(1, 0)).then(PermitSend(1)).then(StartRequest(1))
    .then(Retire(0)).then(ResponseFailure(0)).then(Connect(1))
    .then(Register(2, 1)).then(PermitSend(2)).then(StartRequest(2))
    .then(MatchingResponse(1, 0, 1)).then(MatchingResponse(2, 1, 0))
    .expect(Safe and k.calls.get(1).selected == "known" and k.calls.get(2).selected == "known")
}

module mcp_lifecycle_overwrite {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="overwrite").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(MatchingResponse(0, 0, 0)).then(Abort(0))
    .expect(not(OneTerminal))
}

module mcp_lifecycle_double_final {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="double_final").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(MatchingResponse(0, 0, 0)).then(EmitTerminal(0)).then(EmitTerminal(0))
    .expect(not(OneTerminal))
}

module mcp_lifecycle_not_run {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="not_run").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Abort(0))
    .expect(not(NoNotRunAfterPossibleSend))
}

module mcp_lifecycle_retry {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="retry").*
  run counterexampleTest = initSubmitted.then(Retire(0)).then(FaultResend(0, 0))
    .then(Connect(1)).then(FaultResend(1, 1))
    .expect(not(NoAutomaticResend) and k.calls.get(0).posts == 2 and k.calls.get(1).posts == 2)
}

module mcp_lifecycle_cross_owner {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="cross_owner").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Connect(1)).then(MatchingResponse(0, 1, 0))
    .expect(not(NoCrossConnection))
}

module mcp_lifecycle_late_permission {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="late_permission").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Register(1, 0)).then(Retire(0)).then(PermitSend(1))
    .expect(not(NoPermissionAfterStop))
}

module mcp_lifecycle_retire_cancels {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="retire_cancels").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Register(1, 0)).then(PermitSend(1)).then(StartRequest(1)).then(Retire(0)).then(MatchingResponse(1, 0, 1))
    .expect(not(RetirementChangesOnlyPhase))
}

module mcp_lifecycle_forget_registered {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="forget_registered").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(BeginClose).then(ExpireClose)
    .expect(not(ClosedOwnerSettled))
}

module mcp_lifecycle_emit_waits {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="emit_waits").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Abort(0))
    .expect(not(SelectedTerminalEnabled))
}

module mcp_lifecycle_late_retention {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="late_retention").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(DropSurface(0)).then(MatchingResponse(0, 0, 0))
    .expect(not(DroppedSurfaceReleased))
}

module mcp_lifecycle_queue_progress {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="queue_progress").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(PublishProgress(0, 0, 0)).then(PublishProgress(0, 0, 0))
    .expect(not(BoundedRetainedOutput))
}

module mcp_lifecycle_detach_send {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="detach_send").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Abort(0)).then(DropOwner(0))
    .expect(not(CleanupOwned))
}

module mcp_lifecycle_sequential_close {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="sequential_close").*
  run counterexampleTest = init.then(Connect(0)).then(BeginClose).then(ExpireClose)
    .expect(not(SingleShutdownDeadline))
}

module mcp_lifecycle_abort_waits {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="abort_waits").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(PermitSend(0)).then(StartRequest(0)).then(Abort(0))
    .expect(not(AbortIsLocal))
}

module mcp_lifecycle_cross_close {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="cross_close").*
  run counterexampleTest = init.then(Connect(0)).then(Connect(1))
    .then(Register(0, 1)).then(PermitSend(0)).then(StartRequest(0))
    .then(BeginOwnerClose(0)).expect(not(LocalClosePreservesOtherOwner))
}

module mcp_lifecycle_abort_keeps_request {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="abort_keeps_request").*
  run counterexampleTest = initSubmitted.then(Abort(0)).expect(not(SelectedRequestReleased))
}
module mcp_lifecycle_unsent_cancel {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="unsent_cancel").*
  run counterexampleTest = init.then(Connect(0)).then(Register(0, 0)).then(Abort(0))
    .expect(not(CancelRequiresSubmission))
}
module mcp_lifecycle_duplicate_delete {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="duplicate_delete").*
  run counterexampleTest = init.then(Connect(0)).then(BeginOwnerClose(0))
    .then(AttemptDelete(0)).then(FinishDelete(0)).then(BeginClose).expect(not(OneDeletePerOwner))
}

module mcp_lifecycle_retire_selects {
  import mcp_lifecycle_protocol(SLOTS=Set(0, 1), FAULT="retire_selects").*
  run counterexampleTest = initSubmitted.then(Retire(0)).expect(not(RetirementChangesOnlyPhase))
}
