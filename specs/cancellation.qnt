// API-boundary cancellation protocol. No clock, scheduler fairness, memory
// instructions, or futures-internal synchronization is modeled. Abort denotes
// completed publication, not an overlapping caller paused before notification.
module cancellation_protocol {
  const LAST_WAITER_ONLY: bool
  const RESET_ON_REPEAT: bool
  const ISOLATED_CLONE: bool
  const CANCEL_ON_DROP: bool

  type Wait = { phase: str, signal: int, waker: int }
  type State = {
    handles: Set[int], cloneMade: bool, flags: int -> bool,
    waits: int -> Wait, last: int, woke: Set[int]
  }
  type Ghost = { explicitAbort: bool, badLatePoll: bool }
  var k: State
  var g: Ghost

  pure val HANDLES = Set(0, 1)
  pure val SLOTS = Set(0, 1)
  pure val EMPTY_WAIT: Wait = { phase: "absent", signal: 0, waker: 0 }
  pure val EMPTY: State = {
    handles: Set(0), cloneMade: false, flags: Map(0 -> false, 1 -> false),
    waits: Map(0 -> EMPTY_WAIT, 1 -> EMPTY_WAIT), last: -1, woke: Set()
  }
  action init = all {
    k' = EMPTY,
    g' = { explicitAbort: false, badLatePoll: false }
  }

  action CloneSignal = all {
    k.handles.contains(0), not(k.cloneMade),
    k' = k.with("handles", k.handles.union(Set(1)))
      .with("cloneMade", true).with("flags", k.flags.set(1, k.flags.get(0))),
    g' = g
  }

  action NewWait(slot: int, signal: int): bool = all {
    SLOTS.contains(slot), k.handles.contains(signal),
    k.waits.get(slot).phase == "absent",
    k' = k.with("waits", k.waits.set(slot,
      { phase: "unpolled", signal: signal, waker: 2 * slot })),
    g' = g
  }

  action PollWait(slot: int, registration: int): bool = {
    val w = k.waits.get(slot)
    val ready = k.flags.get(w.signal)
    val key = 2 * slot + registration
    all {
      SLOTS.contains(slot), Set(0, 1).contains(registration),
      Set("unpolled", "pending", "ready").contains(w.phase),
      k' = k.with("waits", k.waits.set(slot,
        w.with("phase", if (ready) "ready" else "pending").with("waker", key)))
        .with("last", if (ready) k.last else slot)
        .with("woke", if (ready) k.woke else k.woke.exclude(Set(w.waker, key))),
      g' = g.with("badLatePoll", g.badLatePoll or (g.explicitAbort and not(ready)))
    }
  }

  action Abort(signal: int): bool = {
    val nextFlag = not(RESET_ON_REPEAT and k.flags.get(signal))
    val nextFlags = if (ISOLATED_CLONE) k.flags.set(signal, nextFlag)
      else HANDLES.mapBy(_ => nextFlag)
    val pending = SLOTS.filter(slot =>
      k.waits.get(slot).phase == "pending"
      and (not(ISOLATED_CLONE) or k.waits.get(slot).signal == signal)
      and (not(LAST_WAITER_ONLY) or slot == k.last))
    all {
      k.handles.contains(signal),
      k' = k.with("flags", nextFlags)
        .with("woke", k.woke.union(pending.map(slot => k.waits.get(slot).waker))),
      g' = g.with("explicitAbort", true)
    }
  }

  action DropWait(slot: int): bool = all {
    SLOTS.contains(slot),
    Set("unpolled", "pending", "ready").contains(k.waits.get(slot).phase),
    k' = k.with("waits", k.waits.set(slot, k.waits.get(slot).with("phase", "dropped")))
      .with("flags", if (CANCEL_ON_DROP) HANDLES.mapBy(_ => true) else k.flags),
    g' = g
  }

  action DropSignal(signal: int): bool = all {
    k.handles.contains(signal),
    k' = k.with("handles", k.handles.exclude(Set(signal)))
      .with("flags", if (CANCEL_ON_DROP) HANDLES.mapBy(_ => true) else k.flags),
    g' = g
  }

  action step = {
    nondet slot = SLOTS.oneOf()
    nondet signal = HANDLES.oneOf()
    nondet registration = Set(0, 1).oneOf()
    any {
      CloneSignal, NewWait(slot, signal), PollWait(slot, registration),
      Abort(signal), DropWait(slot), DropSignal(signal)
    }
  }

  val StickyCancellation = g.explicitAbort implies k.flags.get(0)
  val ClonesAgree = k.cloneMade implies k.flags.get(0) == k.flags.get(1)
  val RegisteredWaitersNotified = SLOTS.forall(slot =>
    (g.explicitAbort and k.waits.get(slot).phase == "pending")
      implies k.woke.contains(k.waits.get(slot).waker))
  val LatePollReady = not(g.badLatePoll)
  val DropsDoNotCancel = g.explicitAbort or HANDLES.forall(h => not(k.flags.get(h)))
  val Safe = all {
    StickyCancellation, ClonesAgree, RegisteredWaitersNotified,
    LatePollReady, DropsDoNotCancel
  }

  run twoWaitersTest = init.then(CloneSignal).then(NewWait(0, 0)).then(NewWait(1, 1))
    .then(PollWait(0, 0)).then(PollWait(1, 0)).then(Abort(0))
    .expect(Safe and k.woke == Set(0, 2))
  run lateWaitTest = init.then(Abort(0)).then(NewWait(0, 0)).then(PollWait(0, 0))
    .expect(Safe and k.waits.get(0).phase == "ready")
  run lateCloneTest = init.then(Abort(0)).then(CloneSignal).then(NewWait(0, 1))
    .then(PollWait(0, 0)).expect(Safe and k.waits.get(0).phase == "ready")
  run unpolledWaitTest = init.then(NewWait(0, 0)).then(Abort(0)).then(PollWait(0, 0))
    .expect(Safe and k.waits.get(0).phase == "ready" and k.woke == Set())
  run replacementWakerTest = init.then(NewWait(0, 0)).then(PollWait(0, 0))
    .then(PollWait(0, 1)).then(Abort(0)).expect(Safe and k.woke == Set(1))
  run dropWaitTest = init.then(NewWait(0, 0)).then(NewWait(1, 0))
    .then(PollWait(0, 0)).then(PollWait(1, 0)).then(DropWait(0)).then(Abort(0))
    .expect(Safe and k.woke == Set(2))
  run dropLastSignalTest = init.then(NewWait(0, 0)).then(PollWait(0, 0))
    .then(DropSignal(0)).then(PollWait(0, 1))
    .expect(Safe and k.waits.get(0).phase == "pending" and k.woke == Set())
  run waitOutlivesOwnHandleTest = init.then(CloneSignal).then(NewWait(0, 0))
    .then(PollWait(0, 0)).then(DropSignal(0)).then(Abort(1))
    .expect(Safe and k.woke == Set(0))
  run repeatAbortTest = init.then(CloneSignal).then(Abort(1)).then(Abort(0))
    .then(NewWait(0, 1)).then(PollWait(0, 0)).then(PollWait(0, 1))
    .expect(Safe and k.waits.get(0).phase == "ready")
}

module cancellation_fixed {
  import cancellation_protocol(LAST_WAITER_ONLY=false, RESET_ON_REPEAT=false,
    ISOLATED_CLONE=false, CANCEL_ON_DROP=false).*
}
module cancellation_last_waiter {
  import cancellation_protocol(LAST_WAITER_ONLY=true, RESET_ON_REPEAT=false,
    ISOLATED_CLONE=false, CANCEL_ON_DROP=false).*
  run counterexampleTest = init.then(NewWait(0, 0)).then(NewWait(1, 0))
    .then(PollWait(0, 0)).then(PollWait(1, 0)).then(Abort(0))
    .expect(not(RegisteredWaitersNotified))
}
module cancellation_reset {
  import cancellation_protocol(LAST_WAITER_ONLY=false, RESET_ON_REPEAT=true,
    ISOLATED_CLONE=false, CANCEL_ON_DROP=false).*
  run counterexampleTest = init.then(Abort(0)).then(Abort(0))
    .expect(not(StickyCancellation))
  run latePollCounterexampleTest = init.then(Abort(0)).then(Abort(0))
    .then(NewWait(0, 0)).then(PollWait(0, 0)).expect(not(LatePollReady))
}
module cancellation_isolated {
  import cancellation_protocol(LAST_WAITER_ONLY=false, RESET_ON_REPEAT=false,
    ISOLATED_CLONE=true, CANCEL_ON_DROP=false).*
  run counterexampleTest = init.then(CloneSignal).then(Abort(0))
    .expect(not(ClonesAgree))
}
module cancellation_drop {
  import cancellation_protocol(LAST_WAITER_ONLY=false, RESET_ON_REPEAT=false,
    ISOLATED_CLONE=false, CANCEL_ON_DROP=true).*
  run counterexampleTest = init.then(NewWait(0, 0)).then(DropSignal(0))
    .expect(not(DropsDoNotCancel))
}
