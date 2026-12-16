// Fixed-trace instrumentation only. Each action delegates once to the checked
// cancellation protocol. Explicit action tags are needed for quint test traces.
module cancellation_trace {
  import cancellation_protocol(LAST_WAITER_ONLY=false, RESET_ON_REPEAT=false, ISOLATED_CLONE=false, CANCEL_ON_DROP=false).* from "../../../../specs/cancellation"
  type Picks = { slot: int, signal: int, registration: int }
  pure val PICKS: Picks = { slot: 0, signal: 0, registration: 0 }
  var taken: { tag: str, value: Picks }
  action mark(tag: str, value: Picks): bool = taken' = { tag: tag, value: value }
  action Tinit = all { init, mark("init", PICKS) }
  action TCloneSignal = all { CloneSignal, mark("CloneSignal", PICKS) }
  action TNewWait(slot: int, signal: int): bool = all {
    NewWait(slot, signal), mark("NewWait", PICKS.with("slot",slot).with("signal",signal)) }
  action TPollWait(slot: int, registration: int): bool = all {
    PollWait(slot, registration), mark("PollWait", PICKS.with("slot",slot).with("registration",registration)) }
  action TAbort(signal: int): bool = all { Abort(signal), mark("Abort", PICKS.with("signal",signal)) }
  action TDropWait(slot: int): bool = all { DropWait(slot), mark("DropWait", PICKS.with("slot",slot)) }
  action TDropSignal(signal: int): bool = all { DropSignal(signal), mark("DropSignal", PICKS.with("signal",signal)) }
  run refine_twoWaitersTest = Tinit.then(TCloneSignal).then(TNewWait(0, 0)).then(TNewWait(1, 1))
    .then(TPollWait(0, 0)).then(TPollWait(1, 0)).then(TAbort(0))
    .expect(Safe and k.woke == Set(0, 2))
  run refine_lateWaitTest = Tinit.then(TAbort(0)).then(TNewWait(0, 0)).then(TPollWait(0, 0))
    .expect(Safe and k.waits.get(0).phase == "ready")
  run refine_lateCloneTest = Tinit.then(TAbort(0)).then(TCloneSignal).then(TNewWait(0, 1))
    .then(TPollWait(0, 0)).expect(Safe and k.waits.get(0).phase == "ready")
  run refine_unpolledWaitTest = Tinit.then(TNewWait(0, 0)).then(TAbort(0)).then(TPollWait(0, 0))
    .expect(Safe and k.waits.get(0).phase == "ready" and k.woke == Set())
  run refine_replacementWakerTest = Tinit.then(TNewWait(0, 0)).then(TPollWait(0, 0))
    .then(TPollWait(0, 1)).then(TAbort(0)).expect(Safe and k.woke == Set(1))
  run refine_dropWaitTest = Tinit.then(TNewWait(0, 0)).then(TNewWait(1, 0))
    .then(TPollWait(0, 0)).then(TPollWait(1, 0)).then(TDropWait(0)).then(TAbort(0))
    .expect(Safe and k.woke == Set(2))
  run refine_dropLastSignalTest = Tinit.then(TNewWait(0, 0)).then(TPollWait(0, 0))
    .then(TDropSignal(0)).then(TPollWait(0, 1))
    .expect(Safe and k.waits.get(0).phase == "pending" and k.woke == Set())
  run refine_waitOutlivesOwnHandleTest = Tinit.then(TCloneSignal).then(TNewWait(0, 0))
    .then(TPollWait(0, 0)).then(TDropSignal(0)).then(TAbort(1))
    .expect(Safe and k.woke == Set(0))
  run refine_repeatAbortTest = Tinit.then(TCloneSignal).then(TAbort(1)).then(TAbort(0))
    .then(TNewWait(0, 1)).then(TPollWait(0, 0)).then(TPollWait(0, 1))
    .expect(Safe and k.waits.get(0).phase == "ready")
}
