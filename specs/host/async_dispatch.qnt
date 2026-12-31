// Host controller tool dispatch, timeout handoff, sync grace, FIFO queue, and single delivery.
module async_dispatch_protocol {
  const ALLOW_SIGNAL_LEAK_ON_HANDOFF: bool
  const ALLOW_DROP_NON_IDEMPOTENT_SYNC: bool
  const ALLOW_OVER_CAPACITY: bool
  const ALLOW_DOUBLE_DELIVER: bool

  pure val MAX_RUNNING = 1
  pure val MAX_QUEUED = 2

  type State = {
    fgPhase: str,
    fgDropSafe: bool,
    bgRunning: int,
    bgQueued: int,
    bgFinished: int,
    bgDelivered: int,
    bgConsumed: int,
    bgCancelledByRunAbort: int,
    totalStarted: int,
  }

  var k: State

  pure val EMPTY: State = {
    fgPhase: "idle",
    fgDropSafe: true,
    bgRunning: 0,
    bgQueued: 0,
    bgFinished: 0,
    bgDelivered: 0,
    bgConsumed: 0,
    bgCancelledByRunAbort: 0,
    totalStarted: 0,
  }

  action init = {
    k' = EMPTY
  }

  action StartSync(drop_safe: bool): bool = all {
    k.fgPhase == "idle",
    k' = k.with("fgPhase", "sync_running").with("fgDropSafe", drop_safe),
  }

  action FinishSyncFg = all {
    k.fgPhase == "sync_running",
    k' = k.with("fgPhase", "done_ok"),
  }

  action TimeoutSync = all {
    k.fgPhase == "sync_running",
    k' = k.with("fgPhase", "sync_grace"),
  }

  action FinishSyncGrace = all {
    k.fgPhase == "sync_grace",
    k' = k.with("fgPhase", "done_ok"),
  }

  action ExpireSyncGrace = all {
    k.fgPhase == "sync_grace",
    k' = k.with(
      "fgPhase",
      if (k.fgDropSafe or ALLOW_DROP_NON_IDEMPOTENT_SYNC) "done_error" else "done_uncertain"
    ),
  }

  action StartAsyncFg = all {
    k.fgPhase == "idle",
    k' = k.with("fgPhase", "async_running").with("fgDropSafe", true),
  }

  action FinishAsyncFg = all {
    k.fgPhase == "async_running",
    k' = k.with("fgPhase", "done_ok"),
  }

  // Timeout or Ctrl-B detaches the live foreground async tool to JobSupervisor.
  action DetachAsyncFg = all {
    k.fgPhase == "async_running",
    k.bgRunning < MAX_RUNNING,
    k.totalStarted < 4,
    k' = k
      .with("fgPhase", "done_backgrounded")
      .with("bgRunning", k.bgRunning + 1)
      .with("totalStarted", k.totalStarted + 1),
  }

  // AlwaysAsync or Async(run_in_background: true) enqueues immediately.
  action StartAlwaysAsync = all {
    k.fgPhase == "idle",
    k.bgRunning < MAX_RUNNING or k.bgQueued < MAX_QUEUED,
    k.totalStarted < 4,
    val startsRunning = k.bgRunning < MAX_RUNNING or ALLOW_OVER_CAPACITY
    k' = k
      .with("fgPhase", "done_backgrounded")
      .with("bgRunning", if (startsRunning) k.bgRunning + 1 else k.bgRunning)
      .with("bgQueued", if (startsRunning) k.bgQueued else k.bgQueued + 1)
      .with("totalStarted", k.totalStarted + 1),
  }

  // Aborting the foreground run cancels an in-flight foreground async call,
  // and must never cancel already-backgrounded jobs.
  action AbortFgRun = all {
    k.fgPhase == "async_running" or (k.fgPhase == "done_backgrounded" and k.bgRunning > 0),
    val leaked = if (ALLOW_SIGNAL_LEAK_ON_HANDOFF and k.fgPhase == "done_backgrounded" and k.bgRunning > 0) 1 else 0
    k' = k
      .with("fgPhase", if (k.fgPhase == "async_running") "done_error" else k.fgPhase)
      .with("bgCancelledByRunAbort", k.bgCancelledByRunAbort + leaked),
  }

  // A running background job finishes and promotes the next FIFO queued job.
  action FinishBgJob = all {
    k.bgRunning > 0,
    val promote = if (k.bgQueued > 0 and k.bgRunning - 1 < MAX_RUNNING) 1 else 0
    k' = k
      .with("bgRunning", k.bgRunning - 1 + promote)
      .with("bgQueued", k.bgQueued - promote)
      .with("bgFinished", k.bgFinished + 1),
  }

  // Terminal manage_job output read consumes one finished job before delivery.
  action ManageJobConsume = all {
    k.bgFinished > 0,
    k' = k
      .with("bgFinished", k.bgFinished - 1)
      .with("bgConsumed", k.bgConsumed + 1),
  }

  // manage_job cancel stops one running job, returns its terminal status to the model,
  // marks it consumed, and promotes the next FIFO queued job.
  action ManageJobCancel = all {
    k.bgRunning > 0,
    val promote = if (k.bgQueued > 0 and k.bgRunning - 1 < MAX_RUNNING) 1 else 0
    k' = k
      .with("bgRunning", k.bgRunning - 1 + promote)
      .with("bgQueued", k.bgQueued - promote)
      .with("bgConsumed", k.bgConsumed + 1),
  }

  // Host /tasks stop cancels a running job without consuming, so deliver_pending
  // emits one non-waking cancellation observation.
  action HostCancel = all {
    k.bgRunning > 0,
    val promote = if (k.bgQueued > 0 and k.bgRunning - 1 < MAX_RUNNING) 1 else 0
    k' = k
      .with("bgRunning", k.bgRunning - 1 + promote)
      .with("bgQueued", k.bgQueued - promote)
      .with("bgFinished", k.bgFinished + 1),
  }

  // deliver_pending commits one durable observation per finished unconsumed job.
  action DeliverJobs = all {
    k.bgFinished > 0 or (ALLOW_DOUBLE_DELIVER and k.bgDelivered > 0),
    val added = if (k.bgFinished > 0) k.bgFinished else 1
    k' = k
      .with("bgFinished", 0)
      .with("bgDelivered", k.bgDelivered + added),
  }

  action ResetFg = all {
    Set("done_ok", "done_error", "done_uncertain", "done_backgrounded").contains(k.fgPhase),
    k' = k.with("fgPhase", "idle").with("fgDropSafe", true),
  }

  action step = {
    nondet drop_safe = Set(true, false).oneOf()
    any {
      StartSync(drop_safe),
      FinishSyncFg,
      TimeoutSync,
      FinishSyncGrace,
      ExpireSyncGrace,
      StartAsyncFg,
      FinishAsyncFg,
      DetachAsyncFg,
      StartAlwaysAsync,
      AbortFgRun,
      FinishBgJob,
      ManageJobConsume,
      ManageJobCancel,
      HostCancel,
      DeliverJobs,
      ResetFg,
    }
  }

  val CapacityRespected = k.bgRunning <= MAX_RUNNING and k.bgQueued <= MAX_QUEUED
  val NonIdempotentSyncTimeoutIsUncertain =
    (k.fgPhase == "done_error") implies k.fgDropSafe
  val HandoffSeversRunAbort = k.bgCancelledByRunAbort == 0
  val SingleDelivery = k.bgDelivered + k.bgConsumed <= k.totalStarted
  val JobConservation = k.bgRunning + k.bgQueued + k.bgFinished + k.bgDelivered + k.bgConsumed == k.totalStarted
  val Safe = all {
    CapacityRespected,
    NonIdempotentSyncTimeoutIsUncertain,
    HandoffSeversRunAbort,
    SingleDelivery,
    JobConservation,
  }

  run syncNonIdempotentUncertainTest = init
    .then(StartSync(false)).then(TimeoutSync).then(ExpireSyncGrace)
    .expect(Safe and k.fgPhase == "done_uncertain")
  run syncDropSafeErrorTest = init
    .then(StartSync(true)).then(TimeoutSync).then(ExpireSyncGrace)
    .expect(Safe and k.fgPhase == "done_error")
  run asyncHandoffSurvivesRunAbortTest = init
    .then(StartAsyncFg).then(DetachAsyncFg).then(AbortFgRun).then(FinishBgJob).then(DeliverJobs)
    .expect(Safe and k.bgDelivered == 1 and k.bgCancelledByRunAbort == 0)
  run fifoQueueAndConsumeTest = init
    .then(StartAlwaysAsync).then(ResetFg).then(StartAlwaysAsync)
    .then(FinishBgJob).then(ManageJobConsume).then(FinishBgJob).then(DeliverJobs)
    .expect(Safe and k.bgConsumed == 1 and k.bgDelivered == 1 and k.bgRunning == 0 and k.bgQueued == 0)
}

module async_dispatch_fixed {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
  ).*
}

module async_dispatch_signal_leak {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=true,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
  ).*
  run counterexampleTest = init.then(StartAsyncFg).then(DetachAsyncFg).then(AbortFgRun)
    .expect(not(HandoffSeversRunAbort))
}

module async_dispatch_drop_non_idempotent {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=true,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
  ).*
  run counterexampleTest = init.then(StartSync(false)).then(TimeoutSync).then(ExpireSyncGrace)
    .expect(not(NonIdempotentSyncTimeoutIsUncertain))
}

module async_dispatch_over_capacity {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=true,
    ALLOW_DOUBLE_DELIVER=false,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(ResetFg).then(StartAlwaysAsync)
    .expect(not(CapacityRespected))
}

module async_dispatch_double_deliver {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=true,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(FinishBgJob).then(DeliverJobs).then(DeliverJobs)
    .expect(not(SingleDelivery))
}
