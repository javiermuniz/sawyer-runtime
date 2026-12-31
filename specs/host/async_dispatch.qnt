// Host controller tool dispatch, timeout handoff, over-capacity detach,
// uncommitted-job deferral, refused commit cleanup (finished, running, and queued),
// atomic delivery failure, sync grace, FIFO queue, and single delivery.
module async_dispatch_protocol {
  const ALLOW_SIGNAL_LEAK_ON_HANDOFF: bool
  const ALLOW_DROP_NON_IDEMPOTENT_SYNC: bool
  const ALLOW_OVER_CAPACITY: bool
  const ALLOW_DOUBLE_DELIVER: bool
  const ALLOW_DELIVER_BEFORE_COMMIT: bool
  const ALLOW_STUCK_DEFERRED_ON_REFUSE: bool
  const ALLOW_PARTIAL_REPORT_ON_FAILURE: bool

  pure val MAX_RUNNING = 1
  pure val MAX_QUEUED = 2

  type State = {
    fgPhase: str,
    fgDropSafe: bool,
    bgSlotted: int,
    bgOverflow: int,
    q0: str,
    q1: str,
    bgFinished: int,
    uncommitted: str,
    bgOrphanSlotted: int,
    bgOrphanOverflow: int,
    bgOrphanFinished: int,
    bgDeferred: int,
    bgDelivered: int,
    bgConsumed: int,
    bgDiscarded: int,
    bgLost: int,
    bgCancelledByRunAbort: int,
    totalStarted: int,
  }

  var k: State

  pure val EMPTY: State = {
    fgPhase: "idle",
    fgDropSafe: true,
    bgSlotted: 0,
    bgOverflow: 0,
    q0: "none",
    q1: "none",
    bgFinished: 0,
    uncommitted: "none",
    bgOrphanSlotted: 0,
    bgOrphanOverflow: 0,
    bgOrphanFinished: 0,
    bgDeferred: 0,
    bgDelivered: 0,
    bgConsumed: 0,
    bgDiscarded: 0,
    bgLost: 0,
    bgCancelledByRunAbort: 0,
    totalStarted: 0,
  }

  pure def queuedCount(s: State): int =
    (if (s.q0 != "none") 1 else 0) + (if (s.q1 != "none") 1 else 0)

  pure def uncommittedSlotted(u: str): int =
    if (u == "running_slotted") 1 else 0

  pure def uncommittedOverflow(u: str): int =
    if (u == "running_overflow") 1 else 0

  pure def uncommittedFinished(u: str): int =
    if (u == "finished") 1 else 0

  // Helper: release one slotted job and promote q0 if a slot opens.
  pure def releaseSlot(s: State): State = {
    val canPromote = s.q0 != "none" and s.bgSlotted - 1 < MAX_RUNNING
    if (canPromote) {
      val promoted = s.q0
      {
        ...s,
        bgSlotted: s.bgSlotted,
        q0: s.q1,
        q1: "none",
        uncommitted: if (promoted == "uncommitted") "running_slotted" else s.uncommitted,
        bgOrphanSlotted: if (promoted == "orphan") s.bgOrphanSlotted + 1 else s.bgOrphanSlotted,
      }
    } else {
      { ...s, bgSlotted: s.bgSlotted - 1 }
    }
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
  // Never kills a running tool when slots are full: detaches as overflow (`took_slot = false`).
  // The Backgrounded outcome is not yet committed until CommitBackgrounded or RefuseCommit.
  action DetachAsyncFg = all {
    k.fgPhase == "async_running",
    k.uncommitted == "none",
    k.totalStarted < 4,
    val takesSlot = k.bgSlotted < MAX_RUNNING
    k' = k
      .with("fgPhase", "bg_uncommitted")
      .with("bgSlotted", if (takesSlot) k.bgSlotted + 1 else k.bgSlotted)
      .with("bgOverflow", if (takesSlot) k.bgOverflow else k.bgOverflow + 1)
      .with("uncommitted", if (takesSlot) "running_slotted" else "running_overflow")
      .with("totalStarted", k.totalStarted + 1),
  }

  // AlwaysAsync or Async(run_in_background: true) enqueues immediately.
  // Backgrounded commit happens in a separate step (CommitBackgrounded or RefuseCommit).
  action StartAlwaysAsync = all {
    k.fgPhase == "idle",
    k.uncommitted == "none",
    k.bgSlotted + k.bgOverflow + queuedCount(k) < MAX_RUNNING + MAX_QUEUED,
    k.totalStarted < 4,
    val startsRunning = k.bgSlotted < MAX_RUNNING or ALLOW_OVER_CAPACITY
    val nextQ0 = if (startsRunning) k.q0 else if (k.q0 == "none") "uncommitted" else k.q0
    val nextQ1 = if (startsRunning) k.q1 else if (k.q0 != "none") "uncommitted" else k.q1
    k' = k
      .with("fgPhase", "bg_uncommitted")
      .with("bgSlotted", if (startsRunning) k.bgSlotted + 1 else k.bgSlotted)
      .with("q0", nextQ0)
      .with("q1", nextQ1)
      .with("uncommitted", if (startsRunning) "running_slotted" else "queued")
      .with("totalStarted", k.totalStarted + 1),
  }

  // The newly started job finishes BEFORE its Backgrounded outcome commits.
  action FinishUncommitted = all {
    k.uncommitted == "running_slotted" or k.uncommitted == "running_overflow",
    val wasSlotted = k.uncommitted == "running_slotted"
    val base = if (wasSlotted) releaseSlot(k) else k.with("bgOverflow", k.bgOverflow - 1)
    k' = base
      .with("bgFinished", base.bgFinished + 1)
      .with("uncommitted", "finished"),
  }

  // Kernel commits ToolOutcome::Backgrounded and clears any deferred mark on that job.
  action CommitBackgrounded = all {
    k.fgPhase == "bg_uncommitted",
    k.uncommitted != "none",
    val nextQ0 = if (k.q0 == "uncommitted") "committed" else k.q0
    val nextQ1 = if (k.q1 == "uncommitted") "committed" else k.q1
    k' = k
      .with("fgPhase", "done_backgrounded")
      .with("q0", nextQ0)
      .with("q1", nextQ1)
      .with("uncommitted", "none")
      .with("bgDeferred", 0),
  }

  // Run aborts before ToolOutcome::Backgrounded commits in ANY uncommitted state
  // (running_slotted, running_overflow, queued, or already finished).
  // Stream end clears deferred marks; active or queued orphans finish later and
  // are discarded with no durable observation and no stuck slot.
  action RefuseCommit = all {
    k.fgPhase == "bg_uncommitted",
    k.uncommitted != "none",
    val nextQ0 = if (k.q0 == "uncommitted") "orphan" else k.q0
    val nextQ1 = if (k.q1 == "uncommitted") "orphan" else k.q1
    k' = k
      .with("fgPhase", "done_refused")
      .with("q0", nextQ0)
      .with("q1", nextQ1)
      .with("uncommitted", "none")
      .with("bgOrphanSlotted", k.bgOrphanSlotted + uncommittedSlotted(k.uncommitted))
      .with("bgOrphanOverflow", k.bgOrphanOverflow + uncommittedOverflow(k.uncommitted))
      .with("bgOrphanFinished", k.bgOrphanFinished + uncommittedFinished(k.uncommitted))
      .with("bgDeferred", if (ALLOW_STUCK_DEFERRED_ON_REFUSE) k.bgDeferred else 0),
  }

  // Aborting the foreground run cancels an in-flight foreground async call,
  // and must never cancel already-backgrounded jobs.
  action AbortFgRun = all {
    k.fgPhase == "async_running"
      or ((k.fgPhase == "done_backgrounded" or k.fgPhase == "bg_uncommitted")
          and (k.bgSlotted + k.bgOverflow) > 0),
    val leaked =
      if (ALLOW_SIGNAL_LEAK_ON_HANDOFF and k.fgPhase != "async_running" and (k.bgSlotted + k.bgOverflow) > 0) 1 else 0
    k' = k
      .with("fgPhase", if (k.fgPhase == "async_running") "done_error" else k.fgPhase)
      .with("bgCancelledByRunAbort", k.bgCancelledByRunAbort + leaked),
  }

  // A committed slotted background job finishes and promotes the next FIFO queued job.
  action FinishSlottedBg = all {
    k.bgSlotted - uncommittedSlotted(k.uncommitted) - k.bgOrphanSlotted > 0,
    val base = releaseSlot(k)
    k' = base.with("bgFinished", base.bgFinished + 1),
  }

  // A committed overflow detached job finishes without releasing a concurrency slot.
  action FinishOverflowBg = all {
    k.bgOverflow - uncommittedOverflow(k.uncommitted) - k.bgOrphanOverflow > 0,
    k' = k
      .with("bgOverflow", k.bgOverflow - 1)
      .with("bgFinished", k.bgFinished + 1),
  }

  // An orphaned slotted job (whose Backgrounded commit was refused) finishes later,
  // frees its slot (promoting FIFO queue), and awaits discard on DeliverJobs.
  action FinishOrphanSlotted = all {
    k.bgOrphanSlotted > 0,
    val base = releaseSlot(k.with("bgOrphanSlotted", k.bgOrphanSlotted - 1))
    k' = base
      .with("bgFinished", base.bgFinished + 1)
      .with("bgOrphanFinished", base.bgOrphanFinished + 1),
  }

  // An orphaned overflow detached job finishes later and awaits discard on DeliverJobs.
  action FinishOrphanOverflow = all {
    k.bgOrphanOverflow > 0,
    k' = k
      .with("bgOverflow", k.bgOverflow - 1)
      .with("bgOrphanOverflow", k.bgOrphanOverflow - 1)
      .with("bgFinished", k.bgFinished + 1)
      .with("bgOrphanFinished", k.bgOrphanFinished + 1),
  }

  // Terminal manage_job output read consumes one committed finished job before delivery.
  action ManageJobConsume = all {
    k.bgFinished - uncommittedFinished(k.uncommitted) - k.bgOrphanFinished > 0,
    k' = k
      .with("bgFinished", k.bgFinished - 1)
      .with("bgConsumed", k.bgConsumed + 1),
  }

  // manage_job cancel stops one committed slotted job, marks it consumed, and promotes FIFO queue.
  action ManageJobCancel = all {
    k.bgSlotted - uncommittedSlotted(k.uncommitted) - k.bgOrphanSlotted > 0,
    val base = releaseSlot(k)
    k' = base.with("bgConsumed", base.bgConsumed + 1),
  }

  // Host /tasks stop cancels one committed slotted job without consuming.
  action HostCancel = all {
    k.bgSlotted - uncommittedSlotted(k.uncommitted) - k.bgOrphanSlotted > 0,
    val base = releaseSlot(k)
    k' = base.with("bgFinished", base.bgFinished + 1),
  }

  // deliver_pending commits all committed finished jobs atomically, defers an uncommitted
  // finished job, and skips/discards any orphaned job whose Backgrounded commit was refused.
  action DeliverJobs = all {
    k.bgFinished > 0 or (ALLOW_DOUBLE_DELIVER and k.bgDelivered > 0),
    val uncommFin = uncommittedFinished(k.uncommitted)
    val commFin = k.bgFinished - uncommFin - k.bgOrphanFinished
    if (k.bgFinished == 0) {
      k' = k.with("bgDelivered", k.bgDelivered + 1)
    } else if (uncommFin == 1 and ALLOW_DELIVER_BEFORE_COMMIT) {
      k' = k
        .with("bgFinished", 0)
        .with("bgOrphanFinished", 0)
        .with("bgDelivered", k.bgDelivered + commFin)
        .with("bgDiscarded", k.bgDiscarded + k.bgOrphanFinished)
        .with("bgLost", k.bgLost + 1)
        .with("uncommitted", "lost")
    } else {
      k' = k
        .with("bgFinished", uncommFin)
        .with("bgOrphanFinished", 0)
        .with("bgDeferred", uncommFin)
        .with("bgDelivered", k.bgDelivered + commFin)
        .with("bgDiscarded", k.bgDiscarded + k.bgOrphanFinished)
    },
  }

  // Transient store failure during deliver_pending must leave every finished job unreported.
  action DeliverJobsFails = all {
    Set("idle", "done_ok", "done_error", "done_uncertain", "done_backgrounded", "done_refused").contains(k.fgPhase),
    k.bgFinished - uncommittedFinished(k.uncommitted) - k.bgOrphanFinished > 0,
    if (ALLOW_PARTIAL_REPORT_ON_FAILURE) {
      k' = k
        .with("bgFinished", k.bgFinished - 1)
        .with("bgLost", k.bgLost + 1)
    } else {
      k' = k
    },
  }

  action ResetFg = all {
    Set("done_ok", "done_error", "done_uncertain", "done_backgrounded", "done_refused").contains(k.fgPhase),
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
      FinishUncommitted,
      CommitBackgrounded,
      RefuseCommit,
      AbortFgRun,
      FinishSlottedBg,
      FinishOverflowBg,
      FinishOrphanSlotted,
      FinishOrphanOverflow,
      ManageJobConsume,
      ManageJobCancel,
      HostCancel,
      DeliverJobs,
      DeliverJobsFails,
      ResetFg,
    }
  }

  val CapacityRespected = k.bgSlotted <= MAX_RUNNING and queuedCount(k) <= MAX_QUEUED
  val NonIdempotentSyncTimeoutIsUncertain =
    (not(k.fgDropSafe) and k.fgPhase == "done_error") == false
  val HandoffSeversRunAbort = k.bgCancelledByRunAbort == 0
  val SingleDelivery = k.bgDelivered + k.bgConsumed + k.bgDiscarded <= k.totalStarted
  val NoLostCompletion = k.bgLost == 0
  val NoStuckDeferred = (k.uncommitted != "finished") implies (k.bgDeferred == 0)
  val OrphanCountsBounded = all {
    k.bgOrphanSlotted <= k.bgSlotted,
    k.bgOrphanOverflow <= k.bgOverflow,
    k.bgOrphanFinished <= k.bgFinished,
  }
  val JobConservation =
    k.bgSlotted + k.bgOverflow + queuedCount(k) + k.bgFinished
      + k.bgDelivered + k.bgConsumed + k.bgDiscarded + k.bgLost == k.totalStarted

  val Safe = all {
    CapacityRespected,
    NonIdempotentSyncTimeoutIsUncertain,
    HandoffSeversRunAbort,
    SingleDelivery,
    NoLostCompletion,
    NoStuckDeferred,
    OrphanCountsBounded,
    JobConservation,
  }

  run syncNonIdempotentUncertainTest = init
    .then(StartSync(false)).then(TimeoutSync).then(ExpireSyncGrace)
    .expect(Safe and k.fgPhase == "done_uncertain")
  run syncDropSafeErrorTest = init
    .then(StartSync(true)).then(TimeoutSync).then(ExpireSyncGrace)
    .expect(Safe and k.fgPhase == "done_error")
  run asyncHandoffSurvivesRunAbortTest = init
    .then(StartAsyncFg).then(DetachAsyncFg).then(CommitBackgrounded)
    .then(AbortFgRun).then(FinishSlottedBg).then(DeliverJobs)
    .expect(Safe and k.bgDelivered == 1 and k.bgCancelledByRunAbort == 0)
  run overCapacityDetachTest = init
    .then(StartAlwaysAsync).then(CommitBackgrounded).then(ResetFg)
    .then(StartAsyncFg).then(DetachAsyncFg).then(CommitBackgrounded)
    .then(FinishOverflowBg).then(FinishSlottedBg).then(DeliverJobs)
    .expect(Safe and k.bgDelivered == 2 and k.bgSlotted == 0 and k.bgOverflow == 0)
  run finishBeforeCommitDeferredThenDeliveredTest = init
    .then(StartAlwaysAsync).then(FinishUncommitted).then(DeliverJobs)
    .expect(Safe and k.bgDeferred == 1 and k.bgDelivered == 0)
    .then(CommitBackgrounded).then(DeliverJobs)
    .expect(Safe and k.bgDeferred == 0 and k.bgDelivered == 1)
  run refusedCommitClearsDeferredAndDiscardsTest = init
    .then(StartAlwaysAsync).then(FinishUncommitted).then(DeliverJobs)
    .then(RefuseCommit).then(DeliverJobs)
    .expect(Safe and k.bgDeferred == 0 and k.bgDiscarded == 1 and k.bgFinished == 0)
  run refusedActiveJobFinishesAndDiscardsTest = init
    .then(StartAlwaysAsync).then(RefuseCommit).then(FinishOrphanSlotted).then(DeliverJobs)
    .expect(Safe and k.bgSlotted == 0 and k.bgOrphanSlotted == 0 and k.bgDiscarded == 1 and k.bgDelivered == 0)
  run refusedQueuedJobPromotesFinishesAndDiscardsTest = init
    .then(StartAlwaysAsync).then(CommitBackgrounded).then(ResetFg)
    .then(StartAlwaysAsync).then(RefuseCommit)
    .then(FinishSlottedBg).then(FinishOrphanSlotted).then(DeliverJobs)
    .expect(Safe and k.bgSlotted == 0 and k.bgOrphanSlotted == 0 and k.bgDelivered == 1 and k.bgDiscarded == 1)
  run failedDeliveryRetainsJobsForRetryTest = init
    .then(StartAlwaysAsync).then(CommitBackgrounded).then(FinishSlottedBg)
    .then(DeliverJobsFails).then(DeliverJobs)
    .expect(Safe and k.bgDelivered == 1 and k.bgLost == 0)
}

module async_dispatch_fixed {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
  ).*
}

module async_dispatch_signal_leak {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=true,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
  ).*
  run counterexampleTest = init.then(StartAsyncFg).then(DetachAsyncFg).then(CommitBackgrounded).then(AbortFgRun)
    .expect(not(HandoffSeversRunAbort))
}

module async_dispatch_drop_non_idempotent {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=true,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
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
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(CommitBackgrounded).then(ResetFg).then(StartAlwaysAsync)
    .expect(not(CapacityRespected))
}

module async_dispatch_double_deliver {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=true,
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(CommitBackgrounded).then(FinishSlottedBg).then(DeliverJobs).then(DeliverJobs)
    .expect(not(SingleDelivery))
}

module async_dispatch_deliver_before_commit {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
    ALLOW_DELIVER_BEFORE_COMMIT=true,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(FinishUncommitted).then(DeliverJobs)
    .expect(not(NoLostCompletion))
}

module async_dispatch_stuck_deferred {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=true,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=false,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(FinishUncommitted).then(DeliverJobs).then(RefuseCommit)
    .expect(not(NoStuckDeferred))
}

module async_dispatch_partial_failure {
  import async_dispatch_protocol(
    ALLOW_SIGNAL_LEAK_ON_HANDOFF=false,
    ALLOW_DROP_NON_IDEMPOTENT_SYNC=false,
    ALLOW_OVER_CAPACITY=false,
    ALLOW_DOUBLE_DELIVER=false,
    ALLOW_DELIVER_BEFORE_COMMIT=false,
    ALLOW_STUCK_DEFERRED_ON_REFUSE=false,
    ALLOW_PARTIAL_REPORT_ON_FAILURE=true,
  ).*
  run counterexampleTest = init.then(StartAlwaysAsync).then(CommitBackgrounded).then(FinishSlottedBg).then(DeliverJobsFails)
    .expect(not(NoLostCompletion))
}
