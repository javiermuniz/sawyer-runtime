// Durable background job handoff, branch isolation, single delivery, and reopen recovery.
module jobs_protocol {
  const ALLOW_DUPLICATE_DELIVERY: bool
  const ALLOW_STALE_BRANCH: bool
  const ALLOW_REOPEN_WAKE: bool
  const ALLOW_CONSUMED_DELIVERY: bool
  const ALLOW_COMPLETE_BEFORE_REGISTER: bool

  type State = {
    state: str,
    registered: bool,
    onActiveBranch: bool,
    edits: int,
    deliveries: int,
    wakes: int,
    consumed: bool,
    reopened: bool,
  }

  var k: State

  pure val EMPTY: State = {
    state: "absent",
    registered: false,
    onActiveBranch: true,
    edits: 0,
    deliveries: 0,
    wakes: 0,
    consumed: false,
    reopened: false,
  }

  action init = {
    k' = EMPTY
  }

  // Completion arriving before the job is registered returns no control and leaves no terminal record.
  action CompleteBeforeRegister = all {
    k.state == "absent",
    k' = if (ALLOW_COMPLETE_BEFORE_REGISTER) {
      k.with("state", "completed").with("deliveries", k.deliveries + 1).with("wakes", k.wakes + 1)
    } else {
      k
    },
  }

  // Atomic handoff commits ToolOutcome::Backgrounded and registers the job on activeBranch.
  action HandoffQueued = all {
    k.state == "absent",
    k' = {
      state: "queued",
      registered: true,
      onActiveBranch: true,
      edits: k.edits,
      deliveries: 0,
      wakes: 0,
      consumed: false,
      reopened: false,
    },
  }

  action HandoffRunning = all {
    k.state == "absent",
    k' = {
      state: "running",
      registered: true,
      onActiveBranch: true,
      edits: k.edits,
      deliveries: 0,
      wakes: 0,
      consumed: false,
      reopened: false,
    },
  }

  action StartQueued = all {
    k.state == "queued",
    k.onActiveBranch,
    k' = k.with("state", "running"),
  }

  // A terminal manage_job read claims the result before observation delivery.
  action ConsumeTerminal = all {
    Set("queued", "running").contains(k.state),
    k.onActiveBranch,
    not(k.consumed),
    k' = k
      .with("state", "completed")
      .with("consumed", true)
      .with("deliveries", if (ALLOW_CONSUMED_DELIVERY) k.deliveries + 1 else k.deliveries),
  }

  // Live completion on the active branch admits at most one observation and optional wake.
  action CompleteWake = all {
    Set("queued", "running").contains(k.state)
      or (ALLOW_DUPLICATE_DELIVERY and k.state == "completed"),
    k.onActiveBranch,
    k' = k
      .with("state", "completed")
      .with("deliveries", k.deliveries + 1)
      .with("wakes", k.wakes + 1),
  }

  action CancelNoWake = all {
    Set("queued", "running").contains(k.state),
    k.onActiveBranch,
    k' = k
      .with("state", "cancelled")
      .with("deliveries", k.deliveries + 1),
  }

  // Stale branch completions are ignored and produce no delivery or wake.
  action StaleComplete = all {
    Set("queued", "running").contains(k.state),
    not(k.onActiveBranch),
    k' = if (ALLOW_STALE_BRANCH) {
      k.with("state", "completed").with("deliveries", k.deliveries + 1).with("wakes", k.wakes + 1)
    } else {
      k
    },
  }

  // History edit advances activeBranch, making any registered job stale.
  action EditBranch = all {
    k.edits < 3,
    k' = k
      .with("edits", k.edits + 1)
      .with("onActiveBranch", k.state == "absent"),
  }

  // Reopen settles orphaned active jobs on activeBranch without waking.
  action ReopenRecover = all {
    Set("queued", "running").contains(k.state),
    k.onActiveBranch,
    k' = k
      .with("state", "interrupted")
      .with("deliveries", k.deliveries + 1)
      .with("wakes", if (ALLOW_REOPEN_WAKE) k.wakes + 1 else k.wakes)
      .with("reopened", true),
  }

  action step = any {
    CompleteBeforeRegister,
    HandoffQueued,
    HandoffRunning,
    StartQueued,
    ConsumeTerminal,
    CompleteWake,
    CancelNoWake,
    StaleComplete,
    EditBranch,
    ReopenRecover,
  }

  val AtMostOneDelivery = k.deliveries <= 1
  val AtMostOneWake = k.wakes <= 1
  val ConsumedSuppressesDelivery = k.consumed implies (k.deliveries == 0 and k.wakes == 0)
  val ReopenNeverWakes = k.reopened implies k.wakes == 0
  val StaleNeverCompletes = not(k.onActiveBranch) implies (not(ALLOW_STALE_BRANCH) or k.deliveries == 0)
  val DeliveryRequiresTerminal = (k.deliveries > 0) implies Set("completed", "cancelled", "interrupted").contains(k.state)
  val CompletionRequiresRegistration = (k.state != "absent" or k.deliveries > 0 or k.wakes > 0) implies k.registered
  val Safe = all {
    AtMostOneDelivery,
    AtMostOneWake,
    ConsumedSuppressesDelivery,
    ReopenNeverWakes,
    StaleNeverCompletes,
    DeliveryRequiresTerminal,
    CompletionRequiresRegistration,
  }

  run completeBeforeRegisterNoopTest = init.then(CompleteBeforeRegister)
    .expect(Safe and k.state == "absent" and not(k.registered) and k.deliveries == 0 and k.wakes == 0)
  run queuedCompleteTest = init.then(HandoffQueued).then(StartQueued).then(CompleteWake)
    .expect(Safe and k.state == "completed" and k.deliveries == 1 and k.wakes == 1)
  run consumeSuppressesDeliveryTest = init.then(HandoffRunning).then(ConsumeTerminal)
    .expect(Safe and k.consumed and k.deliveries == 0 and k.wakes == 0)
  run cancelNoWakeTest = init.then(HandoffRunning).then(CancelNoWake)
    .expect(Safe and k.state == "cancelled" and k.deliveries == 1 and k.wakes == 0)
  run staleBranchIgnoredTest = init.then(HandoffRunning).then(EditBranch).then(StaleComplete)
    .expect(Safe and k.state == "running" and k.deliveries == 0 and k.wakes == 0)
  run reopenRecoveryNoWakeTest = init.then(HandoffQueued).then(ReopenRecover)
    .expect(Safe and k.state == "interrupted" and k.deliveries == 1 and k.wakes == 0 and k.reopened)
}

module jobs_fixed {
  import jobs_protocol(
    ALLOW_DUPLICATE_DELIVERY=false,
    ALLOW_STALE_BRANCH=false,
    ALLOW_REOPEN_WAKE=false,
    ALLOW_CONSUMED_DELIVERY=false,
    ALLOW_COMPLETE_BEFORE_REGISTER=false,
  ).*
}

module jobs_duplicate_delivery {
  import jobs_protocol(
    ALLOW_DUPLICATE_DELIVERY=true,
    ALLOW_STALE_BRANCH=false,
    ALLOW_REOPEN_WAKE=false,
    ALLOW_CONSUMED_DELIVERY=false,
    ALLOW_COMPLETE_BEFORE_REGISTER=false,
  ).*
  run counterexampleTest = init.then(HandoffRunning).then(CompleteWake).then(CompleteWake)
    .expect(not(AtMostOneDelivery))
}

module jobs_stale_branch {
  import jobs_protocol(
    ALLOW_DUPLICATE_DELIVERY=false,
    ALLOW_STALE_BRANCH=true,
    ALLOW_REOPEN_WAKE=false,
    ALLOW_CONSUMED_DELIVERY=false,
    ALLOW_COMPLETE_BEFORE_REGISTER=false,
  ).*
  run counterexampleTest = init.then(HandoffRunning).then(EditBranch).then(StaleComplete)
    .expect(not(StaleNeverCompletes))
}

module jobs_reopen_wakes {
  import jobs_protocol(
    ALLOW_DUPLICATE_DELIVERY=false,
    ALLOW_STALE_BRANCH=false,
    ALLOW_REOPEN_WAKE=true,
    ALLOW_CONSUMED_DELIVERY=false,
    ALLOW_COMPLETE_BEFORE_REGISTER=false,
  ).*
  run counterexampleTest = init.then(HandoffRunning).then(ReopenRecover)
    .expect(not(ReopenNeverWakes))
}

module jobs_consumed_delivers {
  import jobs_protocol(
    ALLOW_DUPLICATE_DELIVERY=false,
    ALLOW_STALE_BRANCH=false,
    ALLOW_REOPEN_WAKE=false,
    ALLOW_CONSUMED_DELIVERY=true,
    ALLOW_COMPLETE_BEFORE_REGISTER=false,
  ).*
  run counterexampleTest = init.then(HandoffRunning).then(ConsumeTerminal)
    .expect(not(ConsumedSuppressesDelivery))
}

module jobs_complete_before_register {
  import jobs_protocol(
    ALLOW_DUPLICATE_DELIVERY=false,
    ALLOW_STALE_BRANCH=false,
    ALLOW_REOPEN_WAKE=false,
    ALLOW_CONSUMED_DELIVERY=false,
    ALLOW_COMPLETE_BEFORE_REGISTER=true,
  ).*
  run counterexampleTest = init.then(CompleteBeforeRegister)
    .expect(not(CompletionRequiresRegistration))
}
