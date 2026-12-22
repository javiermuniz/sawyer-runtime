// Each Refresh owns its candidate; completed immutable catalogs are returned,
// not installed in a connection-wide cache. Select models the caller's choice.
module mcp_catalog_protocol {
  const FAULT: str
  type Handle = { selected: bool, generation: int, original: int }
  type Candidate = { started: bool, loading: bool, pages: Set[int] }
  type State = {
    open: bool, candidates: int -> Candidate, complete: Set[int],
    validComplete: Set[int], handles: int -> Handle, calls: Set[int]
  }
  var k: State
  pure val HANDLES = Set(0, 1)
  pure val JOBS = Set(0, 1)
  pure val PAGES = Set(0, 1)
  pure val EMPTY: Handle = { selected: false, generation: -1, original: -1 }
  pure val EMPTY_JOB: Candidate = { started: false, loading: false, pages: Set() }
  pure def mayCall(h: Handle, open: bool, loading: bool): bool =
    h.selected and open and (FAULT != "block_refresh" or not(loading))
  val loading = JOBS.exists(j => k.candidates.get(j).loading)
  pure val INITIAL: State = {
    open: true, candidates: JOBS.mapBy(_ => EMPTY_JOB), complete: Set(),
    validComplete: Set(), handles: HANDLES.mapBy(_ => EMPTY), calls: Set()
  }
  // Host has chosen a tool from the first returned complete catalog.
  pure val PUBLISHED: State = INITIAL.with("complete", Set(0)).with("validComplete", Set(0))
    .with("candidates", INITIAL.candidates.set(0, EMPTY_JOB.with("started", true)))
    .with("handles", INITIAL.handles.set(0, { selected: true, generation: 0, original: 0 }))
  action init = k' = INITIAL
  action initPublished = k' = PUBLISHED
  action StartRefresh(job: int): bool = all {
    k.open, JOBS.contains(job), not(k.candidates.get(job).started),
    k' = k.with("candidates", k.candidates.set(job, EMPTY_JOB.with("started", true).with("loading", true)))
  }
  action ReceivePage(job: int, page: int): bool = {
    val c = k.candidates.get(job)
    all { c.loading, PAGES.contains(page), not(c.pages.contains(page)),
      k' = k.with("candidates", k.candidates.set(job, c.with("pages", c.pages.union(Set(page))))) }
  }
  // A failed page, malformed definition, repeated cursor or duplicate name
  // discards this candidate only. Parser properties pin each cause.
  action RefuseCandidate(job: int): bool = {
    val c = k.candidates.get(job)
    all { c.loading,
      k' = k.with("candidates", k.candidates.set(job, c.with("loading", false).with("pages", Set()))) }
  }
  action Complete(job: int): bool = {
    val c = k.candidates.get(job)
    val valid = c.pages == PAGES
    all {
      c.loading, k.open, valid or FAULT == "early_publish",
      k' = k.with("candidates", k.candidates.set(job, c.with("loading", false).with("pages", Set())))
        .with("complete", k.complete.union(Set(job)))
        .with("validComplete", if (valid) k.validComplete.union(Set(job)) else k.validComplete)
        .with("handles", if (FAULT == "retarget") HANDLES.mapBy(h => {
          val old = k.handles.get(h)
          if (old.selected) old.with("generation", job) else old
        }) else k.handles)
    }
  }
  action Select(handle: int, job: int): bool = all {
    HANDLES.contains(handle), k.open, k.complete.contains(job), not(k.handles.get(handle).selected),
    k' = k.with("handles", k.handles.set(handle,
      { selected: true, generation: job, original: job }))
  }
  action Call(handle: int): bool = all {
    mayCall(k.handles.get(handle), k.open, loading),
    k' = k.with("calls", k.calls.union(Set(handle)))
  }
  action Close = all {
    k.open,
    k' = k.with("open", false).with("candidates", JOBS.mapBy(j =>
      k.candidates.get(j).with("loading", false).with("pages", Set())))
  }
  action step = {
    nondet page = PAGES.oneOf()
    nondet handle = HANDLES.oneOf()
    nondet job = JOBS.oneOf()
    any { StartRefresh(job), ReceivePage(job, page), RefuseCandidate(job), Complete(job),
      Select(handle, job), Call(handle), Close }
  }
  // The step of the Rust replay. `step` takes `Close` in one half of the
  // first steps, and a closed state has no next action. Thus most runs of
  // `step` are short and do not complete a catalog. This step takes `Close`
  // in 1 of 16 picks, and `RefuseCandidate` in 3 of 16. Each run of this
  // step is a run of `step`.
  action traceStep = {
    nondet page = PAGES.oneOf()
    nondet handle = HANDLES.oneOf()
    nondet job = JOBS.oneOf()
    nondet roll = 0.to(15).oneOf()
    any { StartRefresh(job), ReceivePage(job, page), Complete(job), Select(handle, job), Call(handle),
      all { roll < 3, RefuseCandidate(job) }, all { roll == 0, Close } }
  }
  val NoPartialCatalog = k.complete.subseteq(k.validComplete)
  val OldSelectionStable = HANDLES.forall(h => {
    val selected = k.handles.get(h)
    selected.generation == selected.original
  })
  val RefreshDoesNotBlockCall = HANDLES.forall(h =>
    (k.handles.get(h).selected and k.open) implies mayCall(k.handles.get(h), k.open, loading))
  val Safe = all { NoPartialCatalog, OldSelectionStable, RefreshDoesNotBlockCall }
  run publishedSeedTest = init.then(StartRefresh(0)).then(ReceivePage(0, 0)).then(ReceivePage(0, 1))
    .then(Complete(0)).then(Select(0, 0)).expect(k == PUBLISHED and Safe)
  run failureKeepsOldTest = initPublished.then(StartRefresh(1)).then(ReceivePage(1, 0))
    .then(RefuseCandidate(1)).then(Call(0)).expect(Safe and k.complete == Set(0))
  run refreshKeepsOldHandleTest = initPublished.then(StartRefresh(1)).then(Call(0))
    .then(ReceivePage(1, 0)).then(ReceivePage(1, 1)).then(Complete(1)).then(Select(1, 1))
    .expect(Safe and k.handles.get(0).generation == 0 and k.handles.get(1).generation == 1)
  run concurrentReverseCompletionTest = init.then(StartRefresh(0)).then(StartRefresh(1))
    .then(ReceivePage(1, 0)).then(ReceivePage(1, 1)).then(Complete(1)).then(Select(0, 1))
    .then(ReceivePage(0, 0)).then(ReceivePage(0, 1)).then(Complete(0)).then(Call(0)).then(Select(1, 0))
    .expect(Safe and k.handles.get(0).generation == 1 and k.handles.get(1).generation == 0)
  run closeDropsCandidatesTest = init.then(StartRefresh(0)).then(StartRefresh(1))
    .then(ReceivePage(0, 0)).then(Close).expect(Safe and not(loading) and k.complete == Set())
}
module mcp_catalog_fixed {
  import mcp_catalog_protocol(FAULT="none").*
}
module mcp_catalog_early_publish {
  import mcp_catalog_protocol(FAULT="early_publish").*
  run counterexampleTest = init.then(StartRefresh(0)).then(ReceivePage(0, 0)).then(Complete(0))
    .expect(not(NoPartialCatalog))
}
module mcp_catalog_retarget {
  import mcp_catalog_protocol(FAULT="retarget").*
  run counterexampleTest = initPublished.then(StartRefresh(1)).then(ReceivePage(1, 0))
    .then(ReceivePage(1, 1)).then(Complete(1)).expect(not(OldSelectionStable))
}
module mcp_catalog_block_refresh {
  import mcp_catalog_protocol(FAULT="block_refresh").*
  run counterexampleTest = initPublished.then(StartRefresh(1)).expect(not(RefreshDoesNotBlockCall))
}
