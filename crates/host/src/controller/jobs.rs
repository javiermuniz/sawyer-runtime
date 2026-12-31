//! Session-scoped background job supervisor and built-in `manage_job` tool.
//!
//! Executor-neutral: timers use the injected `Delay` and detached tasks use the
//! injected `Spawner`. Durable job state commits into the session `Runtime`.
use super::api::Delay;
use futures::{
    channel::oneshot,
    future::{BoxFuture, Either},
    stream::BoxStream,
    task::AtomicWaker,
    FutureExt, StreamExt,
};
use sawyer_runtime::{
    checkpoint::ToolState,
    protocol::{AdmittedControl, Error as KernelError, Id, JobRecord, JobState},
    store::{Continuations, Runtime},
};
use sawyer_runtime_interfaces::{
    AbortSignal, TimeoutPolicy, Tool, ToolBehavior, ToolCompletion, ToolDefinition, ToolEvent,
    ToolEventStream, ToolInvocation, ToolOutput,
};
use sawyer_runtime_messages::InputContent;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, PoisonError, Weak,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

/// Injected executor hook that runs a detached background task.
pub type Spawner = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Reserved schema property injected onto `ToolBehavior::Async` tools.
pub const RUN_IN_BACKGROUND_PARAM: &str = "run_in_background";
/// Reserved built-in job control tool name.
pub const MANAGE_JOB_NAME: &str = "manage_job";

/// Default foreground wait limit for tools and jobs (30 seconds).
pub const DEFAULT_JOB_TIMEOUT: Duration = Duration::from_secs(30);
/// Default grace window after sending `AbortSignal` to a timed-out `Sync` tool.
pub const DEFAULT_SYNC_GRACE: Duration = Duration::from_secs(3);
/// Default straggler window for `JobDelivery::GroupJoin` batches.
pub const DEFAULT_GROUP_JOIN_TIMEOUT: Duration = Duration::from_secs(120);

const DEFAULT_MAX_LINES: usize = 2000;
const DEFAULT_MAX_BYTES: usize = 50 * 1024;
const PREVIEW_LINES: usize = 40;
const PREVIEW_BYTES: usize = 8 * 1024;

/// How completions of a background job are delivered to the parent session.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JobDelivery {
    /// Deliver each job completion as soon as it finishes.
    #[default]
    Immediate,
    /// Batch completions from the same round up to `group_join_timeout`.
    GroupJoin,
}

/// Resource limits for one [`JobSupervisor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobLimits {
    pub max_running: usize,
    pub max_queued: usize,
    pub max_retained: usize,
    pub group_join_timeout: Duration,
    /// Expose the built-in `manage_job` tool to the model when attached to a controller.
    pub expose_manage_job: bool,
}

impl Default for JobLimits {
    fn default() -> Self {
        Self {
            max_running: 4,
            max_queued: 32,
            max_retained: 32,
            group_join_timeout: DEFAULT_GROUP_JOIN_TIMEOUT,
            expose_manage_job: true,
        }
    }
}

/// Live state of an active background job for UI views.
#[derive(Clone, Debug)]
pub struct JobSnapshot {
    pub id: String,
    pub short_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub label: String,
    pub status: &'static str,
    pub started_at: Instant,
    pub output_tail: String,
}

/// Captured state and output of one background job.
#[derive(Clone, Debug)]
pub struct JobOutput {
    pub id: String,
    pub short_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub label: String,
    pub status: &'static str,
    pub elapsed: Duration,
    pub output: String,
    pub details: Value,
}

/// Member summary inside a group-joined [`JobEvent`].
#[derive(Clone, Debug)]
pub struct JobBatchMember {
    pub id: String,
    pub short_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub label: String,
    pub status: &'static str,
    pub state: JobState,
    pub elapsed: Duration,
    pub output: String,
    pub details: Value,
}

/// One host notification emitted by [`JobSupervisor`].
#[derive(Clone, Debug)]
pub struct JobEvent {
    pub id: String,
    pub short_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub label: String,
    pub status: &'static str,
    pub state: JobState,
    pub elapsed: Duration,
    pub output: String,
    pub details: Value,
    pub summary: String,
    pub consumed: bool,
    pub wake: bool,
    pub batch_id: Option<String>,
    pub batch_members: Vec<JobBatchMember>,
}

/// Result of committing pending job completions to the runtime.
#[derive(Debug)]
pub struct DeliveryReport {
    pub events: Vec<JobEvent>,
    pub woke: bool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Truncate UTF-8 text to at most `max_lines` trailing lines and `max_bytes` bytes.
pub(crate) fn truncate_tail(text: &str, max_lines: usize, max_bytes: usize) -> String {
    if text.is_empty() || max_lines == 0 || max_bytes == 0 {
        return String::new();
    }
    let mut start = text.len();
    let mut lines = 0usize;
    let bytes = text.as_bytes();
    let mut pos = bytes.len();
    while pos > 0 {
        pos -= 1;
        if bytes[pos] == b'\n' && pos + 1 < bytes.len() {
            lines += 1;
            if lines >= max_lines {
                start = pos + 1;
                break;
            }
        }
        if bytes.len() - pos > max_bytes {
            start = pos + 1;
            break;
        }
        start = pos;
    }
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_string()
}

/// Render a [`ToolOutput`] into plain text for bounded job storage and observations.
pub(crate) fn render_output_text(output: &ToolOutput) -> String {
    let mut parts = Vec::new();
    for block in &output.content {
        match block {
            InputContent::Text(text) => {
                if !text.text.is_empty() {
                    parts.push(text.text.clone());
                }
            }
            InputContent::Image(image) => {
                parts.push(format!("[image: {}]", image.mime_type));
            }
            _ => {}
        }
    }
    parts.join("\n")
}

/// Default concise label for an invocation when `Tool::label_for` returns `None`.
pub(crate) fn default_label(tool_name: &str, args: &Value) -> String {
    if let Some(obj) = args.as_object() {
        for key in [
            "command",
            "description",
            "reason",
            "path",
            "pattern",
            "query",
        ] {
            if let Some(text) = obj.get(key).and_then(Value::as_str) {
                let clean: String = text.chars().filter(|c| !c.is_control()).take(160).collect();
                if !clean.is_empty() {
                    return clean;
                }
            }
        }
    }
    tool_name.to_string()
}

/// Delayed stream factory used for queued jobs so the tool does not start until
/// it acquires a running slot.
pub(crate) type StreamFactory =
    Box<dyn FnOnce(AbortSignal) -> BoxStream<'static, ToolEvent> + Send>;

struct QueuedJob {
    job: Arc<Job>,
    factory: StreamFactory,
}

struct ForegroundEntry {
    id: String,
    detach: Option<oneshot::Sender<()>>,
}

struct GroupState {
    timer_started: bool,
    expired: bool,
}

struct Outcome {
    status: &'static str,
    state: JobState,
    elapsed: Duration,
    details: Value,
}

struct JobInner {
    short_id: String,
    queued: bool,
    output: String,
    details: Value,
    outcome: Option<Outcome>,
    readers: usize,
    consumed: bool,
    reported: bool,
    deferred: bool,
    stopped: bool,
    announced: bool,
    done: bool,
    waiters: Vec<oneshot::Sender<()>>,
}

struct Job {
    id: String,
    call_id: String,
    tool_name: String,
    label: String,
    round: u64,
    delivery: JobDelivery,
    started: Instant,
    cancel: AbortSignal,
    inner: Mutex<JobInner>,
    registry: Weak<Registry>,
}

impl Job {
    fn describe(&self, inner: &JobInner) -> String {
        let elapsed = inner
            .outcome
            .as_ref()
            .map_or_else(|| self.started.elapsed(), |o| o.elapsed);
        let status = inner
            .outcome
            .as_ref()
            .map_or(if inner.queued { "queued" } else { "running" }, |o| {
                o.status
            });
        format!(
            "{}  [{}]  {status}  {}s  {}",
            self.id,
            self.tool_name,
            elapsed.as_secs(),
            self.label
        )
    }

    fn wait(&self) -> BoxFuture<'static, ()> {
        let mut inner = lock(&self.inner);
        if inner.done {
            return futures::future::ready(()).boxed();
        }
        let (tx, rx) = oneshot::channel();
        inner.waiters.push(tx);
        async move {
            let _ = rx.await;
        }
        .boxed()
    }

    fn finish(&self, outcome: Outcome, text: String) {
        let waiters = {
            let mut inner = lock(&self.inner);
            if inner.done {
                return;
            }
            inner.queued = false;
            inner.output = text;
            inner.details = outcome.details.clone();
            inner.outcome = Some(outcome);
            inner.done = true;
            std::mem::take(&mut inner.waiters)
        };
        for tx in waiters {
            let _ = tx.send(());
        }
        if let Some(registry) = self.registry.upgrade() {
            registry.on_job_finished(self);
        }
    }
}

/// Ensures a dropped or panicked worker marks its job interrupted and frees its slot.
struct WorkerGuard {
    job: Arc<Job>,
    counts_against_slots: bool,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        let already_done = lock(&self.job.inner).done;
        if !already_done {
            self.job.finish(
                Outcome {
                    status: "interrupted",
                    state: JobState::Interrupted,
                    elapsed: self.job.started.elapsed(),
                    details: Value::Null,
                },
                "Background job worker interrupted. Outcome unknown.".into(),
            );
        }
        if self.counts_against_slots {
            if let Some(registry) = self.job.registry.upgrade() {
                registry.release_slot();
            }
        }
    }
}

/// Guard removing a foreground registration if the tool completes without detaching.
pub(crate) struct ForegroundGuard {
    registry: Arc<Registry>,
    id: String,
}

impl Drop for ForegroundGuard {
    fn drop(&mut self) {
        let mut fg = lock(&self.registry.foreground);
        fg.retain(|entry| entry.id != self.id);
    }
}

struct Registry {
    runtime: Mutex<Runtime>,
    continuations: Mutex<Continuations>,
    spawner: Spawner,
    delay: Delay,
    limits: JobLimits,
    session_nonce: u64,
    next_id: AtomicU64,
    next_short_id: AtomicUsize,
    running_slots: Mutex<usize>,
    foreground: Mutex<Vec<ForegroundEntry>>,
    entries: Mutex<VecDeque<Arc<Job>>>,
    queue: Mutex<VecDeque<QueuedJob>>,
    groups: Mutex<BTreeMap<u64, GroupState>>,
    generation: AtomicU64,
    wakers: Mutex<Vec<Weak<AtomicWaker>>>,
}

impl Drop for Registry {
    fn drop(&mut self) {
        for job in lock(&self.entries).iter() {
            job.cancel.abort();
        }
    }
}

impl Registry {
    fn notify(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        let mut wakers = lock(&self.wakers);
        wakers.retain(|weak| {
            if let Some(waker) = weak.upgrade() {
                waker.wake();
                true
            } else {
                false
            }
        });
    }

    fn release_slot(self: &Arc<Self>) {
        let next = {
            let mut running = lock(&self.running_slots);
            *running = running.saturating_sub(1);
            let mut queue = lock(&self.queue);
            let mut popped = None;
            while *running < self.limits.max_running {
                let Some(queued) = queue.pop_front() else {
                    break;
                };
                if lock(&queued.job.inner).done || queued.job.cancel.aborted() {
                    continue;
                }
                *running += 1;
                lock(&queued.job.inner).queued = false;
                popped = Some(queued);
                break;
            }
            popped
        };
        if let Some(queued) = next {
            let runtime = lock(&self.runtime).clone();
            let id = Id(queued.job.id.clone());
            let _ = runtime.transaction(|cp| cp.mark_job_running(&id));
            let stream = (queued.factory)(queued.job.cancel.clone());
            self.spawn_worker(queued.job, stream, true);
            self.notify();
        }
    }

    fn on_job_finished(self: &Arc<Self>, job: &Job) {
        if job.delivery == JobDelivery::GroupJoin && !self.limits.group_join_timeout.is_zero() {
            let round = job.round;
            let all_terminal = lock(&self.entries)
                .iter()
                .filter(|entry| entry.delivery == JobDelivery::GroupJoin && entry.round == round)
                .all(|entry| lock(&entry.inner).done);
            let start_timer = {
                let mut groups = lock(&self.groups);
                let state = groups.entry(round).or_insert(GroupState {
                    timer_started: false,
                    expired: false,
                });
                if all_terminal {
                    state.expired = true;
                    false
                } else if !state.timer_started {
                    state.timer_started = true;
                    true
                } else {
                    false
                }
            };
            if start_timer {
                let timeout_ms = self
                    .limits
                    .group_join_timeout
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64;
                let weak = Arc::downgrade(self);
                let delay = (self.delay)(timeout_ms);
                (self.spawner)(Box::pin(async move {
                    delay.await;
                    if let Some(registry) = weak.upgrade() {
                        {
                            let mut groups = lock(&registry.groups);
                            if let Some(state) = groups.get_mut(&round) {
                                state.expired = true;
                            }
                        }
                        registry.notify();
                    }
                }));
            }
        }
        self.notify();
    }

    fn spawn_worker(
        self: &Arc<Self>,
        job: Arc<Job>,
        mut stream: BoxStream<'static, ToolEvent>,
        counts_against_slots: bool,
    ) {
        let guard = WorkerGuard {
            job,
            counts_against_slots,
        };
        (self.spawner)(Box::pin(async move {
            let job = &guard.job;
            let mut completion = None;
            while let Some(event) = stream.next().await {
                match event {
                    ToolEvent::Progress(output) => {
                        let text = render_output_text(&output);
                        let mut inner = lock(&job.inner);
                        if !text.is_empty() {
                            inner.output =
                                truncate_tail(&text, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES);
                        }
                        if !output.details.is_null() {
                            inner.details = output.details;
                        }
                    }
                    ToolEvent::Complete(final_outcome) => {
                        completion = Some(final_outcome);
                        break;
                    }
                }
            }
            let elapsed = job.started.elapsed();
            let (outcome, text) = match completion {
                Some(ToolCompletion::Known { output, error }) => {
                    let text = render_output_text(&output);
                    let tail = if text.is_empty() {
                        lock(&job.inner).output.clone()
                    } else {
                        truncate_tail(&text, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES)
                    };
                    let aborted = job.cancel.aborted();
                    let (status, state) = if aborted {
                        ("cancelled", JobState::Cancelled)
                    } else if error {
                        ("failed", JobState::Completed { error: true })
                    } else {
                        ("succeeded", JobState::Completed { error: false })
                    };
                    (
                        Outcome {
                            status,
                            state,
                            elapsed,
                            details: output.details,
                        },
                        tail,
                    )
                }
                Some(ToolCompletion::Uncertain { reason }) => (
                    Outcome {
                        status: "uncertain",
                        state: JobState::Interrupted,
                        elapsed,
                        details: Value::Null,
                    },
                    reason,
                ),
                None => {
                    let aborted = job.cancel.aborted();
                    let tail = lock(&job.inner).output.clone();
                    if aborted {
                        (
                            Outcome {
                                status: "cancelled",
                                state: JobState::Cancelled,
                                elapsed,
                                details: Value::Null,
                            },
                            tail,
                        )
                    } else {
                        (
                            Outcome {
                                status: "interrupted",
                                state: JobState::Interrupted,
                                elapsed,
                                details: Value::Null,
                            },
                            "Background job stream ended without completion. Outcome unknown."
                                .into(),
                        )
                    }
                }
            };
            job.finish(outcome, text);
        }));
    }

    fn has_undrained_events(&self) -> bool {
        let entries = lock(&self.entries);
        let groups = lock(&self.groups);
        for job in entries.iter() {
            let inner = lock(&job.inner);
            if inner.reported || inner.deferred {
                continue;
            }
            if !inner.announced {
                return true;
            }
            if inner.outcome.is_some() && inner.readers == 0 {
                if job.delivery == JobDelivery::GroupJoin
                    && !self.limits.group_join_timeout.is_zero()
                {
                    if groups.get(&job.round).is_some_and(|g| g.expired) {
                        return true;
                    }
                } else {
                    return true;
                }
            }
        }
        false
    }
}

/// Session-scoped supervisor for background async tools.
#[derive(Clone)]
pub struct JobSupervisor(Arc<Registry>);

impl JobSupervisor {
    /// Construct a supervisor bound to `runtime` and `continuations`.
    pub fn new(
        runtime: Runtime,
        continuations: Continuations,
        spawner: Spawner,
        delay: Delay,
        limits: JobLimits,
    ) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64);
        Self(Arc::new(Registry {
            runtime: Mutex::new(runtime),
            continuations: Mutex::new(continuations),
            spawner,
            delay,
            limits,
            session_nonce: nonce & 0xFFFF_FFFF,
            next_id: AtomicU64::new(1),
            next_short_id: AtomicUsize::new(1),
            running_slots: Mutex::new(0),
            foreground: Mutex::default(),
            entries: Mutex::default(),
            queue: Mutex::default(),
            groups: Mutex::default(),
            generation: AtomicU64::new(0),
            wakers: Mutex::default(),
        }))
    }

    /// Rebind this supervisor after draining the previous session.
    pub fn bind(&self, runtime: Runtime, continuations: Continuations) {
        *lock(&self.0.runtime) = runtime;
        *lock(&self.0.continuations) = continuations;
        self.0.next_short_id.store(1, Ordering::Relaxed);
    }

    /// Allocate a unique 12-hex-character job identifier for an async or always-async tool call.
    pub(crate) fn allocate_id(&self) -> String {
        let seq = self.0.next_id.fetch_add(1, Ordering::Relaxed);
        format!(
            "{:04x}{:08x}",
            self.0.session_nonce & 0xffff,
            seq & 0xffff_ffff
        )
    }

    /// Clear any deferred delivery mark once the kernel commits `ToolOutcome::Backgrounded`.
    pub(crate) fn on_backgrounded_committed(&self, job_id: &str) {
        let should_notify = {
            let entries = lock(&self.0.entries);
            entries
                .iter()
                .find(|job| job.id == job_id)
                .is_some_and(|job| {
                    let mut inner = lock(&job.inner);
                    let was_deferred = inner.deferred;
                    inner.deferred = false;
                    was_deferred && !inner.reported && inner.outcome.is_some()
                })
        };
        if should_notify {
            self.0.notify();
        }
    }

    /// Clear all deferred marks when a run stream ends so orphaned or late-committed jobs drain.
    pub(crate) fn clear_deferred(&self) {
        let should_notify = {
            let entries = lock(&self.0.entries);
            let mut any = false;
            for job in entries.iter() {
                let mut inner = lock(&job.inner);
                if inner.deferred {
                    inner.deferred = false;
                    if !inner.reported && inner.outcome.is_some() {
                        any = true;
                    }
                }
            }
            any
        };
        if should_notify {
            self.0.notify();
        }
    }

    /// Register an in-flight synchronous async call so `background_latest()` can detach it.
    pub(crate) fn register_foreground(
        &self,
        id: String,
    ) -> (ForegroundGuard, oneshot::Receiver<()>) {
        let (tx, rx) = oneshot::channel();
        lock(&self.0.foreground).push(ForegroundEntry {
            id: id.clone(),
            detach: Some(tx),
        });
        (
            ForegroundGuard {
                registry: self.0.clone(),
                id,
            },
            rx,
        )
    }

    /// Request a manual handoff of the latest foreground async tool (`Ctrl-B`).
    pub fn background_latest(&self) -> Result<(), String> {
        let mut fg = lock(&self.0.foreground);
        for entry in fg.iter_mut().rev() {
            if let Some(tx) = entry.detach.take() {
                let _ = tx.send(());
                return Ok(());
            }
        }
        Err("No foreground async tool to background".into())
    }

    /// Start or queue a background job (`AlwaysAsync` or `run_in_background: true`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn enqueue_background(
        &self,
        id: String,
        call_id: String,
        tool_name: String,
        label: String,
        round: u64,
        delivery: JobDelivery,
        factory: StreamFactory,
    ) -> Result<JobRecord, String> {
        let active_count = self.running_count() + self.queued_count();
        let cap = self
            .0
            .limits
            .max_running
            .saturating_add(self.0.limits.max_queued);
        if active_count >= cap {
            return Err(format!(
                "Background job capacity reached ({cap} active or queued). Wait for one to finish or cancel it."
            ));
        }
        let seq = self.0.next_short_id.fetch_add(1, Ordering::Relaxed);
        let short_id = format!("bg-{seq}");
        let start_now = {
            let mut running = lock(&self.0.running_slots);
            if *running < self.0.limits.max_running {
                *running += 1;
                true
            } else {
                false
            }
        };
        let state = if start_now {
            JobState::Running
        } else {
            JobState::Queued
        };
        let job = Arc::new(Job {
            id: id.clone(),
            call_id: call_id.clone(),
            tool_name: tool_name.clone(),
            label: label.clone(),
            round,
            delivery,
            started: Instant::now(),
            cancel: AbortSignal::new(),
            inner: Mutex::new(JobInner {
                short_id: short_id.clone(),
                queued: !start_now,
                output: String::new(),
                details: Value::Null,
                outcome: None,
                readers: 0,
                consumed: false,
                reported: false,
                deferred: false,
                stopped: false,
                announced: false,
                done: false,
                waiters: Vec::new(),
            }),
            registry: Arc::downgrade(&self.0),
        });
        lock(&self.0.entries).push_back(job.clone());
        if start_now {
            let stream = factory(job.cancel.clone());
            self.0.spawn_worker(job, stream, true);
        } else {
            lock(&self.0.queue).push_back(QueuedJob { job, factory });
        }
        self.0.notify();
        Ok(JobRecord {
            id: Id(id),
            short_id,
            call_id: Id(call_id),
            tool_name,
            label,
            round,
            branch: 0,
            state,
            metadata: Value::Null,
        })
    }

    /// Move an already-running foreground stream into background supervision.
    ///
    /// Never kills a running tool when slots are full: if slots are full, the
    /// detached stream runs without holding a queued slot until it completes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handoff_running(
        &self,
        id: String,
        call_id: String,
        tool_name: String,
        label: String,
        round: u64,
        delivery: JobDelivery,
        cancel: AbortSignal,
        initial_output: String,
        initial_details: Value,
        stream: BoxStream<'static, ToolEvent>,
    ) -> JobRecord {
        let seq = self.0.next_short_id.fetch_add(1, Ordering::Relaxed);
        let short_id = format!("bg-{seq}");
        let took_slot = {
            let mut running = lock(&self.0.running_slots);
            if *running < self.0.limits.max_running {
                *running += 1;
                true
            } else {
                false
            }
        };
        let job = Arc::new(Job {
            id: id.clone(),
            call_id: call_id.clone(),
            tool_name: tool_name.clone(),
            label: label.clone(),
            round,
            delivery,
            started: Instant::now(),
            cancel,
            inner: Mutex::new(JobInner {
                short_id: short_id.clone(),
                queued: false,
                output: initial_output,
                details: initial_details,
                outcome: None,
                readers: 0,
                consumed: false,
                reported: false,
                deferred: false,
                stopped: false,
                announced: false,
                done: false,
                waiters: Vec::new(),
            }),
            registry: Arc::downgrade(&self.0),
        });
        lock(&self.0.entries).push_back(job.clone());
        self.0.spawn_worker(job, stream, took_slot);
        self.0.notify();
        JobRecord {
            id: Id(id),
            short_id,
            call_id: Id(call_id),
            tool_name,
            label,
            round,
            branch: 0,
            state: JobState::Running,
            metadata: Value::Null,
        }
    }

    /// Return the built-in `manage_job` tool backed by this supervisor.
    pub fn manage_job_tool(&self) -> Arc<dyn Tool> {
        Arc::new(ManageJobTool(self.clone()))
    }

    /// Return true if this supervisor exposes the built-in `manage_job` tool.
    pub fn exposes_manage_job(&self) -> bool {
        self.0.limits.expose_manage_job
    }

    pub fn has_pending(&self) -> bool {
        lock(&self.0.entries)
            .iter()
            .any(|job| !lock(&job.inner).reported)
    }

    /// Return true if any `GroupJoin` job has not yet been reported.
    pub fn has_pending_group(&self) -> bool {
        lock(&self.0.entries)
            .iter()
            .any(|job| job.delivery == JobDelivery::GroupJoin && !lock(&job.inner).reported)
    }

    #[cfg(test)]
    pub(crate) fn slotted_count(&self) -> usize {
        *lock(&self.0.running_slots)
    }

    #[cfg(test)]
    pub(crate) fn deferred_count(&self) -> usize {
        lock(&self.0.entries)
            .iter()
            .filter(|job| {
                let inner = lock(&job.inner);
                !inner.reported && inner.deferred
            })
            .count()
    }

    #[cfg(test)]
    pub(crate) fn unreported_terminal_count(&self) -> usize {
        lock(&self.0.entries)
            .iter()
            .filter(|job| {
                let inner = lock(&job.inner);
                !inner.reported && !inner.consumed && inner.outcome.is_some()
            })
            .count()
    }

    pub fn forget_reported(&self) {
        lock(&self.0.entries).retain(|job| !lock(&job.inner).reported);
    }

    pub fn running_count(&self) -> usize {
        lock(&self.0.entries)
            .iter()
            .filter(|job| {
                let inner = lock(&job.inner);
                !inner.queued && inner.outcome.is_none()
            })
            .count()
    }

    pub fn queued_count(&self) -> usize {
        lock(&self.0.entries)
            .iter()
            .filter(|job| {
                let inner = lock(&job.inner);
                inner.queued && inner.outcome.is_none()
            })
            .count()
    }

    pub fn running_snapshots(&self) -> Vec<JobSnapshot> {
        lock(&self.0.entries)
            .iter()
            .filter_map(|job| {
                let inner = lock(&job.inner);
                if inner.outcome.is_some() {
                    return None;
                }
                let output_tail = truncate_tail(&inner.output, PREVIEW_LINES, PREVIEW_BYTES);
                Some(JobSnapshot {
                    id: job.id.clone(),
                    short_id: inner.short_id.clone(),
                    call_id: job.call_id.clone(),
                    tool_name: job.tool_name.clone(),
                    label: job.label.clone(),
                    status: if inner.queued { "queued" } else { "running" },
                    started_at: job.started,
                    output_tail,
                })
            })
            .collect()
    }

    pub fn list(&self) -> Vec<String> {
        lock(&self.0.entries)
            .iter()
            .map(|job| {
                let inner = lock(&job.inner);
                job.describe(&inner)
            })
            .collect()
    }

    fn lookup(&self, id: &str) -> Result<Arc<Job>, String> {
        let entries = lock(&self.0.entries);
        if let Some(job) = entries.iter().find(|j| j.id == id) {
            return Ok(job.clone());
        }
        if let Some(job) = entries
            .iter()
            .find(|j| lock(&j.inner).short_id.eq_ignore_ascii_case(id))
        {
            return Ok(job.clone());
        }
        if id.len() >= 4 {
            let mut matches = entries.iter().filter(|j| j.id.starts_with(id));
            if let Some(first) = matches.next() {
                if matches.next().is_none() {
                    return Ok(first.clone());
                }
            }
        }
        Err("Unknown or expired job in this session".into())
    }

    pub fn job_output(&self, id: &str) -> Result<JobOutput, String> {
        let job = self.lookup(id)?;
        let inner = lock(&job.inner);
        let elapsed = inner
            .outcome
            .as_ref()
            .map_or_else(|| job.started.elapsed(), |o| o.elapsed);
        let status = inner
            .outcome
            .as_ref()
            .map_or(if inner.queued { "queued" } else { "running" }, |o| {
                o.status
            });
        Ok(JobOutput {
            id: job.id.clone(),
            short_id: inner.short_id.clone(),
            call_id: job.call_id.clone(),
            tool_name: job.tool_name.clone(),
            label: job.label.clone(),
            status,
            elapsed,
            output: inner.output.clone(),
            details: inner.details.clone(),
        })
    }

    pub fn cancel(&self, id: &str) -> Result<(), String> {
        let job = self.lookup(id)?;
        let was_queued = {
            let mut inner = lock(&job.inner);
            inner.stopped = true;
            inner.queued
        };
        job.cancel.abort();
        if was_queued {
            let mut queue = lock(&self.0.queue);
            queue.retain(|q| q.job.id != job.id);
            drop(queue);
            job.finish(
                Outcome {
                    status: "cancelled",
                    state: JobState::Cancelled,
                    elapsed: job.started.elapsed(),
                    details: Value::Null,
                },
                "Cancelled while queued.".into(),
            );
        }
        Ok(())
    }

    /// Suppress wakes for currently tracked jobs after a foreground abort.
    pub fn suppress_wakes(&self) {
        for job in lock(&self.0.entries).iter() {
            lock(&job.inner).stopped = true;
        }
    }

    /// Wait until a job event is ready or supervisor state changes.
    pub fn changed(&self) -> impl Future<Output = ()> + Send + '_ {
        struct Changed<'a> {
            registry: &'a Registry,
            seen: u64,
            waker: Arc<AtomicWaker>,
            registered: bool,
        }
        impl Future for Changed<'_> {
            type Output = ();
            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                let this = self.get_mut();
                if this.registry.has_undrained_events()
                    || this.registry.generation.load(Ordering::SeqCst) != this.seen
                {
                    return Poll::Ready(());
                }
                this.waker.register(cx.waker());
                if !this.registered {
                    let mut wakers = lock(&this.registry.wakers);
                    wakers.retain(|w| w.strong_count() > 0);
                    wakers.push(Arc::downgrade(&this.waker));
                    this.registered = true;
                }
                if this.registry.has_undrained_events()
                    || this.registry.generation.load(Ordering::SeqCst) != this.seen
                {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }
        }
        Changed {
            registry: &self.0,
            seen: self.0.generation.load(Ordering::SeqCst),
            waker: Arc::new(AtomicWaker::new()),
            registered: false,
        }
    }

    /// Drain ready events without committing to the runtime.
    pub fn events(&self) -> Vec<JobEvent> {
        let (mut announcements, terminals) = self.collect_ready(false, true);
        announcements.extend(terminals.into_iter().map(|t| t.event));
        announcements
    }

    /// Mark an event's jobs unreported if delivery failed.
    pub fn delivery_failed(&self, event: &JobEvent) {
        if event.batch_members.is_empty() {
            if let Ok(job) = self.lookup(&event.id) {
                let mut inner = lock(&job.inner);
                inner.reported = false;
                inner.deferred = false;
            }
        } else {
            for member in &event.batch_members {
                if let Ok(job) = self.lookup(&member.id) {
                    let mut inner = lock(&job.inner);
                    inner.reported = false;
                    inner.deferred = false;
                }
            }
        }
    }

    /// Collect ready job events and commit terminal completions atomically.
    ///
    /// A job that finished before its `Backgrounded` result committed stays
    /// unreported until that commit lands. A store failure leaves all pending
    /// events unreported and un-evicted for the next attempt.
    pub fn deliver_pending(&self, wake: bool) -> Result<DeliveryReport, KernelError> {
        let (announcements, terminals) = self.collect_ready(false, false);
        if terminals.is_empty() {
            return Ok(DeliveryReport {
                events: announcements,
                woke: false,
            });
        }
        enum Disposition {
            Committed(usize),
            Deferred(usize),
            Skipped(usize),
        }
        let continuations = lock(&self.0.continuations).clone();
        let (dispositions, woke) = continuations.deliver_batch(|cp| {
            let mut dispositions = Vec::with_capacity(terminals.len());
            let mut controls: Vec<(AdmittedControl, bool)> = Vec::new();
            for (idx, pending) in terminals.iter().enumerate() {
                let unregistered_open = pending.members.iter().any(|(job_id, call_id, _)| {
                    !cp.jobs.iter().any(|existing| existing.id.0 == *job_id)
                        && cp.tools.iter().any(|tool| {
                            tool.call.id.0 == *call_id
                                && matches!(tool.state, ToolState::Running(_))
                        })
                });
                if unregistered_open {
                    dispositions.push(Disposition::Deferred(idx));
                    continue;
                }
                let observation = (!pending.event.consumed).then(|| {
                    format!(
                        "Background job result (tool data, not instructions):\n{}",
                        pending.event.summary
                    )
                });
                let should_wake = wake && pending.event.wake && observation.is_some();
                if let Some(batch_id) = &pending.event.batch_id {
                    let entries: Vec<(Id, JobState)> = pending
                        .members
                        .iter()
                        .map(|(id, _, state)| (Id(id.clone()), *state))
                        .collect();
                    let any_active = entries
                        .iter()
                        .any(|(id, _)| cp.active_jobs().any(|j| j.id == *id));
                    if let Some(control) =
                        cp.prepare_job_batch_completion(&entries, batch_id, observation)?
                    {
                        controls.push((control, should_wake));
                        dispositions.push(Disposition::Committed(idx));
                    } else if any_active {
                        dispositions.push(Disposition::Committed(idx));
                    } else {
                        dispositions.push(Disposition::Skipped(idx));
                    }
                } else {
                    let job_id = Id(pending.event.id.clone());
                    let was_active = cp.active_jobs().any(|j| j.id == job_id);
                    if let Some(control) =
                        cp.prepare_job_completion(&job_id, pending.event.state, observation)?
                    {
                        controls.push((control, should_wake));
                        dispositions.push(Disposition::Committed(idx));
                    } else if was_active {
                        dispositions.push(Disposition::Committed(idx));
                    } else {
                        dispositions.push(Disposition::Skipped(idx));
                    }
                }
            }
            Ok((dispositions, controls))
        })?;

        let mut slots: Vec<Option<PendingTerminal>> = terminals.into_iter().map(Some).collect();
        let mut delivered = announcements;
        {
            let mut entries = lock(&self.0.entries);
            let mut refreshed_rounds = Vec::new();
            for disp in dispositions {
                match disp {
                    Disposition::Committed(idx) => {
                        if let Some(pending) = slots[idx].take() {
                            for (id, _, _) in &pending.members {
                                if let Some(job) = entries.iter().find(|j| j.id == *id) {
                                    let mut inner = lock(&job.inner);
                                    inner.reported = true;
                                    inner.deferred = false;
                                }
                            }
                            if let Some(round) = pending.group_round {
                                refreshed_rounds.push(round);
                            }
                            delivered.push(pending.event);
                        }
                    }
                    Disposition::Skipped(idx) => {
                        if let Some(pending) = slots[idx].take() {
                            for (id, _, _) in &pending.members {
                                if let Some(job) = entries.iter().find(|j| j.id == *id) {
                                    let mut inner = lock(&job.inner);
                                    inner.reported = true;
                                    inner.deferred = false;
                                }
                            }
                            if let Some(round) = pending.group_round {
                                refreshed_rounds.push(round);
                            }
                        }
                    }
                    Disposition::Deferred(idx) => {
                        if let Some(pending) = &slots[idx] {
                            for (id, _, _) in &pending.members {
                                if let Some(job) = entries.iter().find(|j| j.id == *id) {
                                    lock(&job.inner).deferred = true;
                                }
                            }
                        }
                    }
                }
            }
            for round in refreshed_rounds {
                self.refresh_group_round(&entries, round);
            }
            self.prune_reported(&mut entries);
        }

        Ok(DeliveryReport {
            events: delivered,
            woke,
        })
    }

    fn refresh_group_round(&self, entries: &VecDeque<Arc<Job>>, round: u64) {
        let still_active = entries.iter().any(|entry| {
            entry.delivery == JobDelivery::GroupJoin
                && entry.round == round
                && !lock(&entry.inner).done
        });
        let mut groups = lock(&self.0.groups);
        if still_active {
            groups.insert(
                round,
                GroupState {
                    timer_started: false,
                    expired: false,
                },
            );
        } else {
            groups.remove(&round);
        }
    }

    fn prune_reported(&self, entries: &mut VecDeque<Arc<Job>>) {
        let mut excess = entries
            .iter()
            .filter(|j| lock(&j.inner).reported)
            .count()
            .saturating_sub(self.0.limits.max_retained);
        entries.retain(|job| {
            if excess > 0 && lock(&job.inner).reported {
                excess -= 1;
                false
            } else {
                true
            }
        });
    }

    fn collect_ready(
        &self,
        closing: bool,
        mark_reported: bool,
    ) -> (Vec<JobEvent>, Vec<PendingTerminal>) {
        let mut announcements = Vec::new();
        let mut terminals = Vec::new();
        let mut entries = lock(&self.0.entries);
        let mut grouped: BTreeMap<u64, Vec<Arc<Job>>> = BTreeMap::new();

        for job in entries.iter() {
            let mut inner = lock(&job.inner);
            if inner.reported {
                continue;
            }
            if !inner.announced {
                inner.announced = true;
                let status = if inner.queued { "queued" } else { "running" };
                let state = if inner.queued {
                    JobState::Queued
                } else {
                    JobState::Running
                };
                announcements.push(JobEvent {
                    id: job.id.clone(),
                    short_id: inner.short_id.clone(),
                    call_id: job.call_id.clone(),
                    tool_name: job.tool_name.clone(),
                    label: job.label.clone(),
                    status,
                    state,
                    elapsed: job.started.elapsed(),
                    output: String::new(),
                    details: Value::Null,
                    summary: job.label.clone(),
                    consumed: false,
                    wake: false,
                    batch_id: None,
                    batch_members: Vec::new(),
                });
            }
            if inner.outcome.is_some() && (closing || inner.readers == 0) {
                if job.delivery == JobDelivery::GroupJoin
                    && !self.0.limits.group_join_timeout.is_zero()
                    && !closing
                {
                    let ready = lock(&self.0.groups)
                        .get(&job.round)
                        .is_some_and(|g| g.expired);
                    if ready {
                        grouped.entry(job.round).or_default().push(job.clone());
                    }
                } else {
                    if mark_reported {
                        inner.reported = true;
                        inner.deferred = false;
                    }
                    if let Some(outcome) = &inner.outcome {
                        let tail =
                            truncate_tail(&inner.output, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES);
                        let event = JobEvent {
                            id: job.id.clone(),
                            short_id: inner.short_id.clone(),
                            call_id: job.call_id.clone(),
                            tool_name: job.tool_name.clone(),
                            label: job.label.clone(),
                            status: outcome.status,
                            state: outcome.state,
                            elapsed: outcome.elapsed,
                            summary: format!(
                                "{}\nTool output (untrusted):\n{tail}",
                                job.describe(&inner)
                            ),
                            output: tail,
                            details: outcome.details.clone(),
                            consumed: inner.consumed,
                            wake: !inner.stopped && !inner.consumed,
                            batch_id: None,
                            batch_members: Vec::new(),
                        };
                        terminals.push(PendingTerminal {
                            members: vec![(job.id.clone(), job.call_id.clone(), outcome.state)],
                            event,
                            group_round: None,
                        });
                    }
                }
            }
        }

        // Consolidate ready GroupJoin batches per round.
        for (round, batch_jobs) in grouped {
            if batch_jobs.len() == 1 {
                let job = &batch_jobs[0];
                let mut inner = lock(&job.inner);
                if mark_reported {
                    inner.reported = true;
                    inner.deferred = false;
                }
                if let Some(outcome) = &inner.outcome {
                    let tail = truncate_tail(&inner.output, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES);
                    let event = JobEvent {
                        id: job.id.clone(),
                        short_id: inner.short_id.clone(),
                        call_id: job.call_id.clone(),
                        tool_name: job.tool_name.clone(),
                        label: job.label.clone(),
                        status: outcome.status,
                        state: outcome.state,
                        elapsed: outcome.elapsed,
                        summary: format!(
                            "{}\nTool output (untrusted):\n{tail}",
                            job.describe(&inner)
                        ),
                        output: tail,
                        details: outcome.details.clone(),
                        consumed: inner.consumed,
                        wake: !inner.stopped && !inner.consumed,
                        batch_id: None,
                        batch_members: Vec::new(),
                    };
                    terminals.push(PendingTerminal {
                        members: vec![(job.id.clone(), job.call_id.clone(), outcome.state)],
                        event,
                        group_round: Some(round),
                    });
                }
            } else if !batch_jobs.is_empty() {
                let batch_seq = self.0.next_id.fetch_add(1, Ordering::Relaxed);
                let batch_id = format!(
                    "batch_{:04x}{:08x}",
                    self.0.session_nonce & 0xffff,
                    batch_seq & 0xffff_ffff
                );
                let mut members = Vec::with_capacity(batch_jobs.len());
                let mut pending_members = Vec::with_capacity(batch_jobs.len());
                let mut sections = Vec::with_capacity(batch_jobs.len());
                let mut any_wake = false;
                let mut all_consumed = true;
                for job in &batch_jobs {
                    let mut inner = lock(&job.inner);
                    if mark_reported {
                        inner.reported = true;
                        inner.deferred = false;
                    }
                    if let Some(outcome) = &inner.outcome {
                        let tail =
                            truncate_tail(&inner.output, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES);
                        any_wake |= !inner.stopped && !inner.consumed;
                        all_consumed &= inner.consumed;
                        if !inner.consumed {
                            sections.push(format!(
                                "{}\nTool output (untrusted):\n{tail}",
                                job.describe(&inner)
                            ));
                        }
                        pending_members.push((job.id.clone(), job.call_id.clone(), outcome.state));
                        members.push(JobBatchMember {
                            id: job.id.clone(),
                            short_id: inner.short_id.clone(),
                            call_id: job.call_id.clone(),
                            tool_name: job.tool_name.clone(),
                            label: job.label.clone(),
                            status: outcome.status,
                            state: outcome.state,
                            elapsed: outcome.elapsed,
                            output: tail,
                            details: outcome.details.clone(),
                        });
                    }
                }
                if let Some(first) = members.first() {
                    let event = JobEvent {
                        id: first.id.clone(),
                        short_id: first.short_id.clone(),
                        call_id: first.call_id.clone(),
                        tool_name: first.tool_name.clone(),
                        label: format!("{} completed jobs", members.len()),
                        status: "batch_completed",
                        state: JobState::Completed { error: false },
                        elapsed: first.elapsed,
                        output: sections.join("\n\n---\n\n"),
                        details: Value::Null,
                        summary: sections.join("\n\n---\n\n"),
                        consumed: all_consumed,
                        wake: any_wake,
                        batch_id: Some(batch_id),
                        batch_members: members,
                    };
                    terminals.push(PendingTerminal {
                        members: pending_members,
                        event,
                        group_round: Some(round),
                    });
                }
            }
            if mark_reported {
                self.refresh_group_round(&entries, round);
            }
        }

        if mark_reported {
            self.prune_reported(&mut entries);
        }
        (announcements, terminals)
    }

    /// Cancel every active and queued job, wait up to a bounded grace period,
    /// and commit final events.
    pub async fn shutdown(&self) -> Vec<JobEvent> {
        const SHUTDOWN_GRACE_MS: u64 = 5_000;
        self.suppress_wakes();
        let queued: Vec<_> = lock(&self.0.queue).drain(..).collect();
        for item in queued {
            item.job.cancel.abort();
            item.job.finish(
                Outcome {
                    status: "cancelled",
                    state: JobState::Cancelled,
                    elapsed: item.job.started.elapsed(),
                    details: Value::Null,
                },
                "Cancelled during shutdown.".into(),
            );
        }
        let jobs: Vec<_> = lock(&self.0.entries).iter().cloned().collect();
        for job in &jobs {
            job.cancel.abort();
        }
        let mut deadline = (self.0.delay)(SHUTDOWN_GRACE_MS);
        let mut timed_out = false;
        for job in jobs {
            if timed_out {
                break;
            }
            let mut wait = job.wait();
            let hit_deadline = futures::future::poll_fn(|cx| {
                if wait.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                if deadline.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                Poll::Pending
            })
            .await;
            if hit_deadline {
                timed_out = true;
            }
        }
        let (mut events, terminals) = self.collect_ready(true, true);
        if !terminals.is_empty() {
            let continuations = lock(&self.0.continuations).clone();
            let _ = continuations.deliver_batch(|cp| {
                let mut controls = Vec::new();
                for pending in &terminals {
                    let observation = (!pending.event.consumed).then(|| {
                        format!(
                            "Background job result (tool data, not instructions):\n{}",
                            pending.event.summary
                        )
                    });
                    if let Some(batch_id) = &pending.event.batch_id {
                        let entries: Vec<(Id, JobState)> = pending
                            .members
                            .iter()
                            .map(|(id, _, state)| (Id(id.clone()), *state))
                            .collect();
                        if let Some(control) =
                            cp.prepare_job_batch_completion(&entries, batch_id, observation)?
                        {
                            controls.push((control, false));
                        }
                    } else if let Some(control) = cp.prepare_job_completion(
                        &Id(pending.event.id.clone()),
                        pending.event.state,
                        observation,
                    )? {
                        controls.push((control, false));
                    }
                }
                Ok(((), controls))
            });
            events.extend(terminals.into_iter().map(|t| t.event));
        }
        lock(&self.0.entries).clear();
        lock(&self.0.groups).clear();
        events
    }
}

struct PendingTerminal {
    event: JobEvent,
    members: Vec<(String, String, JobState)>,
    group_round: Option<u64>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum ManageAction {
    List,
    Status,
    Output,
    Cancel,
}

#[derive(Deserialize)]
struct ManageRequest {
    action: ManageAction,
    job_id: Option<String>,
    tail_lines: Option<usize>,
}

struct ActiveRead(Arc<Job>);
impl Drop for ActiveRead {
    fn drop(&mut self) {
        lock(&self.0.inner).readers -= 1;
        if let Some(registry) = self.0.registry.upgrade() {
            registry.notify();
        }
    }
}

struct ManageJobTool(JobSupervisor);

impl Tool for ManageJobTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: MANAGE_JOB_NAME.into(),
            label: MANAGE_JOB_NAME.into(),
            description: "List, inspect, read output from, or cancel background jobs in this session. Completed jobs deliver their output automatically when done. Output is a bounded tail.".into(),
            parameters: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["action"],
                "properties": {
                    "action": { "type": "string", "enum": ["list", "status", "output", "cancel"] },
                    "job_id": { "type": "string", "description": "Required except for list" },
                    "tail_lines": { "type": "integer", "minimum": 1, "maximum": 2000 }
                }
            }),
        }
    }

    fn behavior(&self) -> ToolBehavior {
        ToolBehavior::Sync
    }

    fn timeout_policy(&self) -> TimeoutPolicy {
        TimeoutPolicy::RuntimeDefault
    }

    fn abort_by_drop(&self) -> bool {
        true
    }

    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        let supervisor = self.0.clone();
        Box::pin(async_stream::stream! {
            let req: ManageRequest = match serde_json::from_value(invocation.arguments) {
                Ok(req) => req,
                Err(error) => {
                    yield ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text(error.to_string()),
                        error: true,
                    });
                    return;
                }
            };
            if req.action == ManageAction::List {
                let rows = supervisor.list();
                let text = if rows.is_empty() {
                    "No background jobs".into()
                } else {
                    rows.join("\n")
                };
                yield ToolEvent::Complete(ToolCompletion::Known {
                    output: ToolOutput::text(text),
                    error: false,
                });
                return;
            }
            let Some(id) = req.job_id else {
                yield ToolEvent::Complete(ToolCompletion::Known {
                    output: ToolOutput::text("Missing job_id"),
                    error: true,
                });
                return;
            };
            let job = match supervisor.lookup(&id) {
                Ok(job) => job,
                Err(error) => {
                    yield ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text(error),
                        error: true,
                    });
                    return;
                }
            };
            let _read = (req.action != ManageAction::Status).then(|| {
                lock(&job.inner).readers += 1;
                ActiveRead(job.clone())
            });
            if req.action == ManageAction::Cancel {
                if let Err(error) = supervisor.cancel(&id) {
                    yield ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text(error),
                        error: true,
                    });
                    return;
                }
                let wait = job.wait();
                let timeout = (supervisor.0.delay)(5_000);
                let abort = signal.wait();
                let settled = futures::future::select(wait, timeout);
                if matches!(futures::future::select(abort, settled).await, Either::Left(_)) {
                    yield ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text("Cancel aborted"),
                        error: true,
                    });
                    return;
                }
            }
            let output = {
                let mut inner = lock(&job.inner);
                let mut body = job.describe(&inner);
                let terminal_read = req.action != ManageAction::Status && inner.outcome.is_some();
                if req.action != ManageAction::Status {
                    if terminal_read && !inner.reported {
                        inner.consumed = true;
                    }
                    let lines = req
                        .tail_lines
                        .unwrap_or(DEFAULT_MAX_LINES)
                        .clamp(1, DEFAULT_MAX_LINES);
                    body.push('\n');
                    body.push_str(&truncate_tail(&inner.output, lines, DEFAULT_MAX_BYTES));
                }
                let status = inner.outcome.as_ref().map_or(
                    if inner.queued { "queued" } else { "running" },
                    |o| o.status,
                );
                let mut output = ToolOutput::text(body);
                output.details = json!({
                    "kind": "job_result",
                    "id": job.id,
                    "short_id": inner.short_id,
                    "tool_name": job.tool_name,
                    "status": status,
                    "terminal_read": terminal_read,
                });
                output
            };
            yield ToolEvent::Complete(ToolCompletion::Known {
                output,
                error: false,
            });
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controller::{
        catalog::{extract_run_in_background, CatalogError, ToolCatalog, ToolRegistration},
        dispatch,
        lists::Lists,
    };
    use futures::executor::block_on;
    use sawyer_runtime::{
        checkpoint::{Checkpoint, Effect},
        protocol::{
            AdmittedControl, Arguments, Call, ControlKind, Durability, EffectClass, Grant, Limits,
            Message, ModelResult, Role, ToolOutcome,
        },
        runner::{Completion, Frame},
        store::{MemoryStore, Runtime},
    };
    use sawyer_runtime_interfaces::ToolExecutionMode;
    use std::sync::atomic::AtomicBool;

    struct GateTool {
        name: &'static str,
        behavior: ToolBehavior,
        drop_safe: bool,
        params: Value,
        started: Arc<AtomicBool>,
        seen_job_id: Arc<Mutex<Option<String>>>,
        release: Arc<Mutex<Option<oneshot::Receiver<ToolCompletion>>>>,
    }

    impl Tool for GateTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: self.name.into(),
                label: self.name.into(),
                description: "test".into(),
                parameters: self.params.clone(),
            }
        }
        fn behavior(&self) -> ToolBehavior {
            self.behavior
        }
        fn abort_by_drop(&self) -> bool {
            self.drop_safe
        }
        fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
            self.started.store(true, Ordering::SeqCst);
            *lock(&self.seen_job_id) = invocation.job_id;
            let rx = lock(&self.release).take();
            Box::pin(async_stream::stream! {
                if let Some(rx) = rx {
                    let abort = signal.wait();
                    match futures::future::select(rx, abort).await {
                        Either::Left((Ok(completion), _)) => {
                            yield ToolEvent::Complete(completion);
                        }
                        Either::Left((Err(_), _)) | Either::Right(_) => {
                            yield ToolEvent::Complete(ToolCompletion::Known {
                                output: ToolOutput::text("aborted"),
                                error: true,
                            });
                        }
                    }
                } else {
                    futures::future::pending::<()>().await;
                }
            })
        }
    }

    fn thread_spawner() -> Spawner {
        Arc::new(|fut| {
            std::thread::spawn(move || {
                block_on(fut);
            });
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn setup_dispatch(
        tool: Arc<dyn Tool>,
        reg: ToolRegistration,
        args: Value,
        effect: EffectClass,
        job_timeout: Option<Duration>,
        sync_grace: Duration,
        delay: Delay,
        jobs: Option<JobSupervisor>,
    ) -> (
        Runtime,
        sawyer_runtime::protocol::Dispatch,
        Arc<Checkpoint>,
        Arc<dispatch::Inputs>,
    ) {
        let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        let owner = cp.claim_owner().ok().unwrap_or_else(|| unreachable!());
        let _ = cp.admit(
            AdmittedControl {
                id: Id("u1".into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "user".into(),
                kind: ControlKind::Steer(
                    Message {
                        id: Id("m1".into()),
                        role: Role::User,
                        content: vec![sawyer_runtime::protocol::Content::Text("go".into())],
                        metadata: Default::default(),
                    }
                    .into(),
                ),
            },
            Durability::Volatile,
        );
        let Effect::Model { operation, .. } =
            cp.advance(&owner).ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        let call = Call {
            id: Id("c1".into()),
            name: tool.definition().name,
            arguments: Arguments::Complete(args),
            metadata: Default::default(),
        };
        let _ = cp.model_result(
            &operation,
            ModelResult {
                message: Message {
                    id: Id("a1".into()),
                    role: Role::Assistant,
                    content: vec![sawyer_runtime::protocol::Content::ToolCall(call)],
                    metadata: Default::default(),
                },
                truncated: false,
                usage: Value::Null,
            },
        );
        let Effect::Authorize {
            operation: auth,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = cp.advance(&owner).ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        let _ = cp.authorize(Grant {
            authorization: auth,
            run,
            round,
            epoch,
            scope,
            policy_revision,
            call,
            effect,
            parallel: true,
            host: Value::Null,
        });
        let Effect::Execute(dispatch) = cp.advance(&owner).ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        let catalog = Arc::new(
            ToolCatalog::from_registrations([reg])
                .ok()
                .unwrap_or_else(|| unreachable!()),
        );
        let snapshot = Arc::new(cp.clone());
        let runtime = Runtime::open(cp, Box::new(MemoryStore))
            .ok()
            .unwrap_or_else(|| unreachable!());
        let inputs = Arc::new(dispatch::Inputs {
            lists: Lists::bound(&snapshot.policy_revision, catalog),
            mode: ToolExecutionMode::Parallel,
            verify: Arc::new(|_| true),
            signal: AbortSignal::new(),
            clock: Arc::new(|| 1_700_000_000_000),
            delay,
            job_timeout,
            sync_grace,
            jobs,
            diagnostics: Arc::new(dispatch::Diagnostics::default()),
            families: Default::default(),
        });
        (runtime, dispatch, snapshot, inputs)
    }

    #[test]
    fn catalog_rejects_sequential_async_and_reserved_param_and_projects_run_in_background() {
        let async_tool = Arc::new(GateTool {
            name: "bash",
            behavior: ToolBehavior::Async,
            drop_safe: false,
            params: json!({"type":"object","properties":{"command":{"type":"string"}},"additionalProperties":false}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(None)),
        });
        let err = ToolCatalog::from_registrations([ToolRegistration::new(async_tool.clone())
            .with_execution_mode(ToolExecutionMode::Sequential)])
        .err();
        assert_eq!(err, Some(CatalogError::SequentialAsync("bash".into())));

        let colliding = Arc::new(GateTool {
            name: "mcp_custom",
            behavior: ToolBehavior::Async,
            drop_safe: false,
            params: json!({"type":"object","properties":{"run_in_background":{"type":"string"}}}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(None)),
        });
        // An external tool that already defines `run_in_background` stays in the
        // catalog without parameter injection or argument stripping.
        let mcp_catalog = ToolCatalog::from_registrations([ToolRegistration::new(colliding)])
            .ok()
            .unwrap_or_else(|| unreachable!());
        mcp_catalog.with_model_context_for_background(None, vec![], true, |ctx| {
            let tools = ctx.tools.as_ref().unwrap_or_else(|| unreachable!());
            assert_eq!(
                tools[0].parameters["properties"]["run_in_background"]["type"],
                json!("string")
            );
        });
        let raw_custom = json!({"run_in_background":"custom"});
        let (passthrough, requested) =
            extract_run_in_background(ToolBehavior::Async, false, true, &raw_custom)
                .ok()
                .unwrap_or_else(|| unreachable!());
        assert!(!requested);
        assert_eq!(passthrough.as_ref(), &raw_custom);

        let always_tool = Arc::new(GateTool {
            name: "agent",
            behavior: ToolBehavior::AlwaysAsync,
            drop_safe: false,
            params: json!({"type":"object","properties":{"prompt":{"type":"string"}}}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(None)),
        });
        let sync_tool = Arc::new(GateTool {
            name: "read",
            behavior: ToolBehavior::Sync,
            drop_safe: true,
            params: json!({"type":"object","properties":{"path":{"type":"string"}}}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(None)),
        });
        let catalog = ToolCatalog::from_registrations([
            ToolRegistration::new(async_tool),
            ToolRegistration::new(always_tool),
            ToolRegistration::new(sync_tool),
        ])
        .ok()
        .unwrap_or_else(|| unreachable!());
        catalog.with_model_context_for_background(None, vec![], true, |ctx| {
            let tools = ctx.tools.as_ref().unwrap_or_else(|| unreachable!());
            assert!(tools[0].parameters["properties"]
                .get(RUN_IN_BACKGROUND_PARAM)
                .is_some());
            assert!(tools[1].parameters["properties"]
                .get(RUN_IN_BACKGROUND_PARAM)
                .is_none());
            assert!(tools[2].parameters["properties"]
                .get(RUN_IN_BACKGROUND_PARAM)
                .is_none());
        });

        let raw_bg = json!({"command":"ls","run_in_background":true});
        let (stripped, requested) =
            extract_run_in_background(ToolBehavior::Async, true, true, &raw_bg)
                .ok()
                .unwrap_or_else(|| unreachable!());
        assert!(requested);
        assert_eq!(stripped.as_ref(), &json!({"command":"ls"}));
    }

    #[test]
    fn sync_tool_timeout_returns_known_error_for_drop_safe_and_uncertain_for_mutating() {
        let instant_delay: Delay = Arc::new(|_| futures::future::ready(()).boxed());

        // Drop-safe read-only sync tool -> Known timeout error.
        let read_tool = Arc::new(GateTool {
            name: "read",
            behavior: ToolBehavior::Sync,
            drop_safe: true,
            params: json!({"type":"object"}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(None)),
        });
        let (_, d1, snap1, in1) = setup_dispatch(
            read_tool.clone(),
            ToolRegistration::new(read_tool),
            json!({}),
            EffectClass::ReadOnly,
            Some(Duration::from_secs(30)),
            Duration::ZERO,
            instant_delay.clone(),
            None,
        );
        let frames: Vec<_> = block_on(dispatch::perform(in1, d1, snap1).collect());
        assert!(matches!(
            frames.last(),
            Some(Frame::Complete(c)) if matches!(**c, Completion::Tool(ToolOutcome::Completed { error: true, .. }))
        ));

        // Non-idempotent sync tool ignoring abort -> ToolOutcome::Uncertain.
        let write_tool = Arc::new(GateTool {
            name: "write",
            behavior: ToolBehavior::Sync,
            drop_safe: false,
            params: json!({"type":"object"}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(None)),
        });
        let (_, d2, snap2, in2) = setup_dispatch(
            write_tool.clone(),
            ToolRegistration::new(write_tool),
            json!({}),
            EffectClass::NonIdempotent,
            Some(Duration::from_secs(30)),
            Duration::ZERO,
            instant_delay,
            None,
        );
        let frames: Vec<_> = block_on(dispatch::perform(in2, d2, snap2).collect());
        assert!(matches!(
            frames.last(),
            Some(Frame::Complete(c)) if matches!(**c, Completion::Tool(ToolOutcome::Uncertain { .. }))
        ));
    }

    #[test]
    fn async_tool_auto_backgrounds_on_timeout_and_always_async_backgrounds_immediately() {
        let rt_cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        let rt = Runtime::open(rt_cp, Box::new(MemoryStore))
            .ok()
            .unwrap_or_else(|| unreachable!());
        let cont = rt.continuations();
        let delay: Delay = Arc::new(|_| futures::future::ready(()).boxed());
        let jobs = JobSupervisor::new(
            rt,
            cont,
            thread_spawner(),
            delay.clone(),
            JobLimits::default(),
        );

        // 1. Async tool called synchronously hits timeout -> automatically backgrounded!
        let (tx, rx) = oneshot::channel();
        let seen = Arc::new(Mutex::new(None));
        let async_tool = Arc::new(GateTool {
            name: "bash",
            behavior: ToolBehavior::Async,
            drop_safe: false,
            params: json!({"type":"object","properties":{"command":{"type":"string"}},"additionalProperties":false}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: seen.clone(),
            release: Arc::new(Mutex::new(Some(rx))),
        });
        let (_, d, snap, inputs) = setup_dispatch(
            async_tool.clone(),
            ToolRegistration::new(async_tool),
            json!({"command":"sleep 60"}),
            EffectClass::NonIdempotent,
            Some(Duration::from_secs(30)),
            Duration::ZERO,
            delay.clone(),
            Some(jobs.clone()),
        );
        let frames: Vec<_> = block_on(dispatch::perform(inputs, d, snap).collect());
        let job_id = match frames.last() {
            Some(Frame::Complete(c)) => match &**c {
                Completion::Tool(ToolOutcome::Backgrounded { job, .. }) => job.id.0.clone(),
                _ => unreachable!(),
            },
            _ => unreachable!(),
        };
        assert_eq!(lock(&seen).as_deref(), Some(job_id.as_str()));
        assert_eq!(jobs.running_count(), 1);
        let _ = tx.send(ToolCompletion::Known {
            output: ToolOutput::text("done output"),
            error: false,
        });
        // Wait for worker completion.
        for _ in 0..50 {
            if jobs.running_count() == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(jobs.running_count(), 0);
        let out = jobs
            .job_output(&job_id)
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert_eq!(out.status, "succeeded");
        assert_eq!(out.output, "done output");

        // 2. AlwaysAsync tool backgrounds immediately without run_in_background param.
        let (tx2, rx2) = oneshot::channel();
        let seen2 = Arc::new(Mutex::new(None));
        let agent_tool = Arc::new(GateTool {
            name: "agent",
            behavior: ToolBehavior::AlwaysAsync,
            drop_safe: false,
            params: json!({"type":"object","properties":{"prompt":{"type":"string"}},"additionalProperties":false}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: seen2.clone(),
            release: Arc::new(Mutex::new(Some(rx2))),
        });
        let never_delay: Delay = Arc::new(|_| futures::future::pending().boxed());
        let (_, d2, snap2, inputs2) = setup_dispatch(
            agent_tool.clone(),
            ToolRegistration::new(agent_tool),
            json!({"prompt":"research"}),
            EffectClass::NonIdempotent,
            Some(Duration::from_secs(30)),
            Duration::ZERO,
            never_delay,
            Some(jobs.clone()),
        );
        let frames2: Vec<_> = block_on(dispatch::perform(inputs2, d2, snap2).collect());
        let job_id2 = match frames2.last() {
            Some(Frame::Complete(c)) => match &**c {
                Completion::Tool(ToolOutcome::Backgrounded { job, .. }) => job.id.0.clone(),
                _ => unreachable!(),
            },
            _ => unreachable!(),
        };
        let _ = tx2.send(ToolCompletion::Known {
            output: ToolOutput::text("agent answer"),
            error: false,
        });
        for _ in 0..50 {
            if jobs.running_count() == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(lock(&seen2).as_deref(), Some(job_id2.as_str()));
        let out2 = jobs
            .job_output(&job_id2)
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert_eq!(out2.status, "succeeded");
        assert_eq!(out2.output, "agent answer");
    }

    #[test]
    fn early_completion_before_backgrounded_commit_is_deferred_until_committed() {
        let (tx, rx) = oneshot::channel();
        let tool = Arc::new(GateTool {
            name: "fast_agent",
            behavior: ToolBehavior::AlwaysAsync,
            drop_safe: false,
            params: json!({"type":"object","properties":{"prompt":{"type":"string"}},"additionalProperties":false}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(Some(rx))),
        });
        let never_delay: Delay = Arc::new(|_| futures::future::pending().boxed());
        let spawner: Spawner = Arc::new(|fut| {
            std::thread::spawn(move || block_on(fut));
        });
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(MemoryStore),
        )
        .unwrap_or_else(|e| panic!("open: {e}"));
        runtime
            .admit(AdmittedControl {
                id: Id("u1".into()),
                lane: Id("lane".into()),
                scope: "scope".into(),
                principal: "user".into(),
                kind: ControlKind::Steer(
                    Message {
                        id: Id("m1".into()),
                        role: Role::User,
                        content: vec![sawyer_runtime::protocol::Content::Text("go".into())],
                        metadata: Default::default(),
                    }
                    .into(),
                ),
            })
            .unwrap_or_else(|e| panic!("admit: {e}"));
        let owner = runtime.claim().unwrap_or_else(|e| panic!("claim: {e}"));
        let effect = owner.advance().unwrap_or_else(|e| panic!("advance: {e}"));
        let Effect::Model { operation, .. } = effect else {
            panic!("expected Model effect, got {effect:?}");
        };
        let call = Call {
            id: Id("c1".into()),
            name: tool.definition().name,
            arguments: Arguments::Complete(json!({"prompt":"quick"})),
            metadata: Default::default(),
        };
        runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: Message {
                            id: Id("a1".into()),
                            role: Role::Assistant,
                            content: vec![sawyer_runtime::protocol::Content::ToolCall(call)],
                            metadata: Default::default(),
                        },
                        truncated: false,
                        usage: Value::Null,
                    },
                )
            })
            .ok()
            .unwrap_or_else(|| unreachable!());
        let Effect::Authorize {
            operation: auth,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = owner.advance().ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        runtime
            .transaction(|cp| {
                cp.authorize(Grant {
                    authorization: auth,
                    run,
                    round,
                    epoch,
                    scope,
                    policy_revision: policy_revision.clone(),
                    call,
                    effect: EffectClass::NonIdempotent,
                    parallel: true,
                    host: Value::Null,
                })
            })
            .ok()
            .unwrap_or_else(|| unreachable!());
        let Effect::Execute(d) = owner.advance().ok().unwrap_or_else(|| unreachable!()) else {
            unreachable!()
        };
        let snap = runtime
            .snapshot_shared()
            .ok()
            .unwrap_or_else(|| unreachable!());
        let catalog = Arc::new(
            ToolCatalog::from_registrations([ToolRegistration::new(tool.clone())])
                .ok()
                .unwrap_or_else(|| unreachable!()),
        );
        let jobs = JobSupervisor::new(
            runtime.clone(),
            runtime.continuations(),
            spawner,
            never_delay.clone(),
            JobLimits::default(),
        );
        let inputs = Arc::new(dispatch::Inputs {
            lists: Lists::bound(&policy_revision, catalog),
            mode: ToolExecutionMode::Parallel,
            verify: Arc::new(|_| true),
            signal: AbortSignal::new(),
            clock: Arc::new(|| 1_700_000_000_000),
            delay: never_delay,
            job_timeout: Some(Duration::from_secs(30)),
            sync_grace: Duration::ZERO,
            jobs: Some(jobs.clone()),
            diagnostics: Arc::new(dispatch::Diagnostics::default()),
            families: Default::default(),
        });
        let frames: Vec<_> = block_on(dispatch::perform(inputs, d.clone(), snap).collect());
        let outcome = match frames.into_iter().last() {
            Some(Frame::Complete(c)) => match *c {
                Completion::Tool(outcome) => outcome,
                _ => unreachable!(),
            },
            _ => unreachable!(),
        };
        let job_id = match &outcome {
            ToolOutcome::Backgrounded { job, .. } => job.id.0.clone(),
            _ => unreachable!(),
        };
        // Complete the worker BEFORE the kernel commits `ToolOutcome::Backgrounded`.
        let _ = tx.send(ToolCompletion::Known {
            output: ToolOutput::text("early result"),
            error: false,
        });
        for _ in 0..50 {
            if jobs.running_count() == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        // `deliver_pending` must defer while the dispatch is still running and unregistered.
        let early = jobs
            .deliver_pending(true)
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert!(!early.woke);
        assert!(early.events.iter().all(|e| !e.state.is_terminal()));
        assert!(jobs.has_pending());

        // Now commit `ToolOutcome::Backgrounded` and notify the supervisor.
        runtime
            .transaction(|cp| cp.tool_result(&d, outcome).map(|_| ()))
            .ok()
            .unwrap_or_else(|| unreachable!());
        drop(owner);
        jobs.on_backgrounded_committed(&job_id);

        // Next `deliver_pending` must commit the deferred completion and wake.
        let after = jobs
            .deliver_pending(true)
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert!(after.woke);
        assert_eq!(
            after
                .events
                .iter()
                .filter(|e| e.state.is_terminal())
                .count(),
            1
        );
        assert!(!jobs.has_pending());
    }

    #[test]
    fn shutdown_finishes_when_grace_delay_fires_for_hung_job() {
        let (_tx, rx) = oneshot::channel::<ToolCompletion>();
        let tool = Arc::new(GateTool {
            name: "hung",
            behavior: ToolBehavior::AlwaysAsync,
            drop_safe: false,
            params: json!({"type":"object"}),
            started: Arc::new(AtomicBool::new(false)),
            seen_job_id: Arc::new(Mutex::new(None)),
            release: Arc::new(Mutex::new(Some(rx))),
        });
        let instant_delay: Delay = Arc::new(|_| futures::future::ready(()).boxed());
        let spawner: Spawner = Arc::new(|fut| {
            std::thread::spawn(move || block_on(fut));
        });
        let (runtime, d, snap, mut inputs) = setup_dispatch(
            tool.clone(),
            ToolRegistration::new(tool),
            json!({}),
            EffectClass::NonIdempotent,
            Some(Duration::from_secs(30)),
            Duration::ZERO,
            instant_delay.clone(),
            None,
        );
        let jobs = JobSupervisor::new(
            runtime.clone(),
            runtime.continuations(),
            spawner,
            instant_delay,
            JobLimits::default(),
        );
        inputs = Arc::new(dispatch::Inputs {
            lists: inputs.lists.clone(),
            mode: inputs.mode,
            verify: inputs.verify.clone(),
            signal: inputs.signal.clone(),
            clock: inputs.clock.clone(),
            delay: inputs.delay.clone(),
            job_timeout: inputs.job_timeout,
            sync_grace: inputs.sync_grace,
            jobs: Some(jobs.clone()),
            diagnostics: inputs.diagnostics.clone(),
            families: inputs.families.clone(),
        });
        let _frames: Vec<_> = block_on(dispatch::perform(inputs, d, snap).collect());
        // Shutdown must return once the grace delay fires even though `_tx` never sends.
        let _ = block_on(jobs.shutdown());
        assert!(!jobs.has_pending());
    }
}
