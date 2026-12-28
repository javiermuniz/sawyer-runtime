//! The tool lists of a session. A host can change the list of a live run.
//!
//! One policy revision names one list. A change of the list is one commit of
//! a new policy revision: the kernel then returns each call with no dispatch
//! reservation to authorization, and it makes each older grant void. The
//! controller finds the list of each effect by the revision of that effect.
//! `specs/kernel/tool_list.qnt` has the rules, and `specs/live-tool-list.md`
//! has the stored form.
use super::catalog::{CatalogError, ModedTool, ToolCatalog};
use sawyer_runtime::{checkpoint::Checkpoint, protocol::Error, store::Runtime};
use sawyer_runtime_interfaces::{Tool, ToolExecutionMode};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The text between the policy text and the label, in a stored revision.
const MARK: &str = "#tools:";
/// The maximum length of a label, in bytes.
pub const MAX_LABEL_BYTES: usize = 32;

/// A tool that the host knows, and that one list does not have. A call to it
/// is refused with the cause `tool_withheld`, and the model gets `reason`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Withheld {
    pub name: String,
    pub reason: String,
}

/// The tools that a host gives to a run, with the system text for them.
pub struct ToolList {
    /// The name of this list in the stored policy revision. After a restart,
    /// [`tool_list_label`] gives it back, so the host knows which list the
    /// session has. Use 1 to 32 of the characters `a-z`, `0-9`, `_`, and `-`.
    /// Only the first list of a session can have no label.
    pub label: Option<String>,
    pub tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>,
    /// A text for the model, for this list only. The controller adds it
    /// after the system text of the model configuration.
    pub system: Option<Arc<str>>,
    /// The tools that this list withholds.
    pub withheld: Vec<Withheld>,
}
impl ToolList {
    /// A list with no label: the one list of a host that never changes it.
    pub fn unlabeled(tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>) -> Self {
        Self {
            label: None,
            tools,
            system: None,
            withheld: vec![],
        }
    }
    /// A list with a label, no system text, and no withheld tool.
    pub fn labeled(
        label: impl Into<String>,
        tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>,
    ) -> Self {
        Self {
            label: Some(label.into()),
            ..Self::unlabeled(tools)
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ToolListError {
    #[error("empty policy revision")]
    EmptyPolicy,
    #[error("the policy revision {0:?} has the form of a revision with a tool list label")]
    LabeledPolicy(String),
    #[error("invalid tool list label {0:?}: use 1 to 32 of the characters a-z, 0-9, '_' and '-'")]
    Label(String),
    #[error("a tool list that replaces a list needs a label")]
    Unlabeled,
    #[error(
        "the stored session has the tool list {0:?}: a tool list with no label cannot replace it"
    )]
    StoredLabel(String),
    #[error("the tool list has or withholds the tool {0}: a controller of the session has a tool with that name")]
    Reserved(String),
    #[error("the tool list has the tool {0}, and it withholds that tool")]
    Withheld(String),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Runtime(#[from] Error),
}

/// The parts of a stored policy revision that names a tool list.
#[derive(Debug, PartialEq, Eq)]
struct Labeled<'a> {
    policy: &'a str,
    label: &'a str,
    serial: u64,
}

fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= MAX_LABEL_BYTES
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// The one writer of the stored form: `<policy>#tools:<label>:<serial>`.
/// The serial is the number of the list in its session, so each change gives
/// a revision that the session did not have before.
fn write(policy: &str, label: &str, serial: u64) -> String {
    format!("{policy}{MARK}{label}:{serial}")
}

/// The one parser of the stored form. It reads from the right: the policy
/// text can have each character, and also the text `#tools:`. A label has
/// no `#` and no `:`, so the last mark is the mark of the writer.
fn parse(revision: &str) -> Option<Labeled<'_>> {
    let (rest, serial) = revision.rsplit_once(':')?;
    // Only the decimal form that the writer gives.
    let canonical = !serial.is_empty()
        && serial.bytes().all(|b| b.is_ascii_digit())
        && (serial.len() == 1 || !serial.starts_with('0'));
    if !canonical {
        return None;
    }
    let serial = serial.parse().ok()?;
    let (policy, label) = rest.rsplit_once(MARK)?;
    valid_label(label).then_some(Labeled {
        policy,
        label,
        serial,
    })
}

/// The label of the tool list that the session has. `None`: the policy
/// revision names no list. That is a session of a release before v0.3.0, or
/// of a host with one list that has no label.
pub fn tool_list_label(checkpoint: &Checkpoint) -> Option<&str> {
    parse(&checkpoint.policy_revision).map(|labeled| labeled.label)
}

/// One list, with the policy revision that names it.
pub(crate) struct Entry {
    pub(crate) revision: Arc<str>,
    pub(crate) catalog: Arc<ToolCatalog>,
    pub(crate) system: Option<Arc<str>>,
    withheld: Arc<[Withheld]>,
}
impl Entry {
    /// The reason of the host, if this list withholds the tool `name`.
    pub(crate) fn withheld(&self, name: &str) -> Option<&str> {
        self.withheld
            .iter()
            .find(|withheld| withheld.name == name)
            .map(|withheld| withheld.reason.as_str())
    }
}

fn entry(policy: &str, serial: u64, list: ToolList) -> Result<Entry, ToolListError> {
    let ToolList {
        label,
        tools,
        system,
        withheld,
    } = list;
    let revision = match label {
        Some(label) if !valid_label(&label) => return Err(ToolListError::Label(label)),
        Some(label) => write(policy, &label, serial),
        None => policy.to_owned(),
    };
    let catalog = ToolCatalog::new(tools)?;
    if let Some(both) = withheld
        .iter()
        .find(|withheld| catalog.get(&withheld.name).is_some())
    {
        return Err(ToolListError::Withheld(both.name.clone()));
    }
    Ok(Entry {
        revision: revision.into(),
        catalog: Arc::new(catalog),
        system,
        withheld: withheld.into(),
    })
}

/// The one check of a list against the tool names that the controllers of
/// the session reserve: the first list, and each later list. A list cannot
/// have a tool with such a name, and it cannot withhold one.
fn free_of(list: &Entry, reserved: &[&'static str]) -> Result<(), ToolListError> {
    let taken = |name: &&str| list.catalog.get(name).is_some() || list.withheld(name).is_some();
    match reserved.iter().copied().find(taken) {
        Some(name) => Err(ToolListError::Reserved(name.into())),
        None => Ok(()),
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct State {
    /// The serial of the last list.
    serial: u64,
    /// The list of the host now.
    current: Arc<Entry>,
    /// A list whose revision is in a commit that did not end yet. A reader of
    /// the new revision must find its list at the moment of the commit.
    pending: Option<Arc<Entry>>,
    /// The lists that a change replaced in the live run. A reader of that
    /// run can still have the revision of one of them: the model request
    /// and the display have the revision of a snapshot that the runner
    /// read, and the authorization has the revision of its offer.
    ///
    /// No reader of a different run asks for one of them. A new run reads
    /// the session after its start, and each offer of that run has the
    /// revision of the session at its commit. No grant of an earlier list
    /// starts a tool: `dispatch::bound` starts a tool only if its grant has
    /// the revision of the session. Thus a call with an unknown result of
    /// the run before, a call of a run that a crash stopped, and a nested
    /// call record of the run before name no list here: the kernel starts
    /// none of them again, and no reader finds a list by their grant.
    earlier: Vec<Arc<Entry>>,
    /// The run of the lists in `earlier`: the generation of its owner, and
    /// its number. A change in a different run removes them.
    run: Option<(u64, u64)>,
    /// The tool names that the controllers of the session reserve.
    reserved: Vec<&'static str>,
}

struct Shared {
    policy: Arc<str>,
    /// One change at a time. A reader does not wait for a commit.
    change: Mutex<()>,
    state: Mutex<State>,
}

/// The tool lists of one session. The host makes one value for the session,
/// gives a copy to each controller, and calls [`ToolLists::change`] to give
/// the session a different list: with a live run, and with no run. Each copy
/// has the same lists.
///
/// The host must commit [`ToolLists::revision`] with
/// `Checkpoint::change_policy_revision` before the first run of the value.
/// After that, only [`ToolLists::change`] changes the policy revision.
#[derive(Clone)]
pub struct ToolLists(Arc<Shared>);

impl ToolLists {
    /// The lists of a new session. `policy` is the revision of the host
    /// policy. A first list with no label has that text as its revision.
    pub fn new(policy: &str, first: ToolList) -> Result<Self, ToolListError> {
        Self::open(policy, first, None)
    }

    /// The lists of a stored session. `list` is the list that the host has
    /// for this session now. The stored revision stays if it names `list`
    /// under `policy`: then a run of the session continues with no change.
    /// If not, [`ToolLists::revision`] is a new revision for the host to
    /// commit.
    pub fn resume(
        policy: &str,
        list: ToolList,
        checkpoint: &Checkpoint,
    ) -> Result<Self, ToolListError> {
        Self::open(policy, list, Some(&checkpoint.policy_revision))
    }

    fn open(policy: &str, first: ToolList, stored: Option<&str>) -> Result<Self, ToolListError> {
        if policy.is_empty() {
            return Err(ToolListError::EmptyPolicy);
        }
        // Such a text with no label has the form of a revision with a label.
        if first.label.is_none() && parse(policy).is_some() {
            return Err(ToolListError::LabeledPolicy(policy.into()));
        }
        let serial = match (stored.and_then(parse), &first.label) {
            (Some(stored), Some(label))
                if stored.policy == policy && stored.label == label.as_str() =>
            {
                stored.serial
            }
            (Some(stored), Some(_)) => stored.serial.saturating_add(1),
            // A list with no label has no serial. A later list with a label
            // would then get a revision that the session had before.
            (Some(stored), None) => return Err(ToolListError::StoredLabel(stored.label.into())),
            (None, _) => 0,
        };
        let current = Arc::new(entry(policy, serial, first)?);
        Ok(Self(Arc::new(Shared {
            policy: policy.into(),
            change: Mutex::new(()),
            state: Mutex::new(State {
                serial,
                current,
                pending: None,
                earlier: vec![],
                run: None,
                reserved: vec![],
            }),
        })))
    }

    /// The policy revision of the list of the host now.
    pub fn revision(&self) -> Arc<str> {
        self.current().revision.clone()
    }

    /// The list of the host now, in one read.
    pub(crate) fn current(&self) -> Arc<Entry> {
        lock(&self.0.state).current.clone()
    }

    /// A controller of the session has a tool of its own with the name
    /// `name`. The list of the host now cannot have or withhold a tool with
    /// that name, and [`ToolLists::change`] refuses each later list that
    /// does. The name stays reserved for the life of the session lists.
    pub(crate) fn reserve(&self, name: &'static str) -> Result<(), ToolListError> {
        // No change of the list between the check and the record.
        let _one = lock(&self.0.change);
        let mut state = lock(&self.0.state);
        free_of(&state.current, &[name])?;
        if !state.reserved.contains(&name) {
            state.reserved.push(name);
        }
        Ok(())
    }

    /// Give the session a different list. The one commit of the new policy
    /// revision is the point of the change. With a live run: each call of
    /// that run with no dispatch reservation is asked again with the new
    /// list, also a call that the user allowed. A tool that started runs to
    /// its end. A call with a dispatch reservation whose tool did not start
    /// yet does not start: it gets a result that tells the model the cause,
    /// and the model can make the call again. The next model request has
    /// the tools and the system text of the new list.
    ///
    /// On an error, the session keeps its list, and the stored session does
    /// not change.
    pub fn change(&self, runtime: &Runtime, list: ToolList) -> Result<(), ToolListError> {
        if list.label.is_none() {
            return Err(ToolListError::Unlabeled);
        }
        let _one = lock(&self.0.change);
        let (serial, reserved) = {
            let state = lock(&self.0.state);
            (state.serial.saturating_add(1), state.reserved.clone())
        };
        let next = Arc::new(entry(&self.0.policy, serial, list)?);
        // Before the commit: a refused list changes no stored session.
        free_of(&next, &reserved)?;
        lock(&self.0.state).pending = Some(next.clone());
        let committed = runtime.transaction(|checkpoint| {
            let live = checkpoint
                .owner_active
                .then_some((checkpoint.owner_generation, checkpoint.run));
            if !checkpoint.change_policy_revision(next.revision.to_string())? {
                return Err(Error::Operation(
                    "the session has the policy revision of the new tool list".into(),
                ));
            }
            Ok(live)
        });
        let mut state = lock(&self.0.state);
        state.pending = None;
        let live = committed?;
        state.serial = serial;
        let previous = std::mem::replace(&mut state.current, next);
        // No run is live, or a different run is live: no reader has the
        // revision of a list in `earlier`.
        if state.run != live {
            state.earlier.clear();
            state.run = live;
        }
        if live.is_some() {
            state.earlier.push(previous);
        }
        Ok(())
    }

    /// The number of the lists that the session holds.
    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        let state = lock(&self.0.state);
        1 + state.pending.iter().count() + state.earlier.len()
    }

    /// The list that a policy revision names.
    pub(crate) fn of(&self, revision: &str) -> Option<Arc<Entry>> {
        let state = lock(&self.0.state);
        std::iter::once(&state.current)
            .chain(state.pending.iter())
            .chain(state.earlier.iter().rev())
            .find(|entry| &*entry.revision == revision)
            .cloned()
    }
}

/// The lists of one controller: the lists of the session, each one with the
/// tool of the skills of this controller. Each reader of a tool or of the
/// system text asks here, with the policy revision of its effect.
pub(crate) struct Lists {
    source: Source,
    /// A tool name that the controller reserves. A list of the host with a
    /// tool of that name is not a list of this controller.
    reserved: Option<&'static str>,
    /// The tool of the controller, with the reserved name.
    extra: Option<ModedTool>,
    /// The lists with the tool `extra`, by their revision.
    merged: Mutex<Vec<Arc<Entry>>>,
}
enum Source {
    Session(ToolLists),
    /// One catalog, for one revision or for each revision.
    #[cfg(test)]
    Fixed(Option<Arc<str>>, Arc<Entry>),
}
impl Lists {
    pub(crate) fn new(
        session: ToolLists,
        reserved: Option<&'static str>,
        extra: Option<ModedTool>,
    ) -> Self {
        Self {
            source: Source::Session(session),
            reserved,
            extra,
            merged: Mutex::new(vec![]),
        }
    }

    /// The lists of a test with no session: one catalog for each revision.
    #[cfg(test)]
    pub(crate) fn fixed(catalog: Arc<ToolCatalog>) -> Arc<Self> {
        Self::test(None, catalog)
    }

    /// The lists of a test with no session: one catalog, for the policy
    /// revision `revision` only.
    #[cfg(test)]
    pub(crate) fn bound(revision: &str, catalog: Arc<ToolCatalog>) -> Arc<Self> {
        Self::test(Some(revision.into()), catalog)
    }

    #[cfg(test)]
    fn test(revision: Option<Arc<str>>, catalog: Arc<ToolCatalog>) -> Arc<Self> {
        let entry = Arc::new(Entry {
            revision: revision.clone().unwrap_or_else(|| Arc::from("")),
            catalog,
            system: None,
            withheld: Vec::new().into(),
        });
        Arc::new(Self {
            source: Source::Fixed(revision, entry),
            reserved: None,
            extra: None,
            merged: Mutex::new(vec![]),
        })
    }

    /// The list that the policy revision of an effect names. `None`: the
    /// session has no list with that revision. The effect then gets no tool.
    pub(crate) fn resolve(&self, revision: &str) -> Option<Arc<Entry>> {
        // A build with no tests has one source.
        #[cfg_attr(not(test), allow(clippy::infallible_destructuring_match))]
        let session = match &self.source {
            Source::Session(session) => session,
            #[cfg(test)]
            Source::Fixed(only, entry) => {
                let known = only.as_deref().is_none_or(|only| only == revision);
                return known.then(|| entry.clone());
            }
        };
        self.merge(session, session.of(revision)?)
    }

    /// The list `entry` of the session, with the tool of this controller.
    /// It does not read `entry` from the session again: a change after the
    /// read of `entry` does not change the result.
    fn merge(&self, session: &ToolLists, entry: Arc<Entry>) -> Option<Arc<Entry>> {
        if self
            .reserved
            .is_some_and(|name| entry.catalog.get(name).is_some())
        {
            return None;
        }
        let Some((tool, mode)) = &self.extra else {
            return Some(entry);
        };
        let mut merged = lock(&self.merged);
        if let Some(found) = merged.iter().find(|made| made.revision == entry.revision) {
            return Some(found.clone());
        }
        merged.retain(|made| session.of(&made.revision).is_some());
        let mut catalog = (*entry.catalog).clone();
        catalog.insert(tool.clone(), *mode).ok()?;
        let made = Arc::new(Entry {
            revision: entry.revision.clone(),
            catalog: Arc::new(catalog),
            system: entry.system.clone(),
            withheld: entry.withheld.clone(),
        });
        merged.push(made.clone());
        Some(made)
    }

    /// The list of the host now. One read gives the list: a read of the
    /// revision and then a read of its list can have a change between them.
    pub(crate) fn current(&self) -> Option<Arc<Entry>> {
        match &self.source {
            Source::Session(session) => self.merge(session, session.current()),
            #[cfg(test)]
            Source::Fixed(_, entry) => Some(entry.clone()),
        }
    }
}

#[cfg(test)]
#[path = "lists_tests.rs"]
mod tests;
