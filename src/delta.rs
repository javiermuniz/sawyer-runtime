//! Typed positional checkpoint changes. No whole-image JSON diff or provider
//! call-ID lookup. Decoding a patch never grants authority: apply validates the
//! resulting checkpoint, and the caller fences revisions at its file boundary.
use crate::{
    checkpoint::{Checkpoint, NestedRecord, Phase, ToolRecord},
    context::{ContextRequest, ContextState, ContextView, ViewKind},
    host_value::{HostValue, NamespaceRecord},
    protocol::*,
    records::{Record, Records},
};
use serde::{Deserialize, Serialize};

const VERSION: u32 = 1;
fn invalid() -> Error {
    Error::Storage("invalid checkpoint delta".into())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Changed<T> {
    pub(crate) value: T,
}
fn changed<T: Clone + PartialEq>(before: &T, after: &T) -> Option<Changed<T>> {
    (before != after).then(|| Changed {
        value: after.clone(),
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordPatch<T> {
    pub(crate) length: usize,
    pub(crate) replacements: Vec<(usize, Record<T>)>,
}
impl<T: Clone + PartialEq> RecordPatch<T> {
    fn between(before: &Records<T>, after: &Records<T>) -> Option<Self> {
        let replacements: Vec<_> = after
            .records()
            .iter()
            .enumerate()
            .filter(|(index, value)| before.records().get(*index) != Some(value))
            .map(|(index, value)| (index, value.clone()))
            .collect();
        (before.len() != after.len() || !replacements.is_empty()).then_some(Self {
            length: after.len(),
            replacements,
        })
    }
    fn apply(&self, before: &Records<T>) -> Result<Records<T>, Error> {
        let mut result = before.clone();
        result.truncate(self.length);
        let mut previous = None;
        for (index, value) in &self.replacements {
            if *index >= self.length
                || previous.is_some_and(|old| old >= *index)
                || *index > result.len()
            {
                return Err(invalid());
            }
            result.replace_shared(*index, value.clone());
            previous = Some(*index);
        }
        if result.len() != self.length {
            return Err(invalid());
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum HostPatch {
    Replace(HostValue),
    Namespaces(Vec<(String, Option<NamespaceRecord>)>),
}
impl HostPatch {
    fn between(before: &HostValue, after: &HostValue) -> Option<Self> {
        if before == after {
            return None;
        }
        let (Some(old), Some(new)) = (before.as_object(), after.as_object()) else {
            return Some(Self::Replace(after.clone()));
        };
        let keys: std::collections::BTreeSet<_> =
            old.records().keys().chain(new.records().keys()).collect();
        Some(Self::Namespaces(
            keys.into_iter()
                .filter(|key| old.records().get(*key) != new.records().get(*key))
                .map(|key| (key.clone(), new.records().get(key).cloned()))
                .collect(),
        ))
    }
    fn apply(&self, before: &HostValue) -> Result<HostValue, Error> {
        match self {
            Self::Replace(value) => Ok(value.clone()),
            Self::Namespaces(changes) => {
                let mut result = before.clone();
                let object = result.as_object_mut().ok_or_else(invalid)?;
                let mut previous: Option<&str> = None;
                for (key, value) in changes {
                    if previous.is_some_and(|old| old >= key.as_str()) {
                        return Err(invalid());
                    }
                    match value {
                        Some(value) => object.insert_shared(key.clone(), value.clone()),
                        None => {
                            if object.remove(key).is_none() {
                                return Err(invalid());
                            }
                        }
                    }
                    previous = Some(key);
                }
                Ok(result)
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ViewPatch {
    pub(crate) cut: usize,
    pub(crate) kind: ViewKind,
    pub(crate) stamp: usize,
    pub(crate) summary: Option<RecordPatch<Message>>,
}
impl ViewPatch {
    fn between(before: &ContextView, after: &ContextView) -> Self {
        Self {
            cut: after.cut,
            kind: after.kind.clone(),
            stamp: after.stamp,
            summary: RecordPatch::between(&before.summary, &after.summary),
        }
    }
    fn apply(&self, before: &ContextView) -> Result<ContextView, Error> {
        Ok(ContextView {
            cut: self.cut,
            kind: self.kind.clone(),
            stamp: self.stamp,
            summary: match &self.summary {
                Some(patch) => patch.apply(&before.summary)?,
                None => before.summary.clone(),
            },
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum ContextPatch {
    Replace(Option<ContextState>),
    Update {
        pinned: Option<RecordPatch<Message>>,
        frontier: usize,
        view: ViewPatch,
        durable: ViewPatch,
        active: Option<Changed<Option<ContextRequest>>>,
        prepared: bool,
        preparations_started: u64,
        overflow_retries: u32,
        overflow_used: u32,
        needs_overflow: bool,
        model_request: Option<RecordPatch<Message>>,
    },
}
impl ContextPatch {
    fn between(before: &Option<ContextState>, after: &Option<ContextState>) -> Option<Self> {
        if before == after {
            return None;
        }
        let (Some(before), Some(after)) = (before, after) else {
            return Some(Self::Replace(after.clone()));
        };
        // Exhaustive pattern: a new context field needs a deliberate wire rule.
        let ContextState {
            pinned,
            frontier,
            view,
            durable,
            active,
            prepared,
            preparations_started,
            overflow_retries,
            overflow_used,
            needs_overflow,
            model_request,
        } = after;
        Some(Self::Update {
            pinned: RecordPatch::between(&before.pinned, pinned),
            frontier: *frontier,
            view: ViewPatch::between(&before.view, view),
            durable: ViewPatch::between(&before.durable, durable),
            active: changed(&before.active, active),
            prepared: *prepared,
            preparations_started: *preparations_started,
            overflow_retries: *overflow_retries,
            overflow_used: *overflow_used,
            needs_overflow: *needs_overflow,
            model_request: RecordPatch::between(&before.model_request, model_request),
        })
    }
    fn apply(&self, before: &Option<ContextState>) -> Result<Option<ContextState>, Error> {
        match self {
            Self::Replace(value) => Ok(value.clone()),
            Self::Update {
                pinned,
                frontier,
                view,
                durable,
                active,
                prepared,
                preparations_started,
                overflow_retries,
                overflow_used,
                needs_overflow,
                model_request,
            } => {
                let before = before.as_ref().ok_or_else(invalid)?;
                Ok(Some(ContextState {
                    pinned: match pinned {
                        Some(patch) => patch.apply(&before.pinned)?,
                        None => before.pinned.clone(),
                    },
                    frontier: *frontier,
                    view: view.apply(&before.view)?,
                    durable: durable.apply(&before.durable)?,
                    active: active
                        .as_ref()
                        .map_or_else(|| before.active.clone(), |change| change.value.clone()),
                    prepared: *prepared,
                    preparations_started: *preparations_started,
                    overflow_retries: *overflow_retries,
                    overflow_used: *overflow_used,
                    needs_overflow: *needs_overflow,
                    model_request: match model_request {
                        Some(patch) => patch.apply(&before.model_request)?,
                        None => before.model_request.clone(),
                    },
                }))
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointDelta {
    pub(crate) schema: u32,
    pub(crate) version: u32,
    pub(crate) lane: Id,
    pub(crate) scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) run: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner_generation: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner_active: Option<Changed<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_operation: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_control: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_event: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) policy_revision: Option<Changed<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) epoch: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) phase: Option<Changed<Phase>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) limits: Option<Changed<Limits>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) execution_policy: Option<Changed<crate::policy::ExecutionPolicy>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rounds: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dispatched: Option<Changed<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) retry_context: Option<Changed<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) paused: Option<Changed<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cancel_requested: Option<Changed<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) budget_blocked: Option<Changed<bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) budget_reason: Option<Changed<Option<BudgetReason>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) model_budget: Option<Changed<Option<ModelBudget>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) input_turns: Option<Changed<Vec<usize>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) erased_unknown: Option<Changed<Vec<crate::edits::UnknownAudit>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pending_interruption: Option<Changed<Option<Record<PendingInterruption>>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) messages: Option<RecordPatch<Message>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) controls: Option<RecordPatch<ControlRecord>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tools: Option<RecordPatch<ToolRecord>>,
    /// One replacement for each nested call that changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) nested: Option<RecordPatch<NestedRecord>>,
    /// One replacement for each background job record that changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) jobs: Option<RecordPatch<JobRecord>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) unknown_archive: Option<RecordPatch<UnknownRecord>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) interrupted: Option<RecordPatch<InterruptedModel>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) events: Option<RecordPatch<Event>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) context: Option<ContextPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) host: Option<HostPatch>,
}
impl CheckpointDelta {
    pub fn between(before: &Checkpoint, after: &Checkpoint) -> Result<Self, Error> {
        if before.version != after.version
            || before.lane != after.lane
            || before.scope != after.scope
        {
            return Err(invalid());
        }
        // Exhaustive field list intentionally has no `..`.
        let Checkpoint {
            version,
            lane,
            scope,
            context,
            host,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget,
            input_turns,
            erased_unknown,
            pending_interruption,
            messages,
            controls,
            tools,
            nested,
            jobs,
            unknown_archive,
            interrupted,
            events,
        } = after;
        Ok(Self {
            schema: VERSION,
            version: *version,
            lane: lane.clone(),
            scope: scope.clone(),
            context: ContextPatch::between(&before.context, context),
            host: HostPatch::between(&before.host, host),
            run: changed(&before.run, run),
            owner_generation: changed(&before.owner_generation, owner_generation),
            owner_active: changed(&before.owner_active, owner_active),
            next_operation: changed(&before.next_operation, next_operation),
            next_control: changed(&before.next_control, next_control),
            next_event: changed(&before.next_event, next_event),
            policy_revision: changed(&before.policy_revision, policy_revision),
            epoch: changed(&before.epoch, epoch),
            phase: changed(&before.phase, phase),
            limits: changed(&before.limits, limits),
            execution_policy: changed(&before.execution_policy, execution_policy),
            rounds: changed(&before.rounds, rounds),
            dispatched: changed(&before.dispatched, dispatched),
            retry_context: changed(&before.retry_context, retry_context),
            paused: changed(&before.paused, paused),
            cancel_requested: changed(&before.cancel_requested, cancel_requested),
            budget_blocked: changed(&before.budget_blocked, budget_blocked),
            budget_reason: changed(&before.budget_reason, budget_reason),
            model_budget: changed(&before.model_budget, model_budget),
            input_turns: changed(&before.input_turns, input_turns),
            erased_unknown: changed(&before.erased_unknown, erased_unknown),
            pending_interruption: changed(&before.pending_interruption, pending_interruption),
            messages: RecordPatch::between(&before.messages, messages),
            controls: RecordPatch::between(&before.controls, controls),
            tools: RecordPatch::between(&before.tools, tools),
            nested: RecordPatch::between(&before.nested, nested),
            jobs: RecordPatch::between(&before.jobs, jobs),
            unknown_archive: RecordPatch::between(&before.unknown_archive, unknown_archive),
            interrupted: RecordPatch::between(&before.interrupted, interrupted),
            events: RecordPatch::between(&before.events, events),
        })
    }
    pub fn apply(&self, before: &Checkpoint) -> Result<Checkpoint, Error> {
        let Self {
            schema,
            version,
            lane,
            scope,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget,
            input_turns,
            erased_unknown,
            pending_interruption,
            messages,
            controls,
            tools,
            nested,
            jobs,
            unknown_archive,
            interrupted,
            events,
            context,
            host,
        } = self;
        if *schema != VERSION
            || *version != before.version
            || lane != &before.lane
            || scope != &before.scope
        {
            return Err(invalid());
        }
        let mut result = before.clone();
        if let Some(change) = run {
            result.run = change.value;
        }
        if let Some(change) = owner_generation {
            result.owner_generation = change.value;
        }
        if let Some(change) = owner_active {
            result.owner_active = change.value;
        }
        if let Some(change) = next_operation {
            result.next_operation = change.value;
        }
        if let Some(change) = next_control {
            result.next_control = change.value;
        }
        if let Some(change) = next_event {
            result.next_event = change.value;
        }
        if let Some(change) = policy_revision {
            result.policy_revision = change.value.clone();
        }
        if let Some(change) = epoch {
            result.epoch = change.value;
        }
        if let Some(change) = phase {
            result.phase = change.value.clone();
        }
        if let Some(change) = limits {
            result.limits = change.value.clone();
        }
        if let Some(change) = execution_policy {
            result.execution_policy = change.value.clone();
        }
        if let Some(change) = rounds {
            result.rounds = change.value;
        }
        if let Some(change) = dispatched {
            result.dispatched = change.value;
        }
        if let Some(change) = retry_context {
            result.retry_context = change.value;
        }
        if let Some(change) = paused {
            result.paused = change.value;
        }
        if let Some(change) = cancel_requested {
            result.cancel_requested = change.value;
        }
        if let Some(change) = budget_blocked {
            result.budget_blocked = change.value;
        }
        if let Some(change) = budget_reason {
            result.budget_reason = change.value.clone();
        }
        if let Some(change) = model_budget {
            result.model_budget = change.value.clone();
        }
        if let Some(change) = input_turns {
            result.input_turns = change.value.clone();
        }
        if let Some(change) = erased_unknown {
            result.erased_unknown = change.value.clone();
        }
        if let Some(change) = pending_interruption {
            result.pending_interruption = change.value.clone();
        }
        if let Some(patch) = messages {
            result.messages = patch.apply(&before.messages)?;
        }
        if let Some(patch) = controls {
            result.controls = patch.apply(&before.controls)?;
        }
        if let Some(patch) = tools {
            result.tools = patch.apply(&before.tools)?;
        }
        if let Some(patch) = nested {
            result.nested = patch.apply(&before.nested)?;
        }
        if let Some(patch) = jobs {
            result.jobs = patch.apply(&before.jobs)?;
        }
        if let Some(patch) = unknown_archive {
            result.unknown_archive = patch.apply(&before.unknown_archive)?;
        }
        if let Some(patch) = interrupted {
            result.interrupted = patch.apply(&before.interrupted)?;
        }
        if let Some(patch) = events {
            result.events = patch.apply(&before.events)?;
        }
        if let Some(patch) = context {
            result.context = patch.apply(&before.context)?;
        }
        if let Some(patch) = host {
            result.host = patch.apply(&before.host)?;
        }
        result.validate()?;
        if controls.is_some() && messages.is_some() {
            result.share_applied_inputs();
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::ContextAnswer;
    use proptest::prelude::*;
    use serde_json::json;

    fn message(role: Role, text: &str) -> Message {
        Message {
            id: Id("repeated-provider-id".into()),
            role,
            content: vec![Content::Text(text.into())],
            metadata: Default::default(),
        }
    }
    fn seed() -> Checkpoint {
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default())
    }
    fn roundtrip(before: &Checkpoint, after: &Checkpoint) {
        let original = serde_json::to_value(before).unwrap();
        let patch = CheckpointDelta::between(before, after).unwrap();
        let bytes = serde_json::to_vec(&patch).unwrap();
        let read: CheckpointDelta = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(read.apply(before).unwrap(), *after);
        assert_eq!(serde_json::to_value(before).unwrap(), original);
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_positional_patch_matches_independent_vector(
            before in prop::collection::vec(".{0,80}", 0..30),
            after in prop::collection::vec(".{0,80}", 0..30),
        ) {
            let old: Records<String> = before.clone().into();
            let new: Records<String> = after.clone().into();
            let got = match RecordPatch::between(&old,&new) {
                Some(patch) => {
                    let raw = serde_json::to_vec(&patch).unwrap();
                    serde_json::from_slice::<RecordPatch<String>>(&raw).unwrap().apply(&old).unwrap()
                },
                None => old.clone(),
            };
            prop_assert_eq!(got.to_vec(), after);
            prop_assert_eq!(old.to_vec(), before);
        }
        #[test]
        fn prop_changed_host_namespaces_match_json_oracle(
            old in prop::collection::btree_map("[a-z]{1,6}", ".{0,80}", 0..20),
            new in prop::collection::btree_map("[a-z]{1,6}", ".{0,80}", 0..20),
        ) {
            let before = HostValue::from(json!(old));
            let after = HostValue::from(json!(new));
            let result = HostPatch::between(&before,&after).map_or_else(||before.clone(), |patch|patch.apply(&before).unwrap());
            prop_assert_eq!(serde_json::to_value(result).unwrap(), json!(new));
            prop_assert_eq!(serde_json::to_value(before).unwrap(), json!(old));
        }
    }

    #[test]
    fn malformed_patches_refuse_holes_duplicate_reorder_and_out_of_range_without_mutation() {
        let old: Records<String> = vec!["kept".into()].into();
        for (length, positions) in [
            (3, vec![2]),
            (1, vec![0, 0]),
            (2, vec![1, 0]),
            (1, vec![1]),
            (2, vec![]),
        ] {
            let patch = RecordPatch {
                length,
                replacements: positions
                    .into_iter()
                    .map(|index| (index, "bad".to_string().into()))
                    .collect(),
            };
            assert!(patch.apply(&old).is_err());
            assert_eq!(old.to_vec(), vec!["kept"]);
        }
        let host = HostValue::from(json!({"a":1,"b":2}));
        for changes in [
            vec![("a".into(), None), ("a".into(), None)],
            vec![("b".into(), None), ("a".into(), None)],
            vec![("absent".into(), None)],
        ] {
            assert!(HostPatch::Namespaces(changes).apply(&host).is_err());
            assert_eq!(host, json!({"a":1,"b":2}));
        }
    }

    #[test]
    fn ordinary_change_does_not_encode_large_history_seed_or_unchanged_summary() {
        let text = "unchanged opaque history".repeat(100_000);
        let mut before = seed();
        before.messages = vec![
            message(Role::User, &text),
            message(Role::Assistant, "answer"),
            message(Role::User, "next"),
        ]
        .into();
        before.host = json!({"seed":text}).into();
        before
            .configure_context(vec![message(Role::System, "policy")], 1)
            .unwrap();
        let mut after = before.clone();
        *after.host.inline_mut("read").unwrap() = json!(true);
        let patch = CheckpointDelta::between(&before, &after).unwrap();
        assert!(serde_json::to_vec(&patch).unwrap().len() < 512);
        let restored = patch.apply(&before).unwrap();
        assert!(before.messages.records()[0].ptr_eq(&restored.messages.records()[0]));
        assert!(before.host.as_object().unwrap().records()["seed"]
            .ptr_eq(&restored.host.as_object().unwrap().records()["seed"]));

        let owner = after.claim_owner().unwrap();
        let crate::checkpoint::Effect::PrepareContext(request) = after.advance(&owner).unwrap()
        else {
            panic!("preparation")
        };
        let mut summarized = after.clone();
        summarized
            .context_result(
                &request,
                ContextAnswer::Compacted {
                    start: 0,
                    cut: 1,
                    summary: vec![message(Role::System, &text)],
                },
            )
            .unwrap();
        roundtrip(&after, &summarized);
        let mut changed_stamp = summarized.clone();
        changed_stamp.context.as_mut().unwrap().view.stamp += 1;
        let patch = CheckpointDelta::between(&summarized, &changed_stamp).unwrap();
        assert!(serde_json::to_vec(&patch).unwrap().len() < 1024);
        roundtrip(&summarized, &changed_stamp);
    }

    #[test]
    fn every_context_phase_and_control_barrier_roundtrips() {
        let mut cp = seed();
        cp.messages.push(message(Role::User, "request"));
        let before = cp.clone();
        cp.configure_context(vec![message(Role::System, "pinned")], 1)
            .unwrap();
        roundtrip(&before, &cp);
        let before = cp.clone();
        let owner = cp.claim_owner().unwrap();
        roundtrip(&before, &cp);
        let before = cp.clone();
        let crate::checkpoint::Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
            panic!("prepare")
        };
        roundtrip(&before, &cp);
        let before = cp.clone();
        cp.context_result(&request, ContextAnswer::Unchanged)
            .unwrap();
        roundtrip(&before, &cp);
        let before = cp.clone();
        let crate::checkpoint::Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
            panic!("model")
        };
        roundtrip(&before, &cp);
        let before = cp.clone();
        cp.admit(
            AdmittedControl {
                id: Id("steer".into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "user".into(),
                kind: ControlKind::Steer(message(Role::User, "redirect").into()),
            },
            Durability::RestartSafe,
        )
        .unwrap();
        roundtrip(&before, &cp);
        let before = cp.clone();
        cp.model_result(
            &operation,
            ModelResult {
                message: message(Role::Assistant, "answer"),
                truncated: false,
                usage: json!({}),
            },
        )
        .unwrap();
        roundtrip(&before, &cp);
        let before = cp.clone();
        cp.recover().unwrap();
        roundtrip(&before, &cp);
    }

    #[test]
    fn version_identity_unknown_fields_and_invalid_candidate_are_refused() {
        let before = seed();
        let valid = CheckpointDelta::between(&before, &before).unwrap();
        let mut bytes = serde_json::to_value(valid.clone()).unwrap();
        bytes["future_field"] = json!(true);
        assert!(serde_json::from_value::<CheckpointDelta>(bytes).is_err());
        for key in ["schema", "version", "lane", "scope"] {
            let mut bytes = serde_json::to_value(valid.clone()).unwrap();
            bytes[key] = if key == "schema" || key == "version" {
                json!(999)
            } else {
                json!("foreign")
            };
            let patch: CheckpointDelta = serde_json::from_value(bytes).unwrap();
            assert!(patch.apply(&before).is_err());
        }
        let mut invalid_patch = valid;
        invalid_patch.next_event = Some(Changed { value: u64::MAX });
        assert!(invalid_patch.apply(&before).is_err());
        assert_eq!(before.next_event, 0);
    }
}

#[cfg(test)]
#[path = "delta_transition_tests.rs"]
mod transition_tests;
