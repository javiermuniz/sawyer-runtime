//! Immutable tools of one tool list of the caller. Argument checks cannot
//! change the static batch restriction, even when a call is suppressed.
//! `lists.rs` has the lists of a session, and the list of each policy revision.
use super::jobs::{JobDelivery, RUN_IN_BACKGROUND_PARAM};
use sawyer_runtime::checkpoint::Checkpoint;
use sawyer_runtime_interfaces::{
    TimeoutPolicy, Tool, ToolBehavior, ToolDefinition, ToolExecutionMode,
};
use sawyer_runtime_messages::{
    call_description, Context, Message as ModelMessage, Tool as ModelTool,
};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    sync::{Arc, Mutex, PoisonError},
};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CatalogError {
    #[error("duplicate tool name: {0}")]
    DuplicateName(String),
    #[error("sequential tool {0} cannot be registered as async or always_async")]
    SequentialAsync(String),
    #[error("async tool {tool} already defines reserved parameter {parameter}")]
    ReservedParameter { tool: String, parameter: String },
}

/// One registered tool with its batch execution mode, async behavior, timeout
/// policy, and background delivery mode.
#[derive(Clone)]
pub struct ToolRegistration {
    pub tool: Arc<dyn Tool>,
    pub execution_mode: ToolExecutionMode,
    pub behavior: ToolBehavior,
    pub timeout_policy: TimeoutPolicy,
    pub delivery: JobDelivery,
}

impl ToolRegistration {
    /// Register a tool using its own declared behavior and timeout policy.
    pub fn new(tool: Arc<dyn Tool>) -> Self {
        let behavior = tool.behavior();
        let timeout_policy = tool.timeout_policy();
        Self {
            tool,
            execution_mode: ToolExecutionMode::Parallel,
            behavior,
            timeout_policy,
            delivery: JobDelivery::Immediate,
        }
    }

    pub fn with_execution_mode(mut self, execution_mode: ToolExecutionMode) -> Self {
        self.execution_mode = execution_mode;
        self
    }

    pub fn with_behavior(mut self, behavior: ToolBehavior) -> Self {
        self.behavior = behavior;
        self
    }

    pub fn with_timeout_policy(mut self, timeout_policy: TimeoutPolicy) -> Self {
        self.timeout_policy = timeout_policy;
        self
    }

    pub fn with_delivery(mut self, delivery: JobDelivery) -> Self {
        self.delivery = delivery;
        self
    }
}

impl From<(Arc<dyn Tool>, ToolExecutionMode)> for ToolRegistration {
    fn from((tool, execution_mode): (Arc<dyn Tool>, ToolExecutionMode)) -> Self {
        let behavior = if execution_mode == ToolExecutionMode::Sequential {
            ToolBehavior::Sync
        } else {
            tool.behavior()
        };
        let timeout_policy = tool.timeout_policy();
        Self {
            tool,
            execution_mode,
            behavior,
            timeout_policy,
            delivery: JobDelivery::Immediate,
        }
    }
}

/// Extract and strip `run_in_background` before validating or invoking a tool.
/// Borrows `raw` with zero allocation when the field is absent.
pub(crate) fn extract_run_in_background<'a>(
    behavior: ToolBehavior,
    inject_background_param: bool,
    background_enabled: bool,
    raw: &'a Value,
) -> Result<(Cow<'a, Value>, bool), String> {
    match behavior {
        ToolBehavior::AlwaysAsync => {
            if !background_enabled {
                return Err("Background execution is not enabled for this run".into());
            }
            Ok((Cow::Borrowed(raw), true))
        }
        ToolBehavior::Sync => Ok((Cow::Borrowed(raw), false)),
        ToolBehavior::Async => {
            if !inject_background_param {
                return Ok((Cow::Borrowed(raw), false));
            }
            let Some(object) = raw.as_object() else {
                return Ok((Cow::Borrowed(raw), false));
            };
            let Some(flag) = object.get(RUN_IN_BACKGROUND_PARAM) else {
                return Ok((Cow::Borrowed(raw), false));
            };
            let requested = flag
                .as_bool()
                .ok_or_else(|| format!("{RUN_IN_BACKGROUND_PARAM} must be a boolean"))?;
            if requested && !background_enabled {
                return Err("Background execution is not enabled for this run".into());
            }
            let mut stripped = object.clone();
            stripped.remove(RUN_IN_BACKGROUND_PARAM);
            Ok((Cow::Owned(Value::Object(stripped)), requested))
        }
    }
}

fn has_reserved_background_param(definition: &ToolDefinition) -> bool {
    definition
        .parameters
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|props| props.contains_key(RUN_IN_BACKGROUND_PARAM))
}

fn project_parameters(
    definition: &ToolDefinition,
    inject_background_param: bool,
    background_enabled: bool,
) -> Value {
    let mut params = call_description::model_parameters(definition.parameters.clone());
    if background_enabled && inject_background_param {
        if let Some(obj) = params.as_object_mut() {
            let props = obj
                .entry("properties")
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            if let Some(map) = props.as_object_mut() {
                map.entry(RUN_IN_BACKGROUND_PARAM.to_string())
                    .or_insert_with(|| {
                        json!({
                            "type": "boolean",
                            "description": "Return a job ID immediately and run in the background. Output arrives automatically when done. Use manage_job to inspect or cancel."
                        })
                    });
            }
        }
    }
    params
}

fn validate_entry(
    definition: &ToolDefinition,
    mode: ToolExecutionMode,
    behavior: ToolBehavior,
) -> Result<(), CatalogError> {
    if mode == ToolExecutionMode::Sequential && behavior != ToolBehavior::Sync {
        return Err(CatalogError::SequentialAsync(definition.name.clone()));
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct CatalogEntry {
    pub(super) tool: Arc<dyn Tool>,
    // Shared: a copy of a catalog does not copy a definition.
    pub(super) definition: Arc<ToolDefinition>,
    pub(super) mode: ToolExecutionMode,
    pub(super) behavior: ToolBehavior,
    pub(super) inject_background_param: bool,
    pub(super) timeout_policy: TimeoutPolicy,
    pub(super) delivery: JobDelivery,
}

pub(crate) struct ToolCatalog {
    entries: Vec<CatalogEntry>,
    // Indices only: keep provider order and a single owned definition per tool.
    by_name: Vec<usize>,
    model_tools: Mutex<Option<(bool, Vec<ModelTool>)>>,
}

impl Clone for ToolCatalog {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            by_name: self.by_name.clone(),
            model_tools: Mutex::default(),
        }
    }
}

impl ToolCatalog {
    pub(crate) fn from_registrations(
        tools: impl IntoIterator<Item = ToolRegistration>,
    ) -> Result<Self, CatalogError> {
        let mut entries = Vec::new();
        for ToolRegistration {
            tool,
            execution_mode,
            behavior,
            timeout_policy,
            delivery,
        } in tools
        {
            let definition = tool.definition();
            validate_entry(&definition, execution_mode, behavior)?;
            let inject_background_param =
                behavior == ToolBehavior::Async && !has_reserved_background_param(&definition);
            entries.push(CatalogEntry {
                definition: Arc::new(definition),
                tool,
                mode: execution_mode,
                behavior,
                inject_background_param,
                timeout_policy,
                delivery,
            });
        }
        let mut by_name: Vec<_> = (0..entries.len()).collect();
        by_name
            .sort_unstable_by(|&a, &b| entries[a].definition.name.cmp(&entries[b].definition.name));
        for pair in by_name.windows(2) {
            if entries[pair[0]].definition.name == entries[pair[1]].definition.name {
                return Err(CatalogError::DuplicateName(
                    entries[pair[0]].definition.name.clone(),
                ));
            }
        }
        Ok(Self {
            entries,
            by_name,
            model_tools: Mutex::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn new(
        tools: impl IntoIterator<Item = (Arc<dyn Tool>, ToolExecutionMode)>,
    ) -> Result<Self, CatalogError> {
        Self::from_registrations(tools.into_iter().map(ToolRegistration::from))
    }

    pub(crate) fn entries(&self) -> &[CatalogEntry] {
        &self.entries
    }

    /// `Context` owns its tools. Lend it the cached vector only while the provider
    /// builds its stream. Concurrent callers can project a separate vector.
    #[cfg(test)]
    pub(super) fn with_model_context<T>(
        &self,
        system_prompt: Option<String>,
        messages: Vec<ModelMessage>,
        build: impl FnOnce(&Context) -> T,
    ) -> T {
        self.with_model_context_for_background(system_prompt, messages, false, build)
    }

    pub(super) fn with_model_context_for_background<T>(
        &self,
        system_prompt: Option<String>,
        messages: Vec<ModelMessage>,
        background_enabled: bool,
        build: impl FnOnce(&Context) -> T,
    ) -> T {
        let cache = || {
            self.model_tools
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        let tools = (!self.entries.is_empty()).then(|| {
            let cached = cache()
                .take()
                .and_then(|(flag, vec)| (flag == background_enabled).then_some(vec));
            cached.unwrap_or_else(|| {
                self.entries
                    .iter()
                    .map(|entry| ModelTool {
                        name: entry.definition.name.clone(),
                        description: entry.definition.description.clone(),
                        parameters: project_parameters(
                            &entry.definition,
                            entry.inject_background_param,
                            background_enabled,
                        ),
                    })
                    .collect()
            })
        });
        let context = Context {
            system_prompt,
            messages,
            tools,
        };
        // Never hold the lock across provider code.
        let result = build(&context);
        if let Some(tools) = context.tools {
            *cache() = Some((background_enabled, tools));
        }
        result
    }

    /// Append an owned entry without asking existing tools for their definitions
    /// a second time. Provider order and the exact-name index remain shared.
    pub(super) fn insert(&mut self, registration: ToolRegistration) -> Result<(), CatalogError> {
        let ToolRegistration {
            tool,
            execution_mode,
            behavior,
            timeout_policy,
            delivery,
        } = registration;
        let definition = tool.definition();
        validate_entry(&definition, execution_mode, behavior)?;
        let inject_background_param =
            behavior == ToolBehavior::Async && !has_reserved_background_param(&definition);
        let at = match self
            .by_name
            .binary_search_by(|&i| self.entries[i].definition.name.cmp(&definition.name))
        {
            Ok(_) => return Err(CatalogError::DuplicateName(definition.name)),
            Err(at) => at,
        };
        self.model_tools = Mutex::default();
        self.by_name.insert(at, self.entries.len());
        self.entries.push(CatalogEntry {
            tool,
            definition: Arc::new(definition),
            mode: execution_mode,
            behavior,
            inject_background_param,
            timeout_policy,
            delivery,
        });
        Ok(())
    }

    /// Exact remote/native name; no normalization or provider-specific rename.
    pub(crate) fn get(&self, name: &str) -> Option<&CatalogEntry> {
        self.by_name
            .binary_search_by(|&i| self.entries[i].definition.name.as_str().cmp(name))
            .ok()
            .map(|i| &self.entries[self.by_name[i]])
    }

    /// Shared by authorization and presentation. No check(), schema parse,
    /// argument coercion, or tool-state filter is allowed in this scan.
    pub(crate) fn batch_mode<'a>(
        &self,
        names: impl IntoIterator<Item = &'a str>,
        caller_mode: ToolExecutionMode,
    ) -> ToolExecutionMode {
        if caller_mode == ToolExecutionMode::Sequential
            || names.into_iter().any(|name| self.sequential(name))
        {
            ToolExecutionMode::Sequential
        } else {
            ToolExecutionMode::Parallel
        }
    }

    /// Kernel tool records are append-only during an owned run and stay ordered by round.
    /// Release or reopen keeps every round with an unpaired or non-terminal tool, and drops only complete paired rounds.
    /// A new observer rebinds to the retained rounds.
    /// Presentation can still drain the previous round after a combined completion and reservation.
    pub(crate) fn round_mode(
        &self,
        snapshot: &Checkpoint,
        round: u64,
        caller_mode: ToolExecutionMode,
    ) -> ToolExecutionMode {
        let first = snapshot
            .tools
            .records()
            .partition_point(|tool| tool.round < round);
        self.batch_mode(
            snapshot.tools[first..]
                .iter()
                .take_while(|tool| tool.round == round)
                .map(|tool| tool.call.name.as_str()),
            caller_mode,
        )
    }

    fn sequential(&self, name: &str) -> bool {
        self.get(name)
            .is_some_and(|entry| entry.mode == ToolExecutionMode::Sequential)
    }

    /// The mode of one call. A call of the model has the mode of its round.
    /// `nested` is the tool name of a nested call. Such a call has the mode
    /// of its own tool. It does not get the mode of its parent's round: the
    /// calls of one parent are not a fixed batch, and a sequential parent
    /// can make parallel calls. nested.qnt: `GrantModeIsToolMode`.
    pub(crate) fn call_mode(
        &self,
        snapshot: &Checkpoint,
        round: u64,
        nested: Option<&str>,
        caller_mode: ToolExecutionMode,
    ) -> ToolExecutionMode {
        match nested {
            Some(name) => self.batch_mode([name], caller_mode),
            None => self.round_mode(snapshot, round, caller_mode),
        }
    }
}

#[cfg(test)]
#[path = "catalog/tests.rs"]
mod tests;
