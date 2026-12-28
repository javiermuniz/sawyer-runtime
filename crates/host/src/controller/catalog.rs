//! Immutable tools of one tool list of the caller. Argument checks cannot
//! change the static batch restriction, even when a call is suppressed.
//! `lists.rs` has the lists of a session, and the list of each policy revision.
use sawyer_runtime::checkpoint::Checkpoint;
use sawyer_runtime_interfaces::{Tool, ToolDefinition, ToolExecutionMode};
use sawyer_runtime_messages::{
    call_description, Context, Message as ModelMessage, Tool as ModelTool,
};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CatalogError {
    #[error("duplicate tool name: {0}")]
    DuplicateName(String),
}

/// One tool of a tool list, with its execution mode.
pub(crate) type ModedTool = (Arc<dyn Tool>, ToolExecutionMode);

#[derive(Clone)]
pub(crate) struct CatalogEntry {
    pub(super) tool: Arc<dyn Tool>,
    // Shared: a copy of a catalog does not copy a definition.
    pub(super) definition: Arc<ToolDefinition>,
    pub(super) mode: ToolExecutionMode,
}

pub(crate) struct ToolCatalog {
    entries: Vec<CatalogEntry>,
    // Indices only: keep provider order and a single owned definition per tool.
    by_name: Vec<usize>,
    model_tools: Mutex<Option<Vec<ModelTool>>>,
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
    // The production caller constructs the catalog only at U5 adoption.
    pub(crate) fn new(tools: impl IntoIterator<Item = ModedTool>) -> Result<Self, CatalogError> {
        let entries: Vec<_> = tools
            .into_iter()
            .map(|(tool, mode)| CatalogEntry {
                definition: Arc::new(tool.definition()),
                tool,
                mode,
            })
            .collect();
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

    pub(crate) fn entries(&self) -> &[CatalogEntry] {
        &self.entries
    }

    /// `Context` owns its tools. Lend it the cached vector only while the provider
    /// builds its stream. Concurrent callers can project a separate vector.
    pub(super) fn with_model_context<T>(
        &self,
        system_prompt: Option<String>,
        messages: Vec<ModelMessage>,
        build: impl FnOnce(&Context) -> T,
    ) -> T {
        let cache = || {
            self.model_tools
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        let tools = (!self.entries.is_empty()).then(|| {
            let cached = cache().take();
            cached.unwrap_or_else(|| {
                self.entries
                    .iter()
                    .map(|entry| ModelTool {
                        name: entry.definition.name.clone(),
                        description: entry.definition.description.clone(),
                        parameters: call_description::model_parameters(
                            entry.definition.parameters.clone(),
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
            *cache() = Some(tools);
        }
        result
    }

    /// Append an owned entry without asking existing tools for their definitions
    /// a second time. Provider order and the exact-name index remain shared.
    pub(super) fn insert(
        &mut self,
        tool: Arc<dyn Tool>,
        mode: ToolExecutionMode,
    ) -> Result<(), CatalogError> {
        let definition = tool.definition();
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
            mode,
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
