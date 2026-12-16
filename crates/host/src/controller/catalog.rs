//! Immutable tools selected by the caller for one controller. Argument checks
//! cannot change the static batch restriction, even when a call is suppressed.
use sawyer_runtime::{checkpoint::Checkpoint, protocol::Call};
use sawyer_runtime_interfaces::{Tool, ToolDefinition, ToolExecutionMode};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum CatalogError {
    #[error("duplicate tool name: {0}")]
    DuplicateName(String),
}

pub(crate) struct CatalogEntry {
    pub(super) tool: Arc<dyn Tool>,
    pub(super) definition: ToolDefinition,
    pub(super) mode: ToolExecutionMode,
}

pub(crate) struct ToolCatalog {
    entries: Vec<CatalogEntry>,
    // Indices only: keep provider order and a single owned definition per tool.
    by_name: Vec<usize>,
}
impl ToolCatalog {
    // The production caller constructs the catalog only at U5 adoption.
    pub(crate) fn new(
        tools: impl IntoIterator<Item = (Arc<dyn Tool>, ToolExecutionMode)>,
    ) -> Result<Self, CatalogError> {
        let entries: Vec<_> = tools
            .into_iter()
            .map(|(tool, mode)| CatalogEntry {
                definition: tool.definition(),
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
        Ok(Self { entries, by_name })
    }

    pub(crate) fn entries(&self) -> &[CatalogEntry] {
        &self.entries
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
        self.by_name.insert(at, self.entries.len());
        self.entries.push(CatalogEntry {
            tool,
            definition,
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
        calls: impl IntoIterator<Item = &'a Call>,
        caller_mode: ToolExecutionMode,
    ) -> ToolExecutionMode {
        if caller_mode == ToolExecutionMode::Sequential
            || calls.into_iter().any(|call| self.sequential(&call.name))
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
                .map(|tool| &tool.call),
            caller_mode,
        )
    }

    fn sequential(&self, name: &str) -> bool {
        self.get(name)
            .is_some_and(|entry| entry.mode == ToolExecutionMode::Sequential)
    }

    /// The mode of one call. A call of the model has the mode of its round.
    /// `nested` is the tool name of a nested call. Such a call is parallel
    /// only if the round of its parent call is parallel and its own tool is
    /// parallel. The calls of one parent are not a fixed batch, so each call
    /// has its own restriction.
    pub(crate) fn call_mode(
        &self,
        snapshot: &Checkpoint,
        round: u64,
        nested: Option<&str>,
        caller_mode: ToolExecutionMode,
    ) -> ToolExecutionMode {
        if nested.is_some_and(|name| self.sequential(name)) {
            ToolExecutionMode::Sequential
        } else {
            self.round_mode(snapshot, round, caller_mode)
        }
    }
}

#[cfg(test)]
#[path = "catalog/tests.rs"]
mod tests;
