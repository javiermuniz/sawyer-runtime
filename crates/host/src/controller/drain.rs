//! One pull of the fixed-point tool drain. The owned wrapper restarts here
//! after each yielded plan, before polling another runner output. This module
//! owns no payload, checkpoint, effect stream or scheduling decision.
use super::{
    catalog::ToolCatalog,
    presentation::{PresentationError, PresentationState, ToolPosition},
};
use sawyer_runtime::checkpoint::Checkpoint;
use sawyer_runtime_interfaces::ToolExecutionMode;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ToolPlan {
    Start(ToolPosition),
    Final(ToolPosition),
    Recovery(ToolPosition),
}

pub(crate) fn next_tool(
    state: &mut PresentationState,
    snapshot: &Checkpoint,
    catalog: &ToolCatalog,
    caller_mode: ToolExecutionMode,
) -> Result<Option<ToolPlan>, PresentationError> {
    let round = state.current_round(snapshot)?;
    let mode = catalog.round_mode(snapshot, round, caller_mode);
    if let Some(position) = state.next_start(snapshot, mode)? {
        return Ok(Some(ToolPlan::Start(position)));
    }
    if let Some(position) = state.next_final(snapshot, mode)? {
        return Ok(Some(ToolPlan::Final(position)));
    }
    Ok(state.next_recovery(snapshot)?.map(ToolPlan::Recovery))
}
