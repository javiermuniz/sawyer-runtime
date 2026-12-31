//! Host-neutral model, tool and skill-source interfaces.
pub mod cancellation;
pub mod model;
pub mod options;
pub mod tool_output;
pub use cancellation::{AbortSignal, AbortWait};
pub use model::ApiProvider;
pub use options::{ProviderResponse, SimpleStreamOptions, StreamOptions};
pub use tool_output::{TimeoutPolicy, ToolBehavior, ToolError, ToolExecutionMode, ToolOutput};

pub mod nested;
pub mod skills;
pub mod tool;
pub use nested::{
    ClosedCall, ClosedEnd, HandleRequest, NestedCall, NestedCalls, NestedOutcome, NestedPending,
    NESTED_UNAVAILABLE,
};
pub use skills::{SkillDocument, SkillKey, SkillLoadError, SkillSource};
pub use tool::{
    Tool, ToolCheck, ToolCompletion, ToolDefinition, ToolEffect, ToolEvent, ToolEventStream,
    ToolInvocation,
};
