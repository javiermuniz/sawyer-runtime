//! Neutral controller over one owned kernel runner and injected interfaces.
//! Configuration is provisional until Sawyer's first production caller in U5.4.
mod api;
pub use api::{
    AuthorizationConfiguration, Clock, Configuration, ConfigurationError, ContextConfiguration,
    Controller, Delay, ModelConfiguration, SkillConfiguration, ToolConfiguration, VerifyGrant,
};
pub use authorization::{
    Authorizer, Decision as AuthorizationDecision, Identity as AuthorizationIdentity,
    Request as AuthorizationRequest,
};
pub use catalog::CatalogError;
pub use context_operation::InputsError as ContextConfigurationError;
pub use model::{FailureKind, InputsError as ModelConfigurationError, TruncatedCalls};
pub use pump::Prompts as SummaryPrompts;
mod authorization;
mod catalog;
mod context_operation;
mod diagnostics;
pub use diagnostics::{DiagnosticSnapshot, RunDiagnostics};
mod dispatch;
mod drain;
mod end;
mod execution;
mod frame;
mod host;
mod message_cursor;
mod model;
mod owned;
mod presentation;
mod pump;
mod render_model;
mod render_tool;
mod render_turn;
mod signal;
mod skills;
mod tool_result;
