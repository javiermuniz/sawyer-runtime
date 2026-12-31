//! Neutral controller over one owned kernel runner and injected interfaces.
//! The controller configuration is provisional.
mod api;
pub use api::{
    AuthorizationConfiguration, Clock, Configuration, ConfigurationError, ContextConfiguration,
    Controller, Delay, ModelConfiguration, SkillConfiguration, ToolConfiguration, VerifyGrant,
};
pub use authorization::{
    Authorizer, Decision as AuthorizationDecision, Identity as AuthorizationIdentity,
    Request as AuthorizationRequest,
};
pub use catalog::{CatalogError, ToolRegistration};
pub use context_operation::{AutoCompactionGuard, InputsError as ContextConfigurationError};
pub use jobs::{
    DeliveryReport, JobBatchMember, JobDelivery, JobEvent, JobLimits, JobOutput, JobSnapshot,
    JobSupervisor, Spawner, DEFAULT_GROUP_JOIN_TIMEOUT, DEFAULT_JOB_TIMEOUT, DEFAULT_SYNC_GRACE,
    MANAGE_JOB_NAME, RUN_IN_BACKGROUND_PARAM,
};
pub use lists::{tool_list_label, ToolList, ToolListError, ToolLists, Withheld, MAX_LABEL_BYTES};
pub use model::{FailureKind, InputsError as ModelConfigurationError, TruncatedCalls};
pub use pump::Prompts as SummaryPrompts;
mod authorization;
mod catalog;
mod context_operation;
mod diagnostics;
pub use diagnostics::{DiagnosticSnapshot, RunDiagnostics};
#[cfg(test)]
mod async_dispatch_trace;
mod dispatch;
mod drain;
mod end;
mod execution;
mod frame;
mod host;
mod jobs;
mod lists;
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
