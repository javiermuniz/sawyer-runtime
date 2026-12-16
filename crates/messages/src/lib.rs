//! Host-neutral typed messages, stream events and pure argument handling.
pub mod call_description;
pub mod estimates;
pub mod event;
pub mod json_partial;
pub mod stream;
pub mod types;
pub mod validation;
pub use event::{AssistantMessageEvent, PartialAccumulator};
pub use stream::{AssistantMessageEventStream, BoxEventStream};
pub use types::*;
pub use validation::{
    validate_arguments, validate_tool_arguments, validate_tool_call, ToolValidationError,
};
