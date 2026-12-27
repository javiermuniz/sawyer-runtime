//! One injected provider operation. The kernel chooses rounds, retries and
//! overflow preparation; this module never looks up a provider or retries one.
use super::{catalog::ToolCatalog, frame::HostFrame, lists::Entry};
use futures::{stream::BoxStream, StreamExt};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol as rt,
    runner::{Completion, Frame},
};
use sawyer_runtime_interfaces::{ApiProvider, SimpleStreamOptions};
use sawyer_runtime_messages::{
    call_description, AssistantMessage, AssistantMessageEvent, Context, Message, Model, StopReason,
    Tool,
};
use std::sync::Arc;

/// The caller supplies its existing structured failure/text-veto policy.
/// This declaration chooses no retry count or delay and grants no tool effect.
#[derive(Clone, Copy)]
pub struct FailureKind {
    pub transient: bool,
    pub overflow: bool,
}

/// Host choice for calls in a response stopped by the output limit. This does
/// not change the stored stop reason or the public Truncated event (J172).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TruncatedCalls {
    Allow,
    Suppress,
}

pub(crate) struct Inputs {
    provider: Arc<dyn ApiProvider>,
    model: Model,
    system: Arc<str>,
    skill_prompt: Option<Arc<str>>,
    options: SimpleStreamOptions,
    truncated_calls: TruncatedCalls,
    classify: fn(&AssistantMessage) -> FailureKind,
}
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum InputsError {
    #[error("provider API {provider} does not match model API {model}")]
    ApiMismatch { provider: String, model: String },
    #[error("model signal is owned by the controller operation")]
    SignalOverride,
}

impl Inputs {
    pub(crate) fn new(
        provider: Arc<dyn ApiProvider>,
        model: Model,
        system: Arc<str>,
        options: SimpleStreamOptions,
        truncated_calls: TruncatedCalls,
        classify: fn(&AssistantMessage) -> FailureKind,
    ) -> Result<Self, InputsError> {
        if provider.api() != model.api {
            return Err(InputsError::ApiMismatch {
                provider: provider.api().into(),
                model: model.api.clone(),
            });
        }
        if options.base.signal.is_some() {
            return Err(InputsError::SignalOverride);
        }
        Ok(Self {
            provider,
            model,
            system,
            skill_prompt: None,
            options,
            truncated_calls,
            classify,
        })
    }
    pub(super) fn max_tokens(&self) -> Option<u64> {
        self.options.base.max_tokens
    }
    pub(super) fn with_skill_prompt(mut self, prompt: Option<Arc<str>>) -> Self {
        self.skill_prompt = prompt;
        self
    }
    /// Append shared display guidance only when the request offers tools.
    fn system_prompt(&self, list: Option<&str>, has_tools: bool) -> Option<String> {
        let parts = [
            Some(&*self.system),
            list,
            self.skill_prompt.as_deref(),
            has_tools.then(call_description::guidance),
        ];
        let texts = || parts.iter().flatten().filter(|text| !text.is_empty());
        let length: usize = texts().map(|text| text.len() + 2).sum();
        if length == 0 {
            return None;
        }
        let mut result = String::with_capacity(length - 2);
        for text in texts() {
            if !result.is_empty() {
                result.push_str("\n\n");
            }
            result.push_str(text);
        }
        Some(result)
    }
    pub(super) fn model(&self) -> &Model {
        &self.model
    }
    pub(super) fn summary_stream(
        &self,
        context: Context,
        options: SimpleStreamOptions,
    ) -> sawyer_runtime_messages::AssistantMessageEventStream {
        self.provider.stream_simple(&self.model, &context, options)
    }
}

pub(super) fn failure(message: String) -> rt::ModelFailure {
    rt::ModelFailure {
        message,
        transient: false,
        output_started: false,
        partial: None,
        reset_supported: false,
        retry_after_ms: 0,
    }
}

/// The tools of one model request, and the system text for them.
pub(crate) struct Listed {
    catalog: Arc<ToolCatalog>,
    system: Option<Arc<str>>,
}
/// The list that the policy revision of the request names.
impl From<Arc<Entry>> for Listed {
    fn from(list: Arc<Entry>) -> Self {
        Self {
            catalog: list.catalog.clone(),
            system: list.system.clone(),
        }
    }
}
/// Tools with no list text.
impl From<Arc<ToolCatalog>> for Listed {
    fn from(catalog: Arc<ToolCatalog>) -> Self {
        Self {
            catalog,
            system: None,
        }
    }
}

pub(crate) fn perform(
    inputs: Arc<Inputs>,
    list: impl Into<Listed>,
    operation: rt::OperationId,
    round: u64,
    snapshot: Arc<Checkpoint>,
) -> BoxStream<'static, Frame<HostFrame>> {
    let Listed { catalog, system } = list.into();
    super::signal::bind(move |signal| {
        Box::pin(async_stream::stream! {
            let messages = match crate::projection::decode_context(&snapshot) {
                Ok(messages) => messages,
                Err(error) => { yield Frame::complete(Completion::Model(Err(failure(error)))); return; }
            };
            let overflow_enabled = snapshot.context.as_ref().is_some_and(|context| context.overflow_retries > 0);
            // The selected context now owns what the provider needs. Do not retain
            // another old checkpoint index throughout a long request.
            drop(snapshot);
            let tools = (!catalog.entries().is_empty()).then(|| catalog.entries().iter().map(|entry| Tool {
                name: entry.definition.name.clone(), description: entry.definition.description.clone(),
                parameters: call_description::model_parameters(entry.definition.parameters.clone()),
            }).collect());
            let context = Context {
                system_prompt: inputs.system_prompt(system.as_deref(), tools.is_some()),
                messages, tools,
            };
            let mut options = inputs.options.clone();
            options.base.signal = Some(signal);
            let mut stream = inputs.provider.stream_simple(&inputs.model, &context, options);
            drop(context);
            let mut started = false;
            while let Some(event) = stream.next().await {
                let message = match event {
                    AssistantMessageEvent::Done { message, .. }
                    | AssistantMessageEvent::Error { error: message, .. } => message,
                    event => {
                        match event {
                            event @ AssistantMessageEvent::Start { .. } => {
                                started = true;
                                yield Frame::Output(HostFrame::Model { operation: operation.clone(), event: Box::new(event) });
                            }
                            event if started => yield Frame::Output(HostFrame::Model { operation: operation.clone(), event: Box::new(event) }),
                            _ => {}
                        }
                        continue;
                    }
                };
                // This is the provider's complete value, not the delta
                // accumulator. Its usage, failure and replay fields must survive.
                if !started {
                    yield Frame::Output(HostFrame::Model {
                        operation: operation.clone(),
                        event: Box::new(AssistantMessageEvent::Start { partial: message.clone() }),
                    });
                }
                let is_error = matches!(message.stop_reason, StopReason::Error | StopReason::Aborted);
                let classification = is_error.then(|| (inputs.classify)(&message));
                let retry_after_ms = message.failure.as_ref().and_then(|f| f.retry_after_ms).unwrap_or(0);
                let reason = message.error_message.clone().unwrap_or_default();
                let truncated = message.stop_reason == StopReason::Length
                    && inputs.truncated_calls == TruncatedCalls::Suppress;
                let usage = serde_json::to_value(&message.usage).unwrap_or_default();
                let id = if is_error {
                    super::frame::interrupted_id(&operation)
                } else {
                    super::frame::assistant_message_id(operation.run, round)
                };
                let encoded = match crate::codec::encode(id, &Message::Assistant(message)) {
                    Ok(message) => message,
                    Err(error) => { yield Frame::complete(Completion::Model(Err(failure(error.to_string())))); return; }
                };
                let completion = if let Some(kind) = classification {
                    let failure = rt::ModelFailure {
                        message: reason, transient: kind.transient, output_started: true,
                        partial: Some(encoded), reset_supported: false, retry_after_ms,
                    };
                    if kind.overflow && overflow_enabled { Completion::ModelOverflow(failure) }
                    else { Completion::Model(Err(failure)) }
                } else {
                    Completion::Model(Ok(rt::ModelResult { message: encoded, usage, truncated }))
                };
                yield Frame::complete(completion);
                return;
            }
            // Do not emit a synthetic final event. If EOF precedes the terminal
            // event, the runner keeps the visible partial output and fails.
        })
    })
}

/// The runner has already dropped the model operation before it schedules
/// resolution. This nonresettable surface may keep it, never acknowledge Reset.
pub(crate) fn resolve(resolution: rt::StreamResolution) -> Completion {
    match resolution {
        rt::StreamResolution::Keep => Completion::StreamResolved,
        rt::StreamResolution::Reset => Completion::StreamResolutionFailed(
            include_str!("../../prompts/model-reset-unsupported.md")
                .trim_end()
                .into(),
        ),
    }
}

#[cfg(test)]
#[path = "model_tests.rs"]
mod tests;
