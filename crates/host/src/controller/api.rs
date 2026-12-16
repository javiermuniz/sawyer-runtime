//! Construction owns no runtime, performs no I/O and chooses no host policy.
use super::{catalog, context_operation, dispatch, host, model, pump, skills};
use crate::{
    compaction::{CompactionSettings, FileOperations},
    AgentEventStream,
};
use futures::future::BoxFuture;
use sawyer_runtime::{protocol::Grant, store::Owner};
use sawyer_runtime_interfaces::{
    AbortSignal, ApiProvider, SimpleStreamOptions, StreamOptions, Tool, ToolExecutionMode,
};
use sawyer_runtime_messages::{AssistantMessage, Message, Model, ThinkingLevel};
use std::sync::Arc;

pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;
pub type Delay = Arc<dyn Fn(u64) -> BoxFuture<'static, ()> + Send + Sync>;
/// Effect-free verification of the exact committed grant, including host data.
pub type VerifyGrant = Arc<dyn Fn(&Grant) -> bool + Send + Sync>;

pub struct ModelConfiguration {
    pub provider: Arc<dyn ApiProvider>,
    pub model: Model,
    pub system: Arc<str>,
    pub options: SimpleStreamOptions,
    pub truncated_calls: model::TruncatedCalls,
    pub classify_failure: fn(&AssistantMessage) -> model::FailureKind,
}
pub struct ToolConfiguration {
    pub tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>,
    pub mode: ToolExecutionMode,
    pub signal: AbortSignal,
}
pub struct AuthorizationConfiguration {
    pub authorizer: Arc<dyn super::authorization::Authorizer>,
    pub policy_revision: Arc<str>,
    pub verify: VerifyGrant,
}
pub struct ContextConfiguration {
    pub settings: Option<CompactionSettings>,
    /// Explicit summary options; no main-option inheritance. max_tokens and
    /// signal are supplied by context preparation/the operation and must be None.
    pub options: StreamOptions,
    pub reasoning: Option<ThinkingLevel>,
    pub prompts: Arc<pump::Prompts>,
    pub extract_file_operations: fn(&Message, &mut FileOperations),
}
pub struct Configuration {
    pub model: ModelConfiguration,
    pub tools: ToolConfiguration,
    pub authorization: AuthorizationConfiguration,
    pub context: ContextConfiguration,
    pub skills: Option<SkillConfiguration>,
    pub clock: Clock,
    pub delay: Delay,
}
/// The host selects a loaded catalog and an explicit UTF-8 body limit. Neither
/// discovery nor a product default belongs to the controller. Oversized bodies
/// produce a known error; the source may still allocate the whole document.
pub struct SkillConfiguration {
    pub catalog: Arc<sawyer_runtime_skills::Catalog>,
    pub max_body_bytes: usize,
}
#[derive(Debug, thiserror::Error)]
pub enum ConfigurationError {
    #[error(transparent)]
    Model(#[from] model::InputsError),
    #[error(transparent)]
    Catalog(#[from] catalog::CatalogError),
    #[error(transparent)]
    Context(#[from] context_operation::InputsError),
}

/// A validated configuration for one owned run. The concrete Host and its
/// frames stay private; no caller may replace a completion or event drain.
pub struct Controller {
    host: Arc<host::ControllerHost>,
    prompts: Arc<pump::Prompts>,
}
impl Controller {
    pub fn new(configuration: Configuration) -> Result<Self, ConfigurationError> {
        let Configuration {
            model,
            tools,
            authorization,
            context,
            skills,
            clock,
            delay,
        } = configuration;
        let mut catalog = catalog::ToolCatalog::new(tools.tools)?;
        let skill_prompt = skills
            .map(|configuration| skills::configure(configuration, &mut catalog))
            .transpose()?
            .flatten();
        let model = Arc::new(
            model::Inputs::new(
                model.provider,
                model.model,
                model.system,
                model.options,
                model.truncated_calls,
                model.classify_failure,
            )?
            .with_skill_prompt(skill_prompt),
        );
        let catalog = Arc::new(catalog);
        let prompts = context.prompts;
        let context = Arc::new(context_operation::Inputs::new(
            model.clone(),
            context.settings,
            context.options,
            context.reasoning,
            prompts.clone(),
            context.extract_file_operations,
        )?);
        let dispatch = Arc::new(dispatch::Inputs {
            catalog,
            mode: tools.mode,
            policy_revision: authorization.policy_revision,
            verify: authorization.verify,
            signal: tools.signal,
            clock,
            diagnostics: Arc::new(dispatch::Diagnostics::default()),
            families: Default::default(),
        });
        Ok(Self {
            host: Arc::new(host::ControllerHost {
                model,
                context,
                dispatch,
                authorizer: authorization.authorizer,
                delay,
            }),
            prompts,
        })
    }

    /// Observe this controller without retaining its host, owner or session.
    pub fn diagnostics(&self) -> super::RunDiagnostics {
        super::RunDiagnostics(self.host.dispatch.diagnostics.clone())
    }

    /// Consume an owner claimed under the caller's admission gate. Dropping an
    /// unpolled stream releases it. Durable Cancel remains a Runtime admission;
    /// the configured tool signal is cooperative, not authority to change state.
    pub fn run_owned(self, owner: Owner) -> AgentEventStream {
        host::run_owned(owner, self.host, Some(self.prompts)).0
    }
}
