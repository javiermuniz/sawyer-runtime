//! Construction owns no runtime, performs no I/O and chooses no host policy.
use super::{
    catalog, context_operation, dispatch, host,
    lists::{Lists, ToolLists},
    model, pump, skills,
};
use crate::{
    compaction::{CompactionSettings, FileOperations},
    AgentEventStream,
};
use futures::future::BoxFuture;
use sawyer_runtime::{protocol::Grant, store::Owner};
use sawyer_runtime_interfaces::{
    AbortSignal, ApiProvider, SimpleStreamOptions, StreamOptions, ToolExecutionMode,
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
    /// The tool lists of the session. They give the tools of the run and the
    /// policy revision of the session. The host keeps a copy, and calls
    /// [`ToolLists::change`] on it to change the list of a live run.
    pub lists: ToolLists,
    pub mode: ToolExecutionMode,
    pub signal: AbortSignal,
}
pub struct AuthorizationConfiguration {
    pub authorizer: Arc<dyn super::authorization::Authorizer>,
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
#[non_exhaustive]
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
        Self::with_compaction_guard(configuration, Arc::default())
    }

    /// Use the guard from this session instead of starting a new failure count.
    pub fn with_compaction_guard(
        configuration: Configuration,
        guard: Arc<context_operation::AutoCompactionGuard>,
    ) -> Result<Self, ConfigurationError> {
        let Configuration {
            model,
            tools,
            authorization,
            context,
            skills,
            clock,
            delay,
        } = configuration;
        // A controller with skills reserves the name of their tool, also
        // when the skills give no tool. The session refuses a list that has
        // or withholds a tool of that name: the list of the host now, and
        // each later list of `ToolLists::change`.
        let reserved = skills.as_ref().map(|_| skills::NAME);
        let (skill_tool, skill_prompt) = skills.and_then(skills::configure).unzip();
        let taken = reserved.is_some_and(|name| tools.lists.reserve(name).is_err());
        let lists = Arc::new(Lists::new(tools.lists, reserved, skill_tool));
        if taken || lists.current().is_none() {
            return Err(catalog::CatalogError::DuplicateName(skills::NAME.into()).into());
        }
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
        let prompts = context.prompts;
        let context = Arc::new(context_operation::Inputs::new(
            model.clone(),
            context.settings,
            guard,
            context.options,
            context.reasoning,
            prompts.clone(),
            context.extract_file_operations,
        )?);
        let dispatch = Arc::new(dispatch::Inputs {
            lists,
            mode: tools.mode,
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
