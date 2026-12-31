//! One ordinary tool over a captured catalog. No publication, opened-key state,
//! body cache or admission authority lives here. Source reads are cooperative.
use super::{api::SkillConfiguration, catalog::ToolRegistration};
use sawyer_runtime_interfaces::{
    skills::SkillLoadError, AbortSignal, Tool, ToolBehavior, ToolCompletion, ToolDefinition,
    ToolEvent, ToolEventStream, ToolExecutionMode, ToolInvocation, ToolOutput,
};
use sawyer_runtime_skills::{format_prompt, Access, Catalog, PromptEntry};
use serde_json::json;
use std::sync::Arc;

/// The name of the tool of the skills. A controller with skills reserves it,
/// also when the enabled catalog exposes no model entry.
pub(super) const NAME: &str = "open_skill";

/// The tool of the skills with its execution mode, and the block of the
/// system text. `None`: the catalog exposes no model entry. Each tool list
/// of the controller gets the tool.
pub(super) fn configure(configuration: SkillConfiguration) -> Option<(ToolRegistration, Arc<str>)> {
    let catalog = configuration.catalog;
    let prompt = format_prompt(
        include_str!("../../prompts/skills-opener.md"),
        include_str!("../../prompts/skills-closer.md").trim_end(),
        catalog.entries().iter().map(|entry| PromptEntry {
            name: &entry.metadata.name,
            description: &entry.metadata.description,
            location: entry.display_location.as_deref(),
            hidden: entry.metadata.disable_model_invocation,
        }),
    );
    prompt.map(|prompt| {
        let opener: Arc<dyn Tool> = Arc::new(Opener {
            catalog,
            max_body_bytes: configuration.max_body_bytes,
        });
        (
            ToolRegistration::new(opener).with_execution_mode(ToolExecutionMode::Parallel),
            Arc::from(prompt),
        )
    })
}

struct Opener {
    catalog: Arc<Catalog>,
    max_body_bytes: usize,
}

fn unknown(name: &str) -> String {
    include_str!("../../prompts/skill-not-found.md")
        .trim_end()
        .replace("{name}", name)
}

impl Tool for Opener {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: NAME.into(),
            label: "Open skill".into(),
            description: include_str!("../../prompts/skill-open-description.md")
                .trim_end()
                .into(),
            parameters: json!({"type":"object","properties":{"name":{"type":"string"}},
                "required":["name"],"additionalProperties":false}),
        }
    }

    fn behavior(&self) -> ToolBehavior {
        ToolBehavior::Sync
    }

    fn abort_by_drop(&self) -> bool {
        true
    }

    // Keep Tool's conservative effect advice: the injected source contract
    // makes no read-only promise. Only the caller policy can grant execution.
    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        Box::pin(futures::stream::once(async move {
            // The controller has already validated/coerced this schema. A
            // malformed direct internal invocation still cannot select a key.
            let name = invocation.arguments["name"].as_str().unwrap_or_default();
            let entry = self.catalog.entries().iter().find(|entry| {
                entry.metadata.name == name && !entry.metadata.disable_model_invocation
            });
            let loaded = match entry {
                Some(entry) => self.catalog.open(&entry.key, Access::Model, signal).await,
                None => Err(SkillLoadError::NotFound(name.into())),
            };
            let (text, error) = match loaded {
                Ok(opened) if opened.text.len() <= self.max_body_bytes => (opened.text, false),
                Ok(opened) => {
                    let size = opened.text.len();
                    // No refused body stays live while its receipt is rendered.
                    drop(opened);
                    (
                        include_str!("../../prompts/skill-too-large.md")
                            .trim_end()
                            .replace("{size}", &size.to_string())
                            .replace("{limit}", &self.max_body_bytes.to_string()),
                        true,
                    )
                }
                Err(SkillLoadError::NotFound(_)) => (unknown(name), true),
                Err(SkillLoadError::Cancelled) => (
                    include_str!("../../prompts/skill-load-cancelled.md")
                        .trim_end()
                        .into(),
                    true,
                ),
                Err(SkillLoadError::Source(reason)) => (
                    include_str!("../../prompts/skill-source-failed.md")
                        .trim_end()
                        .replace("{reason}", &reason),
                    true,
                ),
                Err(other) => (
                    include_str!("../../prompts/skill-source-failed.md")
                        .trim_end()
                        .replace("{reason}", &other.to_string()),
                    true,
                ),
            };
            ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text(text),
                error,
            })
        }))
    }
}
