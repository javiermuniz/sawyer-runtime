//! One ordinary tool over a captured catalog. No publication, opened-key state,
//! body cache or admission authority lives here. Source reads are cooperative.
use super::{
    api::SkillConfiguration,
    catalog::{CatalogError, ToolCatalog},
};
use sawyer_runtime_interfaces::{
    skills::SkillLoadError, AbortSignal, Tool, ToolCompletion, ToolDefinition, ToolEvent,
    ToolEventStream, ToolExecutionMode, ToolInvocation, ToolOutput,
};
use sawyer_runtime_skills::{format_prompt, Access, Catalog, PromptEntry};
use serde_json::json;
use std::sync::Arc;

const NAME: &str = "open_skill";

pub(super) fn configure(
    configuration: SkillConfiguration,
    tools: &mut ToolCatalog,
) -> Result<Option<Arc<str>>, CatalogError> {
    // Reserve the name even when the enabled catalog exposes no model entry.
    if tools.get(NAME).is_some() {
        return Err(CatalogError::DuplicateName(NAME.into()));
    }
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
    if prompt.is_some() {
        tools.insert(
            Arc::new(Opener {
                catalog,
                max_body_bytes: configuration.max_body_bytes,
            }),
            ToolExecutionMode::Parallel,
        )?;
    }
    Ok(prompt.map(Arc::from))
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
            };
            ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text(text),
                error,
            })
        }))
    }
}
