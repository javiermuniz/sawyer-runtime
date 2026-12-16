//! Text-only skill mechanisms. Hosts choose keys, sources and discovery policy.
//! This crate owns no run, publishes no catalog and performs no filesystem IO.
mod metadata;
pub use metadata::{parse_metadata, Metadata, ParseError, ParsedMetadata, Warning};

// Types exposed by Catalog::load and Catalog::open.
pub use sawyer_runtime_interfaces::{SkillKey, SkillLoadError};

mod catalog;
mod prompt;
pub use catalog::{
    Access, Catalog, Descriptor, Diagnostic, DiagnosticKind, OpenedKeys, OpenedSkill,
};
pub use prompt::{format_prompt, PromptEntry};
