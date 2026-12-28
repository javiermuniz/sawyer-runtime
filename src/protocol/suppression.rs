use super::Id;
use serde::{Deserialize, Serialize};

/// The committed reason that a call did not receive a dispatch reservation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum SuppressionCause {
    Steer(Id),
    Cancel(Id),
    Budget,
    Truncated,
    InvalidArguments(String),
    PolicyDenied(String),
    UnknownTool(String),
    /// The host knows the tool, and the tool list of the call does not have
    /// it. The text is the reason that the host gives to the model. A reader
    /// of a release before v0.3.0 does not know this cause.
    ToolWithheld(String),
    InvalidParameters(String),
    CheckFailed(String),
    AuthorizationUnavailable,
    /// A nested call did not start before its parent call ended.
    ParentEnded,
    /// A nested call did not start, because an earlier nested call of the
    /// same parent has an unknown result.
    NestedUnknown,
    /// A nested call got an exclusive grant, and its parent call held a
    /// parallel grant. A session of a release before v0.4.0 can have this cause.
    /// This kernel does not write it: such a call waits until it can run
    /// alone. See "An exclusive call runs alone" in
    /// `specs/nested-tool-calls.md`.
    ExclusiveNested,
    /// A nested call tried to make a nested call. Only a call of the model
    /// can make one.
    NestedInNested,
    /// Preserve the original v17 record. Its text does not identify its cause.
    Legacy(String),
}

/// Stable public cause code for a call with a dispatch reservation whose tool
/// did not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NotRunCode {
    /// A tool list change committed after the dispatch reservation.
    ListChanged,
    /// A steer or a cancel committed after the dispatch reservation.
    Interrupted,
    /// The parent tool ended before the nested tool started.
    ParentEnded,
    /// The parent sealed starts before the nested tool entered.
    ParentSealed,
    /// The dispatch no longer bound the session, or entry checks failed.
    Mismatch,
}

impl NotRunCode {
    /// Return the stable snake_case name of this cause code.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ListChanged => "list_changed",
            Self::Interrupted => "interrupted",
            Self::ParentEnded => "parent_ended",
            Self::ParentSealed => "parent_sealed",
            Self::Mismatch => "mismatch",
        }
    }
}

/// Stable public codes contain no control identity or authorization details.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SkipCauseCode {
    ControlSteer,
    ControlCancel,
    Budget,
    Truncated,
    InvalidArguments,
    PolicyDenied,
    PreflightUnknownTool,
    ToolWithheld,
    PreflightArguments,
    PreflightCheck,
    AuthorizationUnavailable,
    ParentEnded,
    NestedUnknown,
    ExclusiveNested,
    NestedInNested,
    Legacy,
}

impl SkipCauseCode {
    /// Control admission is not a tool failure.
    pub fn is_error(self) -> bool {
        !matches!(self, Self::ControlSteer | Self::ControlCancel)
    }
}

impl SuppressionCause {
    /// Return the public code, paired result text, and tool error flag.
    pub fn projection(&self) -> (SkipCauseCode, &str, bool) {
        use SkipCauseCode as C;
        // The fixed text of a cause, from `prompts/tool-skipped-<name>.md`.
        macro_rules! prompt {
            ($name:literal) => {
                include_str!(concat!("../../prompts/tool-skipped-", $name, ".md")).trim_end()
            };
        }
        let (code, text): (_, &str) = match self {
            Self::Steer(_) => (C::ControlSteer, prompt!("steer")),
            Self::Cancel(_) => (C::ControlCancel, prompt!("cancel")),
            Self::Budget => (C::Budget, prompt!("budget")),
            Self::Truncated => (C::Truncated, prompt!("truncated")),
            Self::InvalidArguments(text) => (C::InvalidArguments, text),
            Self::PolicyDenied(text) => (C::PolicyDenied, text),
            Self::UnknownTool(text) => (C::PreflightUnknownTool, text),
            Self::ToolWithheld(text) => (C::ToolWithheld, text),
            Self::InvalidParameters(text) => (C::PreflightArguments, text),
            Self::CheckFailed(text) => (C::PreflightCheck, text),
            Self::AuthorizationUnavailable => {
                (C::AuthorizationUnavailable, prompt!("authorization"))
            }
            Self::ParentEnded => (C::ParentEnded, prompt!("parent-ended")),
            Self::NestedUnknown => (C::NestedUnknown, prompt!("nested-unknown")),
            Self::ExclusiveNested => (C::ExclusiveNested, prompt!("exclusive-nested")),
            Self::NestedInNested => (C::NestedInNested, prompt!("nested-in-nested")),
            Self::Legacy(_) => (C::Legacy, prompt!("legacy")),
        };
        (code, text, code.is_error())
    }
}
