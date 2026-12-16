use super::Id;
use serde::{Deserialize, Serialize};

/// The committed reason that a call did not receive a dispatch reservation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SuppressionCause {
    Steer(Id),
    Cancel(Id),
    Budget,
    Truncated,
    InvalidArguments(String),
    PolicyDenied(String),
    UnknownTool(String),
    InvalidParameters(String),
    CheckFailed(String),
    AuthorizationUnavailable,
    /// Preserve the original v17 record. Its text does not identify its cause.
    Legacy(String),
}

/// Stable public codes contain no control identity or authorization details.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipCauseCode {
    ControlSteer,
    ControlCancel,
    Budget,
    Truncated,
    InvalidArguments,
    PolicyDenied,
    PreflightUnknownTool,
    PreflightArguments,
    PreflightCheck,
    AuthorizationUnavailable,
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
        let (code, text): (_, &str) = match self {
            Self::Steer(_) => (
                C::ControlSteer,
                include_str!("../../prompts/tool-skipped-steer.md").trim_end(),
            ),
            Self::Cancel(_) => (
                C::ControlCancel,
                include_str!("../../prompts/tool-skipped-cancel.md").trim_end(),
            ),
            Self::Budget => (
                C::Budget,
                include_str!("../../prompts/tool-skipped-budget.md").trim_end(),
            ),
            Self::Truncated => (
                C::Truncated,
                include_str!("../../prompts/tool-skipped-truncated.md").trim_end(),
            ),
            Self::InvalidArguments(text) => (C::InvalidArguments, text),
            Self::PolicyDenied(text) => (C::PolicyDenied, text),
            Self::UnknownTool(text) => (C::PreflightUnknownTool, text),
            Self::InvalidParameters(text) => (C::PreflightArguments, text),
            Self::CheckFailed(text) => (C::PreflightCheck, text),
            Self::AuthorizationUnavailable => (
                C::AuthorizationUnavailable,
                include_str!("../../prompts/tool-skipped-authorization.md").trim_end(),
            ),
            Self::Legacy(_) => (
                C::Legacy,
                include_str!("../../prompts/tool-skipped-legacy.md").trim_end(),
            ),
        };
        (code, text, code.is_error())
    }
}
