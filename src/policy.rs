//! Immutable hosting policy; retry and admission decisions still belong to the
//! shared kernel. These settings never refresh the active run's attempt or preparation budgets.
use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backoff {
    pub base_ms: u64,
    pub exponent_cap: u32,
    pub computed_cap_ms: Option<u64>,
    pub retry_after_cap_ms: u64,
}
impl Default for Backoff {
    fn default() -> Self {
        Self {
            base_ms: 2000,
            exponent_cap: 16,
            computed_cap_ms: Some(60_000),
            retry_after_cap_ms: 60_000,
        }
    }
}
impl Backoff {
    /// Retry numbers start at one. Arithmetic saturates before optional caps.
    pub fn delay_ms(&self, retry: u32, retry_after_ms: u64) -> u64 {
        let shift = retry.saturating_sub(1).min(self.exponent_cap);
        let computed = if self.base_ms == 0 {
            0
        } else if shift >= 64 {
            u64::MAX
        } else {
            self.base_ms.saturating_mul(1u64 << shift)
        };
        self.computed_cap_ms
            .map_or(computed, |cap| computed.min(cap))
            .max(retry_after_ms.min(self.retry_after_cap_ms))
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPolicy {
    /// Host opt-in: observations may wake/continue runs and fund a successor.
    /// They remain outside data and never steer or answer an approval.
    #[serde(default)]
    pub observation_continuation: bool,
    /// Applied only when a closed run starts its serialized successor.
    #[serde(default)]
    pub successor: SuccessorPolicy,
    /// None applies all pending follow-ups. Steering always applies all pending
    /// accepted messages, independent of this follow-up-only limit.
    pub follow_up_batch: Option<NonZeroUsize>,
    pub backoff: Backoff,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuccessorPolicy {
    /// A new run gets its configured limits without a separate renewal.
    pub fresh_budget: bool,
    pub unknown_outcome: UnknownOutcomePolicy,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum UnknownOutcomePolicy {
    #[default]
    WaitForResolution,
    /// A message first admitted after close permits an honest unknown projection.
    RequireNewMessage,
}

impl ExecutionPolicy {
    pub(crate) fn continuation_input(&self, kind: &crate::protocol::ControlKind) -> bool {
        matches!(
            kind,
            crate::protocol::ControlKind::Steer(_)
                | crate::protocol::ControlKind::FollowUp(_)
                | crate::protocol::ControlKind::Retry(_)
        ) || (self.observation_continuation
            && matches!(kind, crate::protocol::ControlKind::Observation(_)))
    }
}
