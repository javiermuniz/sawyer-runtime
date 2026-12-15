//! Immutable Sawyer execution policy. New sessions, imports and execution-open
//! compatibility use this same value. Changing it after release requires an
//! explicit compatibility decision; opening never rewrites a foreign policy.
use sawyer_runtime::policy::{Backoff, ExecutionPolicy, SuccessorPolicy, UnknownOutcomePolicy};

/// J179/J199: one forced preparation and retry after a provider size refusal.
/// Stored at creation; execution-open checks it rather than rewriting it.
pub const CONTEXT_OVERFLOW_RETRIES: u32 = 1;

pub(crate) fn configure_context(
    checkpoint: &mut sawyer_runtime::checkpoint::Checkpoint,
) -> Result<(), sawyer_runtime::protocol::Error> {
    checkpoint.configure_context(vec![], CONTEXT_OVERFLOW_RETRIES)
}

pub fn sawyer() -> ExecutionPolicy {
    ExecutionPolicy {
        observation_continuation: false,
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        follow_up_batch: None,
        backoff: Backoff {
            base_ms: 2000,
            exponent_cap: 16,
            computed_cap_ms: None,
            retry_after_cap_ms: 60_000,
        },
    }
}
