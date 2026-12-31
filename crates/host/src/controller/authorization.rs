//! Policy decision for a checked call. The caller does schema/tool preflight
//! and drops its coerced value before entering this future. This module does
//! not invent execution receipts for preflight refusals.
use futures::future::BoxFuture;
use sawyer_runtime::{
    protocol::{Call, EffectClass, Grant, Id, OperationId},
    runner::Authorization,
};
use sawyer_runtime_interfaces::{ToolCheck, ToolExecutionMode};
use serde_json::Value;
use std::sync::Arc;

/// Exact identity from the kernel's Authorize effect, never from tool output.
pub struct Identity {
    pub operation: OperationId,
    pub policy_revision: String,
    pub run: u64,
    pub round: u64,
    pub epoch: u64,
    pub scope: String,
    pub call: Call,
    /// The identity of the call that made this call, for a nested call: a
    /// call that a running tool made. It is `None` for a call of the model.
    /// The controller reads it from the committed record of the call. A
    /// policy must not read it from the shape of a call identity, because a
    /// provider can give a model call any identity.
    pub parent: Option<Id>,
}

impl Identity {
    /// Whether a running tool made this call.
    pub fn is_nested(&self) -> bool {
        self.parent.is_some()
    }
}
/// Borrowed original inputs. The policy cannot replace identity fields by
/// returning a Grant. Check.effect is advisory and is never promoted here.
/// Arguments here are ORIGINAL, not coerced. A policy that reads them must use
/// the shared validator or deny values it cannot interpret; e.g. `as_str()` on
/// a number may be None although execution receives its schema-coerced string.
// Read by the injected host policy when the private controller is adopted.
pub struct Request<'a> {
    pub identity: &'a Identity,
    pub check: ToolCheck,
}
// Constructed by the injected host policy, not by controller scheduling.
#[non_exhaustive]
pub enum Decision {
    Allow {
        effect: EffectClass,
        parallel: bool,
        host: Value,
    },
    Deny(String),
    Waiting,
}
pub trait Authorizer: Send + Sync {
    fn decide<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Decision>;
}

pub(crate) fn authorize(
    identity: Identity,
    check: ToolCheck,
    mode: ToolExecutionMode,
    policy: Arc<dyn Authorizer>,
) -> BoxFuture<'static, Authorization> {
    Box::pin(async move {
        match policy
            .decide(Request {
                identity: &identity,
                check,
            })
            .await
        {
            Decision::Allow {
                effect,
                parallel,
                host,
            } => {
                let Identity {
                    operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    parent: _,
                } = identity;
                Authorization::Granted(Box::new(Grant {
                    authorization: operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    effect,
                    parallel: parallel && mode == ToolExecutionMode::Parallel,
                    host,
                }))
            }
            Decision::Deny(reason) => Authorization::Denied(reason),
            Decision::Waiting => Authorization::Waiting,
        }
    })
}

/// Private causes mapped by the Host according to J176. Invalid arguments
/// remain an internal fault; they never become policy denial prose.
pub(crate) enum PreflightFailure {
    UnknownTool,
    InvalidArguments,
    Arguments(sawyer_runtime_messages::ToolValidationError),
    Check(sawyer_runtime_interfaces::ToolError),
}
pub(crate) fn authorize_checked(
    identity: Identity,
    catalog: Arc<super::catalog::ToolCatalog>,
    mode: ToolExecutionMode,
    background_enabled: bool,
    policy: Arc<dyn Authorizer>,
) -> BoxFuture<'static, Result<Authorization, PreflightFailure>> {
    Box::pin(async move {
        let check = {
            let entry = catalog
                .get(&identity.call.name)
                .ok_or(PreflightFailure::UnknownTool)?;
            let arguments = identity
                .call
                .arguments
                .parsed()
                .ok_or(PreflightFailure::InvalidArguments)?;
            let effective_bg = background_enabled && !identity.is_nested();
            let (stripped, _) = super::catalog::extract_run_in_background(
                entry.behavior,
                entry.inject_background_param,
                effective_bg,
                &arguments,
            )
            .map_err(|message| {
                PreflightFailure::Arguments(sawyer_runtime_messages::ToolValidationError {
                    message,
                })
            })?;
            let coerced = sawyer_runtime_messages::validation::validate_execution_arguments(
                &identity.call.name,
                &entry.definition.parameters,
                &stripped,
            )
            .map_err(PreflightFailure::Arguments)?;
            entry
                .tool
                .check(&coerced)
                .map_err(PreflightFailure::Check)?
        };
        // Parsed and coerced arguments have left scope before the policy future
        // is made or awaited. Only the exact original representation remains.
        Ok(authorize(identity, check, mode, policy).await)
    })
}

#[cfg(test)]
#[path = "authorization_tests.rs"]
mod tests;
