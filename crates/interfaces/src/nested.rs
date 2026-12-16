//! Calls that a tool makes while it runs.
//!
//! A tool gets a [`NestedCalls`] handle from [`crate::Tool::execute_nested`].
//! Each call on the handle goes to the host. A host with nested calls sends
//! the call through the same path as a call of the model: catalog lookup,
//! argument validation, `check`, the authorization policy, a committed grant,
//! dispatch, and a committed result. The handle gives no authority of its own.
use crate::ToolOutput;
use futures::channel::{mpsc, oneshot};
use serde_json::Value;

/// The code of a call that the host could not take. The codes of other
/// skipped calls are the public skip cause codes of the host.
pub const NESTED_UNAVAILABLE: &str = "nested_unavailable";

/// One call from a tool, for the host that executes the tool.
pub struct NestedCall {
    pub name: String,
    pub arguments: Value,
    /// The host sends this notice when the called tool starts: the decision
    /// of the host is made, and the dispatch of the call is committed. The
    /// host drops the sender if the call ends with no dispatch.
    pub started: oneshot::Sender<()>,
    pub reply: oneshot::Sender<NestedOutcome>,
}

/// The end of one nested call.
#[derive(Clone, Debug)]
pub enum NestedOutcome {
    /// The called tool ran, and this is its result.
    Completed { output: ToolOutput, error: bool },
    /// The called tool did not run. `code` is a stable cause code, for example
    /// `policy_denied` or `control_cancel`. `text` explains the cause.
    Skipped { code: String, text: String },
    /// The called tool started, and its result is not known. The host records
    /// an unknown result for the calling tool too. Do not assume that the call
    /// had no effect.
    Unknown { reason: String },
}

/// A handle that makes nested calls. Clones share one channel to the host.
#[derive(Clone)]
pub struct NestedCalls {
    sender: Option<mpsc::UnboundedSender<NestedCall>>,
}

/// One nested call that the host has. It has two steps: the call starts or
/// ends with no start ([`NestedPending::started`]), and the call ends
/// ([`NestedPending::outcome`]).
pub struct NestedPending {
    /// The notice of the host. `None` when the answer is known.
    notice: Option<oneshot::Receiver<()>>,
    /// The answer of [`NestedPending::started`], when it is known.
    started: Option<bool>,
    end: Result<oneshot::Receiver<NestedOutcome>, NestedOutcome>,
}

impl NestedPending {
    /// Wait until the called tool starts, or until the call ends with no
    /// start. The answer is true if the tool started.
    ///
    /// The wait before this point is not work of the called tool. It holds
    /// the wait for an authorization decision, a pause of the run, and the
    /// wait for an earlier nested call. A caller with a time limit of its own
    /// can leave this wait out of the limit.
    ///
    /// The future can be dropped before its end, for example in a `select!`.
    /// A later call waits again. After the first answer, each call gives the
    /// same answer.
    pub async fn started(&mut self) -> bool {
        if let Some(started) = self.started {
            return started;
        }
        let started = match &mut self.notice {
            Some(notice) => notice.await.is_ok(),
            None => false,
        };
        self.notice = None;
        self.started = Some(started);
        started
    }

    /// Wait for the end of the call.
    pub async fn outcome(self) -> NestedOutcome {
        match self.end {
            Ok(end) => end.await.unwrap_or_else(|_| NestedOutcome::Unknown {
                reason: "the host stopped before the nested call had a known end".into(),
            }),
            Err(skipped) => skipped,
        }
    }
}

impl NestedCalls {
    /// A handle and the stream of its calls. The host answers each call.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<NestedCall>) {
        let (sender, receiver) = mpsc::unbounded();
        (
            Self {
                sender: Some(sender),
            },
            receiver,
        )
    }

    /// A handle for a host that has no nested calls. Each call is skipped.
    pub fn unavailable() -> Self {
        Self { sender: None }
    }

    /// Give one call to the host. The call goes to the host now, not at the
    /// first poll of the answer.
    pub fn begin(&self, name: impl Into<String>, arguments: Value) -> NestedPending {
        let (started, start) = oneshot::channel();
        let (reply, end) = oneshot::channel();
        let call = NestedCall {
            name: name.into(),
            arguments,
            started,
            reply,
        };
        let sent = self
            .sender
            .as_ref()
            .is_some_and(|sender| sender.unbounded_send(call).is_ok());
        if sent {
            NestedPending {
                notice: Some(start),
                started: None,
                end: Ok(end),
            }
        } else {
            NestedPending {
                notice: None,
                started: Some(false),
                end: Err(NestedOutcome::Skipped {
                    code: NESTED_UNAVAILABLE.into(),
                    text: "The host takes no nested tool call for this call.".into(),
                }),
            }
        }
    }

    /// Make one call and wait for its end. The wait includes the time in
    /// which the host waits for an authorization decision. Use
    /// [`NestedCalls::begin`] to see when the called tool starts.
    pub async fn call(&self, name: impl Into<String>, arguments: Value) -> NestedOutcome {
        self.begin(name, arguments).outcome().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{executor::block_on, StreamExt};

    #[test]
    fn a_handle_with_no_host_skips_each_call() {
        let outcome = block_on(NestedCalls::unavailable().call("read", Value::Null));
        assert!(
            matches!(outcome, NestedOutcome::Skipped { code, .. } if code == NESTED_UNAVAILABLE)
        );
        let (calls, receiver) = NestedCalls::channel();
        drop(receiver);
        let outcome = block_on(calls.call("read", Value::Null));
        assert!(
            matches!(outcome, NestedOutcome::Skipped { code, .. } if code == NESTED_UNAVAILABLE)
        );
    }

    #[test]
    fn the_start_notice_comes_before_the_outcome_and_a_skip_has_no_start() {
        let (calls, mut receiver) = NestedCalls::channel();
        block_on(async {
            // The call goes to the host at `begin`, before the first poll.
            let mut pending = calls.begin("read", Value::Null);
            let request = receiver.next().await.expect("one call");
            let NestedCall { started, reply, .. } = request;
            // A dropped wait loses nothing. The tool can wait again.
            assert!(futures::poll!(std::pin::pin!(pending.started())).is_pending());
            started.send(()).expect("the tool waits");
            assert!(pending.started().await);
            // Each later call gives the same answer.
            assert!(pending.started().await);
            let _ = reply.send(NestedOutcome::Unknown {
                reason: "lost".into(),
            });
            assert!(matches!(
                pending.outcome().await,
                NestedOutcome::Unknown { .. }
            ));

            // A call that ends with no dispatch: the host drops the notice.
            let mut pending = calls.begin("read", Value::Null);
            let NestedCall { started, reply, .. } = receiver.next().await.expect("one call");
            drop(started);
            assert!(!pending.started().await);
            let _ = reply.send(NestedOutcome::Skipped {
                code: "policy_denied".into(),
                text: "no".into(),
            });
            assert!(matches!(
                pending.outcome().await,
                NestedOutcome::Skipped { .. }
            ));
        });
        // A handle with no host gives no start.
        let mut pending = NestedCalls::unavailable().begin("read", Value::Null);
        assert!(!block_on(pending.started()));
        assert!(matches!(
            block_on(pending.outcome()),
            NestedOutcome::Skipped { code, .. } if code == NESTED_UNAVAILABLE
        ));
    }

    #[test]
    fn the_host_answers_a_call_and_a_lost_answer_is_an_unknown_result() {
        let (calls, mut receiver) = NestedCalls::channel();
        let answered = block_on(async {
            let call = calls.call("read", serde_json::json!({"path": "a"}));
            let host = async {
                let request = receiver.next().await.expect("one call");
                assert_eq!(request.name, "read");
                assert_eq!(request.arguments["path"], "a");
                let _ = request.reply.send(NestedOutcome::Completed {
                    output: ToolOutput::text("alpha"),
                    error: false,
                });
            };
            futures::join!(call, host).0
        });
        assert!(matches!(
            answered,
            NestedOutcome::Completed { error: false, .. }
        ));
        let lost = block_on(async {
            let call = calls.call("read", Value::Null);
            let host = async { drop(receiver.next().await) };
            futures::join!(call, host).0
        });
        assert!(matches!(lost, NestedOutcome::Unknown { .. }));
    }
}
