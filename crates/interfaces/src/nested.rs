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
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

/// The refusal text for a sealed start, before or after dispatch.
pub const STARTS_SEALED: &str = include_str!("../prompts/nested-starts-sealed.md");

/// The start gate of one parent dispatch. The host checks it at tool entry.
/// Only a handle that shares this gate can seal it. There is no reset.
#[derive(Clone, Default)]
pub struct NestedStartGate(Arc<AtomicBool>);

impl NestedStartGate {
    /// Return true if the parent stopped new tool starts.
    pub fn is_sealed(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// The code of a call that the host could not take. The codes of other
/// skipped calls are the public skip cause codes of the host.
pub const NESTED_UNAVAILABLE: &str = "nested_unavailable";

/// One call from a tool, for the host that executes the tool.
pub struct NestedCall {
    pub name: String,
    pub arguments: Value,
    /// The host sends this notice at dispatch, before tool entry.
    /// The host drops the sender if the call ends without dispatch.
    pub started: oneshot::Sender<()>,
    pub reply: oneshot::Sender<NestedOutcome>,
}

/// The end of one nested call.
///
/// Exhaustive by design: a wildcard arm can hide a new end that means an
/// effect can exist.
#[derive(Clone, Debug)]
pub enum NestedOutcome {
    /// The called tool ran and returned a known result.
    Completed { output: ToolOutput, error: bool },
    /// The called tool did not run because the call ended before dispatch.
    /// `code` is a stable cause code, for example `policy_denied` or `control_cancel`.
    /// `text` explains the cause.
    Skipped { code: String, text: String },
    /// The call received a dispatch reservation, and the host did not enter
    /// the tool. `code` is a stable cause code, for example `list_changed` or
    /// `parent_sealed`. `text` explains the cause.
    NotRun { code: String, text: String },
    /// The result is unknown. The host records an unknown result for the
    /// calling tool too. Do not assume that the call
    /// had no effect.
    Unknown { reason: String },
}

/// One nested call in the answer of [`NestedCalls::close`]: the call as the
/// host recorded it, and its end. The answer has no result value.
///
/// The answer has only the calls that the host recorded. The host records
/// nothing for a call that it refuses: see [`NestedCalls::close`].
#[derive(Clone, Debug, PartialEq)]
pub struct ClosedCall {
    /// The identity that the host gave to the call.
    pub id: String,
    pub name: String,
    pub arguments: Value,
    pub end: ClosedEnd,
}

/// The end of one nested call in the answer of [`NestedCalls::close`].
///
/// Exhaustive by design: a wildcard arm can hide a new end that means an
/// effect can exist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClosedEnd {
    /// The called tool ran and returned a known receipt. `error` is true when
    /// the tool returned an error.
    Completed { error: bool },
    /// The call received a dispatch reservation, and the host did not enter
    /// the tool. `code` is the stable cause code of [`NestedOutcome::NotRun`].
    NotRun { code: String },
    /// The called tool did not run before dispatch. `code` is the stable cause
    /// code of [`NestedOutcome::Skipped`].
    Skipped { code: String },
    /// The call has no known result. Dispatch alone does not prove tool entry.
    Unknown,
}

/// One request of a tool on its handle, for a host that made the handle with
/// [`NestedCalls::requests`]. The requests come in the order of the tool.
///
/// Exhaustive by design: only [`NestedCalls`] constructs requests, and the
/// host must handle each variant.
pub enum HandleRequest {
    Call(NestedCall),
    /// The tool makes no more nested calls. The host answers with the list
    /// of the calls when each one has an end. A host that cannot give the
    /// list drops the sender.
    Close(oneshot::Sender<Vec<ClosedCall>>),
}

/// The channel of a handle to its host.
#[derive(Clone)]
enum Link {
    /// The host takes calls only.
    Calls(mpsc::UnboundedSender<NestedCall>),
    /// The host takes calls and a close.
    Requests(mpsc::UnboundedSender<HandleRequest>),
}

/// A handle that makes nested calls. Clones share one channel to the host.
#[derive(Clone)]
pub struct NestedCalls {
    link: Option<Link>,
    gate: Option<NestedStartGate>,
}

/// One nested call. [`NestedPending::started`] reports dispatch, not tool
/// entry. [`NestedPending::outcome`] reports the end of the call.
pub struct NestedPending {
    /// The notice of the host. `None` when the answer is known.
    notice: Option<oneshot::Receiver<()>>,
    /// The answer of [`NestedPending::started`], when it is known.
    started: Option<bool>,
    end: Result<oneshot::Receiver<NestedOutcome>, NestedOutcome>,
}

impl NestedPending {
    fn skipped(code: &str, text: &str) -> Self {
        Self {
            notice: None,
            started: Some(false),
            end: Err(NestedOutcome::Skipped {
                code: code.into(),
                text: text.into(),
            }),
        }
    }

    /// Wait for a dispatch reservation or an end without dispatch.
    /// True means dispatch, not tool entry. A seal can still prevent entry.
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
    /// This host has no answer for [`NestedCalls::close`].
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<NestedCall>) {
        let (sender, receiver) = mpsc::unbounded();
        (
            Self {
                link: Some(Link::Calls(sender)),
                gate: None,
            },
            receiver,
        )
    }

    /// A handle and the stream of its requests: each call, and each close.
    /// The host answers each request.
    pub fn requests() -> (Self, mpsc::UnboundedReceiver<HandleRequest>) {
        let (sender, receiver) = mpsc::unbounded();
        (
            Self {
                link: Some(Link::Requests(sender)),
                gate: None,
            },
            receiver,
        )
    }

    /// A handle for a host that has no nested calls. Each call is skipped.
    pub fn unavailable() -> Self {
        Self {
            link: None,
            gate: None,
        }
    }

    /// Like [`Self::requests`], with a start gate for this parent dispatch.
    /// The host must check the gate immediately before each nested tool entry.
    /// Do not yield between that check and the call to the tool.
    pub fn requests_with_gate(
        gate: NestedStartGate,
    ) -> (Self, mpsc::UnboundedReceiver<HandleRequest>) {
        let (mut calls, requests) = Self::requests();
        calls.gate = Some(gate);
        (calls, requests)
    }

    /// Prevent new tool starts for this parent without aborting running tools.
    /// The seal applies to all clones. There is no unseal.
    ///
    /// Return true on success, including a repeat. If the host has no gate,
    /// return false. In that case, do not wait. Call [`Self::close`] at once.
    ///
    /// The host checks the gate at tool entry. A tool that passed the check
    /// can finish. A call that already went to the host can still get a
    /// dispatch notice from [`NestedPending::started`]. If the gate blocks
    /// entry, that call gets [`NestedOutcome::NotRun`] with code
    /// `parent_sealed`. A later [`Self::begin`] gets a local skip. A seal
    /// does not dismiss approvals or replace [`Self::close`].
    #[must_use]
    pub fn seal_starts(&self) -> bool {
        let Some(gate) = &self.gate else {
            return false;
        };
        gate.0.store(true, Ordering::SeqCst);
        true
    }

    /// Give one call to the host. The call goes to the host now, not at the
    /// first poll of the answer.
    pub fn begin(&self, name: impl Into<String>, arguments: Value) -> NestedPending {
        if self.gate.as_ref().is_some_and(NestedStartGate::is_sealed) {
            return NestedPending::skipped("parent_ended", STARTS_SEALED.trim_end());
        }
        let (started, start) = oneshot::channel();
        let (reply, end) = oneshot::channel();
        let call = NestedCall {
            name: name.into(),
            arguments,
            started,
            reply,
        };
        let sent = match &self.link {
            Some(Link::Calls(sender)) => sender.unbounded_send(call).is_ok(),
            Some(Link::Requests(sender)) => {
                sender.unbounded_send(HandleRequest::Call(call)).is_ok()
            }
            None => false,
        };
        if sent {
            NestedPending {
                notice: Some(start),
                started: None,
                end: Ok(end),
            }
        } else {
            NestedPending::skipped(
                NESTED_UNAVAILABLE,
                "The host takes no nested tool call for this call.",
            )
        }
    }

    /// Make one call and wait for its end. The wait includes the time in
    /// which the host waits for an authorization decision. Use
    /// [`NestedCalls::begin`] to observe dispatch separately from the end.
    pub async fn call(&self, name: impl Into<String>, arguments: Value) -> NestedOutcome {
        self.begin(name, arguments).outcome().await
    }

    /// Make no more nested calls, and wait for the end of each call that
    /// the host recorded for this handle and its clones. The answer is the
    /// list of those calls in the order in which the host recorded them,
    /// each with its end. The host keeps the same calls, in the same order,
    /// with the result of the tool. Use the list to report the calls of a
    /// tool that ends early, for example at a time limit.
    ///
    /// The list can have fewer calls than the tool made. The host records
    /// nothing for a call that it refuses: a call above the limit for the
    /// nested calls of one call, a call after an unknown result of an
    /// earlier call, a call behind a steer or a cancel, and a call after
    /// the close. The tool gets [`NestedOutcome::Skipped`] for such a call,
    /// and the call is not in the list. Thus do not match the calls of the
    /// tool with the list by a count or by a position.
    ///
    /// The request goes to the host now, not at the first poll of the
    /// answer. A host with a close ([`NestedCalls::requests`]) then does
    /// these things:
    /// - A later call on the handle is skipped.
    /// - A recorded call without dispatch is skipped. Its end is in the list.
    /// - A call that runs gets an abort request. The answer waits for the
    ///   end of that call. A called tool that does not obey the request
    ///   holds the answer. A tool with a limit of its own must wait for
    ///   the answer and for its abort signal together.
    /// - A call that had an unknown result has the end
    ///   [`ClosedEnd::Unknown`].
    ///
    /// A second close gives the list again.
    ///
    /// `None` has three causes:
    /// - The host has no close: it made the handle with
    ///   [`NestedCalls::channel`], or the handle has no host. Then the
    ///   request changes nothing: a later call still goes to the host, and
    ///   no call gets an abort request.
    /// - The host stopped before each call had an end.
    /// - The call of this tool does not run at the moment of the answer,
    ///   for example after a restart of the host.
    ///
    /// A tool that does not call this function loses nothing: the host
    /// closes the calls of a tool at its result.
    pub fn close(&self) -> impl Future<Output = Option<Vec<ClosedCall>>> + Send + 'static {
        let wait = match &self.link {
            Some(Link::Requests(sender)) => {
                let (reply, wait) = oneshot::channel();
                sender
                    .unbounded_send(HandleRequest::Close(reply))
                    .is_ok()
                    .then_some(wait)
            }
            _ => None,
        };
        async move { wait?.await.ok() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{executor::block_on, StreamExt};

    #[test]
    fn only_a_host_with_a_start_gate_can_seal() {
        assert!(!NestedCalls::unavailable().seal_starts());
        assert!(!NestedCalls::channel().0.seal_starts());
        assert!(!NestedCalls::requests().0.seal_starts());
    }

    #[test]
    fn a_seal_applies_to_all_clones_and_still_allows_close() {
        let gate = NestedStartGate::default();
        let (calls, mut requests) = NestedCalls::requests_with_gate(gate.clone());
        let other = calls.clone();
        assert!(!gate.is_sealed());
        assert!(calls.seal_starts());
        assert!(gate.is_sealed());
        assert!(other.seal_starts());
        block_on(async move {
            let mut pending = other.begin("read", Value::Null);
            assert!(!pending.started().await);
            assert!(
                matches!(pending.outcome().await, NestedOutcome::Skipped { code, text }
                if code == "parent_ended" && text == STARTS_SEALED.trim_end())
            );
            let answer = other.close();
            let Some(HandleRequest::Close(reply)) = requests.next().await else {
                panic!("only the close reaches the host");
            };
            reply.send(Vec::new()).unwrap();
            assert_eq!(answer.await, Some(Vec::new()));
        });
    }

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
    fn a_close_goes_to_the_host_in_the_order_of_the_tool() {
        let (calls, mut receiver) = NestedCalls::requests();
        block_on(async {
            let call = calls.begin("read", Value::Null);
            // The close goes to the host here, before the first poll.
            let close = calls.close();
            let late = calls.begin("read", Value::Null);
            let Some(HandleRequest::Call(first)) = receiver.next().await else {
                panic!("the call comes first");
            };
            let Some(HandleRequest::Close(reply)) = receiver.next().await else {
                panic!("the close comes second");
            };
            assert!(matches!(
                receiver.next().await,
                Some(HandleRequest::Call(_))
            ));
            let list = vec![ClosedCall {
                id: "p.1".into(),
                name: first.name.clone(),
                arguments: first.arguments.clone(),
                end: ClosedEnd::Skipped {
                    code: "parent_ended".into(),
                },
            }];
            let _ = reply.send(list.clone());
            assert_eq!(close.await, Some(list));
            drop((call, late));
        });
    }

    #[test]
    fn a_close_has_no_answer_from_a_host_with_no_close() {
        // A host that takes calls only.
        let (calls, _receiver) = NestedCalls::channel();
        assert_eq!(block_on(calls.close()), None);
        // A handle with no host.
        assert_eq!(block_on(NestedCalls::unavailable().close()), None);
        // A host that stopped: before the request, and before the answer.
        let (calls, receiver) = NestedCalls::requests();
        let close = calls.close();
        drop(receiver);
        assert_eq!(block_on(close), None);
        assert_eq!(block_on(calls.close()), None);
        let (calls, mut receiver) = NestedCalls::requests();
        let answer = block_on(async {
            let close = calls.close();
            drop(receiver.next().await);
            close.await
        });
        assert_eq!(answer, None);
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
