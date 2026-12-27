use super::*;
use crate::controller::frame::Progress;
use futures::{executor::block_on, stream, StreamExt};
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    runner::{Completion, Frame, InterruptedOutput, ModelProgress},
    store::Store,
};
use sawyer_runtime_messages::{AssistantMessage, AssistantMessageEvent};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};

struct Memory(Arc<AtomicBool>);
impl Store for Memory {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        if self.0.load(Ordering::SeqCst) {
            return Err(Error::Storage("injected".into()));
        }
        cp.validate()
    }
}
fn runtime(fail: Arc<AtomicBool>) -> Runtime {
    Runtime::open(
        Checkpoint::new(
            Id("owned".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(Memory(fail)),
    )
    .unwrap()
}
struct Script {
    fail_commit: Option<Arc<AtomicBool>>,
    wrong_completion: bool,
}
impl Script {
    fn good() -> Arc<Self> {
        Arc::new(Self {
            fail_commit: None,
            wrong_completion: false,
        })
    }
}
impl Host for Script {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = stream::BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        Progress::new(operation.clone())
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, _: Arc<Checkpoint>) -> Self::Operation {
        let Effect::Model { operation, .. } = effect else {
            panic!("model")
        };
        if let Some(fail) = &self.fail_commit {
            fail.store(true, Ordering::SeqCst);
        }
        let completion = if self.wrong_completion {
            Completion::StreamResolved
        } else {
            Completion::Model(Ok(ModelResult {
                message: Message {
                    id: Id("assistant".into()),
                    role: Role::Assistant,
                    content: vec![Content::Text("committed".into())],
                    metadata: Default::default(),
                },
                usage: Value::Null,
                truncated: false,
            }))
        };
        stream::iter(vec![
            Frame::Output(HostFrame::Model {
                operation: operation.clone(),
                event: Box::new(AssistantMessageEvent::Start {
                    partial: AssistantMessage::default(),
                }),
            }),
            Frame::Output(HostFrame::Model {
                operation,
                event: Box::new(AssistantMessageEvent::TextDelta {
                    content_index: 0,
                    delta: "visible".into(),
                }),
            }),
            Frame::complete(completion),
        ])
        .boxed()
    }
}

#[test]
fn unpolled_outer_stream_already_owns_and_releases_the_lane() {
    let runtime = runtime(Arc::new(AtomicBool::new(false)));
    let stream = OwnedRunner::new(runtime.claim().unwrap(), Script::good());
    assert!(matches!(runtime.claim(), Err(Error::Busy)));
    assert_eq!(stream.snapshot_reads(), 0);
    drop(stream);
    let owner = runtime.claim().unwrap();
    drop(owner);
}

#[test]
fn each_committed_output_reads_once_and_progress_reads_nothing() {
    block_on(async {
        let runtime = runtime(Arc::new(AtomicBool::new(false)));
        let mut stream = OwnedRunner::new(runtime.claim().unwrap(), Script::good());
        let mut reads = 0;
        let mut progress = 0;
        while let Some(output) = stream.next().await {
            match output {
                Output::Started { .. } | Output::Runtime(_) | Output::Finished(_) => reads += 1,
                Output::Host(_) => progress += 1,
                _ => panic!("unexpected output"),
            }
            assert_eq!(stream.snapshot_reads(), reads);
            assert!(stream.last_snapshot().is_some());
        }
        assert_eq!(progress, 2);
        assert!(reads > 2);
        let saved = stream.last_snapshot().unwrap().clone();
        assert_eq!(saved.messages.len(), 1);
        // Finished released the owner without replacing the saved observation.
        let owner = runtime.claim().unwrap();
        assert!(Arc::ptr_eq(stream.last_snapshot().unwrap(), &saved));
        drop(owner);
    });
}

#[test]
fn failed_release_reports_an_error_instead_of_success() {
    block_on(async {
        let fail = Arc::new(AtomicBool::new(false));
        let runtime = runtime(fail.clone());
        let mut stream = OwnedRunner::new(runtime.claim().unwrap(), Script::good());
        while let Some(output) = stream.next().await {
            match output {
                Output::Runtime(Event {
                    kind: EventKind::Finished(_),
                    ..
                }) => {
                    fail.store(true, Ordering::SeqCst);
                }
                Output::Error(Error::Storage(message)) => {
                    assert_eq!(message, "injected");
                    assert!(runtime.fenced());
                    assert!(stream.next().await.is_none());
                    return;
                }
                Output::Started { .. } | Output::Runtime(_) | Output::Host(_) => {}
                _ => panic!("expected a release error"),
            }
        }
        panic!("missing release error");
    });
}

#[test]
fn consumer_drop_after_progress_releases_the_owner() {
    block_on(async {
        let runtime = runtime(Arc::new(AtomicBool::new(false)));
        let mut stream = OwnedRunner::new(runtime.claim().unwrap(), Script::good());
        while !matches!(stream.next().await, Some(Output::Host(_))) {}
        assert!(matches!(runtime.claim(), Err(Error::Busy)));
        drop(stream);
        assert!(runtime.claim().is_ok());
    });
}

#[test]
fn failed_commit_uses_last_observation_without_reading_the_fenced_store() {
    block_on(async {
        let fail = Arc::new(AtomicBool::new(false));
        let runtime = runtime(fail.clone());
        let host = Arc::new(Script {
            fail_commit: Some(fail),
            wrong_completion: false,
        });
        let mut stream = OwnedRunner::new(runtime.claim().unwrap(), host);
        let mut last = None;
        let mut reads = 0;
        loop {
            match stream.next().await.unwrap() {
                Output::Error(Error::Storage(_)) => break,
                Output::Host(_) => {}
                Output::Started { .. } | Output::Runtime(_) => {
                    reads += 1;
                    last = stream.last_snapshot().cloned();
                }
                _ => panic!("unexpected output"),
            }
        }
        assert_eq!(stream.snapshot_reads(), reads);
        assert!(Arc::ptr_eq(
            stream.last_snapshot().unwrap(),
            last.as_ref().unwrap()
        ));
        assert!(stream.last_snapshot().unwrap().messages.is_empty());
        assert!(matches!(runtime.snapshot_shared(), Err(Error::Storage(_))));
        assert!(stream.next().await.is_none());
    });
}

#[test]
fn healthy_store_owner_is_released_before_runner_error_is_observed() {
    block_on(async {
        let runtime = runtime(Arc::new(AtomicBool::new(false)));
        let host = Arc::new(Script {
            fail_commit: None,
            wrong_completion: true,
        });
        let mut stream = OwnedRunner::new(runtime.claim().unwrap(), host);
        loop {
            if matches!(
                stream.next().await.unwrap(),
                Output::Error(Error::Operation(_))
            ) {
                break;
            }
        }
        assert!(
            runtime.claim().is_ok(),
            "error must not escape with a live owner"
        );
        assert!(stream.next().await.is_none());
    });
}

// Check the trait relationship here: the wrapper consumes the actual progress
// type, not a second accumulator installed by a renderer.
#[test]
fn progress_contract_has_no_reset_capability() {
    let operation = OperationId {
        lane: Id("owned".into()),
        owner: 1,
        run: 1,
        sequence: 1,
    };
    let InterruptedOutput {
        reset_supported, ..
    } = Script::good().model_progress(&operation).interrupted();
    assert!(!reset_supported);
}

#[test]
fn no_work_reuses_started_observation_and_releases_owner() {
    block_on(async {
        let runtime = runtime(Arc::new(AtomicBool::new(false)));
        OwnedRunner::new(runtime.claim().unwrap(), Script::good())
            .collect::<Vec<_>>()
            .await;
        let mut stream = OwnedRunner::new(runtime.claim().unwrap(), Script::good());
        assert!(matches!(stream.next().await, Some(Output::Started { .. })));
        let saved = stream.last_snapshot().unwrap().clone();
        assert!(matches!(
            stream.next().await,
            Some(Output::NoWork(SuccessorBlock::NoPendingMessage))
        ));
        assert_eq!(stream.snapshot_reads(), 1);
        assert!(Arc::ptr_eq(&saved, stream.last_snapshot().unwrap()));
        assert!(runtime.claim().is_ok());
        assert!(stream.next().await.is_none());
    });
}
