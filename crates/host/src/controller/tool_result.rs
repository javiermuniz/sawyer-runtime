//! Conversion of an actual tool receipt. This is not a preflight/policy refusal
//! path and cannot authorize, dispatch, retry or synthesize a missing receipt.
#[cfg(test)]
use sawyer_runtime::protocol::Call;
use sawyer_runtime::protocol::ToolOutcome;
use sawyer_runtime_interfaces::{ToolCompletion, ToolOutput};
use sawyer_runtime_messages::ToolResultMessage;

// Fixture convenience; production moves only the call id and name into the
// operation, so it never keeps the complete arguments for receipt conversion.
#[cfg(test)]
pub(crate) fn complete(
    call: &Call,
    completion: ToolCompletion,
    now_ms: impl FnOnce() -> i64,
) -> Result<ToolOutcome, serde_json::Error> {
    complete_named(&call.id.0, &call.name, completion, now_ms)
}

pub(crate) fn complete_named(
    call_id: &str,
    name: &str,
    completion: ToolCompletion,
    now_ms: impl FnOnce() -> i64,
) -> Result<ToolOutcome, serde_json::Error> {
    match completion {
        ToolCompletion::Known { output, error } => {
            let ToolOutput {
                content,
                details,
                terminate,
            } = output;
            let message = ToolResultMessage {
                tool_call_id: call_id.into(),
                tool_name: name.into(),
                content,
                details: Some(details),
                is_error: error,
                timestamp: now_ms(),
            };
            Ok(ToolOutcome::Completed {
                value: serde_json::to_value(message)?,
                error,
                terminate,
            })
        }
        ToolCompletion::Uncertain { reason } => Ok(ToolOutcome::Uncertain { reason }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use sawyer_runtime::protocol::{Arguments, Content, Id, Message, Role};
    use sawyer_runtime_messages::{InputContent, Message as TypedMessage};
    use serde_json::{json, Value};
    use std::cell::Cell;

    fn call() -> Call {
        Call {
            id: Id("call:with:colons".into()),
            name: "exact.remote_name".into(),
            arguments: Arguments::Complete(json!({})),
            metadata: Default::default(),
        }
    }

    #[test]
    fn uncertain_receipt_keeps_its_reason_and_never_samples_the_clock() {
        assert_eq!(
            complete(
                &call(),
                ToolCompletion::Uncertain {
                    reason: "receipt lost".into()
                },
                || panic!("uncertain has no result time")
            )
            .unwrap(),
            ToolOutcome::Uncertain {
                reason: "receipt lost".into()
            }
        );
    }

    proptest! {
        #[test]
        fn prop_known_receipt_preserves_full_typed_wire(
            text in ".{0,200}", image in "[A-Za-z0-9+/=]{0,200}",
            error in any::<bool>(), terminate in any::<bool>(), timestamp in any::<i64>(),
            detail in proptest::option::of(-1000_i64..1000),
        ) {
            let call = call();
            let mut output = ToolOutput::text(text);
            output.content.extend(ToolOutput::image(image, "image/png").content);
            output.details = detail.map_or(Value::Null, |n| json!({"number":n}));
            output.terminate = terminate;
            let expected = ToolResultMessage {
                tool_call_id: call.id.0.clone(), tool_name: call.name.clone(),
                content: output.content.clone(), details: Some(output.details.clone()),
                is_error: error, timestamp,
            };
            let samples = Cell::new(0);
            let outcome = complete(&call, ToolCompletion::Known { output, error }, || { samples.set(samples.get()+1); timestamp }).unwrap();
            prop_assert_eq!(samples.get(), 1);
            let ToolOutcome::Completed { value, error: stored_error, terminate: stored_terminate } = outcome else { panic!("Known") };
            prop_assert_eq!(stored_error, error);
            prop_assert_eq!(stored_terminate, terminate);
            prop_assert_eq!(&value, &serde_json::to_value(&expected).unwrap());
            let paired = Message {
                id: Id("1:2:call:with:colons:result".into()), role: Role::Tool,
                content: vec![Content::ToolResult { call: call.id, value, error }],
                metadata: [("tool_name".into(), json!(call.name))].into(),
            };
            let decoded = crate::projection::decode(&paired).unwrap();
            prop_assert_eq!(decoded, TypedMessage::ToolResult(expected));
        }
    }

    #[test]
    fn known_empty_error_and_termination_remain_independent() {
        let mut output = ToolOutput::text("");
        output.terminate = true;
        let ToolOutcome::Completed {
            value,
            error,
            terminate,
        } = complete(
            &call(),
            ToolCompletion::Known {
                output,
                error: false,
            },
            || 123,
        )
        .unwrap()
        else {
            panic!("Known")
        };
        assert_eq!(value.get("details"), Some(&Value::Null));
        let message: ToolResultMessage = serde_json::from_value(value).unwrap();
        assert!(!error);
        assert!(terminate);
        assert_eq!(message.timestamp, 123);
        assert!(matches!(&message.content[0], InputContent::Text(text) if text.text.is_empty()));
    }
}
