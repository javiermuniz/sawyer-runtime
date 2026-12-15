//! Decode the expected result directly. There is no whole-response Value or
//! untagged SDK ServerResult intermediary. Unknown members are skipped, while
//! duplicate member names and contradictory JSON-RPC shapes are refused.
use rmcp::model::{ErrorData, NumberOrString};
use serde::{
    de::{DeserializeOwned, Error, IgnoredAny, MapAccess, Visitor},
    Deserialize, Deserializer,
};
use serde_json::Value;
use std::{collections::BTreeSet, fmt, marker::PhantomData};

#[derive(Clone, Copy)]
pub(crate) enum DecodeKind {
    Ordinary,
    Catalog,
}

#[derive(Debug)]
pub(crate) enum Envelope<R> {
    Reply {
        id: NumberOrString,
        result: Result<R, ErrorData>,
    },
    Request {
        id: NumberOrString,
        method: String,
        params: Option<Value>,
    },
    Notification {
        method: String,
        params: Option<Value>,
    },
}

/// No message text or serde error string escapes from a malformed response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Malformed {
    pub(crate) line: usize,
    pub(crate) column: usize,
}

pub(crate) fn decode<R: DeserializeOwned>(bytes: &[u8]) -> Result<Envelope<R>, Malformed> {
    serde_json::from_slice(bytes).map_err(|e| Malformed {
        line: e.line(),
        column: e.column(),
    })
}

/// Failure-only classification. A malformed request/notification cannot erase
/// a later receipt on the stream. Presence of either receipt field, even null
/// or duplicated, keeps the strict failure; no payload Value is materialized.
pub(crate) fn non_reply(bytes: &[u8]) -> bool {
    struct Shape(bool);
    impl<'de> Deserialize<'de> for Shape {
        fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            struct Read;
            impl<'de> Visitor<'de> for Read {
                type Value = Shape;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("message object")
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Shape, A::Error> {
                    let (mut method, mut receipt) = (false, false);
                    while let Some(key) = map.next_key::<String>()? {
                        method |= key == "method";
                        receipt |= key == "result" || key == "error";
                        map.next_value::<IgnoredAny>()?;
                    }
                    Ok(Shape(method && !receipt))
                }
            }
            de.deserialize_map(Read)
        }
    }
    serde_json::from_slice::<Shape>(bytes).is_ok_and(|shape| shape.0)
}

impl<'de, R: Deserialize<'de>> Deserialize<'de> for Envelope<R> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EnvelopeVisitor<R>(PhantomData<R>);
        impl<'de, R: Deserialize<'de>> Visitor<'de> for EnvelopeVisitor<R> {
            type Value = Envelope<R>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("one JSON-RPC message object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut seen = BTreeSet::new();
                let (mut version, mut id, mut result, mut error, mut method, mut params) =
                    (None, None, None, None, None, None);
                while let Some(key) = map.next_key::<String>()? {
                    if seen.contains(&key) {
                        return Err(A::Error::custom("duplicate JSON-RPC member"));
                    }
                    match key.as_str() {
                        "jsonrpc" => version = Some(map.next_value::<String>()?),
                        "id" => id = Some(map.next_value::<NumberOrString>()?),
                        "result" => result = Some(map.next_value::<R>()?),
                        "error" => error = Some(map.next_value::<ErrorData>()?),
                        "method" => method = Some(map.next_value::<String>()?),
                        "params" => {
                            let value = map.next_value::<Value>()?;
                            if !value.is_object() && !value.is_array() {
                                return Err(A::Error::custom("invalid JSON-RPC parameters"));
                            }
                            params = Some(value);
                        }
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                    seen.insert(key);
                }
                if version.as_deref() != Some("2.0") {
                    return Err(A::Error::custom("unsupported JSON-RPC version"));
                }
                match (id, result, error, method, params) {
                    (Some(id), Some(result), None, None, None) => Ok(Envelope::Reply {
                        id,
                        result: Ok(result),
                    }),
                    (Some(id), None, Some(error), None, None) => Ok(Envelope::Reply {
                        id,
                        result: Err(error),
                    }),
                    (Some(id), None, None, Some(method), params) => {
                        Ok(Envelope::Request { id, method, params })
                    }
                    (None, None, None, Some(method), params) => {
                        Ok(Envelope::Notification { method, params })
                    }
                    _ => Err(A::Error::custom(
                        "contradictory or incomplete JSON-RPC message",
                    )),
                }
            }
        }
        deserializer.deserialize_map(EnvelopeVisitor(PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use crate::http::wire::{decode, Envelope};
    use proptest::prelude::*;
    use rmcp::model::{CallToolResult, NumberOrString};

    #[test]
    fn expected_result_is_typed_and_rpc_error_is_a_reply() {
        let value = decode::<CallToolResult>(
            br#"{"jsonrpc":"2.0","id":"7","result":{"content":[{"type":"text","text":"kept"}]}}"#,
        );
        let Ok(Envelope::Reply {
            id: NumberOrString::String(id),
            result: Ok(result),
        }) = value
        else {
            panic!("typed reply");
        };
        assert_eq!(&*id, "7");
        assert_eq!(result.content.len(), 1);
        let value = decode::<CallToolResult>(br#"{"jsonrpc":"2.0","id":7,"error":{"code":-32601,"message":"missing","data":{"field":1}}}"#);
        let Ok(Envelope::Reply {
            result: Err(error), ..
        }) = value
        else {
            panic!("RPC error is a decoded reply");
        };
        assert_eq!(error.data, Some(serde_json::json!({"field":1})));
    }

    #[test]
    fn batches_duplicates_wrong_kinds_and_contradictions_are_refused() {
        for bytes in [
            r#"[{"jsonrpc":"2.0","id":1,"result":{}}]"#,
            r#"{"jsonrpc":"2.0","jsonrpc":"2.0","id":1,"result":{}}"#,
            r#"{"jsonrpc":"2.0","id":1,"id":1,"result":{}}"#,
            r#"{"jsonrpc":"2.0","id":1,"result":{},"unknown":0,"unknown":1}"#,
            r#"{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":-1,"message":"bad"}}"#,
            r#"{"jsonrpc":"2.0","id":1,"result":{},"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","method":"ping","params":null}"#,
            r#"{"jsonrpc":"1.0","id":1,"result":{}}"#,
            r#"{"jsonrpc":"2.0","id":null,"result":{}}"#,
            r#"{"jsonrpc":"2.0","id":true,"result":{}}"#,
            r#"{"jsonrpc":"2.0","result":{}}"#,
        ] {
            assert!(
                decode::<serde_json::Value>(bytes.as_bytes()).is_err(),
                "{bytes}"
            );
        }
        // A tools/list result is not silently treated as a tools/call result.
        assert!(
            decode::<CallToolResult>(br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}"#).is_err()
        );
    }

    #[test]
    fn notifications_and_server_requests_stay_data() {
        assert!(matches!(
            decode::<CallToolResult>(
                br#"{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}"#
            ),
            Ok(Envelope::Notification { .. })
        ));
        assert!(matches!(decode::<CallToolResult>(br#"{"jsonrpc":"2.0","id":"server","method":"sampling/createMessage","params":{"messages":[]}}"#), Ok(Envelope::Request { .. })));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_typed_text_matches_independent_json_oracle(text in any::<String>(), id in 0i64..i64::MAX) {
            let wire = serde_json::json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":text}]},"extra":{"ignored":true}});
            let bytes = serde_json::to_vec(&wire).expect("fixture JSON");
            let Envelope::Reply { result: Ok(result), .. } = decode::<CallToolResult>(&bytes).expect("valid fixture") else { panic!("reply"); };
            let projected = serde_json::to_value(result).expect("typed result");
            prop_assert_eq!(&projected["content"][0]["text"], &wire["result"]["content"][0]["text"]);
        }
        #[test]
        fn prop_arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..4096)) {
            let _ = decode::<CallToolResult>(&bytes);
        }
    }
}

#[cfg(test)]
mod non_reply_tests {
    use crate::http::wire::non_reply;
    #[test]
    fn tolerant_pass_never_hides_a_receipt_field_or_broken_framing() {
        for value in [
            r#"{"method":"notify","params":null}"#,
            r#"{"id":"7","method":null,"params":17}"#,
            r#"{"method":"unknown","params":{"ignored":[1,2,3]}}"#,
        ] {
            assert!(non_reply(value.as_bytes()), "{value}");
        }
        for value in [
            r#"{"method":"notify","result":null}"#,
            r#"{"method":"notify","error":null}"#,
            r#"{"method":"notify","result":{},"result":null}"#,
            r#"{"id":"7"}"#,
            r#"[{"method":"notify"}]"#,
            r#"{"method":"notify""#,
            r#"{"method":"notify"}{}"#,
        ] {
            assert!(!non_reply(value.as_bytes()), "{value}");
        }
    }
}
