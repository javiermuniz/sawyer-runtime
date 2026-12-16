//! The continuation rule of the Responses WebSocket transport.
//!
//! This type has no I/O. `ws.rs` calls it around each request. The Quint
//! spec `shared/agent-runtime/specs/responses-ws/continuation.qnt` models it,
//! and the `quint_responses_ws_continuation` test replays spec traces against
//! it.
//!
//! The session keeps a baseline with the full input of the last completed
//! request, its output items, and its response id. A new request continues
//! that response only when its settings match and the baseline is an exact
//! prefix of its input. In that case, the frame sends `previous_response_id`
//! and only the new items. Otherwise, the frame sends the full input.
//!
//! The agent layer sends no signal. Compaction, a history edit, a branch, and
//! a model change all build an input that the baseline is not a prefix of, or
//! settings that differ.

use serde_json::{json, Value};

/// What the server holds for `response_id` on this connection.
#[derive(Clone, Debug, PartialEq)]
struct Baseline {
    /// The request body without `input`: model, tools, reasoning, and the rest.
    settings: Value,
    /// The full input of the request plus the output items of its response.
    input: Vec<Value>,
    response_id: String,
}

/// How to send one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Plan {
    /// The full input, with no `previous_response_id`.
    Full,
    /// `previous_response_id` and the input items from index `from`.
    Delta {
        previous_response_id: String,
        from: usize,
    },
}

#[derive(Debug, Default)]
pub(super) struct Continuation {
    baseline: Option<Baseline>,
    /// The settings and the full input of the request in flight.
    pending: Option<(Value, Vec<Value>)>,
    /// True after the request in flight was sent again with full context.
    retried: bool,
}

fn split(body: &Value) -> (Value, Vec<Value>) {
    let mut settings = body.clone();
    let input = settings
        .as_object_mut()
        .and_then(|o| o.remove("input"))
        .and_then(|input| match input {
            Value::Array(items) => Some(items),
            _ => None,
        })
        .unwrap_or_default();
    (settings, input)
}

impl Continuation {
    /// Start a request with the full `body` that `request::build` made.
    ///
    /// This takes the baseline. Until [`Continuation::completed`] the session
    /// has none, so a request that ends in any other way leaves no state to
    /// continue from.
    pub(super) fn begin(&mut self, body: &Value) -> Plan {
        let (settings, input) = split(body);
        let plan = match self.baseline.take() {
            Some(base)
                if base.settings == settings
                    && input.len() >= base.input.len()
                    && input[..base.input.len()] == base.input[..] =>
            {
                Plan::Delta {
                    previous_response_id: base.response_id,
                    from: base.input.len(),
                }
            }
            _ => Plan::Full,
        };
        self.pending = Some((settings, input));
        self.retried = false;
        plan
    }

    /// The request in flight completed as response `response_id` with `output`.
    /// An empty id cannot be continued, so it leaves no baseline.
    pub(super) fn completed(&mut self, response_id: &str, output: &[Value]) {
        self.baseline = None;
        let Some((settings, mut input)) = self.pending.take() else {
            return;
        };
        if response_id.is_empty() {
            return;
        }
        input.extend(output.iter().cloned());
        self.baseline = Some(Baseline {
            settings,
            input,
            response_id: response_id.to_owned(),
        });
    }

    /// The request in flight ended with an error, a cancel, a timeout, or a
    /// closed socket. Also the state of a new connection.
    pub(super) fn reset(&mut self) {
        self.baseline = None;
        self.pending = None;
        self.retried = false;
    }

    /// The server refused the request in flight before it started a response
    /// (`previous_response_not_found`, the connection limit). The first time,
    /// send the same request again with full context. The second time, fail.
    pub(super) fn refused(&mut self) -> Option<Plan> {
        self.baseline = None;
        if self.retried || self.pending.is_none() {
            self.pending = None;
            return None;
        }
        self.retried = true;
        Some(Plan::Full)
    }

    #[cfg(test)]
    pub(super) fn baseline_len(&self) -> Option<usize> {
        self.baseline.as_ref().map(|b| b.input.len())
    }

    #[cfg(test)]
    pub(super) fn in_flight(&self) -> bool {
        self.pending.is_some()
    }

    #[cfg(test)]
    pub(super) fn retried(&self) -> bool {
        self.retried
    }
}

/// Build the `response.create` frame for `body` under `plan`.
/// Keep `stream` and `store` in the frame payload.
pub(super) fn frame(body: &Value, plan: &Plan) -> Value {
    let mut frame = body.clone();
    frame["type"] = json!("response.create");
    if let Plan::Delta {
        previous_response_id,
        from,
    } = plan
    {
        frame["previous_response_id"] = json!(previous_response_id);
        let delta = body["input"]
            .as_array()
            .map(|items| items[(*from).min(items.len())..].to_vec())
            .unwrap_or_default();
        frame["input"] = Value::Array(delta);
    }
    frame
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn body(model: &str, input: &[u8]) -> Value {
        json!({"model": model, "store": false, "stream": true,
            "input": input.iter().map(|n| json!({"n": n})).collect::<Vec<_>>()})
    }

    fn items(values: &[u8]) -> Vec<Value> {
        values.iter().map(|n| json!({"n": n})).collect()
    }

    /// What a server that follows the public protocol holds as context after
    /// one frame: the context of `previous_response_id` plus the frame input.
    /// It shares no code with `begin` or `frame`.
    #[derive(Default)]
    struct Server {
        held: Option<(String, Vec<Value>)>,
        next: u32,
    }

    impl Server {
        /// `Err` is `previous_response_not_found`.
        fn create(&mut self, frame: &Value, output: &[Value]) -> Result<(String, Vec<Value>), ()> {
            let mut context = match frame.get("previous_response_id").and_then(Value::as_str) {
                Some(id) => match &self.held {
                    Some((held, context)) if held == id => context.clone(),
                    _ => return Err(()),
                },
                None => Vec::new(),
            };
            context.extend(frame["input"].as_array().unwrap().iter().cloned());
            let seen = context.clone();
            context.extend(output.iter().cloned());
            self.next += 1;
            let id = format!("resp_{}", self.next);
            self.held = Some((id.clone(), context));
            Ok((id, seen))
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// Append items and send. `fail` ends the request with no completion.
        Send {
            add: Vec<u8>,
            output: Vec<u8>,
            fail: bool,
        },
        /// Compaction, an edit, or a branch: the history is replaced.
        Rewrite(Vec<u8>),
        Model(bool),
        /// The server loses its state: a new connection, or an eviction.
        Evict,
    }

    fn step() -> impl Strategy<Value = Step> {
        let values = || proptest::collection::vec(0u8..4, 0..4);
        prop_oneof![
            4 => (values(), values(), proptest::bool::weighted(0.2))
                .prop_map(|(add, output, fail)| Step::Send { add, output, fail }),
            1 => values().prop_map(Step::Rewrite),
            1 => any::<bool>().prop_map(Step::Model),
            1 => Just(Step::Evict),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// For every request the server accepts, the context the server sees
        /// (its held baseline plus the frame's delta) equals the full input
        /// the client built. A refused frame goes again with full context.
        #[test]
        fn prop_baseline_plus_delta_equals_the_full_input(
            steps in proptest::collection::vec(step(), 1..24)
        ) {
            let mut client = Continuation::default();
            let mut server = Server::default();
            let mut history: Vec<u8> = Vec::new();
            let mut model = "a";
            for step in steps {
                match step {
                    Step::Rewrite(values) => history = values,
                    Step::Model(other) => model = if other { "b" } else { "a" },
                    Step::Evict => server.held = None,
                    Step::Send { add, output, fail } => {
                        history.extend(&add);
                        let full = body(model, &history);
                        let mut plan = client.begin(&full);
                        let output_items = items(&output);
                        let accepted = loop {
                            match server.create(&frame(&full, &plan), &output_items) {
                                Ok(accepted) => break accepted,
                                Err(()) => {
                                    plan = client.refused().expect("one full retry");
                                    prop_assert_eq!(&plan, &Plan::Full);
                                }
                            }
                        };
                        prop_assert_eq!(&accepted.1, full["input"].as_array().unwrap());
                        if fail {
                            // The client did not see the completion.
                            client.reset();
                        } else {
                            client.completed(&accepted.0, &output_items);
                            history.extend(&output);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn an_exact_prefix_with_equal_settings_continues() {
        let mut c = Continuation::default();
        assert_eq!(c.begin(&body("a", &[1, 2])), Plan::Full);
        c.completed("resp_1", &items(&[3]));
        let next = body("a", &[1, 2, 3, 4, 5]);
        let plan = c.begin(&next);
        assert_eq!(
            plan,
            Plan::Delta {
                previous_response_id: "resp_1".into(),
                from: 3
            }
        );
        let frame = frame(&next, &plan);
        assert_eq!(frame["type"], "response.create");
        assert_eq!(frame["previous_response_id"], "resp_1");
        assert_eq!(frame["input"], json!([{"n": 4}, {"n": 5}]));
        assert_eq!(frame["store"], false);
        assert_eq!(frame["stream"], true);
    }

    #[test]
    fn changed_history_or_settings_send_full_context() {
        for next in [
            body("a", &[1, 9, 3, 4]), // an edit
            body("a", &[7]),          // compaction
            body("a", &[1, 2]),       // a branch before the response
            body("b", &[1, 2, 3, 4]), // a model change
        ] {
            let mut c = Continuation::default();
            c.begin(&body("a", &[1, 2]));
            c.completed("resp_1", &items(&[3]));
            let plan = c.begin(&next);
            assert_eq!(plan, Plan::Full, "{next}");
            let frame = frame(&next, &plan);
            assert!(frame.get("previous_response_id").is_none());
            assert_eq!(frame["input"], next["input"]);
        }
    }

    #[test]
    fn a_request_that_does_not_complete_leaves_no_baseline() {
        let mut c = Continuation::default();
        c.begin(&body("a", &[1]));
        c.completed("resp_1", &[]);
        c.begin(&body("a", &[1, 2]));
        c.reset();
        assert_eq!(c.begin(&body("a", &[1, 2, 3])), Plan::Full);
        // An empty response id cannot be continued.
        c.completed("", &[]);
        assert_eq!(c.begin(&body("a", &[1, 2, 3, 4])), Plan::Full);
    }

    #[test]
    fn a_refused_request_goes_again_with_full_context_one_time() {
        let mut c = Continuation::default();
        c.begin(&body("a", &[1]));
        c.completed("resp_1", &[]);
        assert!(matches!(c.begin(&body("a", &[1, 2])), Plan::Delta { .. }));
        assert_eq!(c.refused(), Some(Plan::Full));
        assert_eq!(c.refused(), None);
        assert_eq!(c.refused(), None);
    }
}
