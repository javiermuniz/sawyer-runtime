use super::*;
use crate::{
    checkpoint::{Effect, ToolState},
    conformance::calls::*,
    context::ContextAnswer,
};

fn request(cp: &mut Checkpoint, owner: &OwnerToken) -> OperationId {
    if cp.context.is_some() {
        let Effect::PrepareContext(r) = cp.advance(owner).unwrap() else {
            panic!()
        };
        cp.context_result(&r, ContextAnswer::Unchanged).unwrap();
    }
    let Effect::Model { operation, .. } = cp.advance(owner).unwrap() else {
        panic!()
    };
    operation
}

// Check every prefix through both owning readers. No append needs a later frame.
struct Log {
    image: Envelope,
    bytes: Vec<u8>,
}
impl Log {
    fn new(image: Envelope) -> Self {
        Self {
            bytes: snapshot(&image).unwrap(),
            image,
        }
    }
    fn commit<T>(&mut self, f: impl FnOnce(&mut Checkpoint) -> T) -> T {
        let mut next = self.image.clone();
        next.revision += 1;
        let result = f(cp_mut(&mut next));
        let frame = append(&self.image, &next, self.bytes.len()).unwrap();
        self.bytes.extend(frame);
        for got in decoded(&self.bytes) {
            assert!(!got.torn);
            assert_eq!(got.image, next);
        }
        self.image = next;
        result
    }
}

type Rows = Messages<true>;
#[derive(Default)]
struct Messages<const FULL: bool>(Vec<Message>);
impl<const FULL: bool> RecordVisitor for Messages<FULL> {
    fn section_action(&mut self, slot: Slot, _: usize) -> Result<VisitAction, ProjectionError> {
        // The result projection must work even if the source tool was skipped.
        Ok(
            if matches!(slot, Slot::Messages | Slot::ContextModelRequest) {
                VisitAction::Read
            } else {
                VisitAction::Skip
            },
        )
    }
    fn on_compact_row(&mut self, _: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
        assert!(!FULL);
        assert!(raw.len() < 1024);
        // This visitor reads the count of compact messages, never the indexes.
        self.0.push(message(Role::Assistant, "shallow"));
        Ok(())
    }
    fn on_section_row(&mut self, _: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
        assert!(FULL, "compact rows must not reach a typed decoder");
        let (_, message): (usize, Message) = serde_json::from_slice(raw)?;
        self.0.push(message);
        Ok(())
    }
}
struct Skip;
impl RecordVisitor for Skip {}
impl<const FULL: bool> Projection for Messages<FULL> {
    const EXPAND_TOOL_BODIES: bool = FULL;
    type Snapshot = Skip;
    type Delta = Self;
    type Output = Vec<Message>;
    fn begin_snapshot(&mut self, _: &SnapshotMeta<'_>) -> Result<Skip, ProjectionError> {
        Ok(Skip)
    }
    fn apply_snapshot(&mut self, _: Skip) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn begin_delta(&mut self, _: &DeltaMeta<'_>) -> Result<Self, ProjectionError> {
        Ok(Self::default())
    }
    fn apply_delta(&mut self, rows: Self, _: u64) -> Result<(), ProjectionError> {
        self.0.extend(rows.0);
        Ok(())
    }
    fn finish(self) -> Result<Vec<Message>, ProjectionError> {
        Ok(self.0)
    }
}

#[test]
fn equal_bodies_share_one_write_across_calls_commits_and_the_frozen_request() {
    let mut initial = image();
    let cp = cp_mut(&mut initial);
    cp.configure_context(vec![], 0).unwrap();
    let owner = cp.claim_owner().unwrap();
    let operation = request(cp, &owner);
    let mut log = Log::new(initial);
    let args = json!({"input":"unique-argument-marker","array":[false, 1.25]});
    let result = json!({"output":"unique-result-marker"});
    log.commit(|cp| {
        model_calls(
            &mut (cp, &owner),
            &operation,
            "answer",
            [call("a", "one", args.clone()), call("b", "two", args)],
        )
    });
    for _ in 0..2 {
        let dispatch = log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, false));
        log.commit(|cp| assert!(cp.tool_result(&dispatch, known(result.clone())).unwrap()));
    }
    log.commit(|cp| assert!(cp.pair_tools(&owner).unwrap()));
    log.commit(|cp| request(cp, &owner));
    for marker in ["unique-argument-marker", "unique-result-marker"] {
        assert_eq!(
            memchr::memmem::find_iter(&log.bytes, marker.as_bytes()).count(),
            1
        );
    }
    let rows = project(log.bytes.as_slice(), &TestProfile.format(), Rows::default())
        .unwrap()
        .output;
    let cp = cp_mut(&mut log.image);
    let mut expected = cp.messages.to_vec();
    expected.remove(0);
    expected.extend(cp.model_context().to_vec());
    assert_eq!(rows, expected);
}

#[test]
fn large_skipped_bodies_stay_out_of_shallow_rows_and_each_round_owns_its_source() {
    let mut initial = image();
    let cp = cp_mut(&mut initial);
    let owner = cp.claim_owner().unwrap();
    let mut operation = request(cp, &owner);
    let mut log = Log::new(initial);
    let marker = "independent-body";
    for round in 0..3 {
        let value = json!({"marker":marker,"body":"z".repeat(if round==0 {2*1024*1024} else {8})});
        log.commit(|cp| {
            model_calls(
                &mut (cp, &owner),
                &operation,
                "answer",
                [call("reused-id", "tool", value.clone())],
            )
        });
        let dispatch = log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, false));
        log.commit(|cp| assert!(cp.tool_result(&dispatch, known(value)).unwrap()));
        log.commit(|cp| assert!(cp.pair_tools(&owner).unwrap()));
        operation = log.commit(|cp| request(cp, &owner));
    }
    assert_eq!(
        memchr::memmem::find_iter(&log.bytes, marker.as_bytes()).count(),
        3
    );
    let projected = project(
        log.bytes.as_slice(),
        &TestProfile.format(),
        Messages::<false>::default(),
    )
    .unwrap();
    assert_eq!(projected.output.len(), 6);
    let rows = project(log.bytes.as_slice(), &TestProfile.format(), Rows::default())
        .unwrap()
        .output;
    assert_eq!(rows, cp_mut(&mut log.image).messages.to_vec()[1..]);
}

#[test]
fn previous_tool_in_snapshot_supplies_exact_raw_arguments_and_recovery_dispatch() {
    let mut initial = image();
    let cp = cp_mut(&mut initial);
    let owner = cp.claim_owner().unwrap();
    let operation = request(cp, &owner);
    let mut script = call("raw", "one", json!(null));
    script.arguments = Arguments::CompleteJson(
        JsonObjectText::new("{ \"payload\" : 1.00, \"payload\": -0.0 }".into()).unwrap(),
    );
    model_calls(&mut (&mut *cp, &owner), &operation, "answer", [script]);
    let mut log = Log::new(initial);
    let dispatch = log.commit(|cp| {
        run_with(&mut (cp, &owner), |effect| {
            let mut grant = grant(effect, EffectClass::NonIdempotent, false);
            grant.host = json!({"trusted":1});
            grant
        })
    });
    let running = log.image.clone();
    let boundary = log.bytes.len();
    log.commit(|cp| cp.recover().unwrap());
    assert!(
        matches!(&cp_mut(&mut log.image).tools[0].state,ToolState::Uncertain{dispatch:current,..} if current==&dispatch)
    );
    for cut in [boundary + 1, boundary + PREFIX + 10, log.bytes.len() - 1] {
        for got in decoded(&log.bytes[..cut]) {
            assert!(got.torn);
            assert_eq!(got.image, running);
            assert_eq!(got.position.valid_bytes, boundary);
        }
    }
    log.commit(|cp| cp.reconcile(&dispatch, known(json!("reconciled"))).unwrap());
    let owner = log.commit(|cp| cp.claim_owner().unwrap());
    log.commit(|cp| assert!(cp.pair_tools(&owner).unwrap()));
    let rows = project(log.bytes.as_slice(), &TestProfile.format(), Rows::default())
        .unwrap()
        .output;
    assert_eq!(
        rows,
        vec![cp_mut(&mut log.image).messages.last().unwrap().clone()]
    );
}

#[test]
fn raw_and_invalid_arguments_and_signed_zeros_keep_their_wire_identity() {
    let mut log = Log::new(image());
    let mut raw = call("raw", "one", json!(null));
    raw.arguments =
        Arguments::CompleteJson(JsonObjectText::new("{ \"x\":1.0,\"x\":2 }".into()).unwrap());
    let mut bad = call("bad", "two", json!(null));
    bad.arguments = Arguments::Invalid {
        raw: "not an object".into(),
        reason: "invalid".into(),
    };
    let mut user = answer("user", [call("input", "opaque", json!(4321))]);
    user.role = Role::User;
    let assistant = answer(
        "model",
        [
            raw,
            bad,
            call("neg", "three", json!([-0.0])),
            call("pos", "four", json!([0.0])),
        ],
    );
    let expected = vec![user, assistant];
    log.commit(|cp| {
        for m in &expected {
            cp.messages.push(m.clone());
        }
    });
    let rows = project(log.bytes.as_slice(), &TestProfile.format(), Rows::default())
        .unwrap()
        .output;
    // Value equality does not distinguish the two signs.
    assert_eq!(
        serde_json::to_vec(&rows).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
}

#[test]
fn linked_user_input_and_model_tool_bodies_can_share_a_transaction() {
    let mut log = Log::new(image());
    let mut user = answer(
        "external",
        [call("same-id", "opaque", json!("private-input"))],
    );
    user.role = Role::User;
    log.commit(|cp| {
        let mut input = control("steer", ControlKind::Steer(user.clone().into()));
        input.scope = cp.scope.clone();
        cp.admit(input, Durability::RestartSafe).unwrap();
        let owner = cp.claim_owner().unwrap();
        let operation = request(cp, &owner);
        model_calls(
            &mut (cp, &owner),
            &operation,
            "reply",
            [call("same-id", "tool", json!("real-argument"))],
        );
    });
    for marker in ["private-input", "real-argument"] {
        assert_eq!(
            memchr::memmem::find_iter(&log.bytes, marker.as_bytes()).count(),
            1
        );
    }
    let projected = project(log.bytes.as_slice(), &TestProfile.format(), Rows::default()).unwrap();
    assert_eq!(projected.output[0], user);
    assert_eq!(
        projected.output,
        cp_mut(&mut log.image).messages.to_vec()[1..]
    );
}

#[test]
fn invalid_references_with_valid_checksums_are_not_torn_appends() {
    let mut initial = image();
    let cp = cp_mut(&mut initial);
    let owner = cp.claim_owner().unwrap();
    let operation = request(cp, &owner);
    model_calls(
        &mut (&mut *cp, &owner),
        &operation,
        "answer",
        [call("a", "tool", json!({"raw":1}))],
    );
    let mut log = Log::new(initial);
    let offset = log.bytes.len();
    log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, false));
    let payload =
        std::str::from_utf8(&log.bytes[offset + PREFIX..log.bytes.len() - SUFFIX]).unwrap();
    for (original, bad) in [
        (r#""Previous":[0,"Call"]"#, r#""Previous":[9,"Call"]"#),
        (r#""Previous":[0,"Call"]"#, r#""Previous":[0,"Done"]"#),
        (r#""Complete":0"#, r#""Complete":2"#),
        (r#""tool_bodies":1"#, r#""tool_bodies":0"#),
    ] {
        let damaged = payload.replacen(original, bad, 1);
        assert_ne!(damaged, payload);
        let mut bytes = log.bytes[..offset].to_vec();
        bytes.extend(frame(1, 2, damaged.as_bytes(), &[0; footer::SIZE]));
        assert!(decode(&bytes).is_err());
        assert!(decode_reader(Cursor::new(&bytes), &TestProfile).is_err());
        assert!(project(bytes.as_slice(), &TestProfile.format(), Rows::default()).is_err());
    }
}

#[test]
fn not_run_tool_bodies_and_nested_states_share_one_write() {
    use crate::checkpoint::NestedState;
    let mut initial = image();
    let cp = cp_mut(&mut initial);
    let owner = cp.claim_owner().unwrap();
    let operation = request(cp, &owner);
    let mut log = Log::new(initial);
    log.commit(|cp| {
        model_calls(
            &mut (cp, &owner),
            &operation,
            "answer",
            [
                call("a", "one", json!({"n": 1})),
                call("b", "two", json!({"n": 2})),
            ],
        )
    });
    let first = log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, true));
    log.commit(|cp| {
        assert!(cp
            .tool_result(
                &first,
                ToolOutcome::NotRun {
                    value: json!("unique-not-run-body"),
                    code: NotRunCode::ListChanged,
                },
            )
            .unwrap());
    });
    let second = log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, true));
    log.commit(|cp| {
        assert!(matches!(
            cp.nest_call(&second, "sub".into(), Arguments::Complete(json!({"k": 1})))
                .unwrap(),
            crate::checkpoint::NestedAdmission::Recorded(_)
        ));
    });
    let nested_one = log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, true));
    log.commit(|cp| {
        assert!(cp
            .tool_result(
                &nested_one,
                ToolOutcome::NotRun {
                    value: json!("sealed"),
                    code: NotRunCode::ParentSealed,
                },
            )
            .unwrap());
    });
    log.commit(|cp| {
        assert!(matches!(
            cp.nest_call(&second, "sub".into(), Arguments::Complete(json!({"k": 2})))
                .unwrap(),
            crate::checkpoint::NestedAdmission::Recorded(_)
        ));
    });
    let nested_two = log.commit(|cp| run_next(&mut (cp, &owner), EffectClass::ReadOnly, true));
    log.commit(|cp| {
        assert!(cp
            .tool_result(
                &nested_two,
                ToolOutcome::Uncertain {
                    reason: "lost".into(),
                },
            )
            .unwrap());
    });
    log.commit(|cp| {
        assert!(cp
            .tool_result(
                &second,
                ToolOutcome::NotRun {
                    value: json!("unique-held-not-run"),
                    code: NotRunCode::Interrupted,
                },
            )
            .unwrap());
    });
    log.commit(|cp| {
        cp.reconcile(
            &nested_two,
            ToolOutcome::NotRun {
                value: json!("reconciled"),
                code: NotRunCode::ParentEnded,
            },
        )
        .unwrap();
    });
    log.commit(|cp| {
        cp.reconcile(&second, known(json!("unused"))).unwrap();
    });
    log.commit(|cp| assert!(cp.pair_tools(&owner).unwrap()));
    for marker in ["unique-not-run-body", "unique-held-not-run"] {
        assert_eq!(
            memchr::memmem::find_iter(&log.bytes, marker.as_bytes()).count(),
            1
        );
    }
    let cp = cp_mut(&mut log.image);
    assert_eq!(
        cp.nested[0].state,
        NestedState::NotRun(NotRunCode::ParentSealed)
    );
    assert_eq!(
        cp.nested[1].state,
        NestedState::NotRun(NotRunCode::ParentEnded)
    );
    assert_eq!(
        cp.tools[0].state,
        ToolState::Done(ToolOutcome::NotRun {
            value: json!("unique-not-run-body"),
            code: NotRunCode::ListChanged,
        })
    );
    assert_eq!(
        cp.tools[1].state,
        ToolState::Done(ToolOutcome::NotRun {
            value: json!("unique-held-not-run"),
            code: NotRunCode::Interrupted,
        })
    );
    let rows = project(log.bytes.as_slice(), &TestProfile.format(), Rows::default())
        .unwrap()
        .output;
    assert_eq!(rows, cp.messages.to_vec()[1..]);
    let nested = nested_calls(rows.last().unwrap()).unwrap();
    assert_eq!(
        nested.iter().map(|entry| entry.end).collect::<Vec<_>>(),
        vec![
            NestedEnd::NotRun(NotRunCode::ParentSealed),
            NestedEnd::NotRun(NotRunCode::ParentEnded),
        ]
    );
}
