
// Added by tests/compat/check-v0.2.1-exclusive.sh of a later revision. This
// module runs in a checkout of tag v0.2.1, at the end of src/lib.rs. It
// gives the kernel of v0.2.1 a live run of the later revision, and it writes
// a checkpoint of v0.2.1 for the later revision.
#[cfg(test)]
mod v021_exclusive {
    use crate::{
        checkpoint::*,
        conformance::calls::{self, Steps},
        protocol::*,
    };
    use serde_json::json;

    #[test]
    fn v021_kernel_and_the_exclusive_nested_calls_of_a_later_revision() {
        let directory = std::path::PathBuf::from(
            std::env::var_os("EXCLUSIVE_SESSIONS").expect("the directory of the checkpoints"),
        );
        // Part 1. The later revision has a state that v0.2.1 never wrote:
        // a nested call with an exclusive grant and no dispatch, below a
        // parent with a parallel grant. The kernel of v0.2.1 reads it.
        let bytes = std::fs::read(directory.join("waiting.json")).unwrap();
        let mut cp: Checkpoint = serde_json::from_slice(&bytes).unwrap();
        cp.validate().unwrap();
        assert!(matches!(&cp.nested[0].state, NestedState::Prepared(grant) if !grant.parallel));
        // The process of the later revision is gone, and v0.2.1 takes over
        // the run. Recovery replays no nested call: the call that waited is
        // suppressed, and each call that ran has an unknown result.
        cp.recover().unwrap();
        assert_eq!(
            cp.nested[0].state,
            NestedState::Suppressed(SuppressionCause::ParentEnded)
        );
        assert!(cp
            .tools
            .iter()
            .all(|tool| matches!(tool.state, ToolState::Uncertain { .. })));
        cp.validate().unwrap();
        println!("waiting.json: after recovery, the nested call is {:?}", cp.nested[0].state);

        // Part 2. A run of v0.2.1 in which the kernel suppressed a nested
        // call with the cause `ExclusiveNested`. The later revision reads
        // this checkpoint.
        let mut cp = Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Limits::default()
            },
        );
        let owner = cp.claim_owner().unwrap();
        let mut steps = (&mut cp, &owner);
        let Effect::Model { operation, .. } = steps.advance() else {
            panic!("the model request")
        };
        let scripts = ["script", "other"].map(|id| calls::call(id, "script", json!({})));
        calls::model_calls(&mut steps, &operation, "answer", scripts);
        let first = calls::grant(steps.advance(), EffectClass::NonIdempotent, true);
        let second = calls::grant(steps.advance(), EffectClass::NonIdempotent, true);
        assert!(steps.apply(|cp| cp.authorize(first)));
        assert!(steps.apply(|cp| cp.authorize(second)));
        let Effect::Execute(one) = steps.advance() else {
            panic!("the dispatch of the first call")
        };
        let Effect::Execute(two) = steps.advance() else {
            panic!("the dispatch of the second call")
        };
        let made = steps.apply(|cp| {
            cp.nest_call(
                &one,
                "write".into(),
                Arguments::Complete(json!({"path": "a.txt"})),
            )
        });
        assert!(matches!(made, NestedAdmission::Recorded(_)), "{made:?}");
        let exclusive = calls::grant(steps.advance(), EffectClass::NonIdempotent, false);
        assert!(steps.apply(|cp| cp.authorize(exclusive)));
        assert!(steps.apply(|cp| cp.tool_result(&one, calls::known(json!("one")))));
        assert!(steps.apply(|cp| cp.tool_result(&two, calls::known(json!("two")))));
        // The round pairs: the result message of the first call has the
        // list of its nested calls.
        let Effect::Model { .. } = steps.advance() else {
            panic!("the next model request")
        };
        assert_eq!(
            cp.nested[0].state,
            NestedState::Suppressed(SuppressionCause::ExclusiveNested)
        );
        println!("refused.json: the nested call is {:?}", cp.nested[0].state);
        std::fs::write(
            directory.join("refused.json"),
            serde_json::to_vec(&cp).unwrap(),
        )
        .unwrap();
    }
}
