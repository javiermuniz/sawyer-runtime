//! Arbitrary batch/control sizes complement the bounded protocol models. The
//! oracle records observed effects and supplied answers, not reducer internals.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::{checkpoint::*, protocol::*};
use serde_json::json;
fn message(id: usize, role: Role, content: Vec<Content>) -> Message {
    Message {
        id: Id(format!("m{id}")),
        role,
        content,
        metadata: Default::default(),
    }
}
fn result(content: Vec<Content>) -> ModelResult {
    ModelResult {
        message: message(100, Role::Assistant, content),
        truncated: false,
        usage: json!({}),
    }
}
fn initial(parallel: usize, tools: u64) -> Checkpoint {
    Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            parallel,
            tools,
            ..Limits::default()
        },
    )
}
// Exercise recovery without the owner's always-true term hiding a missing
// phase/tool/context term. This is still a validated checkpoint, as on disk
// after an owner release; recovery itself is the independent oracle.
fn assert_recovery_hint(state: &Checkpoint) {
    for owned in [false, state.owner_active] {
        let mut before = state.clone();
        before.owner_active = owned;
        before.validate().unwrap();
        let mut after = before.clone();
        after.recover().unwrap();
        assert_eq!(before.needs_recovery(), before != after);
        assert!(!after.needs_recovery());
        let stable = after.clone();
        after.recover().unwrap();
        assert_eq!(after, stable);
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_batch_order_capacity_exclusivity_and_budget(
        parallel in 1usize..6,
        exclusive in prop::collection::vec(any::<bool>(),1..17),
        choices in prop::collection::vec(any::<u8>(),1..65),
        budget in 1u64..20,
    ) {
        let n=exclusive.len();
        let mut s=initial(parallel,budget);let owner=s.claim_owner().unwrap();
        let Effect::Model {operation,..}=s.advance(&owner).unwrap() else {panic!("first model")};
        s.model_result(&operation,result((0..n).map(|i|Content::ToolCall(Call {id:Id(i.to_string()),name:"write".into(),arguments:Arguments::Complete(json!({"i":i})),metadata:Default::default()})).collect())).unwrap();
        // 0 unresolved, 1 running, 2 completed, 3 denied. This oracle is updated
        // solely by replies we supply and effects the runtime actually returns.
        let mut observed=vec![0u8;n];let mut offered=vec![];let mut running:Vec<(usize,Dispatch)>=vec![];
        let mut dispatch_order=vec![];let mut terminal=false;
        for tick in 0..(n*12+12) {
            assert_recovery_hint(&s);
            match s.advance(&owner).unwrap() {
                Effect::Authorize {operation,policy_revision,run,round,epoch,scope,call}=> {
                    let i:usize=call.id.0.parse().unwrap();
                    offered.push((i,Grant { host: Default::default(),authorization:operation,policy_revision,run,round,epoch,scope,call,effect:EffectClass::NonIdempotent,parallel:!exclusive[i]}));
                }
                Effect::Execute(dispatch)=> {
                    let i:usize=dispatch.grant.call.id.0.parse().unwrap();
                    prop_assert!(dispatch_order.last().is_none_or(|last|*last<i));
                    for j in 0..i {prop_assert!(observed[j]==2 || observed[j]==3 || (observed[j]==1 && !exclusive[i] && !exclusive[j]));}
                    prop_assert!(running.len()<parallel);
                    prop_assert!(!exclusive[i] || running.is_empty());
                    prop_assert!(running.iter().all(|(j,_)|!exclusive[*j]));
                    dispatch_order.push(i);observed[i]=1;running.push((i,dispatch));
                    prop_assert!(dispatch_order.len() as u64<=budget);
                }
                Effect::Model {operation,..}=> {
                    prop_assert!(running.is_empty());
                    for i in 0..n {
                        let count=s.messages.iter().flat_map(|m|&m.content).filter(|c|matches!(c,Content::ToolResult {call,..} if call.0==i.to_string())).count();
                        prop_assert_eq!(count,1);
                    }
                    s.model_result(&operation,result(vec![])).unwrap();
                }
                Effect::Finished(_)=>{terminal=true;break;}
                Effect::Wait=>{}
                Effect::ResolveStream {..}=>panic!("no stream failure supplied"),
                Effect::PrepareContext(_)=>panic!("context is disabled"),
            }
            let pick=usize::from(choices[tick%choices.len()]);
            if !offered.is_empty() {
                let (i,g)=offered.remove(pick%offered.len());
                if pick%5==0 {if s.deny(&g.authorization,&g.policy_revision,"denied".into()).unwrap() {observed[i]=3;}}
                else {s.authorize(g).unwrap();}
            }
            if !running.is_empty() && (tick%3==0 || tick>n*4) {
                let (i,dispatch)=running.remove(pick%running.len());
                assert!(s.tool_result(&dispatch,ToolOutcome::Completed {value:json!(i),error:false,terminate:false}).unwrap());observed[i]=2;
            }
        }
        prop_assert!(terminal,"finite known work must settle");
        prop_assert_eq!(s.dispatched as usize,dispatch_order.len());
    }

    #[test]
    fn prop_steering_bypasses_followups_with_fifo_within_each_kind(kinds in prop::collection::vec(any::<bool>(),1..33)) {
        let mut s=initial(1,100);let owner=s.claim_owner().unwrap();
        let Effect::Model {operation,..}=s.advance(&owner).unwrap() else {panic!("model")};
        for (i,steer) in kinds.iter().enumerate() {
            let m=message(i,Role::User,vec![Content::Text(i.to_string())]);
            let c=AdmittedControl {id:Id(i.to_string()),lane:s.lane.clone(),scope:s.scope.clone(),principal:"operator".into(),kind:if *steer {ControlKind::Steer(m.into())} else {ControlKind::FollowUp(m.into())}};
            let accepted=s.admit(c.clone(),Durability::Volatile).unwrap();
            prop_assert_eq!(s.admit(c,Durability::Volatile).unwrap(),accepted);
        }
        s.model_result(&operation,result(vec![])).unwrap();
        let Effect::Model {operation,..}=s.advance(&owner).unwrap() else {panic!("continuation")};
        let expected_first:Vec<_>=kinds.iter().enumerate().filter(|(_,steer)| **steer || !kinds.contains(&true)).map(|(i,_)|Id(format!("m{i}"))).collect();
        let users=|s:&Checkpoint|s.messages.iter().filter(|m|m.role==Role::User).map(|m|m.id.clone()).collect::<Vec<_>>();
        prop_assert_eq!(users(&s),expected_first);
        s.model_result(&operation,result(vec![])).unwrap();
        if let Effect::Model {operation,..}=s.advance(&owner).unwrap() {s.model_result(&operation,result(vec![])).unwrap();s.advance(&owner).unwrap();}
        let expected:Vec<_>=[true,false].into_iter().flat_map(|kind|kinds.iter().enumerate().filter(move |(_,v)|**v==kind).map(|(i,_)|Id(format!("m{i}")))).collect();
        prop_assert_eq!(users(&s),expected);
        prop_assert!(s.controls.iter().all(|c|c.applied));
    }
}

#[test]
fn checkpoint_preserves_the_imported_generation_speed_number_exactly() {
    // A real legacy f32 display value becomes an exact f64 in the host JSON.
    // The default serde_json float parser changed its last bit on reopen.
    let mut cp = initial(1, 1);
    cp.host = json!({"generation_speed":46.425113677978516_f64}).into();
    let bytes = serde_json::to_vec(&cp).unwrap();
    let restored: Checkpoint = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(restored, cp);
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_checkpoint_opaque_finite_numbers_survive_reopen(bits in any::<u64>()){
        let number=f64::from_bits(bits);prop_assume!(number.is_finite());
        let mut cp=initial(1,1);cp.host=json!({"opaque_provider_number":number}).into();
        let bytes=serde_json::to_vec(&cp).unwrap();
        let restored:Checkpoint=serde_json::from_slice(&bytes).unwrap();
        prop_assert_eq!(restored,cp);
    }
}

proptest! {
    #[test]
    fn prop_recovery_hint_covers_context_and_model_states(
        use_context in any::<bool>(),
        request_only in any::<bool>(),
        fail in any::<bool>(),
        text in "[a-z]{0,80}",
    ) {
        use sawyer_runtime::context::ContextAnswer;
        let mut cp = initial(1, 10);
        cp.messages = vec![message(1, Role::User, vec![Content::Text(text.clone())]),
            message(2, Role::Assistant, vec![Content::Text(text)]),
            message(3, Role::User, vec![Content::Text("next".into())])].into();
        if use_context { cp.configure_context(vec![], 1).unwrap(); }
        assert_recovery_hint(&cp);
        let owner = cp.claim_owner().unwrap();
        assert_recovery_hint(&cp);
        let mut effect = cp.advance(&owner).unwrap();
        if let Effect::PrepareContext(request) = effect {
            assert_recovery_hint(&cp);
            let answer = if request_only { ContextAnswer::RequestOnly { cut: 1 } }
                else { ContextAnswer::Unchanged };
            cp.context_result(&request, answer).unwrap();
            assert_recovery_hint(&cp);
            effect = cp.advance(&owner).unwrap();
        }
        let Effect::Model { operation, .. } = effect else { panic!("model"); };
        assert_recovery_hint(&cp);
        if fail {
            cp.model_failure(&operation, ModelFailure { message: "provider failure".into(),
                transient: true, output_started: true, partial: None,
                reset_supported: true, retry_after_ms: 0 }).unwrap();
            assert_recovery_hint(&cp);
            cp.advance(&owner).unwrap();
        } else {
            cp.model_result(&operation, result(vec![Content::Text("answer".into())])).unwrap();
        }
        assert_recovery_hint(&cp);
    }
}

proptest! {
    #[test]
    fn prop_recovery_hint_covers_schema_valid_unprepared_request_views(stamp in 1usize..1000) {
        // Public checkpoint fields are also deserialized from disk. Even though
        // current reducers always set prepared when changing this view, the
        // schema accepts an unprepared view with a different request stamp.
        // A no-write reopen must still restore it to the durable view.
        let mut cp = initial(1, 10);
        cp.configure_context(vec![], 1).unwrap();
        let context = cp.context.as_mut().unwrap();
        context.view.stamp = stamp;
        assert!(!context.prepared);
        assert!(context.active.is_none());
        assert!(context.model_request.is_empty());
        assert_recovery_hint(&cp);
    }
}
