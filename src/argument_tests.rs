use super::{Arguments, JsonObjectText};
use proptest::prelude::*;
use serde_json::{json, Value};

#[test]
fn exact_spelling_and_variant_are_part_of_checkpoint_equality() {
    let raw = " { \"z\": 1e0, \"a\": 2 } ";
    let arguments = Arguments::CompleteJson(JsonObjectText::new(raw.into()).unwrap());
    assert_eq!(arguments.json_text().unwrap(), raw);
    assert_eq!(*arguments.parsed().unwrap(), json!({"a":2,"z":1.0}));
    assert_ne!(arguments, Arguments::Complete(json!({"a":2,"z":1.0})));
    let other = Arguments::CompleteJson(JsonObjectText::new("{\"a\":2,\"z\":1.0}".into()).unwrap());
    assert_ne!(arguments, other);
    assert_eq!(arguments.parsed(), other.parsed());
    let bytes = serde_json::to_vec(&arguments).unwrap();
    assert_eq!(
        serde_json::from_slice::<Arguments>(&bytes).unwrap(),
        arguments
    );
    assert_eq!(
        serde_json::to_value(Arguments::Complete(json!({"x":1}))).unwrap(),
        json!({"Complete":{"x":1}})
    );
}

#[test]
fn deserialization_cannot_bypass_validation() {
    for raw in ["null", "[]", "true", "1", "\"{}\"", "{", "{} garbage"] {
        assert!(
            serde_json::from_value::<Arguments>(json!({"CompleteJson":raw})).is_err(),
            "{raw}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_validation_matches_object_parser(raw in "(?s).{0,500}") {
        let expected = serde_json::from_str::<Value>(&raw).ok().filter(Value::is_object);
        let actual = JsonObjectText::new(raw.clone());
        prop_assert_eq!(actual.is_ok(), expected.is_some());
        if let Ok(text) = actual {
            let args = Arguments::CompleteJson(text);
            prop_assert!(args.is_complete());
            prop_assert_eq!(args.json_text().unwrap().into_owned(), raw.clone());
            prop_assert_eq!(args.parsed().unwrap().into_owned(), expected.unwrap());
        }
    }
    #[test]
    fn prop_raw_objects_keep_exact_replay(text in "(?s).{0,300}", n in any::<i64>()) {
        let expected = json!({"text":text,"n":n});
        let raw = format!(" \n{} \t", serde_json::to_string_pretty(&expected).unwrap());
        let args = Arguments::CompleteJson(JsonObjectText::new(raw.clone()).unwrap());
        prop_assert_eq!(args.parsed().unwrap().into_owned(), expected);
        let restored: Arguments = serde_json::from_value(serde_json::to_value(&args).unwrap()).unwrap();
        prop_assert_eq!(&restored, &args);
        prop_assert_eq!(restored.json_text().unwrap().into_owned(), raw);
    }
}

#[test]
fn equality_and_serialization_never_parse_but_validation_and_access_notify_trace() {
    use std::cell::Cell;
    struct CountingTrace {
        validations: Cell<usize>,
        accesses: Cell<usize>,
    }
    impl super::ParseTrace for CountingTrace {
        fn on_validation(&self, _: usize) {
            self.validations.set(self.validations.get() + 1);
        }
        fn on_access(&self, _: usize) {
            self.accesses.set(self.accesses.get() + 1);
        }
    }
    let trace = CountingTrace {
        validations: Cell::new(0),
        accesses: Cell::new(0),
    };
    let arguments = Arguments::CompleteJson(
        JsonObjectText::new_with_trace(" {\"n\":1} ".into(), &trace).unwrap(),
    );
    assert_eq!(trace.validations.get(), 1);
    assert_eq!(trace.accesses.get(), 0);
    let clone = arguments.clone();
    assert_eq!(clone, arguments);
    let bytes = serde_json::to_vec(&arguments).unwrap();
    let decoded: Arguments = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded, arguments);
    assert_eq!(trace.accesses.get(), 0);
    assert_eq!(
        *arguments.parsed_with_trace(&trace).unwrap(),
        json!({"n": 1})
    );
    assert_eq!(trace.accesses.get(), 1);
}
