//! Independent reference is the typed entry before the borrowed extraction.
//! Coercion/validation algorithms are intentionally shared: this tests the
//! entry's argument/name binding, formatting and nonmutation, not a new engine.
use super::*;
use proptest::prelude::*;
use serde_json::json;

fn previous_typed(tool: &Tool, tool_call: &ToolCall) -> Result<Value, ToolValidationError> {
    let mut coerced = tool_call.arguments.clone();
    coerce_in_place(&mut coerced, &tool.parameters);

    let mut errors: Vec<String> = Vec::new();
    validate_value(&coerced, &tool.parameters, "", &mut errors);

    if errors.is_empty() {
        return Ok(coerced);
    }

    let received = serde_json::to_string_pretty(&tool_call.arguments)
        .unwrap_or_else(|_| tool_call.arguments.to_string());
    let detail = errors
        .iter()
        .map(|e| format!("  - {e}"))
        .collect::<Vec<_>>()
        .join("\n");
    Err(ToolValidationError {
        message: format!(
            "Validation failed for tool \"{}\":\n{detail}\n\nReceived arguments:\n{received}",
            tool_call.name
        ),
    })
}

fn value() -> BoxedStrategy<Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        (-1000_i64..1000).prop_map(|n| json!(n)),
        ".{0,30}".prop_map(Value::String)
    ]
    .prop_recursive(3, 40, 6, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..5).prop_map(Value::Array),
            proptest::collection::btree_map("[a-c]", inner, 0..4)
                .prop_map(|map| Value::Object(map.into_iter().collect())),
        ]
    })
    .boxed()
}
fn schema() -> BoxedStrategy<Value> {
    let scalar = prop_oneof![
        Just(json!({})),
        Just(json!({"type":"string"})),
        Just(json!({"type":"integer"})),
        Just(json!({"type":"number"})),
        Just(json!({"type":"boolean"})),
        Just(json!({"type":["string","null"]})),
        value().prop_map(|v| json!({"default":v})),
        proptest::collection::vec(value(), 0..4).prop_map(|vs| json!({"enum":vs})),
    ];
    scalar
        .prop_recursive(2, 30, 4, |inner| {
            prop_oneof![
                inner
                    .clone()
                    .prop_map(|items| json!({"type":"array","items":items})),
                (inner.clone(), inner.clone(), any::<bool>()).prop_map(
                    |(a, b, required)| json!({"type":"object","properties":{"a":a,"b":b},
                "required":if required {vec!["a"]} else {vec![]}})
                ),
                proptest::collection::vec(inner.clone(), 1..4).prop_map(|v| json!({"anyOf":v})),
                proptest::collection::vec(inner.clone(), 1..4).prop_map(|v| json!({"oneOf":v})),
                proptest::collection::vec(inner, 1..4).prop_map(|v| json!({"allOf":v})),
            ]
        })
        .boxed()
}
fn comparable(result: Result<Value, ToolValidationError>) -> Result<Value, String> {
    result.map_err(|error| error.message)
}
proptest! {
    #[test]
    fn prop_borrowed_entry_equals_previous_typed_value_and_error(
        name in ".{0,40}", call_name in ".{0,40}", parameters in schema(), arguments in value(),
    ) {
        let tool = Tool { name: name.clone(), description: "unused".into(), parameters };
        let call = ToolCall { id:"unused".into(), name:call_name, arguments, thought_signature:None };
        let original_parameters = tool.parameters.clone();
        let original_arguments = call.arguments.clone();
        let expected = comparable(previous_typed(&tool, &call));
        prop_assert_eq!(comparable(validate_arguments(&call.name, &tool.parameters, &call.arguments)), expected.clone());
        prop_assert_eq!(comparable(validate_tool_arguments(&tool, &call)), expected);
        prop_assert_eq!(tool.parameters, original_parameters);
        prop_assert_eq!(call.arguments, original_arguments);
    }
}
#[test]
fn borrowed_entry_coerces_and_reports_the_supplied_call_name() {
    let schema = json!({"type":"object","properties":{"a":{"type":"integer"}},"required":["a"]});
    let original = json!({"a":"42"});
    assert_eq!(
        validate_arguments("tool", &schema, &original).unwrap(),
        json!({"a":42})
    );
    assert_eq!(original, json!({"a":"42"}));
    assert!(validate_arguments("descriptor", &schema, &json!({}))
        .unwrap_err()
        .message
        .starts_with("Validation failed for tool \"descriptor\":\n"));
}

#[test]
fn typed_wrapper_errors_keep_call_name_when_descriptor_name_differs() {
    let tool = Tool {
        name: "descriptor".into(),
        description: String::new(),
        parameters: json!({"type":"integer"}),
    };
    let call = ToolCall {
        id: "unused".into(),
        name: "original-call".into(),
        arguments: json!({}),
        thought_signature: None,
    };
    let error = validate_tool_arguments(&tool, &call).unwrap_err().message;
    assert!(error.starts_with("Validation failed for tool \"original-call\":\n"));
    assert_eq!(error, previous_typed(&tool, &call).unwrap_err().message);
}
