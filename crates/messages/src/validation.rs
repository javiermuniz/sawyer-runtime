//! Tool-call argument validation and safe coercion.
//!
//! Tool parameters are stored as opaque JSON Schema values ([`Tool::parameters`]).
//! This module implements the JSON Schema subset required by the agent loop:
//!
//! - **Safe coercion**: numeric or integer strings to numbers, `"true"` or `"false"`
//!   to booleans, numbers or booleans to strings, and object property `default` values
//!   for omitted keys. Coercion recurses into object properties and array items.
//! - **Validation**: reports missing required properties and type mismatches with a
//!   model-readable error string (`Validation failed for tool "…": …`).
//!
//! Combinators (`anyOf`, `oneOf`, `allOf`) run best-effort. Coercion tries each
//! branch and validation accepts a value that matches any branch, so partial schemas
//! do not cause false rejections.

use serde_json::{Map, Value};

use crate::types::{Tool, ToolCall};

/// Tool-call argument validation failure carrying a model-readable message.
///
/// The caller can feed this message back to the model as a tool error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolValidationError {
    pub message: String,
}

impl std::fmt::Display for ToolValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ToolValidationError {}

/// Find a tool by name and validate `tool_call` arguments against its schema.
///
/// Returns the coerced arguments on success.
pub fn validate_tool_call(
    tools: &[Tool],
    tool_call: &ToolCall,
) -> Result<Value, ToolValidationError> {
    match tools.iter().find(|t| t.name == tool_call.name) {
        Some(tool) => validate_tool_arguments(tool, tool_call),
        None => Err(ToolValidationError {
            message: format!("Tool \"{}\" not found", tool_call.name),
        }),
    }
}

/// Validate `tool_call` arguments against `tool` JSON Schema parameters after safe coercion.
///
/// Returns the coerced arguments on success.
/// On failure, returns a [`ToolValidationError`] listing each offending path and the original arguments.
pub fn validate_tool_arguments(
    tool: &Tool,
    tool_call: &ToolCall,
) -> Result<Value, ToolValidationError> {
    validate_arguments(&tool_call.name, &tool.parameters, &tool_call.arguments)
}

/// Validate borrowed kernel or typed arguments with the same coercion and error
/// text as [`validate_tool_arguments`]. The input and schema stay unchanged;
/// `name` is the original call name, also used in validation errors.
/// Only the returned coerced value owns an argument copy. No descriptor clone
/// is needed merely to call the shared validator.
pub fn validate_arguments(
    name: &str,
    parameters: &Value,
    arguments: &Value,
) -> Result<Value, ToolValidationError> {
    validate_prepared_arguments(name, parameters, arguments, arguments.clone())
}

/// Validate tool inputs without passing display metadata to checks or execution.
pub fn validate_execution_arguments(
    name: &str,
    parameters: &Value,
    arguments: &Value,
) -> Result<Value, ToolValidationError> {
    let mut inputs = arguments.clone();
    crate::call_description::strip_call_description(&mut inputs);
    validate_prepared_arguments(name, parameters, arguments, inputs)
}

fn validate_prepared_arguments(
    name: &str,
    parameters: &Value,
    arguments: &Value,
    mut inputs: Value,
) -> Result<Value, ToolValidationError> {
    coerce_in_place(&mut inputs, parameters);

    let mut errors: Vec<String> = Vec::new();
    validate_value(&inputs, parameters, "", &mut errors);

    if errors.is_empty() {
        return Ok(inputs);
    }

    let received =
        serde_json::to_string_pretty(arguments).unwrap_or_else(|_| arguments.to_string());
    let detail = errors
        .iter()
        .map(|e| format!("  - {e}"))
        .collect::<Vec<_>>()
        .join("\n");
    Err(ToolValidationError {
        message: format!(
            "Validation failed for tool \"{}\":\n{detail}\n\nReceived arguments:\n{received}",
            name
        ),
    })
}

// --- coercion ----------------------------------------------------------------

fn schema_types(schema: &Value) -> Vec<&str> {
    match schema.get("type") {
        Some(Value::String(s)) => vec![s.as_str()],
        Some(Value::Array(arr)) => arr.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

fn matches_json_type(value: &Value, ty: &str) -> bool {
    match ty {
        "number" => value.is_number(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "boolean" => value.is_boolean(),
        "string" => value.is_string(),
        "null" => value.is_null(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => false,
    }
}

/// Coerce a single primitive toward `ty`, returning `None` when no safe conversion applies.
/// Handles string, number, integer, and boolean conversions.
fn coerce_primitive(value: &Value, ty: &str) -> Option<Value> {
    match ty {
        "number" => match value {
            Value::String(s) if !s.trim().is_empty() => s
                .trim()
                .parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map(Value::Number),
            Value::Bool(b) => Some(Value::from(if *b { 1 } else { 0 })),
            _ => None,
        },
        "integer" => match value {
            Value::String(s) if !s.trim().is_empty() => {
                s.trim().parse::<i64>().ok().map(Value::from)
            }
            Value::Bool(b) => Some(Value::from(if *b { 1 } else { 0 })),
            _ => None,
        },
        "boolean" => match value {
            Value::String(s) if s == "true" => Some(Value::Bool(true)),
            Value::String(s) if s == "false" => Some(Value::Bool(false)),
            Value::Number(n) if n.as_i64() == Some(1) => Some(Value::Bool(true)),
            Value::Number(n) if n.as_i64() == Some(0) => Some(Value::Bool(false)),
            _ => None,
        },
        "string" => match value {
            Value::Number(n) => Some(Value::String(n.to_string())),
            Value::Bool(b) => Some(Value::String(b.to_string())),
            _ => None,
        },
        _ => None,
    }
}

fn coerce_in_place(value: &mut Value, schema: &Value) {
    // Combinators: try each branch and keep the first one that validates.
    for key in ["allOf", "anyOf", "oneOf"] {
        if let Some(Value::Array(branches)) = schema.get(key) {
            if key == "allOf" {
                for branch in branches {
                    coerce_in_place(value, branch);
                }
                return;
            }
            for branch in branches {
                let mut candidate = value.clone();
                coerce_in_place(&mut candidate, branch);
                let mut errs = Vec::new();
                validate_value(&candidate, branch, "", &mut errs);
                if errs.is_empty() {
                    *value = candidate;
                    return;
                }
            }
            return;
        }
    }

    let types = schema_types(schema);
    // If the value already matches a declared type, only recurse.
    // Otherwise try a primitive conversion to the first matching type.
    let matches_any = types.iter().any(|t| matches_json_type(value, t));
    if !types.is_empty() && !matches_any {
        for ty in &types {
            if let Some(converted) = coerce_primitive(value, ty) {
                *value = converted;
                break;
            }
        }
    }

    if types.contains(&"object") {
        if let Value::Object(map) = value {
            coerce_object(map, schema);
        }
    }
    if types.contains(&"array") {
        if let Value::Array(items) = value {
            coerce_array(items, schema);
        }
    }
}

fn coerce_object(map: &mut Map<String, Value>, schema: &Value) {
    let props = schema.get("properties").and_then(Value::as_object);
    if let Some(props) = props {
        // Fill defaults for omitted properties.
        for (key, prop_schema) in props {
            if !map.contains_key(key) {
                if let Some(default) = prop_schema.get("default") {
                    map.insert(key.clone(), default.clone());
                }
            }
        }
        // Recurse into present properties in place.
        for (key, prop_schema) in props {
            if let Some(existing) = map.get_mut(key) {
                coerce_in_place(existing, prop_schema);
            }
        }
    }
    if let Some(additional) = schema.get("additionalProperties") {
        if additional.is_object() {
            for (key, existing) in map.iter_mut() {
                if props.is_none_or(|p| !p.contains_key(key)) {
                    coerce_in_place(existing, additional);
                }
            }
        }
    }
}

fn coerce_array(items: &mut [Value], schema: &Value) {
    match schema.get("items") {
        Some(item_schema @ Value::Object(_)) => {
            for item in items.iter_mut() {
                coerce_in_place(item, item_schema);
            }
        }
        Some(Value::Array(item_schemas)) => {
            for (idx, item) in items.iter_mut().enumerate() {
                if let Some(item_schema) = item_schemas.get(idx) {
                    coerce_in_place(item, item_schema);
                }
            }
        }
        _ => {}
    }
}

// --- validation --------------------------------------------------------------

fn join_path(base: &str, segment: &str) -> String {
    if base.is_empty() {
        segment.to_string()
    } else {
        format!("{base}.{segment}")
    }
}

fn validate_value(value: &Value, schema: &Value, path: &str, errors: &mut Vec<String>) {
    // Combinators: accept if the value matches any allowed branch (anyOf/oneOf),
    // or all branches (allOf). Keeps partial schemas from rejecting valid input.
    if let Some(Value::Array(branches)) = schema.get("allOf") {
        for branch in branches {
            validate_value(value, branch, path, errors);
        }
        return;
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(Value::Array(branches)) = schema.get(key) {
            let matched = branches.iter().any(|branch| {
                let mut errs = Vec::new();
                validate_value(value, branch, path, &mut errs);
                errs.is_empty()
            });
            if !matched {
                errors.push(format!(
                    "{}: value does not match any of the allowed schemas",
                    if path.is_empty() { "root" } else { path }
                ));
            }
            return;
        }
    }

    let types = schema_types(schema);
    if !types.is_empty() && !types.iter().any(|t| matches_json_type(value, t)) {
        errors.push(format!(
            "{}: expected {}, got {}",
            if path.is_empty() { "root" } else { path },
            types.join(" | "),
            json_type_name(value),
        ));
        // Type is wrong; deeper checks would only add noise.
        return;
    }

    if types.contains(&"object") {
        if let Value::Object(map) = value {
            validate_object(map, schema, path, errors);
        }
    }
    if types.contains(&"array") {
        if let Value::Array(items) = value {
            validate_array(items, schema, path, errors);
        }
    }
}

fn validate_object(map: &Map<String, Value>, schema: &Value, path: &str, errors: &mut Vec<String>) {
    if let Some(Value::Array(required)) = schema.get("required") {
        for req in required {
            if let Some(name) = req.as_str() {
                if !map.contains_key(name) {
                    errors.push(format!(
                        "{}: missing required property",
                        join_path(path, name)
                    ));
                }
            }
        }
    }
    if let Some(Value::Object(props)) = schema.get("properties") {
        for (key, prop_schema) in props {
            if let Some(child) = map.get(key) {
                validate_value(child, prop_schema, &join_path(path, key), errors);
            }
        }
    }
}

fn validate_array(items: &[Value], schema: &Value, path: &str, errors: &mut Vec<String>) {
    match schema.get("items") {
        Some(item_schema @ Value::Object(_)) => {
            for (idx, item) in items.iter().enumerate() {
                validate_value(
                    item,
                    item_schema,
                    &join_path(path, &idx.to_string()),
                    errors,
                );
            }
        }
        Some(Value::Array(item_schemas)) => {
            for (idx, item) in items.iter().enumerate() {
                if let Some(item_schema) = item_schemas.get(idx) {
                    validate_value(
                        item,
                        item_schema,
                        &join_path(path, &idx.to_string()),
                        errors,
                    );
                }
            }
        }
        _ => {}
    }
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) => {
            if n.is_f64() {
                "number"
            } else {
                "integer"
            }
        }
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(parameters: Value) -> Tool {
        Tool {
            name: "do_thing".to_string(),
            description: "test tool".to_string(),
            parameters,
        }
    }

    fn call(arguments: Value) -> ToolCall {
        ToolCall {
            id: "tc1".to_string(),
            name: "do_thing".to_string(),
            arguments,
            thought_signature: None,
        }
    }

    #[test]
    fn accepts_valid_arguments() {
        let t = tool(json!({
            "type": "object",
            "properties": { "path": { "type": "string" }, "count": { "type": "integer" } },
            "required": ["path"]
        }));
        let out = validate_tool_arguments(&t, &call(json!({ "path": "a.txt", "count": 3 })))
            .expect("valid args");
        assert_eq!(out, json!({ "path": "a.txt", "count": 3 }));
    }

    #[test]
    fn reports_missing_required() {
        let t = tool(json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "required": ["path"]
        }));
        let err = validate_tool_arguments(&t, &call(json!({}))).expect_err("missing required");
        assert!(
            err.message.contains("path: missing required property"),
            "{}",
            err.message
        );
        assert!(err
            .message
            .contains("Validation failed for tool \"do_thing\""));
    }

    #[test]
    fn reports_type_mismatch() {
        let t = tool(json!({
            "type": "object",
            "properties": { "count": { "type": "integer" } },
            "required": ["count"]
        }));
        // An object is not coercible to integer -> type mismatch.
        let err = validate_tool_arguments(&t, &call(json!({ "count": { "nested": 1 } })))
            .expect_err("type");
        assert!(
            err.message.contains("count: expected integer"),
            "{}",
            err.message
        );
    }

    #[test]
    fn coerces_numeric_and_boolean_strings() {
        let t = tool(json!({
            "type": "object",
            "properties": {
                "count": { "type": "integer" },
                "ratio": { "type": "number" },
                "enabled": { "type": "boolean" }
            },
            "required": ["count", "ratio", "enabled"]
        }));
        let out = validate_tool_arguments(
            &t,
            &call(json!({ "count": "5", "ratio": "1.5", "enabled": "true" })),
        )
        .expect("coerced");
        assert_eq!(out, json!({ "count": 5, "ratio": 1.5, "enabled": true }));
    }

    #[test]
    fn fills_missing_defaults() {
        let t = tool(json!({
            "type": "object",
            "properties": {
                "path": { "type": "string" },
                "recursive": { "type": "boolean", "default": false }
            },
            "required": ["path", "recursive"]
        }));
        let out = validate_tool_arguments(&t, &call(json!({ "path": "dir" }))).expect("default");
        assert_eq!(out, json!({ "path": "dir", "recursive": false }));
    }

    #[test]
    fn validate_tool_call_reports_unknown_tool() {
        let tools = vec![tool(json!({ "type": "object" }))];
        let mut unknown = call(json!({}));
        unknown.name = "missing".to_string();
        let err = validate_tool_call(&tools, &unknown).expect_err("unknown tool");
        assert!(err.message.contains("not found"));
    }

    #[test]
    fn nested_object_validation() {
        let t = tool(json!({
            "type": "object",
            "properties": {
                "opts": {
                    "type": "object",
                    "properties": { "limit": { "type": "integer" } },
                    "required": ["limit"]
                }
            },
            "required": ["opts"]
        }));
        let err = validate_tool_arguments(&t, &call(json!({ "opts": {} }))).expect_err("nested");
        assert!(
            err.message
                .contains("opts.limit: missing required property"),
            "{}",
            err.message
        );
    }
}

#[cfg(test)]
#[path = "validation_borrowed_tests.rs"]
mod borrowed_tests;
