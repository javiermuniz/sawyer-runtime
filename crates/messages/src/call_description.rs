//! Display metadata belongs to the model call, not to its tool implementation.
use serde_json::{json, Value};

pub const CALL_DESCRIPTION: &str = "_call_description";

/// Add the display field to the provider's copy of the tool schema.
pub fn model_parameters(mut schema: Value) -> Value {
    if let Some(object) = schema.as_object_mut() {
        let properties = object.entry("properties").or_insert_with(|| json!({}));
        if let Some(properties) = properties.as_object_mut() {
            properties.insert(
                CALL_DESCRIPTION.into(),
                json!({
                    "type": "string",
                    "description": include_str!("../prompts/call-description.md").trim_end(),
                }),
            );
            let required = object.entry("required").or_insert_with(|| json!([]));
            if let Some(names) = required.as_array_mut() {
                if !names.iter().any(|name| name == CALL_DESCRIPTION) {
                    names.push(json!(CALL_DESCRIPTION));
                }
            }
        }
    }
    schema
}

/// Remove only the reserved top-level field. A tool can use nested fields with this name.
pub fn strip_call_description(arguments: &mut Value) {
    if let Some(object) = arguments.as_object_mut() {
        object.remove(CALL_DESCRIPTION);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn prop_only_the_display_field_changes(title in any::<String>(), nested in any::<String>()) {
            let original = json!({"description":title, "payload":{"_call_description":nested}});
            let mut args = original.clone();
            args[CALL_DESCRIPTION] = json!([1, "malformed metadata"]);
            strip_call_description(&mut args);
            prop_assert_eq!(&args, &original);
            strip_call_description(&mut args);
            prop_assert_eq!(args, original);
        }
    }

    #[test]
    fn repeated_display_guidance_is_short_and_excludes_sensitive_data() {
        let model = model_parameters(json!({"type":"object"}));
        let guidance = model["properties"][CALL_DESCRIPTION]["description"]
            .as_str()
            .unwrap();
        assert_eq!(guidance.lines().count(), 1);
        assert!(guidance.len() <= 96, "each tool repeats this guidance");
        assert!(guidance.starts_with("Start with an -ing verb."));
        assert!(guidance.contains("action and purpose on one line"));
        assert!(guidance.contains("Omit secrets and raw arguments"));
    }

    #[test]
    fn model_schema_preserves_the_task_title_and_tool_constraints() {
        let native = json!({"type":"object", "properties":{"description":{"type":"string"}},
            "required":["description"], "additionalProperties":false});
        let model = model_parameters(native.clone());
        assert_eq!(model["properties"][CALL_DESCRIPTION]["type"], "string");
        assert_eq!(model["required"], json!(["description", CALL_DESCRIPTION]));
        let mut restored = model.clone();
        restored["required"].as_array_mut().unwrap().pop();
        strip_call_description(&mut restored["properties"]);
        assert_eq!(restored, native);
        assert_eq!(model_parameters(model.clone()), model);
        assert_eq!(
            model_parameters(json!({"type":"object"}))["properties"][CALL_DESCRIPTION]["type"],
            "string"
        );
    }
}
