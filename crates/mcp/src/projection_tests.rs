use crate::projection;
use proptest::prelude::*;
use rmcp::model::{CallToolResult, ContentBlock};
use sawyer_runtime_interfaces::{ToolCompletion, ToolOutput};
use sawyer_runtime_messages::InputContent;
use serde_json::json;

fn output(result: CallToolResult, error: bool) -> ToolOutput {
    let ToolCompletion::Known {
        output,
        error: actual,
    } = projection::result(result)
    else {
        panic!("decoded response must stay Known")
    };
    assert_eq!(actual, error);
    assert!(!output.terminate);
    output
}

#[test]
fn mixed_blocks_preserve_order_error_and_details_without_payload_copies() {
    let value = json!({
        "isError":true,
        "content":[
            {"type":"text","text":"visible","_meta":{"private":"block metadata"},"annotations":{"audience":["user"],"priority":0.0,"lastModified":"2026-11-22T00:00:00Z"}},
            {"type":"image","mimeType":"image/png","data":"aW1hZ2U=","_meta":{"x":"image metadata"},"annotations":{"priority":0.5}},
            {"type":"audio","mimeType":"audio/wav","data":"payload not retained"},
            {"type":"text","text":"last","annotations":{"priority":1.0}}
        ],
        "structuredContent":{"duplicate":"structured"},
        "_meta":{"presentation":"no authority"}
    });
    let result: CallToolResult = serde_json::from_value(value.clone()).expect("typed");
    let ContentBlock::Text(first) = &result.content[0] else {
        panic!("text")
    };
    let text_ptr = first.text.as_ptr();
    let block_ptr = first.meta.as_ref().expect("meta").0["private"]
        .as_str()
        .expect("string")
        .as_ptr();
    let ContentBlock::Image(image) = &result.content[1] else {
        panic!("image")
    };
    let image_ptr = image.data.as_ptr();
    let structured_ptr = result.structured_content.as_ref().expect("structured")["duplicate"]
        .as_str()
        .expect("str")
        .as_ptr();
    let meta_ptr = result.meta.as_ref().expect("meta").0["presentation"]
        .as_str()
        .expect("str")
        .as_ptr();
    let output = output(result, true);
    let InputContent::Text(first) = &output.content[0] else {
        panic!("first")
    };
    assert_eq!(first.text.as_ptr(), text_ptr);
    let InputContent::Image(image) = &output.content[1] else {
        panic!("image")
    };
    assert_eq!(image.data.as_ptr(), image_ptr);
    assert_eq!(image.mime_type, "image/png");
    assert_eq!(
        output.details["content_metadata"][0]["meta"]["private"]
            .as_str()
            .expect("str")
            .as_ptr(),
        block_ptr
    );
    assert_eq!(
        output.details["structured_content"]["duplicate"]
            .as_str()
            .expect("str")
            .as_ptr(),
        structured_ptr
    );
    assert_eq!(
        output.details["meta"]["presentation"]
            .as_str()
            .expect("str")
            .as_ptr(),
        meta_ptr
    );
    assert_eq!(
        output.details["content_metadata"],
        json!([
            {"index":0,"meta":{"private":"block metadata"},"annotations":{"audience":["user"],"priority":0.0,"lastModified":"2026-11-22T00:00:00Z"}},
            {"index":1,"meta":{"x":"image metadata"},"annotations":{"priority":0.5}},
            {"index":3,"annotations":{"priority":1.0}}
        ])
    );
    assert_eq!(output.content.len(), 4);
    assert_eq!(
        serde_json::to_value(&output.content[3]).expect("value"),
        json!({"type":"text","text":"last"})
    );
    let bytes = serde_json::to_vec(&value["content"][2])
        .expect("oracle")
        .len();
    assert_eq!(
        output.details["unsupported"],
        json!([{"index":2,"kind":"audio","bytes":bytes}])
    );
    assert!(!serde_json::to_string(&output)
        .expect("serialized")
        .contains("payload not retained"));
}

#[test]
fn absent_fields_stay_absent_and_annotation_audience_never_filters() {
    let result: CallToolResult = serde_json::from_value(
        json!({"content":[{"type":"text","text":"not filtered","annotations":{"audience":[]}}]}),
    )
    .expect("typed");
    let output = output(result, false);
    assert_eq!(output.content.len(), 1);
    assert_eq!(
        output.details,
        json!({"content_metadata":[{"index":0,"annotations":{"audience":[]}}]})
    );
    let empty: CallToolResult = serde_json::from_value(json!({"content":[]})).expect("empty");
    assert_eq!(
        crate::projection_tests::output(empty, false).details,
        json!({})
    );
}

#[test]
fn unsupported_resource_and_link_have_exact_counts_bounded_quoted_data_and_no_fetch() {
    let link = format!("{{bytes}}{{kind}}{{link}}\"\n{}", "🦀".repeat(100));
    let blocks = json!([
        {"type":"resource","resource":{"uri":"secret://not-fetched","text":"embedded body"}},
        {"type":"resource_link","uri":link,"name":link,"mimeType":link},
        {"type":"image","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aZ5kAAAAASUVORK5CYII=","mimeType":"image/png"}
    ]);
    let result: CallToolResult = serde_json::from_value(json!({"content":blocks})).expect("typed");
    let result = output(result, false);
    assert_eq!(result.content.len(), 3);
    for index in 0..2 {
        assert_eq!(
            result.details["unsupported"][index]["bytes"],
            serde_json::to_vec(&blocks[index]).expect("count").len()
        );
    }
    for key in ["uri", "name", "mime_type"] {
        let value = result.details["unsupported"][1][key]
            .as_str()
            .expect("bounded");
        assert!(value.len() <= 256);
        assert!(value.ends_with('…'));
        assert!(value.starts_with("{bytes}{kind}{link}\"\n"));
    }
    let InputContent::Text(marker) = &result.content[1] else {
        panic!("marker")
    };
    assert!(marker.text.contains("\\\"\\n"));
    assert!(!marker.text.contains('\n'));
    assert_eq!(
        serde_json::to_value(&result.content[2]).expect("image"),
        json!({"type":"image","data":blocks[2]["data"],"mimeType":"image/png"})
    );
    assert!(!serde_json::to_string(&result)
        .expect("output")
        .contains("embedded body"));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_supported_unicode_content_matches_independent_wire_projection(text in any::<String>(), data in any::<String>(), error in any::<bool>()) {
        let blocks = json!([{"type":"text","text":text},{"type":"image","data":data,"mimeType":"image/png"}]);
        let parsed: CallToolResult = serde_json::from_value(json!({"content":blocks,"isError":error})).expect("valid");
        let result = output(parsed, error);
        prop_assert_eq!(serde_json::to_value(result.content).expect("output"), blocks);
        prop_assert_eq!(result.details, json!({}));
    }
}
