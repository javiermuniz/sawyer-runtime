//! The adapter preserves data, never execution or presentation authority.
use rmcp::model::{Annotations, CallToolResult, Content, ErrorData, Meta, RawContent};
use sawyer_runtime_interfaces::{ToolCompletion, ToolOutput};
use sawyer_runtime_messages::{ImageContent, InputContent, TextContent};
use serde_json::{Map, Value};
use std::io::{self, Write};

const NOT_SUBMITTED: &str = include_str!("../prompts/mcp-not-submitted.md");
const UNKNOWN: &str = include_str!("../prompts/mcp-outcome-unknown.md");
const UNSUPPORTED: &str = include_str!("../prompts/mcp-unsupported-content.md");

fn text(text: String) -> InputContent {
    InputContent::Text(TextContent {
        text,
        text_signature: None,
    })
}
fn known(output: ToolOutput, error: bool) -> ToolCompletion {
    ToolCompletion::Known { output, error }
}
pub(crate) fn not_submitted() -> ToolCompletion {
    known(ToolOutput::text(NOT_SUBMITTED.trim_end()), true)
}
pub(crate) fn uncertain() -> ToolCompletion {
    ToolCompletion::Uncertain {
        reason: UNKNOWN.trim_end().to_owned(),
    }
}
pub(crate) fn rpc_error(error: ErrorData) -> ToolCompletion {
    let mut details = Map::new();
    details.insert("code".into(), Value::from(error.code.0));
    if let Some(data) = error.data {
        details.insert("data".into(), data);
    }
    known(
        ToolOutput {
            content: vec![text(error.message.into_owned())],
            details: Value::Object(details),
            terminate: false,
        },
        true,
    )
}

// These are representation allocations, independent of text/image payload size.
// Audience and priority are preserved as data; neither filters or reorders blocks.
fn annotations(value: Annotations) -> Value {
    // The pinned fields serialize as strings, numbers and arrays, with no
    // fallible custom serializer. This converts representation, not payloads.
    let encoded = serde_json::to_value(value);
    debug_assert!(encoded.is_ok());
    encoded.unwrap_or_default()
}

pub(crate) fn result(result: CallToolResult) -> ToolCompletion {
    let mut details = Map::new();
    if let Some(value) = result.structured_content {
        details.insert("structured_content".into(), value);
    }
    if let Some(Meta(value)) = result.meta {
        details.insert("meta".into(), Value::Object(value));
    }
    let mut content = Vec::with_capacity(result.content.len());
    let mut unsupported = Vec::new();
    let mut content_metadata = Vec::new();
    for (index, block) in result.content.into_iter().enumerate() {
        // Count the original annotated block before moving any supported data.
        let marker = match &block.raw {
            RawContent::Text(_) | RawContent::Image(_) => None,
            _ => Some(unsupported_block(&block, index)),
        };
        let Content {
            raw,
            annotations: annotation,
        } = block;
        let meta = match raw {
            RawContent::Text(value) => {
                content.push(text(value.text));
                value.meta
            }
            RawContent::Image(value) => {
                content.push(InputContent::Image(ImageContent {
                    data: value.data,
                    mime_type: value.mime_type,
                }));
                value.meta
            }
            RawContent::Audio(_) | RawContent::Resource(_) | RawContent::ResourceLink(_) => {
                if let Some((message, detail)) = marker {
                    content.push(text(message));
                    unsupported.push(detail);
                }
                // Unsupported payloads and their metadata are not retained.
                continue;
            }
        };
        if meta.is_some() || annotation.is_some() {
            let mut fields = Map::new();
            fields.insert("index".into(), Value::from(index));
            if let Some(Meta(meta)) = meta {
                fields.insert("meta".into(), Value::Object(meta));
            }
            if let Some(annotation) = annotation {
                fields.insert("annotations".into(), annotations(annotation));
            }
            content_metadata.push(Value::Object(fields));
        }
    }
    if !unsupported.is_empty() {
        details.insert("unsupported".into(), Value::Array(unsupported));
    }
    if !content_metadata.is_empty() {
        details.insert("content_metadata".into(), Value::Array(content_metadata));
    }
    known(
        ToolOutput {
            content,
            details: Value::Object(details),
            terminate: false,
        },
        result.is_error.unwrap_or(false),
    )
}

#[derive(Default)]
struct ByteCount(u64);
impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn bounded(value: &str) -> String {
    if value.len() <= 256 {
        return value.to_owned();
    }
    let mut end = 253;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &value[..end])
}
fn unsupported_block(block: &Content, index: usize) -> (String, Value) {
    let kind = match block.raw {
        RawContent::Audio(_) => "audio",
        RawContent::Resource(_) => "resource",
        RawContent::ResourceLink(_) => "resource_link",
        RawContent::Text(_) => "text",
        RawContent::Image(_) => "image",
    };
    let mut count = ByteCount::default();
    // The pinned Content model contains only JSON values, string-keyed maps and
    // finite decoded numbers. Its serializer and this writer cannot fail.
    let encoded = serde_json::to_writer(&mut count, block);
    debug_assert!(encoded.is_ok());
    let mut detail = Map::new();
    detail.insert("index".into(), Value::from(index));
    detail.insert("kind".into(), Value::String(kind.into()));
    detail.insert("bytes".into(), Value::from(count.0));
    let mut link = Map::new();
    if let RawContent::ResourceLink(resource) = &block.raw {
        link.insert("uri".into(), Value::String(bounded(&resource.uri)));
        link.insert("name".into(), Value::String(bounded(&resource.name)));
        if let Some(mime) = &resource.mime_type {
            link.insert("mime_type".into(), Value::String(bounded(mime)));
        }
    }
    // Bounded strings only. Fill the untrusted link last so placeholder-looking
    // data cannot change another part of the marker template.
    let link_text = if link.is_empty() {
        String::new()
    } else {
        Value::Object(link.clone()).to_string()
    };
    detail.extend(link);
    let message = UNSUPPORTED
        .trim_end()
        .replace("{kind}", kind)
        .replace("{bytes}", &count.0.to_string())
        .replace("{link}", &link_text)
        .trim_end()
        .to_owned();
    (message, Value::Object(detail))
}
