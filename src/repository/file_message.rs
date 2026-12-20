//! Reuse a large wire row as the backing allocation for its dominant string.
//! The optimization is optional. All other shapes use the usual serde decoder.
use super::CodecError;
use crate::protocol::{Content, Message};
use serde::de::IgnoredAny;
use serde_json::Value;
use std::ops::Range;

const THRESHOLD: usize = 256 * 1024;
const MAX_REMAINDER: usize = 64 * 1024;

// Ask serde_json to locate a string without allocating its decoded bytes.
// Only optimize when the rest of the document is small.
fn dominant_string(raw: &[u8]) -> Option<Range<usize>> {
    let mut at = 0;
    while at < MAX_REMAINDER {
        let start = at + memchr::memchr(b'"', &raw[at..])?;
        let mut tokens =
            serde_json::Deserializer::from_slice(&raw[start..]).into_iter::<IgnoredAny>();
        tokens.next()?.ok()?;
        at = start + tokens.byte_offset();
        if raw.len() - (at - start) <= MAX_REMAINDER {
            return Some(start + 1..at - 1);
        }
    }
    None
}

// Tool payloads and image sources are opaque to the kernel. Find the
// placeholder by length without interpreting any provider-specific fields.
fn placeholder(value: &mut Value, len: usize) -> Option<&mut String> {
    match value {
        Value::String(text) if text.len() == len => Some(text),
        Value::Array(values) => values.iter_mut().find_map(|v| placeholder(v, len)),
        Value::Object(fields) => fields.values_mut().find_map(|v| placeholder(v, len)),
        _ => None,
    }
}

/// Decode a canonical message or indexed replacement when one string owns
/// almost all the row. On a miss, leave the input intact for normal decoding.
pub fn take_large_message(
    raw: &mut Vec<u8>,
) -> Result<Option<(Option<usize>, Message)>, CodecError> {
    if raw.len() < THRESHOLD {
        return Ok(None);
    }
    let Some(range) = dominant_string(raw) else {
        return Ok(None);
    };
    // JSON string decoding never expands the byte length. A placeholder
    // longer than the entire remainder cannot match any other string.
    let marker_len = raw.len() - range.len() + 1;
    let mut small = Vec::with_capacity(2 * marker_len);
    small.extend_from_slice(&raw[..range.start]);
    small.resize(small.len() + marker_len, b'x');
    small.extend_from_slice(&raw[range.end..]);
    let (index, mut message) = if raw.starts_with(b"[") {
        let Ok((index, message)) = serde_json::from_slice::<(usize, Message)>(&small) else {
            return Ok(None);
        };
        (Some(index), message)
    } else {
        let Ok(message) = serde_json::from_slice::<Message>(&small) else {
            return Ok(None);
        };
        (None, message)
    };
    // Leave alternate encodings, ordering and duplicate keys to serde.
    let encoded = match index {
        Some(i) => serde_json::to_vec(&(i, &message))?,
        None => serde_json::to_vec(&message)?,
    };
    if small != encoded {
        return Ok(None);
    }
    let target = match message.content.as_mut_slice() {
        [Content::Text(text)] if text.len() == marker_len => Some(text),
        [Content::Image { source, .. }] => placeholder(source, marker_len),
        [Content::ToolResult { value, .. }] => placeholder(value, marker_len),
        _ => None,
    };
    let Some(target) = target else {
        return Ok(None);
    };
    *target = decode_string(std::mem::take(raw), range)?;
    Ok(Some((index, message)))
}

// IgnoredAny already checked raw controls, escape syntax and the closing
// quote. Decode bounded pieces with serde to retain UTF-8 and surrogate checks.
// Never cut through a UTF-8 character, escape or surrogate pair.
fn decode_string(mut raw: Vec<u8>, range: Range<usize>) -> Result<String, CodecError> {
    if memchr::memchr(b'\\', &raw[range.clone()]).is_none() {
        raw.copy_within(range.clone(), 0);
        raw.truncate(range.len());
        raw.shrink_to_fit();
        return String::from_utf8(raw).map_err(|_| CodecError::format("invalid message UTF-8"));
    }
    let mut start = range.start;
    let mut written = 0;
    while start < range.end {
        let mut end = (start + 32768).min(range.end);
        // The first cut may fall inside a character or escape. Even the
        // longest JSON escape (a UTF-16 surrogate pair) ends within 12 bytes.
        let limit = (end + 11).min(range.end);
        raw[start - 1] = b'"';
        let part = loop {
            let saved = raw[end];
            raw[end] = b'"';
            let result = serde_json::from_slice::<String>(&raw[start - 1..=end]);
            raw[end] = saved;
            match result {
                Ok(part) => break part,
                Err(_) if end < limit => end += 1,
                Err(error) => return Err(error.into()),
            }
        };
        raw[written..written + part.len()].copy_from_slice(part.as_bytes());
        written += part.len();
        start = end;
    }
    raw.truncate(written);
    raw.shrink_to_fit();
    String::from_utf8(raw).map_err(|_| CodecError::format("invalid message UTF-8"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::protocol::{Id, Role};
    use serde_json::json;

    fn message(part: Content) -> Message {
        Message {
            id: Id("id".into()),
            role: Role::User,
            content: vec![part],
            metadata: [("replay".into(), json!({"key":"escaped \"string\""}))].into(),
        }
    }

    #[test]
    fn takes_large_snapshot_and_patch_rows() {
        let text = "🦀\n\"\\\0\t".repeat(THRESHOLD / 4);
        for part in [
            Content::Text("x".repeat(THRESHOLD)),
            Content::Text(text.clone()),
            Content::Image {
                mime: "image/png".into(),
                source: Value::String(text.clone()),
            },
            Content::ToolResult {
                call: Id("tool".into()),
                value: json!(text),
                error: false,
            },
            Content::ToolResult {
                call: Id("tool".into()),
                value: json!({"content":[{"type":"text","text":text}]}),
                error: true,
            },
        ] {
            let expected = message(part);
            let mut raw = serde_json::to_vec(&expected).unwrap();
            let (index, actual) = take_large_message(&mut raw).unwrap().unwrap();
            assert!(raw.is_empty() && index.is_none() && actual == expected);
            let mut patch = serde_json::to_vec(&(73, &expected)).unwrap();
            let (index, actual) = take_large_message(&mut patch).unwrap().unwrap();
            assert!(patch.is_empty() && index == Some(73) && actual == expected);
        }
    }

    #[test]
    fn escape_and_character_boundaries_match_serde() {
        for offset in 1..12 {
            let text = format!(
                "{}{}{}",
                "x".repeat(32768 - offset),
                r"\uD83E\uDD80",
                "🦀".repeat(THRESHOLD / 4)
            );
            let mut raw = serde_json::to_string(&message(Content::Text(String::new())))
                .unwrap()
                .replace(r#""Text":"""#, &format!(r#""Text":"{text}""#))
                .into_bytes();
            let expected: Message = serde_json::from_slice(&raw).unwrap();
            let (_, actual) = take_large_message(&mut raw).unwrap().unwrap();
            assert!(actual == expected);
        }
    }

    #[test]
    fn malformed_strings_do_not_bypass_serde_checks() {
        for invalid in [br"\uD800".as_slice(), br"\uDC00", br"\q", &[0xff], &[1]] {
            let mut raw =
                serde_json::to_vec(&message(Content::Text("x".repeat(THRESHOLD)))).unwrap();
            raw.splice(500..500 + invalid.len(), invalid.iter().copied());
            assert!(serde_json::from_slice::<Message>(&raw).is_err());
            match take_large_message(&mut raw) {
                Err(_) => (),
                Ok(None) => assert!(serde_json::from_slice::<Message>(&raw).is_err()),
                Ok(Some(_)) => panic!("accepted malformed JSON string {invalid:?}"),
            }
        }
    }

    #[test]
    fn leaves_unrelated_strings_and_noncanonical_rows_intact() {
        let mut metadata = message(Content::Text(String::new()));
        metadata
            .metadata
            .insert("large".into(), Value::String("x".repeat(THRESHOLD)));
        let mut multiple = message(Content::Text("x".repeat(THRESHOLD)));
        multiple.content.push(Content::Text("two".into()));
        for mut raw in [
            serde_json::to_vec(&metadata).unwrap(),
            serde_json::to_vec(&multiple).unwrap(),
            serde_json::to_vec_pretty(&message(Content::Text("x".repeat(THRESHOLD)))).unwrap(),
            serde_json::to_vec(&message(Content::Text("small".into()))).unwrap(),
        ] {
            let before = raw.clone();
            assert!(take_large_message(&mut raw).unwrap().is_none());
            assert!(before == raw);
            assert!(serde_json::from_slice::<Message>(&raw).is_ok());
        }
    }
}
