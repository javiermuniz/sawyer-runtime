//! Reuse large wire rows as the backing allocations for message strings.
//! The optimization is optional. All other shapes use the usual serde decoder.
use super::CodecError;
use crate::protocol::{Content, Message};
use serde::de::IgnoredAny;
use serde_json::Value;
use std::ops::Range;

const THRESHOLD: usize = 256 * 1024;
const MAX_REMAINDER: usize = 64 * 1024;

const MIN_STRING: usize = 32 * 1024;
const MARKER: &str = "__sawyer_payload__";

// Use serde's string boundaries, including escaped quotes. Keep the JSON
// structure bounded independently of the size and number of payloads.
fn skeleton(raw: &[u8]) -> Option<(Vec<u8>, Vec<Range<usize>>)> {
    let mut small = Vec::new();
    let mut ranges = Vec::new();
    let mut at = 0;
    while at < raw.len() {
        let Some(offset) = memchr::memchr(b'"', &raw[at..]) else {
            break;
        };
        let start = at + offset;
        if small.len() + offset >= MAX_REMAINDER {
            return None;
        }
        let mut tokens =
            serde_json::Deserializer::from_slice(&raw[start..]).into_iter::<IgnoredAny>();
        tokens.next()?.ok()?;
        let end = start + tokens.byte_offset();
        let text = &raw[start + 1..end - 1];
        if text.len() >= MIN_STRING {
            small.extend_from_slice(&raw[at..=start]);
            small.extend_from_slice(MARKER.as_bytes());
            small.push(b'"');
            ranges.push(start..end);
        } else {
            // A literal marker in the input must never become a destination.
            // Noncanonical escapes are ruled out by the round trip below.
            if text == MARKER.as_bytes() {
                return None;
            }
            small.extend_from_slice(&raw[at..end]);
        }
        at = end;
    }
    if ranges.is_empty() || small.len() + (raw.len() - at) > MAX_REMAINDER {
        return None;
    }
    small.extend_from_slice(&raw[at..]);
    Some((small, ranges))
}

// Visit opaque JSON in serialization order without interpreting host fields.
fn placeholders<'a>(value: &'a mut Value, targets: &mut Vec<&'a mut String>) {
    match value {
        Value::String(text) if text == MARKER => targets.push(text),
        Value::Array(values) => {
            for v in values {
                placeholders(v, targets);
            }
        }
        Value::Object(fields) => {
            for v in fields.values_mut() {
                placeholders(v, targets);
            }
        }
        _ => (),
    }
}

/// Decode a canonical message or indexed replacement with large payloads.
/// On a miss, leave the input intact for normal decoding.
pub fn take_large_message(
    raw: &mut Vec<u8>,
) -> Result<Option<(Option<usize>, Message)>, CodecError> {
    project_large_message(raw, |_, _, _| None)
}

/// Like `take_large_message`, but a read-only projection may combine all
/// large strings into one field. The callback sees a canonical message
/// with each payload replaced by the supplied marker. It must either
/// leave the message unchanged and return None or reduce the markers to
/// one destination and return the ASCII separator between payloads.
pub fn project_large_message(
    raw: &mut Vec<u8>,
    join: impl FnOnce(&mut Message, &str, usize) -> Option<u8>,
) -> Result<Option<(Option<usize>, Message)>, CodecError> {
    if raw.len() < THRESHOLD {
        return Ok(None);
    }
    let Some((small, ranges)) = skeleton(raw) else {
        return Ok(None);
    };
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
    let separator = if ranges.len() > 1 {
        join(&mut message, MARKER, ranges.len())
    } else {
        None
    };
    let mut targets = Vec::with_capacity(ranges.len());
    for part in &mut message.content {
        match part {
            Content::Text(text) if text == MARKER => targets.push(text),
            Content::Image { source, .. } => placeholders(source, &mut targets),
            Content::ToolResult { value, .. } => placeholders(value, &mut targets),
            _ => (),
        }
    }
    // A large string in metadata, an object key or another unsupported
    // position would otherwise shift every following payload by one.
    if let Some(separator) = separator {
        if !separator.is_ascii() {
            return Err(CodecError::format("expected an ASCII separator"));
        }
        let [target] = targets.as_mut_slice() else {
            return Err(CodecError::format("expected a single projection target"));
        };
        **target = decode_strings(std::mem::take(raw), ranges, separator)?;
        return Ok(Some((index, message)));
    }
    if targets.len() != ranges.len() {
        return Ok(None);
    }

    // Split off one quoted string at a time from the end. Return the
    // processed tail to the allocator before decoding the next block.
    for (i, (target, range)) in targets.into_iter().zip(ranges).enumerate().rev() {
        *target = if i == 0 {
            decode_strings(std::mem::take(raw), std::iter::once(range), 0)?
        } else if range.len() > range.start {
            // For an uneven split, copy the smaller prefix and keep the
            // original allocation for the larger final string.
            let prefix = raw[..range.start].to_vec();
            decode_strings(std::mem::replace(raw, prefix), std::iter::once(range), 0)?
        } else {
            raw.truncate(range.end);
            let bytes = raw.split_off(range.start);
            raw.shrink_to_fit();
            decode_strings(bytes, std::iter::once(0..range.len()), 0)?
        };
    }
    Ok(Some((index, message)))
}

// Write the decoded bytes into the consumed part of the row. The quotes
// around adjacent strings leave room for the separator even without escapes.
fn decode_strings(
    mut raw: Vec<u8>,
    ranges: impl IntoIterator<Item = Range<usize>>,
    separator: u8,
) -> Result<String, CodecError> {
    let mut written = 0;
    for (i, quoted) in ranges.into_iter().enumerate() {
        if i != 0 {
            raw[written] = separator;
            written += 1;
        }
        let range = quoted.start + 1..quoted.end - 1;
        if memchr::memchr(b'\\', &raw[range.clone()]).is_none() {
            raw.copy_within(range.clone(), written);
            written += range.len();
        } else {
            written = unescape(&mut raw, range, written)?;
        }
    }
    raw.truncate(written);
    raw.shrink_to_fit();
    String::from_utf8(raw).map_err(|_| CodecError::format("invalid message UTF-8"))
}

// IgnoredAny already checked raw controls, escape syntax and the closing
// quote. Decode bounded pieces with serde to retain UTF-8 and surrogate checks.
fn unescape(raw: &mut [u8], range: Range<usize>, mut written: usize) -> Result<usize, CodecError> {
    let mut start = range.start;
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
    Ok(written)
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
    fn preserves_mixed_payloads_in_snapshot_and_patch_order() {
        let mut expected = message(Content::Text("a".repeat(MIN_STRING)));
        expected.content.extend([
            Content::Text("small".into()),
            Content::Image {
                mime: "image/png".into(),
                source: json!({"nested":["b".repeat(THRESHOLD), "tail"]}),
            },
            Content::ToolResult {
                call: Id("tool".into()),
                value: json!({"content":[{"text":"🦀\n\\\"".repeat(MIN_STRING)}],
                    "details":{"z":"z".repeat(MIN_STRING), "a":"a".repeat(MIN_STRING)}}),
                error: false,
            },
        ]);
        for index in [None, Some(73)] {
            let mut raw = match index {
                Some(i) => serde_json::to_vec(&(i, &expected)).unwrap(),
                None => serde_json::to_vec(&expected).unwrap(),
            };
            let (actual_index, actual) = take_large_message(&mut raw).unwrap().unwrap();
            assert!(raw.is_empty() && actual_index == index && actual == expected);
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
    fn invalid_later_payload_cannot_be_hidden_by_a_join() {
        let mut expected = message(Content::Text("x".repeat(THRESHOLD)));
        expected.content.push(Content::Text("y".repeat(MIN_STRING)));
        let bytes = serde_json::to_vec(&expected).unwrap();
        let second = skeleton(&bytes).unwrap().1[1].end - 2;
        for invalid in [br"\uD800".as_slice(), br"\q", &[0xff], &[1]] {
            let mut raw = bytes.clone();
            raw[second + 1 - invalid.len()..=second].copy_from_slice(invalid);
            assert!(serde_json::from_slice::<Message>(&raw).is_err());
            let before = raw.clone();
            match project_large_message(&mut raw, |m, _, _| {
                m.content.truncate(1);
                Some(b'\n')
            }) {
                Err(_) => (),
                Ok(None) => assert!(raw == before),
                Ok(Some(_)) => panic!("joined invalid string {invalid:?}"),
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
        multiple.content.push(Content::Text(MARKER.into()));
        for mut raw in [
            serde_json::to_vec(&metadata).unwrap(),
            serde_json::to_vec(&multiple).unwrap(),
            serde_json::to_string(&multiple)
                .unwrap()
                .replace(MARKER, r"\u005f_sawyer_payload__")
                .into_bytes(),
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
