//! Lenient JSON parsing for streamed provider output.
//!
//! - [`repair_json`] and [`parse_json_with_repair`] escape raw control characters
//!   inside strings and double backslashes before invalid escapes so malformed JSON parses.
//! - [`parse_streaming_json`] parses incomplete JSON (such as mid-stream tool-call
//!   arguments) with a trim-and-close completer ([`complete_partial`]) and always returns a value.

use serde::de::DeserializeOwned;
use serde_json::{json, Value};

fn is_valid_escape(c: char) -> bool {
    matches!(c, '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' | 'u')
}

fn is_control_char(c: char) -> bool {
    (c as u32) <= 0x1f
}

fn escape_control_char(c: char) -> String {
    match c {
        '\u{8}' => "\\b".to_string(),
        '\u{c}' => "\\f".to_string(),
        '\n' => "\\n".to_string(),
        '\r' => "\\r".to_string(),
        '\t' => "\\t".to_string(),
        other => format!("\\u{:04x}", other as u32),
    }
}

/// Repair malformed JSON string literals: escape raw control characters inside
/// strings and double backslashes before invalid escape characters.
pub fn repair_json(json: &str) -> String {
    let chars: Vec<char> = json.chars().collect();
    let mut repaired = String::new();
    let mut in_string = false;
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];

        if !in_string {
            repaired.push(c);
            if c == '"' {
                in_string = true;
            }
            i += 1;
            continue;
        }

        if c == '"' {
            repaired.push(c);
            in_string = false;
            i += 1;
            continue;
        }

        if c == '\\' {
            let next = chars.get(i + 1).copied();
            match next {
                None => {
                    repaired.push_str("\\\\");
                    i += 1;
                    continue;
                }
                Some('u') => {
                    let hex_ok = i + 6 <= chars.len()
                        && chars[i + 2..i + 6].iter().all(|d| d.is_ascii_hexdigit());
                    if hex_ok {
                        repaired.push('\\');
                        repaired.push('u');
                        for d in &chars[i + 2..i + 6] {
                            repaired.push(*d);
                        }
                        i += 6;
                        continue;
                    }
                    // Not a valid \uXXXX; fall through to the valid-escape check
                    // ('u' itself is a valid escape char, so it is kept as `\u`).
                }
                _ => {}
            }

            if let Some(n) = next {
                if is_valid_escape(n) {
                    repaired.push('\\');
                    repaired.push(n);
                    i += 2;
                    continue;
                }
            }

            repaired.push_str("\\\\");
            i += 1;
            continue;
        }

        if is_control_char(c) {
            repaired.push_str(&escape_control_char(c));
        } else {
            repaired.push(c);
        }
        i += 1;
    }

    repaired
}

/// Parse JSON, retrying once with [`repair_json`] if the strict parse fails.
pub fn parse_json_with_repair<T: DeserializeOwned>(json: &str) -> serde_json::Result<T> {
    match serde_json::from_str::<T>(json) {
        Ok(value) => Ok(value),
        Err(error) => {
            let repaired = repair_json(json);
            if repaired != json {
                serde_json::from_str::<T>(&repaired)
            } else {
                Err(error)
            }
        }
    }
}

/// Parse possibly incomplete JSON and always return a [`Value`].
/// Falls back to `{}` when nothing parses.
pub fn parse_streaming_json(partial: Option<&str>) -> Value {
    let trimmed = match partial {
        Some(s) if !s.trim().is_empty() => s,
        _ => return json!({}),
    };

    if let Ok(value) = parse_json_with_repair::<Value>(trimmed) {
        return value;
    }
    if let Some(value) = complete_partial(trimmed) {
        return value;
    }
    if let Some(value) = complete_partial(&repair_json(trimmed)) {
        return value;
    }
    json!({})
}

/// Try to parse `input` by progressively trimming trailing characters and, for
/// each prefix, closing any open string and open containers. Returns the value
/// for the longest prefix that parses, or `None`.
fn complete_partial(input: &str) -> Option<Value> {
    let chars: Vec<char> = input.chars().collect();
    let mut end = chars.len();
    while end > 0 {
        let prefix: String = chars[..end].iter().collect();
        if let Some(value) = try_close_and_parse(&prefix) {
            return Some(value);
        }
        end -= 1;
    }
    None
}

/// Close an open string and any open `{`/`[` containers in `prefix`, then parse.
/// Returns `None` if the prefix ends mid-escape or with a dangling `,`/`:`
/// separator (so the caller's trim loop drops more and retries).
fn try_close_and_parse(prefix: &str) -> Option<Value> {
    let mut in_string = false;
    let mut escaped = false;
    let mut closers: Vec<char> = Vec::new();

    for c in prefix.chars() {
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => in_string = true,
            '{' => closers.push('}'),
            '[' => closers.push(']'),
            '}' | ']' => {
                closers.pop();
            }
            _ => {}
        }
    }

    if escaped {
        return None;
    }

    let mut completed = String::from(prefix);
    if in_string {
        completed.push('"');
    }

    let trimmed = completed.trim_end();
    if trimmed.ends_with(',') || trimmed.ends_with(':') {
        return None;
    }

    let mut completed = String::from(trimmed);
    while let Some(close) = closers.pop() {
        completed.push(close);
    }

    serde_json::from_str(&completed).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repairs_control_chars_inside_strings() {
        // A raw newline inside a string is invalid JSON; repair escapes it.
        let broken = "{\"text\": \"line1\nline2\"}";
        let value: Value = parse_json_with_repair(broken).expect("repairs raw newline");
        assert_eq!(value["text"], json!("line1\nline2"));
    }

    #[test]
    fn repairs_invalid_backslash_escape() {
        // `\x` is not a valid JSON escape; repair doubles the backslash.
        let broken = r#"{"path": "C:\x"}"#;
        let value: Value = parse_json_with_repair(broken).expect("repairs invalid escape");
        assert_eq!(value["path"], json!("C:\\x"));
    }

    #[test]
    fn valid_json_passes_through_unchanged() {
        let ok = r#"{"a":1,"b":"two"}"#;
        assert_eq!(repair_json(ok), ok);
        let value: Value = parse_json_with_repair(ok).expect("valid json");
        assert_eq!(value, json!({"a": 1, "b": "two"}));
    }

    #[test]
    fn streaming_completes_open_string_and_object() {
        assert_eq!(
            parse_streaming_json(Some("{\"path\": \"a.tx")),
            json!({ "path": "a.tx" })
        );
        assert_eq!(
            parse_streaming_json(Some("{\"path\": \"a.txt\"")),
            json!({ "path": "a.txt" })
        );
    }

    #[test]
    fn streaming_drops_trailing_separators() {
        assert_eq!(parse_streaming_json(Some("{\"a\": 1,")), json!({ "a": 1 }));
        assert_eq!(
            parse_streaming_json(Some("{\"a\": 1, \"b\":")),
            json!({ "a": 1 })
        );
    }

    #[test]
    fn streaming_completes_nested_array() {
        assert_eq!(
            parse_streaming_json(Some("{\"items\": [1, 2")),
            json!({ "items": [1, 2] })
        );
    }

    #[test]
    fn streaming_handles_dangling_escape() {
        // Trailing lone backslash inside a string is dropped, string closed.
        assert_eq!(
            parse_streaming_json(Some("{\"p\": \"a\\")),
            json!({ "p": "a" })
        );
    }

    #[test]
    fn streaming_empty_or_blank_is_empty_object() {
        assert_eq!(parse_streaming_json(None), json!({}));
        assert_eq!(parse_streaming_json(Some("")), json!({}));
        assert_eq!(parse_streaming_json(Some("   ")), json!({}));
    }

    #[test]
    fn streaming_complete_object_parses_exactly() {
        assert_eq!(
            parse_streaming_json(Some(r#"{"a": 1, "b": [true, null]}"#)),
            json!({ "a": 1, "b": [true, null] })
        );
    }
}
