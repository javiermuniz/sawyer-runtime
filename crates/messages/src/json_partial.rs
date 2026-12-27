//! Lenient JSON parsing for streamed provider output.
//!
//! - [`repair_json`] and [`parse_json_with_repair`] escape raw control characters
//!   inside strings and double backslashes before invalid escapes so malformed JSON parses.
//! - [`parse_streaming_json`] parses incomplete JSON (such as mid-stream tool-call
//!   arguments) with a prefix reader ([`complete_partial`]) and always returns a value.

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

    if let Ok(value) = serde_json::from_str(trimmed) {
        return value;
    }
    let repaired = repair_json(trimmed);
    if repaired != trimmed {
        if let Ok(value) = serde_json::from_str(&repaired) {
            return value;
        }
    }
    if let Some(value) = complete_partial(trimmed) {
        return value;
    }
    if repaired != trimmed {
        if let Some(value) = complete_partial(&repaired) {
            return value;
        }
    }
    json!({})
}

/// Keep the longest prefix that can end here. An open container or string
/// already has a value. A key, separator, or incomplete literal does not.
fn complete_partial(input: &str) -> Option<Value> {
    PartialJson { rest: input }.value(0)
}

struct PartialJson<'a> {
    rest: &'a str,
}

impl PartialJson<'_> {
    fn space(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\n', '\r', '\t']);
    }

    fn take(&mut self, token: &str) -> bool {
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            true
        } else {
            false
        }
    }

    fn value(&mut self, depth: usize) -> Option<Value> {
        self.space();
        match self.rest.as_bytes().first()? {
            b'"' => Some(Value::String(self.string()?)),
            b't' => self.take("true").then_some(Value::Bool(true)),
            b'f' => self.take("false").then_some(Value::Bool(false)),
            b'n' => self.take("null").then_some(Value::Null),
            b'0'..=b'9' | b'-' => self.number(),
            // serde_json rejects the 128th nested container.
            b'[' | b'{' if depth < 127 => Some(self.container(depth + 1)),
            _ => None,
        }
    }

    fn container(&mut self, depth: usize) -> Value {
        let object = self.rest.starts_with('{');
        self.rest = &self.rest[1..];
        let (mut value, close) = if object {
            (Value::Object(Default::default()), "}")
        } else {
            (Value::Array(Vec::new()), "]")
        };
        self.space();
        if self.take(close) {
            return value;
        }
        loop {
            match &mut value {
                Value::Object(map) => {
                    self.space();
                    let Some(key) = self.string() else { break };
                    self.space();
                    if !self.take(":") {
                        break;
                    }
                    let Some(item) = self.value(depth) else { break };
                    map.insert(key, item);
                }
                Value::Array(items) => {
                    let Some(item) = self.value(depth) else { break };
                    items.push(item);
                }
                _ => break,
            }
            self.space();
            if self.take(close) {
                return value;
            }
            if !self.take(",") {
                break;
            }
        }
        // A malformed child also ends its parents. Do not resume at a comma
        // or closing delimiter that belongs to that child.
        self.rest = "";
        value
    }

    fn string(&mut self) -> Option<String> {
        if !self.take("\"") {
            return None;
        }
        let mut text = String::new();
        loop {
            let n = self
                .rest
                .bytes()
                .take_while(|&b| b >= 0x20 && b != b'"' && b != b'\\')
                .count();
            text.push_str(&self.rest[..n]);
            self.rest = &self.rest[n..];
            if self.take("\"") {
                return Some(text);
            }
            if self.take("\\") {
                if let Some(c) = self.escape() {
                    text.push(c);
                    continue;
                }
            }
            // Drop a raw control or a partial escape, including a lone surrogate.
            self.rest = "";
            return Some(text);
        }
    }

    fn escape(&mut self) -> Option<char> {
        let c = self.rest.chars().next()?;
        self.rest = &self.rest[c.len_utf8()..];
        match c {
            '"' | '\\' | '/' => Some(c),
            'b' => Some('\u{8}'),
            'f' => Some('\u{c}'),
            'n' => Some('\n'),
            'r' => Some('\r'),
            't' => Some('\t'),
            'u' => {
                let first = self.hex_unit()?;
                if (0xd800..=0xdbff).contains(&first) {
                    if !self.take("\\u") {
                        return None;
                    }
                    char::decode_utf16([first, self.hex_unit()?]).next()?.ok()
                } else {
                    char::from_u32(u32::from(first))
                }
            }
            _ => None,
        }
    }

    fn hex_unit(&mut self) -> Option<u16> {
        let digits = self.rest.get(..4)?;
        if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        self.rest = &self.rest[4..];
        u16::from_str_radix(digits, 16).ok()
    }

    fn digits(&mut self) -> bool {
        let before = self.rest.len();
        self.rest = self.rest.trim_start_matches(|c: char| c.is_ascii_digit());
        before != self.rest.len()
    }

    fn number(&mut self) -> Option<Value> {
        let input = self.rest;
        self.take("-");
        if !self.take("0") && !self.digits() {
            return None;
        }
        let integer = input.len() - self.rest.len();
        if self.take(".") && !self.digits() {
            self.rest = &input[integer..];
        }
        let base = input.len() - self.rest.len();
        if self.take("e") || self.take("E") {
            if !self.take("+") {
                self.take("-");
            }
            if !self.digits() {
                self.rest = &input[base..];
            }
        }
        let token = &input[..input.len() - self.rest.len()];
        if let Ok(value) = serde_json::from_str(token) {
            return Some(value);
        }
        self.rest = "";
        finite_prefix(token, integer, base)
    }
}

/// On overflow, only the exponent or integer can need a shorter prefix.
/// The parser has a 32-bit exponent and at most 309 finite integer digits.
fn finite_prefix(token: &str, integer: usize, base: usize) -> Option<Value> {
    if base < token.len() {
        let exponent = token[base + 1..]
            .trim_start_matches(['+', '-'])
            .trim_start_matches('0');
        let start = token.len() - exponent.len();
        for n in (1..=exponent.len().min(10)).rev() {
            if let Ok(value) = serde_json::from_str(&token[..start + n]) {
                return Some(value);
            }
        }
        if let Ok(value) = serde_json::from_str(&token[..base]) {
            return Some(value);
        }
    }
    let sign = usize::from(token.starts_with('-'));
    let end = integer.min(sign + 309);
    serde_json::from_str(&token[..end])
        .or_else(|_| serde_json::from_str(&token[..end - 1]))
        .ok()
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
    fn streaming_stops_at_the_first_unfinished_value() {
        for (input, expected) in [
            (r#"{"a":[1, {"b":tru"#, json!({"a":[1, {}]})),
            (r#"{"a":1,"a":false,"b""#, json!({"a":false})),
            (r#"[[1,],2]"#, json!([[1]])),
            (r#"[true, null, fa, 2]"#, json!([true, null])),
            (r#"[1,-3.5e+"#, json!([1, -3.5])),
            (r#"[1.2e3,-4."#, json!([1200.0, -4])),
            (r#"[00, 2]"#, json!([0])),
            (r#"[1e309, 2]"#, json!([1e30])),
            (r#"["a\uD83E\uDD80\uD800\u"#, json!(["a🦀"])),
            (
                r#"["\\\"\b\f\n\r\t\/\u00E9\u0"#,
                json!(["\\\"\u{8}\u{c}\n\r\t/é"]),
            ),
            (r#"{"p":"a\x"}"#, json!({"p":"a\\x"})),
            (r#"{"p":"a\x"#, json!({"p":"a"})),
            ("[\"a\nb", json!(["a"])),
        ] {
            assert_eq!(parse_streaming_json(Some(input)), expected, "{input:?}");
        }
    }

    #[test]
    fn streaming_respects_the_strict_depth_limit() {
        let expected = format!("{}{}", "[".repeat(127), "]".repeat(127));
        let input = "[".repeat(16_384);
        assert_eq!(
            parse_streaming_json(Some(&input)),
            serde_json::from_str::<Value>(&expected).unwrap()
        );
    }

    #[test]
    fn streaming_complete_object_parses_exactly() {
        assert_eq!(
            parse_streaming_json(Some(r#"{"a": 1, "b": [true, null]}"#)),
            json!({ "a": 1, "b": [true, null] })
        );
    }
}
