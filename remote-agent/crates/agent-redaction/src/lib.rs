//! Deterministic secret redaction for untrusted diagnostic text and JSON.
//!
//! Diagnostic output is untrusted. This crate is a best-effort, local, and
//! deterministic filter that runs before output is placed in a prompt, trace,
//! log, or incident record. It is not a security boundary: a novel secret
//! format can still pass, so callers must also avoid producing or collecting
//! credentials in the first place.
//!
//! Covered patterns:
//!
//! - PEM private key blocks;
//! - `Bearer <token>` credentials;
//! - sensitive `key=value` and `key: value` pairs, including quoted values;
//! - common token prefixes (`sk-`, `ghp_`, `xoxb-`, `AKIA`, ...);
//! - three-segment JWT-looking values.
//!
//! Oversized input is replaced wholesale rather than partially scanned, so a
//! truncated scan cannot leave a half-redacted secret behind.

use serde_json::{Map, Value};

/// Maximum input size that is scanned. Larger input is replaced with
/// [`OVERSIZED_MARKER`].
pub const MAX_REDACTION_BYTES: usize = 64 * 1024;
/// Maximum JSON nesting depth walked by [`Redactor::redact_json`].
pub const MAX_JSON_DEPTH: usize = 32;
pub const OVERSIZED_MARKER: &str = "[REDACTED_OVERSIZED_INPUT]";
pub const REDACTED: &str = "[REDACTED]";
pub const PRIVATE_KEY_MARKER: &str = "[REDACTED_PRIVATE_KEY]";

const SENSITIVE_KEYS: &[&str] = &[
    "access_token",
    "api_key",
    "apikey",
    "authorization",
    "client_secret",
    "credential",
    "credentials",
    "id_token",
    "passwd",
    "password",
    "private_key",
    "refresh_token",
    "secret",
    "secret_key",
    "session_token",
    "token",
    "x-api-key",
];

const TOKEN_PREFIXES: &[&str] = &[
    "sk-",
    "sk_live_",
    "sk_test_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxr-",
    "AKIA",
    "ASIA",
    "ya29.",
    "AIza",
];

/// The result of a redaction pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactionResult {
    pub text: String,
    pub redactions: usize,
    pub truncated: bool,
}

impl RedactionResult {
    pub fn is_clean(&self) -> bool {
        self.redactions == 0 && !self.truncated
    }
}

/// Stateless redactor. Construction is free; callers may keep one instance.
#[derive(Debug, Default, Clone, Copy)]
pub struct Redactor;

impl Redactor {
    pub const fn new() -> Self {
        Self
    }

    /// Redact free-form text.
    pub fn redact(&self, text: &str) -> RedactionResult {
        if text.len() > MAX_REDACTION_BYTES {
            return RedactionResult {
                text: OVERSIZED_MARKER.to_owned(),
                redactions: 1,
                truncated: true,
            };
        }

        let mut redactions = 0usize;
        let (mut current, count) = redact_private_keys(text);
        redactions += count;
        let (next, count) = redact_key_values(&current);
        current = next;
        redactions += count;
        let (next, count) = redact_bearer(&current);
        current = next;
        redactions += count;
        let (next, count) = redact_prefixed_tokens(&current);
        current = next;
        redactions += count;

        RedactionResult {
            text: current,
            redactions,
            truncated: false,
        }
    }

    /// Redact every string value and every value under a sensitive key in a
    /// JSON document. The document shape is preserved and depth is bounded.
    pub fn redact_json(&self, value: &Value) -> Value {
        self.redact_json_at(value, 0)
    }

    fn redact_json_at(&self, value: &Value, depth: usize) -> Value {
        if depth > MAX_JSON_DEPTH {
            return Value::String("[REDACTED_DEPTH_EXCEEDED]".to_owned());
        }
        match value {
            Value::String(text) => Value::String(self.redact(text).text),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| self.redact_json_at(item, depth + 1))
                    .collect(),
            ),
            Value::Object(object) => {
                let mut redacted = Map::new();
                for (key, item) in object {
                    if is_sensitive_key(key) {
                        redacted.insert(key.clone(), Value::String(REDACTED.to_owned()));
                    } else {
                        redacted.insert(key.clone(), self.redact_json_at(item, depth + 1));
                    }
                }
                Value::Object(redacted)
            }
            other => other.clone(),
        }
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let normalized = key.trim().to_ascii_lowercase();
    SENSITIVE_KEYS.contains(&normalized.as_str())
        || [
            "password",
            "passwd",
            "secret",
            "token",
            "private_key",
            "api_key",
            "apikey",
            "credential",
        ]
        .iter()
        .any(|needle| normalized.contains(needle))
}

fn redact_private_keys(text: &str) -> (String, usize) {
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    let mut redactions = 0usize;
    while let Some(begin) = find_private_key_begin(rest) {
        let Some(end_offset) = find_private_key_end(&rest[begin..]) else {
            output.push_str(&rest[..begin]);
            output.push_str(PRIVATE_KEY_MARKER);
            return (output, redactions + 1);
        };
        output.push_str(&rest[..begin]);
        output.push_str(PRIVATE_KEY_MARKER);
        rest = &rest[begin + end_offset..];
        redactions += 1;
    }
    output.push_str(rest);
    (output, redactions)
}

fn find_private_key_begin(text: &str) -> Option<usize> {
    let marker = "-----BEGIN ";
    let mut offset = 0usize;
    while let Some(found) = text[offset..].find(marker) {
        let index = offset + found;
        let line_end = text[index..]
            .find("-----\n")
            .or_else(|| text[index..].find("-----\r\n"))
            .map(|value| index + value + 5)
            .unwrap_or(text.len());
        if text[index..line_end].contains("PRIVATE KEY") {
            return Some(index);
        }
        offset = index + marker.len();
    }
    None
}

fn find_private_key_end(text: &str) -> Option<usize> {
    let marker = "-----END ";
    let mut offset = 0usize;
    while let Some(found) = text[offset..].find(marker) {
        let index = offset + found;
        let line_end = text[index..]
            .find("-----\n")
            .or_else(|| text[index..].find("-----\r\n"))
            .map(|value| index + value + 5)
            .unwrap_or(text.len());
        if text[index..line_end].contains("PRIVATE KEY") {
            return Some(line_end);
        }
        offset = index + marker.len();
    }
    None
}

fn redact_bearer(text: &str) -> (String, usize) {
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    let mut redactions = 0usize;
    loop {
        let Some((start, token_start)) = find_bearer(rest) else {
            output.push_str(rest);
            return (output, redactions);
        };
        let token_end = token_start
            + rest[token_start..]
                .find(|c: char| !is_token_char(c))
                .unwrap_or(rest.len() - token_start);
        output.push_str(&rest[..start]);
        output.push_str("Bearer ");
        output.push_str(REDACTED);
        rest = &rest[token_end..];
        redactions += 1;
    }
}

fn find_bearer(text: &str) -> Option<(usize, usize)> {
    let bytes = text.as_bytes();
    let needle = b"bearer";
    let mut index = 0usize;
    while index + needle.len() <= bytes.len() {
        let candidate = &bytes[index..index + needle.len()];
        if candidate.eq_ignore_ascii_case(needle) {
            let boundary_before = index == 0 || !is_key_char(bytes[index - 1] as char);
            let mut cursor = index + needle.len();
            if boundary_before && cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                    cursor += 1;
                }
                if cursor < bytes.len() && is_token_char(bytes[cursor] as char) {
                    return Some((index, cursor));
                }
            }
        }
        index += 1;
    }
    None
}

fn redact_key_values(text: &str) -> (String, usize) {
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    let mut redactions = 0usize;
    loop {
        let Some((start, key_end, value_start)) = find_sensitive_pair(rest) else {
            output.push_str(rest);
            return (output, redactions);
        };
        let value_end = find_value_end(rest, value_start);
        output.push_str(&rest[..value_start]);
        output.push_str(REDACTED);
        rest = &rest[value_end..];
        // `key_end` is retained for readability of the scanner contract.
        let _ = key_end;
        let _ = start;
        redactions += 1;
    }
}

/// Find a sensitive key followed by `=` or `:` and a non-empty value. Returns
/// the key start, key end, and the first byte of the value.
fn find_sensitive_pair(text: &str) -> Option<(usize, usize, usize)> {
    let bytes = text.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if !is_key_char(bytes[index] as char) {
            index += 1;
            continue;
        }
        let key_start = index;
        while index < bytes.len() && is_key_char(bytes[index] as char) {
            index += 1;
        }
        let key = &text[key_start..index];
        if !is_sensitive_key(key) {
            continue;
        }
        let mut cursor = index;
        while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if cursor >= bytes.len() || (bytes[cursor] != b'=' && bytes[cursor] != b':') {
            continue;
        }
        cursor += 1;
        while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if cursor >= bytes.len() {
            continue;
        }
        return Some((key_start, index, cursor));
    }
    None
}

fn find_value_end(text: &str, value_start: usize) -> usize {
    let bytes = text.as_bytes();
    let first = bytes[value_start];
    if value_start + 6 <= bytes.len()
        && bytes[value_start..value_start + 6].eq_ignore_ascii_case(b"bearer")
        && bytes
            .get(value_start + 6)
            .is_some_and(|byte| byte.is_ascii_whitespace())
    {
        let mut cursor = value_start + 6;
        while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        while cursor < bytes.len() && is_token_char(bytes[cursor] as char) {
            cursor += 1;
        }
        return cursor;
    }
    if first == b'"' || first == b'\'' {
        let quote = first;
        let mut cursor = value_start + 1;
        while cursor < bytes.len() {
            if bytes[cursor] == b'\\' {
                cursor = (cursor + 2).min(bytes.len());
                continue;
            }
            if bytes[cursor] == quote {
                return cursor + 1;
            }
            cursor += 1;
        }
        return bytes.len();
    }
    let mut cursor = value_start;
    while cursor < bytes.len() {
        let byte = bytes[cursor];
        if byte.is_ascii_whitespace()
            || matches!(
                byte,
                b',' | b';' | b'&' | b'}' | b']' | b'<' | b'>' | b'"' | b'\''
            )
        {
            break;
        }
        cursor += 1;
    }
    if cursor == value_start {
        value_start + 1
    } else {
        cursor
    }
}

fn redact_prefixed_tokens(text: &str) -> (String, usize) {
    let mut output = String::with_capacity(text.len());
    let mut redactions = 0usize;
    let bytes = text.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        let prefix = TOKEN_PREFIXES
            .iter()
            .find(|prefix| text[index..].starts_with(*prefix));
        let is_jwt = text[index..].starts_with("eyJ");
        if prefix.is_none() && !is_jwt {
            let character = text[index..]
                .chars()
                .next()
                .expect("index is inside the string");
            output.push(character);
            index += character.len_utf8();
            continue;
        }
        let boundary_before = index == 0 || !is_key_char(bytes[index - 1] as char);
        if !boundary_before {
            let character = text[index..]
                .chars()
                .next()
                .expect("index is inside the string");
            output.push(character);
            index += character.len_utf8();
            continue;
        }
        let mut end = index;
        while end < bytes.len() && is_token_char(bytes[end] as char) {
            end += 1;
        }
        let candidate = &text[index..end];
        let looks_secret = if is_jwt {
            candidate.matches('.').count() == 2 && candidate.len() >= 24
        } else {
            candidate.len() >= 16
        };
        if looks_secret {
            output.push_str(REDACTED);
            redactions += 1;
            index = end;
        } else {
            let character = text[index..]
                .chars()
                .next()
                .expect("index is inside the string");
            output.push(character);
            index += character.len_utf8();
        }
    }
    (output, redactions)
}

fn is_key_char(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_' || character == '-'
}

fn is_token_char(character: char) -> bool {
    character.is_ascii_alphanumeric()
        || matches!(character, '-' | '_' | '.' | '+' | '/' | '=' | '~')
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bearer_password_and_quoted_token_are_redacted() {
        let redactor = Redactor::new();
        let input = "Authorization: Bearer abc.def.ghi\npassword=hunter2\ntoken: \"quoted-secret\"\nclient_secret='single'";
        let result = redactor.redact(input);
        assert!(!result.text.contains("abc.def.ghi"));
        assert!(!result.text.contains("hunter2"));
        assert!(!result.text.contains("quoted-secret"));
        assert!(!result.text.contains("single"));
        assert!(result.text.contains("Authorization: [REDACTED]"));
        assert!(result.text.contains("password=[REDACTED]"));
        assert!(result.text.contains("token: [REDACTED]"));
        assert!(result.text.contains("client_secret=[REDACTED]"));
        assert_eq!(result.redactions, 4);
        assert!(!result.truncated);
    }

    #[test]
    fn private_key_block_is_replaced_whole() {
        let input = "before\n-----BEGIN PRIVATE KEY-----\nMIIabc\n-----END PRIVATE KEY-----\nafter";
        let result = Redactor::new().redact(input);
        assert_eq!(result.text, "before\n[REDACTED_PRIVATE_KEY]\nafter");
        assert!(!result.text.contains("MIIabc"));
        assert_eq!(result.redactions, 1);
    }

    #[test]
    fn unterminated_private_key_redacts_to_the_end() {
        let result = Redactor::new().redact("x -----BEGIN RSA PRIVATE KEY-----\nMIIabc");
        assert!(result.text.starts_with("x "));
        assert!(result.text.ends_with(PRIVATE_KEY_MARKER));
        assert!(!result.text.contains("MIIabc"));
    }

    #[test]
    fn prefixed_tokens_and_jwts_are_redacted() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.signaturepart";
        let input =
            format!("key sk-abcdefghijklmnop and github ghp_abcdefghijklmnopqrst and jwt {jwt}");
        let result = Redactor::new().redact(&input);
        assert!(!result.text.contains("sk-abcdefghijklmnop"));
        assert!(!result.text.contains("ghp_abcdefghijklmnopqrst"));
        assert!(!result.text.contains(jwt));
        assert_eq!(result.text.matches(REDACTED).count(), 3);
    }

    #[test]
    fn ordinary_text_is_unchanged() {
        let input = "host uptime 42s; memory 512MiB; job-123 succeeded";
        let result = Redactor::new().redact(input);
        assert_eq!(result.text, input);
        assert_eq!(result.redactions, 0);
        assert!(result.is_clean());
    }

    #[test]
    fn multibyte_text_does_not_panic_and_stays_valid() {
        let input = "héllo password=café ✓";
        let result = Redactor::new().redact(input);
        assert_eq!(result.text, "héllo password=[REDACTED] ✓");
    }

    #[test]
    fn oversized_input_is_replaced_wholesale() {
        let input = "a".repeat(MAX_REDACTION_BYTES + 1);
        let result = Redactor::new().redact(&input);
        assert_eq!(result.text, OVERSIZED_MARKER);
        assert!(result.truncated);
        assert_eq!(result.redactions, 1);
    }

    #[test]
    fn json_secrets_are_redacted_by_key_and_by_value() {
        let input = json!({
            "password": "hunter2",
            "nested": {
                "api_key": "sk-abcdefghijklmnop",
                "note": "token=abc123"
            },
            "items": ["Bearer abcdef", 42, true]
        });
        let output = Redactor::new().redact_json(&input);
        assert_eq!(output["password"], json!(REDACTED));
        assert_eq!(output["nested"]["api_key"], json!(REDACTED));
        assert_eq!(output["nested"]["note"], json!("token=[REDACTED]"));
        assert_eq!(output["items"][0], json!("Bearer [REDACTED]"));
        assert_eq!(output["items"][1], json!(42));
        assert_eq!(output["items"][2], json!(true));
    }

    #[test]
    fn deep_json_is_bounded() {
        let mut value = json!("leaf");
        for _ in 0..(MAX_JSON_DEPTH + 5) {
            value = json!({ "next": value });
        }
        let output = Redactor::new().redact_json(&value);
        let text = output.to_string();
        assert!(text.contains("REDACTED_DEPTH_EXCEEDED"));
    }

    #[test]
    fn keys_are_matched_case_insensitively_and_with_suffixes() {
        let input = json!({
            "PASSWORD": "a",
            "refresh_token": "b",
            "client_secret": "c",
            "private_key_value": "d",
            "ok": "visible"
        });
        let output = Redactor::new().redact_json(&input);
        assert_eq!(output["PASSWORD"], json!(REDACTED));
        assert_eq!(output["refresh_token"], json!(REDACTED));
        assert_eq!(output["client_secret"], json!(REDACTED));
        assert_eq!(output["private_key_value"], json!(REDACTED));
        assert_eq!(output["ok"], json!("visible"));
    }
}
