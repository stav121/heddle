//! Secrets and the process-wide redactor.
//!
//! Every resolved secret value is registered here before an operator can see
//! it. Text leaving Heddle (node logs, outputs, error messages, and with the
//! logging set-up in the `heddle` crate every log line) passes through
//! [`redact`], which replaces each registered value with `***`.

use std::borrow::Cow;
use std::fmt;
use std::sync::RwLock;

use serde_json::Value;

/// What a secret is replaced with.
pub const MASK: &str = "***";

/// Values shorter than this are not registered: masking every `a` or `1` in
/// every log line would destroy the logs and protect nothing.
pub const MIN_SECRET_LEN: usize = 4;

static SECRETS: RwLock<Vec<String>> = RwLock::new(Vec::new());

/// Register `value` so [`redact`] masks it from now on. Returns whether it was
/// registered (it is not when shorter than [`MIN_SECRET_LEN`]).
pub fn register(value: &str) -> bool {
    if value.len() < MIN_SECRET_LEN {
        return false;
    }
    let mut secrets = SECRETS.write().unwrap_or_else(|e| e.into_inner());
    if !secrets.iter().any(|s| s == value) {
        secrets.push(value.to_string());
        // Longest first, so a secret that contains another is masked whole.
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
    }
    true
}

/// `text` with every registered secret replaced by [`MASK`].
pub fn redact(text: &str) -> Cow<'_, str> {
    let secrets = SECRETS.read().unwrap_or_else(|e| e.into_inner());
    if !secrets.iter().any(|s| text.contains(s.as_str())) {
        return Cow::Borrowed(text);
    }
    let mut out = text.to_string();
    for s in secrets.iter() {
        if out.contains(s.as_str()) {
            out = out.replace(s.as_str(), MASK);
        }
    }
    Cow::Owned(out)
}

/// Redact every string inside `value`, keys included.
pub fn redact_json(value: Value) -> Value {
    match value {
        Value::String(s) => Value::String(redact(&s).into_owned()),
        Value::Array(items) => Value::Array(items.into_iter().map(redact_json).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| (redact(&k).into_owned(), redact_json(v)))
                .collect(),
        ),
        other => other,
    }
}

/// A secret value. `Debug` and `Display` print [`MASK`]; the value is only
/// reachable through [`Secret::expose`]. Creating one registers the value with
/// the redactor.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wrap and register `value`.
    pub fn new(value: impl Into<String>) -> Self {
        let value = value.into();
        register(&value);
        Secret(value)
    }

    /// The value. Never log it, put it in an error or publish it as an output.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(MASK)
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(MASK)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn registered_values_are_masked_everywhere() {
        let s = Secret::new("hunter2-redact-test");
        assert_eq!(format!("{s} {s:?}"), "*** ***");
        assert_eq!(
            redact("login with hunter2-redact-test failed"),
            "login with *** failed"
        );
        assert_eq!(
            redact_json(json!({"a": ["x hunter2-redact-test"], "hunter2-redact-test": 1})),
            json!({"a": ["x ***"], "***": 1})
        );
        assert!(matches!(redact("nothing here"), Cow::Borrowed(_)));
    }

    #[test]
    fn longer_secrets_win_over_their_substrings() {
        register("abcd-overlap");
        register("abcd-overlap-and-more");
        assert_eq!(redact("x abcd-overlap-and-more y"), "x *** y");
    }

    #[test]
    fn short_values_are_not_registered() {
        assert!(!register("ab"));
        assert_eq!(redact("ab"), "ab");
    }
}
