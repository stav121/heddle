//! The error type operators return.

/// Why an operator failed. The variant decides whether the runtime retries the
/// attempt, so choosing it is part of writing a well-behaved operator.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum OperatorError {
    /// Worth retrying: a timeout, a dropped connection, a deadlock, a 503.
    #[error("{0}")]
    Transient(String),
    /// Not worth retrying: bad SQL, a constraint violation, a 400, a missing
    /// column.
    #[error("{0}")]
    Permanent(String),
    /// The node is misconfigured: invalid params, an unknown operator kind, a
    /// missing connection. Not retried.
    #[error("{0}")]
    Config(String),
    /// Cancellation was observed and honoured.
    #[error("cancelled")]
    Cancelled,
}

impl OperatorError {
    /// A retryable failure.
    pub fn transient(e: impl std::fmt::Display) -> Self {
        OperatorError::Transient(e.to_string())
    }

    /// A failure that retrying cannot fix.
    pub fn permanent(e: impl std::fmt::Display) -> Self {
        OperatorError::Permanent(e.to_string())
    }

    /// A configuration error.
    pub fn config(e: impl std::fmt::Display) -> Self {
        OperatorError::Config(e.to_string())
    }

    /// The same error with registered secrets masked in its message.
    pub fn redacted(self) -> Self {
        let mask = |m: String| crate::redact::redact(&m).into_owned();
        match self {
            OperatorError::Transient(m) => OperatorError::Transient(mask(m)),
            OperatorError::Permanent(m) => OperatorError::Permanent(mask(m)),
            OperatorError::Config(m) => OperatorError::Config(mask(m)),
            other => other,
        }
    }

    /// Whether the runtime may retry the attempt that produced this error.
    pub fn is_retryable(&self) -> bool {
        matches!(self, OperatorError::Transient(_))
    }
}

/// I/O errors are transient: the usual causes (a busy resource, a broken pipe,
/// an interrupted call) can go away on their own. An operator that knows better
/// maps the error itself.
impl From<std::io::Error> for OperatorError {
    fn from(e: std::io::Error) -> Self {
        OperatorError::Transient(e.to_string())
    }
}

/// A value that cannot be serialized or deserialized will not change on retry.
impl From<serde_json::Error> for OperatorError {
    fn from(e: serde_json::Error) -> Self {
        OperatorError::Permanent(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_transient_is_retryable() {
        assert!(OperatorError::transient("x").is_retryable());
        assert!(!OperatorError::permanent("x").is_retryable());
        assert!(!OperatorError::config("x").is_retryable());
        assert!(!OperatorError::Cancelled.is_retryable());
    }

    #[test]
    fn conversions_classify() {
        let io = std::io::Error::new(std::io::ErrorKind::TimedOut, "slow");
        assert!(matches!(OperatorError::from(io), OperatorError::Transient(m) if m == "slow"));
        let json = serde_json::from_str::<u8>("x").unwrap_err();
        assert!(matches!(
            OperatorError::from(json),
            OperatorError::Permanent(_)
        ));
    }

    #[test]
    fn display_is_the_message() {
        assert_eq!(OperatorError::permanent("bad sql").to_string(), "bad sql");
        assert_eq!(OperatorError::Cancelled.to_string(), "cancelled");
    }
}
