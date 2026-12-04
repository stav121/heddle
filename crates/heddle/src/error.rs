//! The error type of a Heddle program's `main`.

use std::fmt;

/// An error that ends a Heddle program. Any `std::error::Error` converts into
/// it with `?`, so `main` can propagate start-up failures from the user's own
/// code (a database pool, an environment variable) as well as from Heddle.
pub struct Error {
    inner: Box<dyn std::error::Error + Send + Sync + 'static>,
    exit_code: i32,
}

/// `Result` with [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// A command-line usage error; the process exits with code 2.
    pub fn usage(message: impl Into<String>) -> Self {
        Error {
            inner: message.into().into(),
            exit_code: 2,
        }
    }

    /// A failure with a message and an exit code, for commands whose own
    /// output already explains the details.
    pub fn failed(message: impl Into<String>, exit_code: i32) -> Self {
        Error {
            inner: message.into().into(),
            exit_code,
        }
    }

    /// The exit code the process should end with: 2 for usage errors, 1 for
    /// everything else.
    pub fn exit_code(&self) -> i32 {
        self.exit_code
    }
}

impl<E> From<E> for Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn from(e: E) -> Self {
        Error {
            inner: Box::new(e),
            exit_code: 1,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)?;
        let mut source = self.inner.source();
        while let Some(s) = source {
            write!(f, ": {s}")?;
            source = s.source();
        }
        Ok(())
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("message", &self.to_string())
            .field("exit_code", &self.exit_code)
            .finish()
    }
}
