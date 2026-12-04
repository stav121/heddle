//! The log writer: every formatted log line passes through the redactor
//! before it is written, so a secret that ends up in a log message (an error
//! from a driver that quotes its connection URL, say) prints as `***`.

use std::io::{self, Write};

use tracing_subscriber::fmt::MakeWriter;

/// Wraps a [`MakeWriter`] so each event is redacted before it is written.
pub(crate) struct Redacting<M>(pub(crate) M);

impl<'a, M: MakeWriter<'a>> MakeWriter<'a> for Redacting<M> {
    type Writer = RedactingLine<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingLine {
            inner: self.0.make_writer(),
            buf: Vec::new(),
        }
    }
}

/// Collects one event and writes it, redacted, when dropped. The formatter
/// asks for one writer per event, so a secret is never split across writes.
pub(crate) struct RedactingLine<W: Write> {
    inner: W,
    buf: Vec<u8>,
}

impl<W: Write> Write for RedactingLine<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<W: Write> Drop for RedactingLine<W> {
    fn drop(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let text = String::from_utf8_lossy(&self.buf);
        let masked = heddle_sdk::redact::redact(&text);
        // A log line that cannot be written has nowhere to be reported.
        let _ = self.inner.write_all(masked.as_bytes());
        let _ = self.inner.flush();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl Write for Capture {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn secrets_in_log_lines_are_masked() {
        heddle_sdk::redact::register("pw-logging-test-4242");
        let capture = Capture::default();
        let sink = capture.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(Redacting(move || sink.clone()))
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(
                url = "postgres://u:pw-logging-test-4242@db/x",
                "connect failed with pw-logging-test-4242"
            );
            tracing::info!("nothing secret");
        });
        let out = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        assert!(!out.contains("pw-logging-test-4242"), "{out}");
        assert_eq!(out.matches("***").count(), 2, "{out}");
        assert!(out.contains("nothing secret"), "{out}");
    }
}
