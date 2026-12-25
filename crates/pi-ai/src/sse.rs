//! Incremental Server-Sent Events decoder (WHATWG event-stream framing).
//!
//! The decoder works on raw bytes so multi-byte UTF-8 sequences and CRLF pairs
//! may be split across arbitrary transport chunks. Lines are decoded only once
//! complete, comments and unknown fields are ignored, repeated data fields are
//! joined with newlines, and an event is dispatched on the next blank line.
//! An unterminated trailing line or frame at EOF is discarded.

use std::fmt;

/// One dispatched SSE frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// Optional event type from an "event:" field.
    pub event: Option<String>,
    /// Data payload joined from one or more "data:" fields.
    pub data: String,
}

/// SSE framing errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SseError {
    #[error("SSE stream contained invalid UTF-8: {0}")]
    InvalidUtf8(String),
}

/// Streaming SSE decoder.
#[derive(Debug, Default)]
pub struct SseDecoder {
    line: Vec<u8>,
    data_lines: Vec<String>,
    event_type: Option<String>,
    skip_lf: bool,
    first_line: bool,
}

impl SseDecoder {
    /// Create a decoder positioned at the start of an event stream.
    pub fn new() -> Self {
        Self {
            line: Vec::new(),
            data_lines: Vec::new(),
            event_type: None,
            skip_lf: false,
            first_line: true,
        }
    }

    /// Feed raw transport bytes and return every frame completed by them.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseError> {
        let mut out = Vec::new();
        for &byte in chunk {
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\r' => {
                    self.finish_line(&mut out)?;
                    self.skip_lf = true;
                }
                b'\n' => {
                    self.finish_line(&mut out)?;
                }
                _ => self.line.push(byte),
            }
        }
        Ok(out)
    }

    /// Signal end of input. Per the SSE specification, incomplete lines and
    /// frames that never reached a terminating blank line are discarded.
    pub fn finish(&mut self) {
        self.line.clear();
        self.data_lines.clear();
        self.event_type = None;
        self.skip_lf = false;
    }

    fn finish_line(&mut self, out: &mut Vec<SseEvent>) -> Result<(), SseError> {
        let mut bytes = std::mem::take(&mut self.line);
        if self.first_line {
            self.first_line = false;
            if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
                bytes.drain(..3);
            }
        }
        if bytes.is_empty() {
            self.dispatch(out);
            return Ok(());
        }
        let line =
            std::str::from_utf8(&bytes).map_err(|err| SseError::InvalidUtf8(err.to_string()))?;
        if line.starts_with(':') {
            return Ok(());
        }
        let (field, value) = match line.find(':') {
            Some(position) => (&line[..position], &line[position + 1..]),
            None => (line, ""),
        };
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "data" => self.data_lines.push(value.to_owned()),
            "event" => self.event_type = Some(value.to_owned()),
            _ => {}
        }
        Ok(())
    }

    fn dispatch(&mut self, out: &mut Vec<SseEvent>) {
        if self.data_lines.is_empty() {
            self.event_type = None;
            return;
        }
        let data = std::mem::take(&mut self.data_lines).join("\n");
        let event = self.event_type.take();
        out.push(SseEvent { event, data });
    }
}

impl fmt::Display for SseEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.event {
            Some(event) => write!(f, "event {event}: {} bytes", self.data.len()),
            None => write!(f, "event: {} bytes", self.data.len()),
        }
    }
}
