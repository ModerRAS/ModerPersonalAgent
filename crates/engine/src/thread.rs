//! Append-only thread transcript storage.
//!
//! A thread file contains a header record followed by message records. Only
//! newline-terminated records participate in reads. Recovery may remove an
//! incomplete tail or a malformed final complete line; corruption in the middle
//! of a thread is reported and never silently skipped.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::EngineError;

pub const THREAD_FORMAT_VERSION: u32 = 1;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadHeader {
    pub version: u32,
    pub thread_id: String,
    pub owner_agent_id: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageRole {
    User,
    Assistant,
    System,
    ToolResult,
}

impl MessageRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::System => "system",
            Self::ToolResult => "tool_result",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryStatus {
    Complete,
    Cancelled,
    Failed,
    Unknown,
}

/// Ordered content blocks stored in a message entry.
///
/// Large binary payloads are represented by `ArtifactRef`; raw base64 must not be
/// written into a transcript.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    Text {
        text: String,
    },
    Thinking {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signature: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        redacted: Option<bool>,
    },
    ToolCall {
        id: String,
        name: String,
        arguments: serde_json::Value,
    },
    ToolResult {
        tool_call_id: String,
        tool_name: String,
        content: Vec<ContentPart>,
        #[serde(default)]
        is_error: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<String>,
        /// Structured diagnostics from the tool gateway/backend (for example a
        /// Worker job id and verified artifact provenance). Persisted for
        /// operator/control-plane diagnosis and restart reconciliation; provider
        /// adapters do not send it as model text. Existing transcripts without
        /// this optional field decode as `None`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<serde_json::Value>,
    },
    Json {
        value: serde_json::Value,
    },
    ArtifactRef {
        artifact_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha256: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bytes: Option<u64>,
    },
}

impl ContentPart {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    pub fn text_content(&self) -> Option<&str> {
        match self {
            Self::Text { text } | Self::Thinking { text, .. } => Some(text),
            _ => None,
        }
    }
}

/// Opaque and usage state kept with an assistant entry so a later turn can
/// replay it to the same provider. This data never enters DB columns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct AssistantMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<personal_agent_pi_ai::Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_meta: Option<serde_json::Value>,
}

/// A complete transcript message. `seq` is monotonic within one thread file; the
/// parent pointer and run ownership preserve branches and provenance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MessageEntry {
    pub id: String,
    pub parent_id: Option<String>,
    pub seq: u64,
    pub timestamp: i64,
    pub run_id: Option<String>,
    pub role: MessageRole,
    pub message_type: String,
    pub source_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_id: Option<String>,
    pub status: EntryStatus,
    pub content: Vec<ContentPart>,
    /// Present for assistant turns; omitted from old/simple entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<AssistantMetadata>,
}

impl MessageEntry {
    /// Build an entry whose identity and sequence are assigned by the caller/engine.
    pub fn new(
        id: impl Into<String>,
        parent_id: Option<String>,
        seq: u64,
        run_id: Option<String>,
        role: MessageRole,
        message_type: impl Into<String>,
        content: Vec<ContentPart>,
    ) -> Self {
        Self {
            id: id.into(),
            parent_id,
            seq,
            timestamp: now_ms(),
            run_id,
            role,
            message_type: message_type.into(),
            source_type: "api".to_string(),
            source_id: None,
            status: EntryStatus::Complete,
            content,
            metadata: None,
        }
    }

    pub fn plain_text(&self) -> String {
        self.content
            .iter()
            .filter_map(ContentPart::text_content)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum ThreadRecord {
    Header(ThreadHeader),
    Message(MessageEntry),
}

impl ThreadRecord {
    pub fn header(&self) -> Option<&ThreadHeader> {
        match self {
            Self::Header(h) => Some(h),
            Self::Message(_) => None,
        }
    }

    pub fn message(&self) -> Option<&MessageEntry> {
        match self {
            Self::Header(_) => None,
            Self::Message(m) => Some(m),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub truncated_bytes: u64,
    pub removed_last_line: bool,
    pub committed_messages: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendedLine {
    pub base_offset: u64,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone)]
pub struct ThreadLog {
    path: PathBuf,
    thread_id: String,
}

impl ThreadLog {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    /// Create a thread file exclusively, write and fsync its header, then fsync
    /// its parent directory where the platform supports directory handles.
    pub fn create(path: impl AsRef<Path>, header: &ThreadHeader) -> Result<Self, EngineError> {
        if header.version != THREAD_FORMAT_VERSION {
            return Err(EngineError::Integrity(format!(
                "unsupported thread format version {}",
                header.version
            )));
        }
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let record = ThreadRecord::Header(header.clone());
        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.write_all(&line)?;
        file.sync_all()?;
        sync_parent(&path)?;
        Ok(Self {
            path,
            thread_id: header.thread_id.clone(),
        })
    }

    /// Open an existing thread and repair its incomplete/malformed tail.
    pub fn open_and_recover(
        path: impl AsRef<Path>,
        thread_id: &str,
    ) -> Result<(Self, RecoveryReport), EngineError> {
        let log = Self {
            path: path.as_ref().to_path_buf(),
            thread_id: thread_id.to_string(),
        };
        let report = log.recover()?;
        Ok((log, report))
    }

    /// Open without repairing. Read paths can use this; an incomplete tail is
    /// ignored and never becomes a message.
    pub fn attach(path: impl AsRef<Path>, thread_id: &str) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            thread_id: thread_id.to_string(),
        }
    }

    pub fn recover(&self) -> Result<RecoveryReport, EngineError> {
        let bytes = fs::read(&self.path).map_err(|e| {
            EngineError::Integrity(format!("{}: cannot read thread: {e}", self.path.display()))
        })?;
        let mut records = Vec::new();
        let mut line_start = 0usize;
        let mut scan = 0usize;
        let mut truncate_to: Option<usize> = None;
        let mut removed_last_line = false;
        while let Some(rel) = bytes[scan..].iter().position(|b| *b == b'\n') {
            let end = scan + rel;
            let line = &bytes[line_start..end];
            match serde_json::from_slice::<ThreadRecord>(line) {
                Ok(record) => {
                    records.push(record);
                    line_start = end + 1;
                    scan = line_start;
                }
                Err(error) => {
                    let line_end = end + 1;
                    let is_last_complete = line_end == bytes.len();
                    if is_last_complete {
                        truncate_to = Some(line_start);
                        removed_last_line = true;
                        break;
                    }
                    return Err(EngineError::Integrity(format!(
                        "{}: malformed non-tail line at byte offset {line_start}: {error}",
                        self.path.display()
                    )));
                }
            }
        }
        let complete_end = line_start;
        if truncate_to.is_none() && complete_end < bytes.len() {
            truncate_to = Some(complete_end);
        }
        validate_records(&self.path, &self.thread_id, &records)?;
        let truncated_bytes = truncate_to
            .map(|end| (bytes.len() - end) as u64)
            .unwrap_or(0);
        if let Some(end) = truncate_to {
            let file = OpenOptions::new().write(true).open(&self.path)?;
            file.set_len(end as u64)?;
            file.sync_all()?;
        }
        let committed_messages = records.iter().filter(|r| r.message().is_some()).count();
        Ok(RecoveryReport {
            truncated_bytes,
            removed_last_line,
            committed_messages,
        })
    }

    /// Read only newline-terminated records; trailing bytes are ignored.
    pub fn read_committed(&self) -> Result<Vec<ThreadRecord>, EngineError> {
        let mut file = File::open(&self.path).map_err(|e| {
            EngineError::Integrity(format!("{}: cannot open thread: {e}", self.path.display()))
        })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let complete_end = bytes
            .iter()
            .rposition(|b| *b == b'\n')
            .map(|i| i + 1)
            .unwrap_or(0);
        let mut records = Vec::new();
        for (index, raw) in bytes[..complete_end]
            .split(|b| *b == b'\n')
            .filter(|s| !s.is_empty())
            .enumerate()
        {
            let record = serde_json::from_slice::<ThreadRecord>(raw).map_err(|e| {
                EngineError::Integrity(format!(
                    "{}: invalid complete record {index}: {e}",
                    self.path.display()
                ))
            })?;
            records.push(record);
        }
        validate_records(&self.path, &self.thread_id, &records)?;
        Ok(records)
    }

    /// Stream every committed message record in file order without retaining
    /// the whole transcript (or all messages) in memory.
    ///
    /// Only newline-terminated records participate: bytes after the last
    /// newline are an incomplete tail and are ignored without parsing. Empty
    /// complete lines are skipped, exactly like [`ThreadLog::read_committed`].
    /// Validation mirrors `read_committed`/`validate_records`: the first record
    /// must be a valid header for this thread, message `seq` values must be
    /// contiguous from 1, and entry ids must be unique. A malformed complete
    /// record anywhere in the committed prefix is an integrity error. The
    /// visitor sees only valid messages; each message is dropped after the
    /// callback returns. (Bookkeeping kept across records is the header/seq
    /// counter plus the set of message ids, not message bodies.)
    pub fn scan_committed_messages<F>(&self, mut visit: F) -> Result<(), EngineError>
    where
        F: FnMut(MessageEntry) -> Result<(), EngineError>,
    {
        let file = File::open(&self.path).map_err(|e| {
            EngineError::Integrity(format!("{}: cannot open thread: {e}", self.path.display()))
        })?;
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        let mut record_index = 0usize;
        let mut header_seen = false;
        let mut expected_seq = 1u64;
        let mut ids: HashSet<String> = HashSet::new();
        loop {
            line.clear();
            let read = reader.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            if line.last() != Some(&b'\n') {
                // Incomplete trailing record: never committed, never parsed.
                break;
            }
            let raw = &line[..line.len() - 1];
            if raw.is_empty() {
                continue;
            }
            let record = serde_json::from_slice::<ThreadRecord>(raw).map_err(|e| {
                EngineError::Integrity(format!(
                    "{}: invalid complete record {record_index}: {e}",
                    self.path.display()
                ))
            })?;
            record_index += 1;
            if !header_seen {
                let header = match record {
                    ThreadRecord::Header(header) => header,
                    ThreadRecord::Message(_) => {
                        return Err(EngineError::integrity(&self.path, "missing header record"));
                    }
                };
                if header.version != THREAD_FORMAT_VERSION {
                    return Err(EngineError::integrity(
                        &self.path,
                        format!("unsupported version {}", header.version),
                    ));
                }
                if header.thread_id != self.thread_id {
                    return Err(EngineError::integrity(
                        &self.path,
                        "header thread_id mismatch",
                    ));
                }
                header_seen = true;
                continue;
            }
            let message = match record {
                ThreadRecord::Message(message) => message,
                ThreadRecord::Header(_) => {
                    return Err(EngineError::integrity(&self.path, "second header record"));
                }
            };
            if message.seq != expected_seq {
                return Err(EngineError::integrity(
                    &self.path,
                    format!("message seq {} does not follow {expected_seq}", message.seq),
                ));
            }
            if !ids.insert(message.id.clone()) {
                return Err(EngineError::integrity(
                    &self.path,
                    format!("duplicate entry id {}", message.id),
                ));
            }
            expected_seq += 1;
            visit(message)?;
        }
        if !header_seen {
            return Err(EngineError::integrity(&self.path, "missing header record"));
        }
        Ok(())
    }

    /// Append one message line and fsync it. The caller must serialize appends
    /// for this thread and persist an intent first when durability across a
    /// crash between append and database commit is required.
    pub fn append_message(&self, entry: &MessageEntry) -> Result<AppendedLine, EngineError> {
        let records = self.read_committed()?;
        let header = records
            .first()
            .and_then(ThreadRecord::header)
            .ok_or_else(|| EngineError::integrity(&self.path, "missing header"))?;
        if header.thread_id != self.thread_id {
            return Err(EngineError::integrity(&self.path, "thread id mismatch"));
        }
        let last = records.iter().rev().find_map(ThreadRecord::message);
        let expected_seq = last.map(|m| m.seq + 1).unwrap_or(1);
        if entry.seq != expected_seq {
            return Err(EngineError::Conflict(format!(
                "append seq {} does not follow expected {expected_seq}",
                entry.seq
            )));
        }
        if records
            .iter()
            .any(|r| r.message().is_some_and(|m| m.id == entry.id))
        {
            return Err(EngineError::Conflict(format!(
                "entry {} already exists",
                entry.id
            )));
        }
        let base_offset = fs::metadata(&self.path)?.len();
        let line = encode_line(entry)?;
        let mut file = OpenOptions::new().append(true).open(&self.path)?;
        file.write_all(&line)?;
        file.sync_all()?;
        Ok(AppendedLine {
            base_offset,
            bytes: line.len() as u64,
            sha256: sha256_hex(&line),
        })
    }

    pub fn bytes(&self) -> Result<Vec<u8>, EngineError> {
        Ok(fs::read(&self.path)?)
    }

    /// Truncate an uncommitted tail after an intent is proven not appended.
    pub fn truncate_to(&self, offset: u64) -> Result<(), EngineError> {
        let file = OpenOptions::new().write(true).open(&self.path)?;
        file.set_len(offset)?;
        file.sync_all()?;
        Ok(())
    }
}

pub fn encode_line(entry: &MessageEntry) -> Result<Vec<u8>, EngineError> {
    let record = ThreadRecord::Message(entry.clone());
    let mut line = serde_json::to_vec(&record)?;
    line.push(b'\n');
    Ok(line)
}

fn validate_records(
    path: &Path,
    thread_id: &str,
    records: &[ThreadRecord],
) -> Result<(), EngineError> {
    let header = match records.first() {
        Some(ThreadRecord::Header(header)) => header,
        _ => return Err(EngineError::integrity(path, "missing header record")),
    };
    if header.version != THREAD_FORMAT_VERSION {
        return Err(EngineError::integrity(
            path,
            format!("unsupported version {}", header.version),
        ));
    }
    if header.thread_id != thread_id {
        return Err(EngineError::integrity(path, "header thread_id mismatch"));
    }
    let mut ids = HashSet::new();
    for (index, record) in records[1..].iter().enumerate() {
        let expected_seq = index as u64 + 1;
        let message = match record {
            ThreadRecord::Message(message) => message,
            ThreadRecord::Header(_) => {
                return Err(EngineError::integrity(path, "second header record"));
            }
        };
        if message.seq != expected_seq {
            return Err(EngineError::integrity(
                path,
                format!("message seq {} does not follow {expected_seq}", message.seq),
            ));
        }
        if !ids.insert(message.id.as_str()) {
            return Err(EngineError::integrity(
                path,
                format!("duplicate entry id {}", message.id),
            ));
        }
    }
    Ok(())
}

fn sync_parent(path: &Path) -> Result<(), EngineError> {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            File::open(parent)?.sync_all()?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_log() -> (tempfile::TempDir, ThreadLog, ThreadHeader) {
        let dir = tempfile::tempdir().unwrap();
        let header = ThreadHeader {
            version: 1,
            thread_id: "t1".into(),
            owner_agent_id: "a1".into(),
            created_at: 1,
        };
        let path = dir.path().join("t1.jsonl");
        let log = ThreadLog::create(&path, &header).unwrap();
        (dir, log, header)
    }

    fn message(seq: u64) -> MessageEntry {
        MessageEntry::new(
            format!("m{seq}"),
            if seq == 1 {
                None
            } else {
                Some(format!("m{}", seq - 1))
            },
            seq,
            None,
            MessageRole::User,
            "user",
            vec![ContentPart::text(format!("hello {seq}"))],
        )
    }

    #[test]
    fn append_read_and_half_tail_recovery() {
        let (_dir, log, _) = temp_log();
        let line = log.append_message(&message(1)).unwrap();
        assert!(line.bytes > 0);
        let mut file = OpenOptions::new().append(true).open(log.path()).unwrap();
        file.write_all(b"{\"type\":\"message\",\"id\":").unwrap();
        file.sync_all().unwrap();
        let read = log.read_committed().unwrap();
        assert_eq!(read.len(), 2);
        let opened = ThreadLog::attach(log.path(), "t1");
        let report = opened.recover().unwrap();
        assert!(report.truncated_bytes > 0);
        assert_eq!(report.committed_messages, 1);
        // Recovery is idempotent and a second append continues with seq 2.
        let report = opened.recover().unwrap();
        assert_eq!(report.truncated_bytes, 0);
        opened.append_message(&message(2)).unwrap();
        assert_eq!(opened.read_committed().unwrap().len(), 3);
    }

    #[test]
    fn malformed_final_line_is_truncated_but_middle_corruption_is_reported() {
        let (_dir, log, _) = temp_log();
        log.append_message(&message(1)).unwrap();
        let mut raw = fs::read(log.path()).unwrap();
        raw.extend_from_slice(b"not json\n");
        fs::write(log.path(), raw).unwrap();
        let report = log.recover().unwrap();
        assert!(report.removed_last_line);
        assert_eq!(report.committed_messages, 1);
        let raw = fs::read(log.path()).unwrap();
        let mut fields: Vec<&[u8]> = raw.split(|b| *b == b'\n').collect();
        fields[1] = b"broken middle";
        let broken = fields.join(&b'\n');
        fs::write(log.path(), broken).unwrap();
        let err = log.read_committed().unwrap_err();
        assert!(matches!(err, EngineError::Integrity(_)));
    }

    #[test]
    fn complete_line_without_newline_is_not_committed() {
        let (_dir, log, _) = temp_log();
        let mut raw = fs::read(log.path()).unwrap();
        let entry = message(1);
        let mut line = encode_line(&entry).unwrap();
        assert_eq!(line.pop(), Some(b'\n'));
        raw.extend_from_slice(&line);
        fs::write(log.path(), raw).unwrap();
        assert_eq!(log.read_committed().unwrap().len(), 1);
        let report = log.recover().unwrap();
        assert_eq!(report.committed_messages, 0);
        log.append_message(&entry).unwrap();
    }

    #[test]
    fn duplicate_id_and_wrong_seq_are_rejected() {
        let (_dir, log, _) = temp_log();
        log.append_message(&message(1)).unwrap();
        assert!(matches!(
            log.append_message(&message(1)),
            Err(EngineError::Conflict(_))
        ));
        let mut bad = message(3);
        bad.id = "m3".into();
        assert!(matches!(
            log.append_message(&bad),
            Err(EngineError::Conflict(_))
        ));
    }

    #[test]
    fn tool_result_details_are_optional_on_disk_and_round_trip() {
        let legacy_json = serde_json::json!({
            "type": "tool_result",
            "tool_call_id": "call-1",
            "tool_name": "echo",
            "content": [{"type": "text", "text": "ok"}],
            "is_error": false,
            "outcome": "succeeded"
        });
        let legacy: ContentPart = serde_json::from_value(legacy_json.clone()).unwrap();
        assert_eq!(
            legacy,
            ContentPart::ToolResult {
                tool_call_id: "call-1".into(),
                tool_name: "echo".into(),
                content: vec![ContentPart::text("ok")],
                is_error: false,
                outcome: Some("succeeded".into()),
                details: None,
            }
        );
        // Existing JSONL without details decodes as None and a new None writes
        // exactly the old shape (no null placeholder field).
        assert_eq!(serde_json::to_value(&legacy).unwrap(), legacy_json);

        let diagnostics = serde_json::json!({
            "worker_id": "worker-a",
            "job_id": "engine-worker-123",
            "artifact": {"artifact_id": "artifact-1", "sha256_hex": "ab"},
            "cancel_requested": false
        });
        let with_details = ContentPart::ToolResult {
            tool_call_id: "call-2".into(),
            tool_name: "echo".into(),
            content: vec![ContentPart::text("ok")],
            is_error: false,
            outcome: Some("succeeded".into()),
            details: Some(diagnostics.clone()),
        };
        let encoded = serde_json::to_value(&with_details).unwrap();
        assert_eq!(encoded["details"], diagnostics);
        assert_eq!(
            serde_json::from_value::<ContentPart>(encoded).unwrap(),
            with_details
        );
    }
}
