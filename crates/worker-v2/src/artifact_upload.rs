//! In-memory receiver for ordered, bounded, SHA-256-verified artifact uploads.
//!
//! The receiver accepts exactly the chunks that continue the already received
//! prefix (`offset == next_offset`). Gaps, reordered chunks, duplicate/overlapping
//! chunks, empty chunks, chunks over the per-chunk limit, uploads over the
//! declared total / configured limit, and too many simultaneous uploads are
//! rejected without mutating the active upload.
//!
//! `finish` is terminal: only a complete upload whose accumulated SHA-256 equals
//! the digest declared in `ArtifactUploadBegin` is published as an
//! `pb::ArtifactRef`. Any `finish` failure (incomplete, digest mismatch) and
//! every `abort` discard the temporary bytes. This is a memory implementation:
//! it performs no network I/O and writes nothing to disk.

use std::collections::HashMap;

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::pb;

/// Default upper bound for one artifact.
pub const DEFAULT_MAX_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;
/// Default upper bound for a single chunk.
pub const DEFAULT_MAX_CHUNK_BYTES: usize = 1024 * 1024;
/// Default upper bound for simultaneously active uploads.
pub const DEFAULT_MAX_INFLIGHT_UPLOADS: usize = 8;

/// Resource limits applied by an `ArtifactUploadStore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtifactLimits {
    /// Maximum declared (and therefore accepted) artifact size.
    pub max_artifact_bytes: u64,
    /// Maximum size of one chunk's `data`.
    pub max_chunk_bytes: usize,
    /// Maximum number of uploads that have begun but not finished/aborted.
    pub max_inflight_uploads: usize,
}

impl Default for ArtifactLimits {
    fn default() -> Self {
        Self {
            max_artifact_bytes: DEFAULT_MAX_ARTIFACT_BYTES,
            max_chunk_bytes: DEFAULT_MAX_CHUNK_BYTES,
            max_inflight_uploads: DEFAULT_MAX_INFLIGHT_UPLOADS,
        }
    }
}

/// Upload validation / protocol errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ArtifactError {
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    #[error("upload {0:?} is already active")]
    DuplicateUpload(String),
    #[error("upload {0:?} is unknown or already closed")]
    UnknownUpload(String),
    #[error("artifact {0:?} already exists")]
    DuplicateArtifact(String),
    #[error("too many uploads in flight (limit {limit})")]
    TooManyUploads { limit: usize },
    #[error("declared artifact size {declared} exceeds the limit {limit}")]
    ArtifactTooLarge { declared: u64, limit: u64 },
    #[error("chunk of {size} bytes exceeds the limit {limit}")]
    ChunkTooLarge { size: usize, limit: usize },
    #[error("empty chunks are not allowed")]
    EmptyChunk,
    #[error("invalid sha256 hex digest: {0}")]
    InvalidDigest(&'static str),
    #[error("chunk offset {got} skips ahead of expected offset {expected}")]
    ChunkGap { expected: u64, got: u64 },
    #[error(
        "chunk offset {got} duplicates or overlaps already received bytes (next offset {expected})"
    )]
    DuplicateChunk { expected: u64, got: u64 },
    #[error(
        "chunk would extend the artifact to {attempted} bytes beyond declared size {declared}"
    )]
    ExceedsDeclaredSize { declared: u64, attempted: u64 },
    #[error("upload is incomplete: expected {expected} bytes, received {received}")]
    Incomplete { expected: u64, received: u64 },
    #[error("sha256 mismatch: expected {expected}, actual {actual}")]
    DigestMismatch { expected: String, actual: String },
    #[error("artifact size mismatch: expected {expected}, actual {actual}")]
    SizeMismatch { expected: u64, actual: u64 },
}

impl ArtifactLimits {
    fn validate(&self) -> Result<(), ArtifactError> {
        if self.max_artifact_bytes == 0 {
            return Err(ArtifactError::InvalidArgument(
                "max_artifact_bytes must be greater than zero",
            ));
        }
        if self.max_chunk_bytes == 0 {
            return Err(ArtifactError::InvalidArgument(
                "max_chunk_bytes must be greater than zero",
            ));
        }
        if self.max_inflight_uploads == 0 {
            return Err(ArtifactError::InvalidArgument(
                "max_inflight_uploads must be greater than zero",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ActiveUpload {
    begin: pb::ArtifactUploadBegin,
    hasher: Sha256,
    next_offset: u64,
    data: Vec<u8>,
}

/// A completed artifact held in memory by the store.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredArtifact {
    pub reference: pb::ArtifactRef,
    /// The exact bytes whose SHA-256 is in `reference` (memory only).
    pub bytes: Vec<u8>,
    pub upload_id: String,
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
    pub worker_id: String,
    pub content_type: String,
}

/// In-memory artifact upload receiver. Deterministic, no I/O.
#[derive(Debug)]
pub struct ArtifactUploadStore {
    limits: ArtifactLimits,
    active: HashMap<String, ActiveUpload>,
    finalized: HashMap<String, StoredArtifact>,
}

impl ArtifactUploadStore {
    /// Create a store after validating that all limits are usable.
    pub fn new(limits: ArtifactLimits) -> Result<Self, ArtifactError> {
        limits.validate()?;
        Ok(Self {
            limits,
            active: HashMap::new(),
            finalized: HashMap::new(),
        })
    }

    /// Create a store with the default limits.
    pub fn with_default_limits() -> Self {
        Self::new(ArtifactLimits::default()).expect("default artifact limits are valid")
    }

    pub fn limits(&self) -> ArtifactLimits {
        self.limits
    }

    /// Number of uploads that are active (temporary data held).
    pub fn active_upload_count(&self) -> usize {
        self.active.len()
    }

    /// Total bytes currently held as temporary, unfinished upload data.
    pub fn pending_temp_bytes(&self) -> usize {
        self.active.values().map(|u| u.data.len()).sum()
    }

    /// Number of published artifacts.
    pub fn finalized_count(&self) -> usize {
        self.finalized.len()
    }

    /// Look up a published artifact by its artifact id.
    pub fn stored_artifact(&self, artifact_id: &str) -> Option<&StoredArtifact> {
        self.finalized.get(artifact_id)
    }

    /// Restore a finalized artifact loaded from the durable store. Used only by
    /// the durable Brain open path: limits, size and SHA-256 are re-validated
    /// so a tampered or truncated persisted artifact is rejected, not trusted.
    pub(crate) fn restore_stored(&mut self, stored: StoredArtifact) -> Result<(), ArtifactError> {
        let size = stored.bytes.len() as u64;
        if size > self.limits.max_artifact_bytes {
            return Err(ArtifactError::ArtifactTooLarge {
                declared: size,
                limit: self.limits.max_artifact_bytes,
            });
        }
        if stored.reference.size_bytes != size {
            return Err(ArtifactError::SizeMismatch {
                expected: stored.reference.size_bytes,
                actual: size,
            });
        }
        let actual = hex::encode(Sha256::digest(&stored.bytes));
        if actual != stored.reference.sha256_hex {
            return Err(ArtifactError::DigestMismatch {
                expected: stored.reference.sha256_hex.clone(),
                actual,
            });
        }
        if self.finalized.contains_key(&stored.reference.artifact_id) {
            return Err(ArtifactError::DuplicateArtifact(
                stored.reference.artifact_id.clone(),
            ));
        }
        self.finalized
            .insert(stored.reference.artifact_id.clone(), stored);
        Ok(())
    }

    /// Drop a finalized artifact from memory (durable-store rollback when the
    /// artifact could not be committed to SQLite).
    pub(crate) fn remove_stored(&mut self, artifact_id: &str) -> Option<StoredArtifact> {
        self.finalized.remove(artifact_id)
    }

    /// True when `upload_id` currently has temporary data.
    pub fn is_active(&self, upload_id: &str) -> bool {
        self.active.contains_key(upload_id)
    }

    fn ack(upload_id: &str, next_offset: u64) -> pb::ArtifactUploadAck {
        pb::ArtifactUploadAck {
            upload_id: upload_id.to_owned(),
            next_offset,
            received_bytes: next_offset,
        }
    }

    /// Begin a new upload. The declared size and digest are fixed for its
    /// lifetime. Nothing is allocated beyond bookkeeping here.
    pub fn begin(
        &mut self,
        begin: pb::ArtifactUploadBegin,
    ) -> Result<pb::ArtifactUploadAck, ArtifactError> {
        if begin.upload_id.is_empty() {
            return Err(ArtifactError::InvalidArgument(
                "upload_id must be non-empty",
            ));
        }
        if begin.artifact_id.is_empty() {
            return Err(ArtifactError::InvalidArgument(
                "artifact_id must be non-empty",
            ));
        }
        if begin.job_id.is_empty() || begin.attempt_id.is_empty() || begin.worker_id.is_empty() {
            return Err(ArtifactError::InvalidArgument(
                "job_id, attempt_id and worker_id must be non-empty",
            ));
        }
        let expected_sha256 = normalize_digest(&begin.expected_sha256_hex)?;
        if begin.expected_size_bytes > self.limits.max_artifact_bytes {
            return Err(ArtifactError::ArtifactTooLarge {
                declared: begin.expected_size_bytes,
                limit: self.limits.max_artifact_bytes,
            });
        }
        if self.active.contains_key(&begin.upload_id) {
            return Err(ArtifactError::DuplicateUpload(begin.upload_id));
        }
        if self.finalized.contains_key(&begin.artifact_id) {
            return Err(ArtifactError::DuplicateArtifact(begin.artifact_id));
        }
        if self.active.len() >= self.limits.max_inflight_uploads {
            return Err(ArtifactError::TooManyUploads {
                limit: self.limits.max_inflight_uploads,
            });
        }

        let mut fixed = begin;
        fixed.expected_sha256_hex = expected_sha256;
        let upload_id = fixed.upload_id.clone();
        self.active.insert(
            upload_id.clone(),
            ActiveUpload {
                begin: fixed,
                hasher: Sha256::new(),
                next_offset: 0,
                data: Vec::new(),
            },
        );
        Ok(Self::ack(&upload_id, 0))
    }

    /// Accept the next contiguous chunk. Any error leaves the active upload
    /// untouched, so the sender may retry with the correct chunk.
    pub fn receive_chunk(
        &mut self,
        chunk: pb::ArtifactUploadChunk,
    ) -> Result<pb::ArtifactUploadAck, ArtifactError> {
        let upload = self
            .active
            .get_mut(&chunk.upload_id)
            .ok_or_else(|| ArtifactError::UnknownUpload(chunk.upload_id.clone()))?;

        if chunk.data.is_empty() {
            return Err(ArtifactError::EmptyChunk);
        }
        if chunk.data.len() > self.limits.max_chunk_bytes {
            return Err(ArtifactError::ChunkTooLarge {
                size: chunk.data.len(),
                limit: self.limits.max_chunk_bytes,
            });
        }
        let expected = upload.next_offset;
        if chunk.offset < expected {
            return Err(ArtifactError::DuplicateChunk {
                expected,
                got: chunk.offset,
            });
        }
        if chunk.offset > expected {
            return Err(ArtifactError::ChunkGap {
                expected,
                got: chunk.offset,
            });
        }
        let declared = upload.begin.expected_size_bytes;
        let len = u64::try_from(chunk.data.len()).unwrap_or(u64::MAX);
        match expected.checked_add(len) {
            Some(attempted) if attempted <= declared => {
                upload.hasher.update(&chunk.data);
                upload.data.extend_from_slice(&chunk.data);
                upload.next_offset = attempted;
                Ok(Self::ack(&chunk.upload_id, attempted))
            }
            Some(attempted) => Err(ArtifactError::ExceedsDeclaredSize {
                declared,
                attempted,
            }),
            None => Err(ArtifactError::ExceedsDeclaredSize {
                declared,
                attempted: u64::MAX,
            }),
        }
    }

    /// Finish an upload. On success the accumulated bytes are verified against
    /// the declared SHA-256 and published as an `ArtifactRef`.
    ///
    /// `finish` is terminal. On any error the temporary upload data is dropped
    /// and no artifact reference is produced; the upload id is no longer valid.
    pub fn finish(&mut self, end: pb::ArtifactUploadEnd) -> Result<pb::ArtifactRef, ArtifactError> {
        let upload = self
            .active
            .remove(&end.upload_id)
            .ok_or_else(|| ArtifactError::UnknownUpload(end.upload_id.clone()))?;

        let expected = upload.begin.expected_size_bytes;
        if upload.next_offset != expected {
            return Err(ArtifactError::Incomplete {
                expected,
                received: upload.next_offset,
            });
        }
        let actual_size = u64::try_from(upload.data.len()).unwrap_or(u64::MAX);
        if actual_size != expected {
            return Err(ArtifactError::SizeMismatch {
                expected,
                actual: actual_size,
            });
        }
        let actual_digest = hex::encode(upload.hasher.clone().finalize());
        if actual_digest != upload.begin.expected_sha256_hex {
            return Err(ArtifactError::DigestMismatch {
                expected: upload.begin.expected_sha256_hex.clone(),
                actual: actual_digest,
            });
        }
        if self.finalized.contains_key(&upload.begin.artifact_id) {
            // Defensive: begin already rejects this, but never overwrite a
            // published artifact if the invariant is ever violated.
            return Err(ArtifactError::DuplicateArtifact(upload.begin.artifact_id));
        }

        let reference = pb::ArtifactRef {
            artifact_id: upload.begin.artifact_id.clone(),
            size_bytes: expected,
            sha256_hex: actual_digest,
        };
        let stored = StoredArtifact {
            reference: reference.clone(),
            bytes: upload.data,
            upload_id: upload.begin.upload_id.clone(),
            job_id: upload.begin.job_id.clone(),
            attempt_id: upload.begin.attempt_id.clone(),
            attempt_no: upload.begin.attempt_no,
            fence_epoch: upload.begin.fence_epoch,
            worker_id: upload.begin.worker_id.clone(),
            content_type: upload.begin.content_type.clone(),
        };
        self.finalized.insert(upload.begin.artifact_id, stored);
        Ok(reference)
    }

    /// Abort an in-flight upload, discarding its temporary data. Published
    /// artifacts are never touched. Unknown ids (including already finished or
    /// already aborted ones) are rejected.
    pub fn abort(&mut self, upload_id: &str) -> Result<pb::ArtifactUploadAborted, ArtifactError> {
        let removed = self
            .active
            .remove(upload_id)
            .ok_or_else(|| ArtifactError::UnknownUpload(upload_id.to_owned()))?;
        Ok(pb::ArtifactUploadAborted {
            upload_id: removed.begin.upload_id,
        })
    }
}

fn normalize_digest(input: &str) -> Result<String, ArtifactError> {
    if input.len() != 64 {
        return Err(ArtifactError::InvalidDigest(
            "expected_sha256_hex must be exactly 64 hex characters",
        ));
    }
    if !input.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ArtifactError::InvalidDigest(
            "expected_sha256_hex must contain only hex characters",
        ));
    }
    Ok(input.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha256_hex(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    fn begin(upload_id: &str, artifact_id: &str, data: &[u8]) -> pb::ArtifactUploadBegin {
        pb::ArtifactUploadBegin {
            upload_id: upload_id.into(),
            job_id: "job-1".into(),
            attempt_id: "job-1#1".into(),
            attempt_no: 1,
            fence_epoch: 4,
            worker_id: "w1".into(),
            artifact_id: artifact_id.into(),
            expected_size_bytes: data.len() as u64,
            expected_sha256_hex: sha256_hex(data),
            content_type: "application/octet-stream".into(),
        }
    }

    fn chunk(upload_id: &str, offset: u64, data: &[u8]) -> pb::ArtifactUploadChunk {
        pb::ArtifactUploadChunk {
            upload_id: upload_id.into(),
            offset,
            data: data.to_vec(),
        }
    }

    fn end(upload_id: &str) -> pb::ArtifactUploadEnd {
        pb::ArtifactUploadEnd {
            upload_id: upload_id.into(),
        }
    }

    fn patterned(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 + 7) as u8).collect()
    }

    #[test]
    fn ordered_chunks_are_acknowledged_and_published_with_sha256() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(10);
        let ack = store.begin(begin("u1", "art-1", &data)).unwrap();
        assert_eq!(
            ack,
            pb::ArtifactUploadAck {
                upload_id: "u1".into(),
                next_offset: 0,
                received_bytes: 0
            }
        );
        assert_eq!(store.pending_temp_bytes(), 0);

        let ack = store.receive_chunk(chunk("u1", 0, &data[0..4])).unwrap();
        assert_eq!((ack.next_offset, ack.received_bytes), (4, 4));
        assert_eq!(store.pending_temp_bytes(), 4);
        let ack = store.receive_chunk(chunk("u1", 4, &data[4..7])).unwrap();
        assert_eq!(ack.next_offset, 7);
        let ack = store.receive_chunk(chunk("u1", 7, &data[7..10])).unwrap();
        assert_eq!(ack.next_offset, 10);
        assert_eq!(store.pending_temp_bytes(), 10);

        let reference = store.finish(end("u1")).unwrap();
        assert_eq!(reference.artifact_id, "art-1");
        assert_eq!(reference.size_bytes, 10);
        assert_eq!(reference.sha256_hex, sha256_hex(&data));
        assert_eq!(store.finalized_count(), 1);
        assert_eq!(store.active_upload_count(), 0);
        assert_eq!(
            store.pending_temp_bytes(),
            0,
            "temp buffer must not remain after finish"
        );
        let stored = store.stored_artifact("art-1").unwrap();
        assert_eq!(stored.bytes, data);
        assert_eq!(stored.reference, reference);
        assert_eq!(stored.upload_id, "u1");
        assert_eq!(stored.job_id, "job-1");
        assert_eq!(stored.worker_id, "w1");
        // After finish the upload id is closed.
        assert_eq!(
            store.finish(end("u1")),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
        assert_eq!(
            store.receive_chunk(chunk("u1", 10, &[1])),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
    }

    #[test]
    fn empty_artifact_needs_no_chunks_and_gets_the_empty_digest() {
        let mut store = ArtifactUploadStore::with_default_limits();
        store.begin(begin("u-empty", "art-empty", &[])).unwrap();
        let reference = store.finish(end("u-empty")).unwrap();
        assert_eq!(reference.size_bytes, 0);
        assert_eq!(
            reference.sha256_hex,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert!(store.stored_artifact("art-empty").unwrap().bytes.is_empty());
        assert_eq!(store.pending_temp_bytes(), 0);
    }

    #[test]
    fn gap_is_rejected_then_the_correct_chunk_is_accepted() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(9);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        store.receive_chunk(chunk("u1", 0, &data[..3])).unwrap();
        // Offset 6 skips bytes 3..6.
        assert_eq!(
            store.receive_chunk(chunk("u1", 6, &data[6..])),
            Err(ArtifactError::ChunkGap {
                expected: 3,
                got: 6
            })
        );
        assert_eq!(
            store.pending_temp_bytes(),
            3,
            "rejected gap must not mutate temporary data"
        );
        store.receive_chunk(chunk("u1", 3, &data[3..6])).unwrap();
        store.receive_chunk(chunk("u1", 6, &data[6..])).unwrap();
        let reference = store.finish(end("u1")).unwrap();
        assert_eq!(reference.sha256_hex, sha256_hex(&data));
        assert_eq!(store.stored_artifact("art-1").unwrap().bytes, data);
    }

    #[test]
    fn first_chunk_out_of_order_is_rejected() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(8);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        assert_eq!(
            store.receive_chunk(chunk("u1", 4, &data[4..])),
            Err(ArtifactError::ChunkGap {
                expected: 0,
                got: 4
            })
        );
        assert_eq!(store.pending_temp_bytes(), 0);
        store.receive_chunk(chunk("u1", 0, &data)).unwrap();
        assert!(store.finish(end("u1")).is_ok());
    }

    #[test]
    fn duplicate_and_overlapping_chunks_are_rejected_without_mutation() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(10);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        store.receive_chunk(chunk("u1", 0, &data[..5])).unwrap();
        // Exact duplicate of the accepted prefix.
        assert_eq!(
            store.receive_chunk(chunk("u1", 0, &data[..5])),
            Err(ArtifactError::DuplicateChunk {
                expected: 5,
                got: 0
            })
        );
        // Overlap: starts inside received bytes and extends past the prefix.
        assert_eq!(
            store.receive_chunk(chunk("u1", 3, &data[3..8])),
            Err(ArtifactError::DuplicateChunk {
                expected: 5,
                got: 3
            })
        );
        assert_eq!(store.pending_temp_bytes(), 5);
        store.receive_chunk(chunk("u1", 5, &data[5..])).unwrap();
        let reference = store.finish(end("u1")).unwrap();
        assert_eq!(reference.sha256_hex, sha256_hex(&data));
    }

    #[test]
    fn chunk_over_per_chunk_limit_is_rejected_without_mutation() {
        let mut store = ArtifactUploadStore::new(ArtifactLimits {
            max_artifact_bytes: 1024,
            max_chunk_bytes: 4,
            max_inflight_uploads: 2,
        })
        .unwrap();
        let data = patterned(8);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        assert_eq!(
            store.receive_chunk(chunk("u1", 0, &data[..5])),
            Err(ArtifactError::ChunkTooLarge { size: 5, limit: 4 })
        );
        assert_eq!(store.pending_temp_bytes(), 0);
        // Chunk exactly at the limit is accepted.
        store.receive_chunk(chunk("u1", 0, &data[..4])).unwrap();
        store.receive_chunk(chunk("u1", 4, &data[4..])).unwrap();
        assert!(store.finish(end("u1")).is_ok());
    }

    #[test]
    fn empty_chunk_is_rejected_without_mutation() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(3);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        assert_eq!(
            store.receive_chunk(chunk("u1", 0, &[])),
            Err(ArtifactError::EmptyChunk)
        );
        assert_eq!(store.pending_temp_bytes(), 0);
        store.receive_chunk(chunk("u1", 0, &data)).unwrap();
        assert!(store.finish(end("u1")).is_ok());
    }

    #[test]
    fn chunk_exceeding_declared_total_is_rejected_without_mutation() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(6);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        store.receive_chunk(chunk("u1", 0, &data[..4])).unwrap();
        assert_eq!(
            store.receive_chunk(chunk("u1", 4, &data[..4])),
            Err(ArtifactError::ExceedsDeclaredSize {
                declared: 6,
                attempted: 8
            })
        );
        assert_eq!(store.pending_temp_bytes(), 4);
        assert_eq!(
            store
                .receive_chunk(chunk("u1", 4, &data[4..]))
                .unwrap()
                .next_offset,
            6
        );
        // Any further bytes are rejected even if they would be "valid" chunks.
        assert_eq!(
            store.receive_chunk(chunk("u1", 6, &[1])),
            Err(ArtifactError::ExceedsDeclaredSize {
                declared: 6,
                attempted: 7
            })
        );
        assert_eq!(store.finish(end("u1")).unwrap().size_bytes, 6);
    }

    #[test]
    fn begin_rejects_oversized_declaration_and_bad_inputs() {
        let mut store = ArtifactUploadStore::new(ArtifactLimits {
            max_artifact_bytes: 10,
            max_chunk_bytes: 8,
            max_inflight_uploads: 1,
        })
        .unwrap();

        let mut too_big = begin("u-big", "art-big", &patterned(11));
        assert_eq!(
            store.begin(too_big.clone()),
            Err(ArtifactError::ArtifactTooLarge {
                declared: 11,
                limit: 10
            })
        );
        assert_eq!(store.active_upload_count(), 0);
        too_big.expected_size_bytes = 10;
        too_big.expected_sha256_hex = "not-a-digest".into();
        assert!(matches!(
            store.begin(too_big.clone()),
            Err(ArtifactError::InvalidDigest(_))
        ));

        let mut empty_id = begin("", "art", &[]);
        assert!(matches!(
            store.begin(empty_id.clone()),
            Err(ArtifactError::InvalidArgument(_))
        ));
        empty_id.upload_id = "u".into();
        empty_id.artifact_id = String::new();
        assert!(matches!(
            store.begin(empty_id.clone()),
            Err(ArtifactError::InvalidArgument(_))
        ));
        assert_eq!(store.active_upload_count(), 0);

        // Uppercase hex is accepted, normalized to lower-case in the reference.
        let data = patterned(10);
        let mut upper = begin("u-ok", "art-ok", &data);
        upper.expected_sha256_hex = sha256_hex(&data).to_uppercase();
        let ack = store.begin(upper).unwrap();
        assert_eq!(ack.next_offset, 0);
        // Same upload id while active is rejected.
        assert_eq!(
            store.begin(begin("u-ok", "art-other", &data)),
            Err(ArtifactError::DuplicateUpload("u-ok".into()))
        );
        // In-flight limit of one is enforced.
        assert_eq!(
            store.begin(begin("u-second", "art-second", &data)),
            Err(ArtifactError::TooManyUploads { limit: 1 })
        );
        store.receive_chunk(chunk("u-ok", 0, &data[..5])).unwrap();
        store.receive_chunk(chunk("u-ok", 5, &data[5..])).unwrap();
        let reference = store.finish(end("u-ok")).unwrap();
        assert_eq!(reference.sha256_hex, sha256_hex(&data));
    }

    #[test]
    fn duplicate_artifact_id_and_upload_id_are_rejected_and_slots_are_released() {
        let mut store = ArtifactUploadStore::new(ArtifactLimits {
            max_artifact_bytes: 64,
            max_chunk_bytes: 16,
            max_inflight_uploads: 1,
        })
        .unwrap();
        let data = patterned(4);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        // Same upload id, different artifact id is rejected while active.
        assert_eq!(
            store.begin(begin("u1", "art-2", &data)),
            Err(ArtifactError::DuplicateUpload("u1".into()))
        );
        // A different id cannot start while the single slot is in use.
        assert_eq!(
            store.begin(begin("u2", "art-2", &data)),
            Err(ArtifactError::TooManyUploads { limit: 1 })
        );
        store.receive_chunk(chunk("u1", 0, &data)).unwrap();
        store.finish(end("u1")).unwrap();
        // Artifact id is now permanent; upload id is free after finish.
        assert_eq!(
            store.begin(begin("u3", "art-1", &data)),
            Err(ArtifactError::DuplicateArtifact("art-1".into()))
        );
        store.begin(begin("u1", "art-2", &data)).unwrap();
        assert_eq!(store.active_upload_count(), 1);
        store.abort("u1").unwrap();
        // After abort the same artifact id may be uploaded again.
        store.begin(begin("u1", "art-2", &data)).unwrap();
        store.receive_chunk(chunk("u1", 0, &data)).unwrap();
        store.finish(end("u1")).unwrap();
        assert_eq!(store.finalized_count(), 2);
        assert_eq!(store.active_upload_count(), 0);
        assert_eq!(store.pending_temp_bytes(), 0);
    }

    #[test]
    fn digest_mismatch_cleans_temporary_data_and_produces_no_ref() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(12);
        let mut spec = begin("u1", "art-1", &data);
        spec.expected_sha256_hex = "0".repeat(64);
        store.begin(spec).unwrap();
        store.receive_chunk(chunk("u1", 0, &data[..6])).unwrap();
        store.receive_chunk(chunk("u1", 6, &data[6..])).unwrap();
        assert_eq!(store.pending_temp_bytes(), 12);
        assert_eq!(
            store.finish(end("u1")),
            Err(ArtifactError::DigestMismatch {
                expected: "0".repeat(64),
                actual: sha256_hex(&data)
            })
        );
        assert_eq!(
            store.pending_temp_bytes(),
            0,
            "failed finish must discard temp bytes"
        );
        assert_eq!(store.active_upload_count(), 0);
        assert_eq!(store.finalized_count(), 0);
        assert!(store.stored_artifact("art-1").is_none());
        // Failure is terminal for the upload id.
        assert_eq!(
            store.finish(end("u1")),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
        assert_eq!(
            store.receive_chunk(chunk("u1", 12, &[1])),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
        // Retrying the same artifact id with the right digest works.
        store.begin(begin("u2", "art-1", &data)).unwrap();
        store.receive_chunk(chunk("u2", 0, &data)).unwrap();
        assert_eq!(
            store.finish(end("u2")).unwrap().sha256_hex,
            sha256_hex(&data)
        );
    }

    #[test]
    fn early_finish_is_rejected_and_cleans_temporary_data() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(10);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        store.receive_chunk(chunk("u1", 0, &data[..4])).unwrap();
        assert_eq!(
            store.finish(end("u1")),
            Err(ArtifactError::Incomplete {
                expected: 10,
                received: 4
            })
        );
        assert_eq!(store.pending_temp_bytes(), 0);
        assert_eq!(store.active_upload_count(), 0);
        assert_eq!(store.finalized_count(), 0);
        assert!(store.stored_artifact("art-1").is_none());
        assert_eq!(
            store.receive_chunk(chunk("u1", 4, &data[4..])),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
    }

    #[test]
    fn abort_discards_temp_bytes_and_keeps_other_uploads_and_artifacts() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(8);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        store.begin(begin("u2", "art-2", &data)).unwrap();
        store.receive_chunk(chunk("u1", 0, &data[..4])).unwrap();
        store.receive_chunk(chunk("u2", 0, &data[..3])).unwrap();
        assert_eq!(store.pending_temp_bytes(), 7);

        let aborted = store.abort("u1").unwrap();
        assert_eq!(aborted.upload_id, "u1");
        assert_eq!(store.pending_temp_bytes(), 3, "only u2 temp bytes remain");
        assert_eq!(store.active_upload_count(), 1);
        assert!(!store.is_active("u1"));
        assert!(store.is_active("u2"));
        assert_eq!(
            store.abort("u1"),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
        assert_eq!(
            store.receive_chunk(chunk("u1", 4, &data[4..])),
            Err(ArtifactError::UnknownUpload("u1".into()))
        );
        // u2 is unaffected by aborting u1.
        store.receive_chunk(chunk("u2", 3, &data[3..])).unwrap();
        let reference = store.finish(end("u2")).unwrap();
        assert_eq!(reference.artifact_id, "art-2");
        assert_eq!(store.pending_temp_bytes(), 0);
    }

    #[test]
    fn unknown_uploads_are_rejected_everywhere() {
        let mut store = ArtifactUploadStore::with_default_limits();
        assert_eq!(
            store.receive_chunk(chunk("ghost", 0, &[1, 2])),
            Err(ArtifactError::UnknownUpload("ghost".into()))
        );
        assert_eq!(
            store.finish(end("ghost")),
            Err(ArtifactError::UnknownUpload("ghost".into()))
        );
        assert_eq!(
            store.abort("ghost"),
            Err(ArtifactError::UnknownUpload("ghost".into()))
        );
        assert_eq!(store.active_upload_count(), 0);
        assert_eq!(store.pending_temp_bytes(), 0);
    }

    #[test]
    fn invalid_limits_are_rejected() {
        assert!(matches!(
            ArtifactUploadStore::new(ArtifactLimits {
                max_artifact_bytes: 0,
                ..ArtifactLimits::default()
            }),
            Err(ArtifactError::InvalidArgument(_))
        ));
        assert!(matches!(
            ArtifactUploadStore::new(ArtifactLimits {
                max_chunk_bytes: 0,
                ..ArtifactLimits::default()
            }),
            Err(ArtifactError::InvalidArgument(_))
        ));
        assert!(matches!(
            ArtifactUploadStore::new(ArtifactLimits {
                max_inflight_uploads: 0,
                ..ArtifactLimits::default()
            }),
            Err(ArtifactError::InvalidArgument(_))
        ));
        assert!(ArtifactUploadStore::new(ArtifactLimits::default()).is_ok());
    }

    #[test]
    fn multi_chunk_stream_matches_reference_digest_and_byte_boundaries() {
        let mut store = ArtifactUploadStore::with_default_limits();
        let data = patterned(257);
        store.begin(begin("u1", "art-1", &data)).unwrap();
        // Uneven chunk sizes, including a final chunk at the exact total size.
        let mut offset = 0usize;
        for size in [1usize, 0, 7, 63, 1, 127, 58] {
            if size == 0 {
                // An empty chunk is rejected and does not advance the offset.
                assert_eq!(
                    store.receive_chunk(chunk("u1", offset as u64, &[])),
                    Err(ArtifactError::EmptyChunk)
                );
                continue;
            }
            let ack = store
                .receive_chunk(chunk("u1", offset as u64, &data[offset..offset + size]))
                .unwrap();
            offset += size;
            assert_eq!(ack.next_offset, offset as u64);
        }
        assert_eq!(offset, data.len());
        let reference = store.finish(end("u1")).unwrap();
        assert_eq!(reference.sha256_hex, sha256_hex(&data));
        assert_eq!(store.stored_artifact("art-1").unwrap().bytes, data);
        assert_eq!(store.pending_temp_bytes(), 0);
    }
}
