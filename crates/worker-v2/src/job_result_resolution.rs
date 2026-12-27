//! Verified, read-only resolution of a job result retained by the Brain.
//!
//! [`crate::routing::JobResultRecord`] proves what a Worker reported and was
//! accepted into the routing state. It does not prove that an `Artifact`
//! reference still names a usable stored object owned by that Worker, nor that
//! the stored bytes still match the retained reference. This module resolves
//! those references against a finalized [`StoredArtifact`], re-checks its bytes
//! and exposes where the object was originally uploaded. That upload provenance
//! may differ from the consuming result (a supported cross-attempt/epoch reuse).
//! It never mutates Brain state or the artifact store.

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::artifact_upload::StoredArtifact;
use crate::routing::{JobResultPayload, JobResultRecord};

/// Where the stored artifact was originally uploaded.
///
/// These fields can legitimately differ from the consuming job result. For
/// example, a Worker may upload an artifact while a job is running, the Brain
/// restarts (superseding that attempt), and the same Worker later reuses the
/// already verified object in a new attempt's result. The artifact store is
/// keyed by `artifact_id` and owned by the Worker; it is not required to have
/// been uploaded for the job that consumes it. A resolver must therefore expose
/// this provenance instead of treating a difference as corruption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactUploadProvenance {
    pub upload_id: String,
    pub job_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub fence_epoch: u64,
}

/// A retained result that a consumer may safely hand to a tool bridge.
///
/// `InlineJson` keeps the original bounded UTF-8 JSON text in `record`; syntax
/// remains the consumer's responsibility because acceptance intentionally treats
/// it as opaque bounded text. `Artifact` is returned only after Worker ownership,
/// the stored reference and the complete bytes have been verified. `upload`
/// reports where that object was originally uploaded; it may differ from the
/// consuming job/attempt/epoch and that is supported reuse, not a mismatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedJobResult {
    /// The originally accepted inline payload, with its complete routing provenance.
    InlineJson { record: JobResultRecord },
    /// Verified artifact content copied from a finalized stored object.
    Artifact {
        record: JobResultRecord,
        content_type: String,
        bytes: Vec<u8>,
        upload: ArtifactUploadProvenance,
    },
}

impl ResolvedJobResult {
    /// Routing provenance for either payload kind.
    pub fn record(&self) -> &JobResultRecord {
        match self {
            Self::InlineJson { record } | Self::Artifact { record, .. } => record,
        }
    }

    /// The accepted inline text, if this result is not artifact-backed.
    pub fn inline_json(&self) -> Option<&str> {
        match self {
            Self::InlineJson { record } => match &record.payload {
                JobResultPayload::InlineJson { inline_json } => Some(inline_json),
                JobResultPayload::Artifact { .. } => None,
            },
            Self::Artifact { .. } => None,
        }
    }

    /// Verified artifact bytes, if this result is artifact-backed.
    pub fn artifact_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Artifact { bytes, .. } => Some(bytes),
            Self::InlineJson { .. } => None,
        }
    }
}

/// Why a retained result could not be turned into a verified consumer value.
///
/// Error messages never include inline result text or artifact bytes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum JobResultResolutionError {
    #[error("job {job_id:?} is not known to this Brain")]
    UnknownJob { job_id: String },
    #[error("job {job_id:?} has no retained completed result")]
    ResultNotRetained { job_id: String },
    #[error("artifact {artifact_id:?} referenced by job {job_id:?} is not available")]
    ArtifactUnavailable { job_id: String, artifact_id: String },
    #[error(
        "artifact {artifact_id:?} does not match retained result for job {job_id:?} ({field})"
    )]
    ArtifactBindingMismatch {
        job_id: String,
        artifact_id: String,
        field: &'static str,
    },
    #[error("artifact {artifact_id:?} failed integrity verification ({reason})")]
    ArtifactIntegrity {
        artifact_id: String,
        reason: &'static str,
    },
}

/// Resolve an already-selected retained record against an optionally stored artifact.
///
/// The caller (usually `BrainGrpcHandle::resolved_job_result`) is responsible for
/// reading the state and artifact store consistently. Inline results ignore
/// `stored_artifact`; an artifact result requires it and checks Worker ownership
/// plus the retained artifact id/size/digest before copying bytes. The stored
/// byte length and SHA-256 are recomputed from those bytes, rather than trusting
/// the record or finalized metadata alone. Original upload job/attempt/fence
/// fields are reported as provenance and intentionally need not equal the
/// consuming result.
pub(crate) fn resolve_retained_job_result(
    record: JobResultRecord,
    stored_artifact: Option<&StoredArtifact>,
) -> Result<ResolvedJobResult, JobResultResolutionError> {
    let JobResultPayload::Artifact {
        artifact_id,
        size_bytes,
        sha256_hex,
    } = &record.payload
    else {
        return Ok(ResolvedJobResult::InlineJson { record });
    };
    let job_id = record.job_id.clone();
    let artifact_id = artifact_id.clone();
    let stored = stored_artifact.ok_or_else(|| JobResultResolutionError::ArtifactUnavailable {
        job_id: job_id.clone(),
        artifact_id: artifact_id.clone(),
    })?;
    let mismatch = |field: &'static str| JobResultResolutionError::ArtifactBindingMismatch {
        job_id: job_id.clone(),
        artifact_id: artifact_id.clone(),
        field,
    };
    if stored.worker_id != record.target_worker_id {
        return Err(mismatch("worker_id"));
    }
    if stored.reference.artifact_id != *artifact_id {
        return Err(mismatch("artifact_id"));
    }
    if stored.reference.size_bytes != *size_bytes {
        return Err(mismatch("size_bytes"));
    }
    if stored.reference.sha256_hex != *sha256_hex {
        return Err(mismatch("sha256_hex"));
    }
    if stored.bytes.len() as u64 != *size_bytes {
        return Err(JobResultResolutionError::ArtifactIntegrity {
            artifact_id,
            reason: "stored byte length differs from the retained size",
        });
    }
    let actual = hex::encode(Sha256::digest(&stored.bytes));
    if actual != *sha256_hex {
        return Err(JobResultResolutionError::ArtifactIntegrity {
            artifact_id,
            reason: "stored bytes do not match the retained SHA-256",
        });
    }
    Ok(ResolvedJobResult::Artifact {
        record,
        content_type: stored.content_type.clone(),
        bytes: stored.bytes.clone(),
        upload: ArtifactUploadProvenance {
            upload_id: stored.upload_id.clone(),
            job_id: stored.job_id.clone(),
            attempt_id: stored.attempt_id.clone(),
            attempt_no: stored.attempt_no,
            fence_epoch: stored.fence_epoch,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb;

    fn record(payload: JobResultPayload) -> JobResultRecord {
        JobResultRecord {
            job_id: "job-1".into(),
            attempt_id: "job-1#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            target_worker_id: "worker-1".into(),
            start_token: 42,
            terminal_id: "terminal-1".into(),
            payload,
        }
    }

    fn artifact_record(bytes: &[u8]) -> JobResultRecord {
        record(JobResultPayload::Artifact {
            artifact_id: "artifact-1".into(),
            size_bytes: bytes.len() as u64,
            sha256_hex: hex::encode(Sha256::digest(bytes)),
        })
    }

    fn stored(reference: pb::ArtifactRef, bytes: Vec<u8>) -> StoredArtifact {
        StoredArtifact {
            reference,
            bytes,
            upload_id: "upload-1".into(),
            job_id: "job-1".into(),
            attempt_id: "job-1#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            worker_id: "worker-1".into(),
            content_type: "application/octet-stream".into(),
        }
    }

    fn valid_pair(bytes: &[u8]) -> (JobResultRecord, StoredArtifact) {
        let record = artifact_record(bytes);
        let JobResultPayload::Artifact {
            artifact_id,
            size_bytes,
            sha256_hex,
        } = record.payload.clone()
        else {
            unreachable!()
        };
        let stored = stored(
            pb::ArtifactRef {
                artifact_id,
                size_bytes,
                sha256_hex,
            },
            bytes.to_vec(),
        );
        (record, stored)
    }

    #[test]
    fn inline_result_is_returned_unchanged_without_an_artifact() {
        let original = record(JobResultPayload::InlineJson {
            inline_json: "{\"ok\":true,\"text\":\"中文\"}".into(),
        });
        let resolved = resolve_retained_job_result(original.clone(), None).unwrap();
        assert_eq!(resolved.record(), &original);
        assert_eq!(
            resolved.inline_json(),
            Some("{\"ok\":true,\"text\":\"中文\"}")
        );
        assert_eq!(resolved.artifact_bytes(), None);
        assert!(matches!(resolved, ResolvedJobResult::InlineJson { record } if record == original));
    }

    #[test]
    fn artifact_is_returned_only_after_binding_and_byte_integrity_checks() {
        let bytes = b"verified artifact payload\x00\xff";
        let (record, stored) = valid_pair(bytes);
        let resolved = resolve_retained_job_result(record.clone(), Some(&stored)).unwrap();
        assert_eq!(resolved.record(), &record);
        assert_eq!(resolved.inline_json(), None);
        assert_eq!(resolved.artifact_bytes(), Some(bytes.as_slice()));
        match resolved {
            ResolvedJobResult::Artifact {
                record: returned_record,
                content_type,
                bytes: returned_bytes,
                upload,
            } => {
                assert_eq!(returned_record, record);
                assert_eq!(content_type, "application/octet-stream");
                assert_eq!(returned_bytes, bytes);
                assert_eq!(
                    upload,
                    ArtifactUploadProvenance {
                        upload_id: "upload-1".into(),
                        job_id: "job-1".into(),
                        attempt_id: "job-1#e7#a1".into(),
                        attempt_no: 1,
                        fence_epoch: 7,
                    }
                );
            }
            ResolvedJobResult::InlineJson { .. } => panic!("artifact result resolved as inline"),
        }
    }

    #[test]
    fn missing_artifact_is_reported_as_unavailable() {
        let (record, _) = valid_pair(b"bytes");
        assert_eq!(
            resolve_retained_job_result(record, None),
            Err(JobResultResolutionError::ArtifactUnavailable {
                job_id: "job-1".into(),
                artifact_id: "artifact-1".into(),
            })
        );
    }

    #[test]
    fn artifact_from_an_earlier_upload_is_reused_with_its_original_provenance() {
        // Supported behavior: the same Worker uploaded while another attempt was
        // running (possibly before a Brain restart) and later consumes it in a
        // different job/attempt/epoch. This is provenance, not a mismatch.
        let bytes = b"reused-across-attempts";
        let (record, mut stored) = valid_pair(bytes);
        stored.upload_id = "earlier-upload".into();
        stored.job_id = "earlier-job".into();
        stored.attempt_id = "earlier-job#e3#a2".into();
        stored.attempt_no = 2;
        stored.fence_epoch = 3;
        let resolved = resolve_retained_job_result(record.clone(), Some(&stored)).unwrap();
        assert_eq!(resolved.record(), &record);
        assert_eq!(resolved.artifact_bytes(), Some(bytes.as_slice()));
        match resolved {
            ResolvedJobResult::Artifact {
                record: consuming,
                content_type,
                bytes: returned,
                upload,
            } => {
                assert_eq!(consuming.job_id, "job-1");
                assert_eq!(consuming.attempt_id, "job-1#e7#a1");
                assert_eq!(consuming.fence_epoch, 7);
                assert_eq!(content_type, "application/octet-stream");
                assert_eq!(returned, bytes);
                assert_eq!(
                    upload,
                    ArtifactUploadProvenance {
                        upload_id: "earlier-upload".into(),
                        job_id: "earlier-job".into(),
                        attempt_id: "earlier-job#e3#a2".into(),
                        attempt_no: 2,
                        fence_epoch: 3,
                    }
                );
            }
            ResolvedJobResult::InlineJson { .. } => panic!("artifact result resolved as inline"),
        }
    }

    #[test]
    fn worker_ownership_and_reference_mismatches_are_rejected() {
        type Mutation = (&'static str, fn(&mut StoredArtifact));
        let mutations: [Mutation; 4] = [
            ("worker_id", |s| s.worker_id = "worker-2".into()),
            ("artifact_id", |s| {
                s.reference.artifact_id = "artifact-2".into()
            }),
            ("size_bytes", |s| s.reference.size_bytes += 1),
            ("sha256_hex", |s| {
                s.reference.sha256_hex = "0".repeat(64);
            }),
        ];
        for (field, mutate) in mutations {
            let (record, mut stored) = valid_pair(b"bytes");
            mutate(&mut stored);
            assert_eq!(
                resolve_retained_job_result(record, Some(&stored)),
                Err(JobResultResolutionError::ArtifactBindingMismatch {
                    job_id: "job-1".into(),
                    artifact_id: "artifact-1".into(),
                    field,
                }),
                "wrong field for {field}"
            );
        }
    }

    #[test]
    fn stored_bytes_must_match_the_retained_length_and_digest() {
        let bytes = b"original";
        let (record, mut stored) = valid_pair(bytes);
        stored.bytes.pop();
        assert_eq!(
            resolve_retained_job_result(record.clone(), Some(&stored)),
            Err(JobResultResolutionError::ArtifactIntegrity {
                artifact_id: "artifact-1".into(),
                reason: "stored byte length differs from the retained size",
            })
        );
        let (record_same_length, mut stored) = valid_pair(bytes);
        stored.bytes[0] ^= 0xff;
        assert_eq!(
            resolve_retained_job_result(record_same_length, Some(&stored)),
            Err(JobResultResolutionError::ArtifactIntegrity {
                artifact_id: "artifact-1".into(),
                reason: "stored bytes do not match the retained SHA-256",
            })
        );
        assert!(resolve_retained_job_result(record, Some(&valid_pair(bytes).1)).is_ok());
    }

    #[test]
    fn inline_result_ignores_unrelated_stored_artifact() {
        let inline = record(JobResultPayload::InlineJson {
            inline_json: "null".into(),
        });
        let (_, stored) = valid_pair(b"different");
        assert!(matches!(
        resolve_retained_job_result(inline.clone(), Some(&stored)),
        Ok(ResolvedJobResult::InlineJson { record }) if record == inline
        ));
    }
}
