//! Content-addressed object store: objects/<first two hash chars>/<sha256>.

#[cfg(unix)]
use std::fs::File;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::error::EngineError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRef {
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Debug, Clone)]
pub struct ObjectStore {
    root: PathBuf,
}

impl ObjectStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, EngineError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        fs::create_dir_all(root.join(".tmp"))?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn path_for(&self, sha256: &str) -> Result<PathBuf, EngineError> {
        if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(EngineError::Integrity(format!(
                "invalid object hash {sha256}"
            )));
        }
        let lower = sha256.to_ascii_lowercase();
        Ok(self.root.join(&lower[..2]).join(lower))
    }

    /// Store bytes atomically and return their sha256 address. Existing objects
    /// are verified; a same-size but corrupt file is reported, never overwritten.
    pub fn put(&self, bytes: &[u8]) -> Result<ObjectRef, EngineError> {
        let digest = hex::encode(Sha256::digest(bytes));
        let target = self.path_for(&digest)?;
        if target.exists() {
            self.verify_existing(&target, &digest, bytes.len())?;
            return Ok(ObjectRef {
                sha256: digest,
                bytes: bytes.len() as u64,
            });
        }
        let parent = target.parent().expect("object path has shard parent");
        fs::create_dir_all(parent)?;
        let tmp = self
            .root
            .join(".tmp")
            .join(format!("{}.tmp", uuid::Uuid::now_v7()));
        {
            let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        match fs::rename(&tmp, &target) {
            Ok(()) => sync_dir(parent)?,
            Err(error) => {
                let _ = fs::remove_file(&tmp);
                if target.exists() {
                    self.verify_existing(&target, &digest, bytes.len())?;
                    return Ok(ObjectRef {
                        sha256: digest,
                        bytes: bytes.len() as u64,
                    });
                }
                return Err(error.into());
            }
        }
        Ok(ObjectRef {
            sha256: digest,
            bytes: bytes.len() as u64,
        })
    }

    pub fn put_json<T: serde::Serialize>(&self, value: &T) -> Result<ObjectRef, EngineError> {
        self.put(&serde_json::to_vec(value)?)
    }

    pub fn get(&self, sha256: &str) -> Result<Vec<u8>, EngineError> {
        let path = self.path_for(sha256)?;
        let bytes = fs::read(&path).map_err(|error| {
            EngineError::Integrity(format!("{}: object unreadable: {error}", path.display()))
        })?;
        let actual = hex::encode(Sha256::digest(&bytes));
        if !actual.eq_ignore_ascii_case(sha256) {
            return Err(EngineError::Integrity(format!(
                "{}: object hash mismatch (expected {sha256}, got {actual})",
                path.display()
            )));
        }
        Ok(bytes)
    }

    pub fn get_json<T: serde::de::DeserializeOwned>(&self, sha256: &str) -> Result<T, EngineError> {
        Ok(serde_json::from_slice(&self.get(sha256)?)?)
    }

    pub fn contains(&self, sha256: &str) -> Result<bool, EngineError> {
        Ok(self.path_for(sha256)?.is_file())
    }

    fn verify_existing(
        &self,
        target: &Path,
        digest: &str,
        expected_len: usize,
    ) -> Result<(), EngineError> {
        let metadata = fs::metadata(target)?;
        if metadata.len() != expected_len as u64 {
            return Err(EngineError::Integrity(format!(
                "{}: existing object has wrong size {} (expected {expected_len})",
                target.display(),
                metadata.len()
            )));
        }
        let bytes = fs::read(target)?;
        let actual = hex::encode(Sha256::digest(&bytes));
        if actual != digest {
            return Err(EngineError::Integrity(format!(
                "{}: existing object is corrupt (expected {digest}, got {actual})",
                target.display()
            )));
        }
        Ok(())
    }
}

fn sync_dir(path: &Path) -> Result<(), EngineError> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()?;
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

    #[test]
    fn put_is_idempotent_and_get_verifies_hash() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(dir.path().join("objects")).unwrap();
        let first = store.put(b"hello object").unwrap();
        let second = store.put(b"hello object").unwrap();
        assert_eq!(first, second);
        assert_eq!(store.get(&first.sha256).unwrap(), b"hello object");
        assert!(store.contains(&first.sha256).unwrap());
    }

    #[test]
    fn corrupt_or_missing_object_is_an_integrity_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(dir.path().join("objects")).unwrap();
        let r = store.put(b"original").unwrap();
        let path = store.path_for(&r.sha256).unwrap();
        fs::write(&path, b"tampered").unwrap();
        assert!(matches!(
            store.get(&r.sha256),
            Err(EngineError::Integrity(_))
        ));
        assert!(matches!(
            store.put(b"original"),
            Err(EngineError::Integrity(_))
        ));
        fs::remove_file(&path).unwrap();
        assert!(matches!(
            store.get(&r.sha256),
            Err(EngineError::Integrity(_))
        ));
    }

    #[test]
    fn json_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(dir.path().join("objects")).unwrap();
        let value = serde_json::json!({"text":"内容","n":1});
        let r = store.put_json(&value).unwrap();
        let decoded: serde_json::Value = store.get_json(&r.sha256).unwrap();
        assert_eq!(decoded, value);
    }
}
