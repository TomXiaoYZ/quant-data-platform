//! Unidirectional zero-inbound-port object-storage mailbox and telemetry acknowledgement writer.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::crypto::KillAction;
use crate::error::ExecError;

/// Prefix layout for the unidirectional object-storage mailbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxPrefixes {
    pub promotion_prefix: String,
    pub kill_order_prefix: String,
    pub telemetry_prefix: String,
}

impl Default for MailboxPrefixes {
    fn default() -> Self {
        Self {
            promotion_prefix: "inbox/promotions/".into(),
            kill_order_prefix: "inbox/kill_orders/".into(),
            telemetry_prefix: "telemetry/acks/".into(),
        }
    }
}

/// Telemetry acknowledgement written back to object storage after executing a valid `KillOrder`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KillOrderAck {
    pub status: String,
    pub nonce: u64,
    pub action: KillAction,
    pub acked_at_secs: i64,
    pub flattened_symbols: Vec<String>,
    pub cancelled_orders: usize,
}

impl KillOrderAck {
    pub const STATUS_ACKED_BY_EXEC: &'static str = "ACKED_BY_EXEC";
}

/// Unidirectional object-storage abstraction polled by `qdp-exec` (0 inbound sockets).
#[async_trait]
pub trait MailboxStore: Send + Sync {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, ExecError>;
    async fn get_bytes(&self, key: &str) -> Result<Vec<u8>, ExecError>;
    async fn put_bytes(&self, key: &str, bytes: Vec<u8>) -> Result<(), ExecError>;
    async fn delete(&self, key: &str) -> Result<(), ExecError>;
}

/// Thread-safe in-memory [`MailboxStore`] for deterministic sandbox testing.
#[derive(Debug, Clone, Default)]
pub struct InMemoryMailboxStore {
    objects: Arc<RwLock<BTreeMap<String, Vec<u8>>>>,
}

impl InMemoryMailboxStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl MailboxStore for InMemoryMailboxStore {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, ExecError> {
        let map = self
            .objects
            .read()
            .map_err(|_| ExecError::Mailbox("in-memory mailbox lock poisoned".into()))?;
        Ok(map
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }

    async fn get_bytes(&self, key: &str) -> Result<Vec<u8>, ExecError> {
        let map = self
            .objects
            .read()
            .map_err(|_| ExecError::Mailbox("in-memory mailbox lock poisoned".into()))?;
        map.get(key)
            .cloned()
            .ok_or_else(|| ExecError::Mailbox(format!("object `{key}` not found")))
    }

    async fn put_bytes(&self, key: &str, bytes: Vec<u8>) -> Result<(), ExecError> {
        let mut map = self
            .objects
            .write()
            .map_err(|_| ExecError::Mailbox("in-memory mailbox lock poisoned".into()))?;
        map.insert(key.to_string(), bytes);
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), ExecError> {
        let mut map = self
            .objects
            .write()
            .map_err(|_| ExecError::Mailbox("in-memory mailbox lock poisoned".into()))?;
        map.remove(key);
        Ok(())
    }
}

/// Filesystem-backed [`MailboxStore`] simulating an object-storage bucket on local disk.
#[derive(Debug, Clone)]
pub struct FsMailboxStore {
    root: PathBuf,
}

impl FsMailboxStore {
    pub fn new(root: impl AsRef<Path>) -> Result<Self, ExecError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn resolve_key(&self, key: &str) -> Result<PathBuf, ExecError> {
        let rel = Path::new(key);
        if rel.is_absolute()
            || rel.components().any(|c| {
                matches!(
                    c,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return Err(ExecError::Mailbox(format!(
                "unsafe mailbox key `{key}` rejected"
            )));
        }
        Ok(self.root.join(rel))
    }

    fn collect_files(base: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), ExecError> {
        if !dir.exists() {
            return Ok(());
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                Self::collect_files(base, &path, out)?;
            } else if path.is_file()
                && let Ok(rel) = path.strip_prefix(base)
                && let Some(s) = rel.to_str()
            {
                out.push(s.replace('\\', "/"));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl MailboxStore for FsMailboxStore {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, ExecError> {
        let mut all = Vec::new();
        Self::collect_files(&self.root, &self.root, &mut all)?;
        all.retain(|k| k.starts_with(prefix));
        all.sort();
        Ok(all)
    }

    async fn get_bytes(&self, key: &str) -> Result<Vec<u8>, ExecError> {
        let path = self.resolve_key(key)?;
        Ok(fs::read(path)?)
    }

    async fn put_bytes(&self, key: &str, bytes: Vec<u8>) -> Result<(), ExecError> {
        let path = self.resolve_key(key)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, bytes)?;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), ExecError> {
        let path = self.resolve_key(key)?;
        if path.exists() {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}
