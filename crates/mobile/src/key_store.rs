//! The host app's key store for the node's secrets key.
//!
//! Core encrypts delegate secrets with one key per node and keeps it in a file
//! beside them. Whoever copies the app's files, such as a phone backup, then
//! has both. An app that passes a [`SecretKeyStore`] keeps the key in the iOS
//! Keychain or behind the Android Keystore instead, and Core moves an existing
//! key there on the next start.

use std::sync::Arc;

use freenet::config::{HostKeyStore, HostKeyStoreHandle, KEK_SIZE, KekError};
use zeroize::Zeroizing;

use crate::settings::NodeMode;

/// Why the app's key store could not do what was asked. `reason` is logged,
/// so it must never contain key bytes.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum SecretKeyStoreError {
    #[error("{reason}")]
    Failed { reason: String },
}

// Without this an exception the app did not declare would panic the node.
impl From<uniffi::UnexpectedUniFFICallbackError> for SecretKeyStoreError {
    fn from(err: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Failed { reason: err.reason }
    }
}

/// Keeps the node's secrets key for the app. Losing the key loses every
/// delegate secret, so:
///
/// - Use a separate store for every `data_dir`. `name` only tells apart the
///   modes inside one.
/// - Return `None` from `load` only when there is no key. A locked device or
///   any other failure must be an error.
///
/// Calls arrive on a runtime thread and may block.
#[uniffi::export(with_foreign)]
pub trait SecretKeyStore: Send + Sync {
    fn load(&self, name: String) -> Result<Option<Vec<u8>>, SecretKeyStoreError>;
    /// Store `key`, replacing any key under `name`.
    fn save(&self, name: String, key: Vec<u8>) -> Result<(), SecretKeyStoreError>;
}

struct Adapter {
    store: Arc<dyn SecretKeyStore>,
    name: String,
}

fn failed(err: SecretKeyStoreError) -> KekError {
    KekError::Host(err.to_string())
}

impl HostKeyStore for Adapter {
    fn load(&self) -> Result<Option<Zeroizing<[u8; KEK_SIZE]>>, KekError> {
        let Some(bytes) = self.store.load(self.name.clone()).map_err(failed)? else {
            return Ok(None);
        };
        let bytes = Zeroizing::new(bytes);
        let mut key = Zeroizing::new([0u8; KEK_SIZE]);
        if bytes.len() != KEK_SIZE {
            return Err(KekError::InvalidLength {
                actual: bytes.len(),
                expected: KEK_SIZE,
            });
        }
        key.copy_from_slice(&bytes);
        Ok(Some(key))
    }

    fn save(&self, kek: &[u8; KEK_SIZE]) -> Result<(), KekError> {
        self.store
            .save(self.name.clone(), kek.to_vec())
            .map_err(failed)
    }
}

/// Core's handle for the key of the node in `mode`: each mode has its own
/// secrets directory, so its own key.
pub(crate) fn handle(store: Arc<dyn SecretKeyStore>, mode: NodeMode) -> HostKeyStoreHandle {
    HostKeyStoreHandle(Arc::new(Adapter {
        store,
        name: format!("node-kek-{}", mode.dir_name()),
    }))
}
