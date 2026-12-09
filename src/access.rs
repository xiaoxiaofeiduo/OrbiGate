use std::{collections::HashSet, sync::Arc};

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

pub struct ClientAccess {
    name: String,
    key_digest: [u8; 32],
    models: Vec<String>,
}

impl ClientAccess {
    pub fn new(name: String, api_key: &str, models: Vec<String>) -> Result<Self, String> {
        if name.trim().is_empty() {
            return Err("gateway client name must not be blank".into());
        }
        if api_key.is_empty() || !api_key.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(format!("gateway client {name} must have a nonempty API key containing only visible ASCII characters"));
        }

        Ok(Self {
            name,
            key_digest: Sha256::digest(api_key.as_bytes()).into(),
            models,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn allows(&self, model: &str) -> bool {
        self.models.iter().any(|allowed| allowed == model)
    }
}

pub struct AccessControl {
    clients: Vec<Arc<ClientAccess>>,
}

impl AccessControl {
    pub fn new(clients: Vec<ClientAccess>) -> Result<Self, String> {
        if clients.is_empty() {
            return Err(
                "configure at least one [[access.clients]] entry to enable upstream routes".into(),
            );
        }

        let mut names = HashSet::new();
        let mut keys = HashSet::new();
        for client in &clients {
            if !names.insert(&client.name) {
                return Err(format!("duplicate gateway client name: {}", client.name));
            }
            if !keys.insert(client.key_digest) {
                return Err("gateway client API keys must be unique".into());
            }
        }

        Ok(Self {
            clients: clients.into_iter().map(Arc::new).collect(),
        })
    }

    pub(crate) fn authenticate(&self, api_key: &[u8]) -> Option<Arc<ClientAccess>> {
        let digest: [u8; 32] = Sha256::digest(api_key).into();
        self.clients
            .iter()
            .find(|client| bool::from(client.key_digest.ct_eq(&digest)))
            .cloned()
    }
}
