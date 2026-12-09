use std::error::Error;

use aws_lc_rs::{
    aead::{Aad, Nonce, RandomizedNonceKey, AES_256_GCM, NONCE_LEN},
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Upstream,
    Client,
}

impl Kind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Upstream => "upstream",
            Self::Client => "client",
        }
    }
}

pub(crate) struct Vault(RandomizedNonceKey);

impl Vault {
    pub(crate) fn load() -> Result<Option<Self>, Box<dyn Error>> {
        let encoded = match std::env::var("ORBIGATE_CREDENTIAL_KEY") {
            Ok(value) if !value.is_empty() => value,
            Ok(_) | Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(_) => {
                return Err("ORBIGATE_CREDENTIAL_KEY must be 64 hexadecimal characters".into())
            }
        };
        let mut bytes = [0; 32];
        hex::decode_to_slice(encoded, &mut bytes)
            .map_err(|_| "ORBIGATE_CREDENTIAL_KEY must be 64 hexadecimal characters")?;
        let key = RandomizedNonceKey::new(&AES_256_GCM, &bytes);
        bytes.fill(0);
        Ok(Some(Self(key?)))
    }

    pub(crate) fn seal(&self, context: &str, value: &str) -> Result<Vec<u8>, Box<dyn Error>> {
        let mut ciphertext = value.as_bytes().to_vec();
        let nonce = self
            .0
            .seal_in_place_append_tag(Aad::from(context.as_bytes()), &mut ciphertext)?;
        let mut envelope = nonce.as_ref().to_vec();
        envelope.extend(ciphertext);
        Ok(envelope)
    }

    pub(crate) fn open(
        &self,
        context: &str,
        envelope: &mut [u8],
    ) -> Result<String, Box<dyn Error>> {
        let (nonce, ciphertext) = envelope
            .split_at_mut_checked(NONCE_LEN)
            .ok_or("invalid encrypted credential")?;
        let value = self.0.open_in_place(
            Nonce::try_assume_unique_for_key(nonce)?,
            Aad::from(context.as_bytes()),
            ciphertext,
        )?;
        Ok(std::str::from_utf8(value)?.to_owned())
    }

    pub(crate) fn client_key() -> Result<String, aws_lc_rs::error::Unspecified> {
        let mut bytes = [0; 32];
        SystemRandom::new().fill(&mut bytes)?;
        Ok(format!("og-{}", hex::encode(bytes)))
    }
}

pub(crate) fn context(id: &str, kind: &str) -> String {
    format!("orbigate:credential:{kind}:{id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypted_values_require_the_original_context() {
        let vault = Vault(RandomizedNonceKey::new(&AES_256_GCM, &[9; 32]).unwrap());
        let ciphertext = vault.seal("client:one", "example-key").unwrap();
        assert_ne!(ciphertext, vault.seal("client:one", "example-key").unwrap());
        assert_eq!(
            vault.open("client:one", &mut ciphertext.clone()).unwrap(),
            "example-key"
        );
        assert!(vault.open("upstream:one", &mut ciphertext.clone()).is_err());
    }
}
