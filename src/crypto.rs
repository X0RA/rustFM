use aes_gcm::{
    AeadCore, Aes256Gcm, KeyInit, Nonce, Tag,
    aead::{AeadInPlace, OsRng},
};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};

pub struct TokenCipher(Option<Aes256Gcm>);

impl TokenCipher {
    pub fn new(secret: &str) -> Self {
        Self((!secret.is_empty()).then(|| Aes256Gcm::new(&Sha256::digest(secret))))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub fn seal(&self, value: &str) -> Result<String> {
        let Some(cipher) = &self.0 else {
            return Ok(value.to_owned());
        };
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let mut buf = value.as_bytes().to_vec();
        let tag = cipher
            .encrypt_in_place_detached(&nonce, b"", &mut buf)
            .ok()
            .context("token encryption failed")?;
        Ok(format!(
            "gcm:{}:{}:{}",
            hex::encode(nonce),
            hex::encode(buf),
            hex::encode(tag)
        ))
    }

    // The old Node crypto implementation stored IV, ciphertext and tag separately.
    pub fn open(&self, value: &str) -> Result<String> {
        let Some(encoded) = value.strip_prefix("gcm:") else {
            return Ok(value.to_owned());
        };
        let cipher = self
            .0
            .as_ref()
            .context("encrypted tokens require TOKEN_CRYPTO_KEY")?;
        let mut parts = encoded.split(':');
        let mut next = || hex::decode(parts.next()?).ok();
        let iv = next().context("invalid token IV")?;
        let mut buf = next().context("invalid token ciphertext")?;
        let tag = next().context("invalid token tag")?;
        ensure!(
            parts.next().is_none() && iv.len() == 12 && tag.len() == 16,
            "invalid encrypted token format"
        );
        cipher
            .decrypt_in_place_detached(Nonce::from_slice(&iv), b"", &mut buf, Tag::from_slice(&tag))
            .ok()
            .context("token decryption failed, check TOKEN_CRYPTO_KEY")?;
        String::from_utf8(buf)
            .ok()
            .context("invalid token encoding")
    }
}
