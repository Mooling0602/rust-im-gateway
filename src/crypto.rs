//! 凭据与 payload 的信封加密。
//!
//! 主密钥来自配置 `gateway.master_key`（base64 32 字节）或 `gateway.master_key_file`；
//! 文件不存在时生成新密钥并以 0600 权限保存。

use std::{
    fs,
    io::{Read, Write},
    path::Path,
};

use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::STANDARD};
use chacha20poly1305::{
    KeyInit, XChaCha20Poly1305, XNonce,
    aead::{Aead, Payload},
};

use crate::config::GatewayConfig;

const NONCE_LEN: usize = 24;

/// XChaCha20-Poly1305 信封加密器。
pub struct Crypto {
    cipher: XChaCha20Poly1305,
}

/// 加密结果，nonce 与密文分开存储。
#[derive(Clone, Debug)]
pub struct Sealed {
    pub nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
}

impl Crypto {
    /// 从配置或密钥文件加载主密钥。
    pub fn load_or_create(config: &GatewayConfig) -> Result<Self> {
        let key = if let Some(raw) = &config.master_key {
            decode_key(raw).context("decode gateway.master_key")?
        } else {
            load_or_create_key_file(Path::new(&config.master_key_file))?
        };
        Ok(Self::from_key(key))
    }

    pub fn from_key(key: [u8; 32]) -> Self {
        let cipher = XChaCha20Poly1305::new_from_slice(&key).expect("32-byte key");
        Self { cipher }
    }

    /// 加密并返回随机 nonce。
    pub fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<Sealed> {
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
        let ciphertext = self
            .cipher
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| anyhow::anyhow!("encrypt failed"))?;
        Ok(Sealed {
            nonce: nonce.to_vec(),
            ciphertext,
        })
    }

    /// 解密并校验 AAD。
    pub fn open(&self, aad: &[u8], nonce: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>> {
        if nonce.len() != NONCE_LEN {
            bail!("invalid nonce length: {}", nonce.len());
        }
        self.cipher
            .decrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad,
                },
            )
            .map_err(|_| anyhow::anyhow!("decrypt failed"))
    }
}

fn decode_key(raw: &str) -> Result<[u8; 32]> {
    let bytes = STANDARD
        .decode(raw.trim())
        .context("base64 decode master key")?;
    bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("master key must be 32 bytes"))
}

fn load_or_create_key_file(path: &Path) -> Result<[u8; 32]> {
    match fs::File::open(path) {
        Ok(mut file) => {
            let metadata = file
                .metadata()
                .with_context(|| format!("stat master key {}", path.display()))?;
            if !metadata.is_file() {
                bail!("master key {} is not a regular file", path.display());
            }
            ensure_key_permissions(path, &file)?;
            let mut raw = String::new();
            file.read_to_string(&mut raw)
                .with_context(|| format!("read master key {}", path.display()))?;
            decode_key(&raw).with_context(|| format!("parse master key {}", path.display()))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let mut key = [0u8; 32];
            getrandom::fill(&mut key).map_err(|err| anyhow::anyhow!("getrandom: {err}"))?;
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)
                    .with_context(|| format!("create {}", parent.display()))?;
            }
            let encoded = STANDARD.encode(key);
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options
                .open(path)
                .with_context(|| format!("create master key {}", path.display()))?;
            file.write_all(encoded.as_bytes())
                .with_context(|| format!("write master key {}", path.display()))?;
            tracing::warn!(path = %path.display(), "generated new master key; back it up");
            Ok(key)
        }
        Err(err) => Err(err).with_context(|| format!("open master key {}", path.display())),
    }
}

#[cfg(unix)]
fn ensure_key_permissions(path: &Path, file: &fs::File) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let metadata = file
        .metadata()
        .with_context(|| format!("stat master key {}", path.display()))?;
    let mode = metadata.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod master key {}", path.display()))?;
        tracing::warn!(path = %path.display(), "tightened master key permissions to 0600");
    }
    Ok(())
}

#[cfg(not(unix))]
fn ensure_key_permissions(_path: &Path, _file: &fs::File) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_open_roundtrip() {
        let crypto = Crypto::from_key([7u8; 32]);
        let sealed = crypto.seal(b"job-1", b"hello").expect("seal");
        let opened = crypto
            .open(b"job-1", &sealed.nonce, &sealed.ciphertext)
            .expect("open");
        assert_eq!(opened, b"hello");
    }

    #[test]
    fn wrong_aad_fails() {
        let crypto = Crypto::from_key([7u8; 32]);
        let sealed = crypto.seal(b"job-1", b"hello").expect("seal");
        assert!(
            crypto
                .open(b"job-2", &sealed.nonce, &sealed.ciphertext)
                .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn generated_key_file_is_private() {
        use std::os::unix::fs::PermissionsExt;

        let path = std::env::temp_dir().join(format!("im-gateway-key-{}", uuid::Uuid::now_v7()));
        let _ = load_or_create_key_file(&path).expect("create key");
        let mode = fs::metadata(&path).expect("stat key").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        fs::remove_file(&path).expect("remove key");
    }

    #[cfg(unix)]
    #[test]
    fn insecure_key_file_is_tightened() {
        use std::os::unix::fs::PermissionsExt;

        let path = std::env::temp_dir().join(format!("im-gateway-key-{}", uuid::Uuid::now_v7()));
        fs::write(&path, STANDARD.encode([9u8; 32])).expect("write key");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("set key mode");
        load_or_create_key_file(&path).expect("load key");
        let mode = fs::metadata(&path).expect("stat key").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        fs::remove_file(&path).expect("remove key");
    }

    #[cfg(unix)]
    #[test]
    fn directory_key_path_is_rejected_without_chmod() {
        use std::os::unix::fs::PermissionsExt;

        let path =
            std::env::temp_dir().join(format!("im-gateway-key-dir-{}", uuid::Uuid::now_v7()));
        fs::create_dir(&path).expect("create directory");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("set directory mode");

        let err = load_or_create_key_file(&path).expect_err("directory must be rejected");
        assert!(format!("{err}").contains("not a regular file"));
        let mode = fs::metadata(&path)
            .expect("stat directory")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o755, "directory mode must not be changed");
        fs::remove_dir(&path).expect("remove directory");
    }
}
