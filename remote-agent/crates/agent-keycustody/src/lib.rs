//! Key custody abstraction for signing and verification keys.
//!
//! Two providers ship here:
//!
//! - [`FileKeyCustody`] stores PKCS#8 key material in a `0700` directory with
//!   `0600` files, atomic replacement, `flock` coordination, key versions, and
//!   rotation/revocation metadata. It is a development and single-host
//!   operational provider, not an HSM.
//! - [`TokenKeyCustody`] drives an opaque [`TokenSigner`] so a PKCS#11/HSM
//!   backend can be plugged in without changing callers. [`MockPkcs11Token`] is
//!   an in-memory token used by tests; it deliberately has no private-key
//!   export method.
//!
//! [`MemoryKeyCustody`] is an in-process provider for tests. No provider here
//! claims hardware-backed custody.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};

pub const KEYCUSTODY_SCHEMA_VERSION: u32 = 1;
pub const MAX_KEY_ID_CHARS: usize = 128;
pub const MAX_KEY_VERSIONS: usize = 16;
pub const MAX_METADATA_BYTES: usize = 64 * 1024;
pub const MAX_PRIVATE_KEY_BYTES: usize = 16 * 1024;
pub const MAX_SIGNATURE_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyAlgorithm {
    Ed25519,
}

impl KeyAlgorithm {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ed25519 => "ed25519",
        }
    }
}

/// One immutable public version of a logical key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyVersion {
    pub version: u32,
    pub public_key_hex: String,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotated_at_ms: Option<u64>,
    #[serde(default)]
    pub revoked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at_ms: Option<u64>,
}

/// Public metadata for a logical key and all of its versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyMetadata {
    pub schema_version: u32,
    pub key_id: String,
    pub algorithm: KeyAlgorithm,
    pub current_version: u32,
    pub versions: Vec<KeyVersion>,
}

impl KeyMetadata {
    pub fn current(&self) -> Option<&KeyVersion> {
        self.versions
            .iter()
            .find(|version| version.version == self.current_version)
    }

    pub fn version(&self, version: u32) -> Option<&KeyVersion> {
        self.versions.iter().find(|entry| entry.version == version)
    }

    pub fn is_revoked(&self) -> bool {
        self.current().is_some_and(|version| version.revoked)
    }

    fn validate(&self) -> Result<(), KeyCustodyError> {
        if self.schema_version != KEYCUSTODY_SCHEMA_VERSION {
            return Err(KeyCustodyError::CorruptMetadata);
        }
        validate_key_id(&self.key_id)?;
        if self.versions.is_empty() || self.versions.len() > MAX_KEY_VERSIONS {
            return Err(KeyCustodyError::CorruptMetadata);
        }
        if self.current().is_none() {
            return Err(KeyCustodyError::CorruptMetadata);
        }
        let mut previous = 0;
        for version in &self.versions {
            if version.version == 0 || version.version <= previous {
                return Err(KeyCustodyError::CorruptMetadata);
            }
            previous = version.version;
            if decode_hex(&version.public_key_hex, 32).is_err() {
                return Err(KeyCustodyError::CorruptMetadata);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicKey {
    pub key_id: String,
    pub version: u32,
    pub algorithm: KeyAlgorithm,
    pub bytes: Vec<u8>,
    pub revoked: bool,
}

/// A signature that identifies exactly which key version produced it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signature {
    pub key_id: String,
    pub version: u32,
    pub algorithm: KeyAlgorithm,
    pub signature_hex: String,
}

impl Signature {
    pub fn bytes(&self) -> Result<Vec<u8>, KeyCustodyError> {
        decode_hex(&self.signature_hex, 64)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum KeyCustodyError {
    #[error("invalid key id")]
    InvalidKeyId,
    #[error("key `{0}` was not found")]
    NotFound(String),
    #[error("key version {version} was not found for `{key_id}`")]
    VersionNotFound { key_id: String, version: u32 },
    #[error("key `{0}` is revoked")]
    Revoked(String),
    #[error("key `{0}` already exists")]
    AlreadyExists(String),
    #[error("too many key versions for `{0}`")]
    TooManyVersions(String),
    #[error("key material is corrupt")]
    CorruptKey,
    #[error("key metadata is corrupt")]
    CorruptMetadata,
    #[error("key material has insecure permissions")]
    InsecurePermissions,
    #[error("cryptographic operation failed")]
    Crypto,
    #[error("randomness is unavailable")]
    Randomness,
    #[error("token backend failed: {0}")]
    Token(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("lock is poisoned")]
    LockPoisoned,
}

/// The provider-independent custody interface.
pub trait KeyCustody: Send + Sync + std::fmt::Debug {
    /// Generate version 1 of a new logical key.
    fn generate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError>;
    fn metadata(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError>;
    fn keys(&self) -> Result<Vec<KeyMetadata>, KeyCustodyError>;
    fn public_key(&self, key_id: &str, version: Option<u32>) -> Result<PublicKey, KeyCustodyError>;
    /// Sign with the current, non-revoked version.
    fn sign(&self, key_id: &str, data: &[u8]) -> Result<Signature, KeyCustodyError>;
    /// Verify a signature and reject a revoked key version.
    fn verify(&self, signature: &Signature, data: &[u8]) -> Result<(), KeyCustodyError>;
    /// Create the next version and make it current.
    fn rotate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError>;
    /// Revoke one version, or the current version when `version` is `None`.
    fn revoke(&self, key_id: &str, version: Option<u32>) -> Result<KeyMetadata, KeyCustodyError>;
}

fn validate_key_id(key_id: &str) -> Result<(), KeyCustodyError> {
    if key_id.is_empty()
        || key_id.chars().count() > MAX_KEY_ID_CHARS
        || !key_id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "-_.:".contains(character))
    {
        return Err(KeyCustodyError::InvalidKeyId);
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

fn generate_ed25519() -> Result<(Vec<u8>, Vec<u8>), KeyCustodyError> {
    let random = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&random)
        .map_err(|_| KeyCustodyError::Randomness)?
        .as_ref()
        .to_vec();
    let key_pair = Ed25519KeyPair::from_pkcs8(&pkcs8).map_err(|_| KeyCustodyError::CorruptKey)?;
    Ok((pkcs8, key_pair.public_key().as_ref().to_vec()))
}

fn sign_ed25519(pkcs8: &[u8], data: &[u8]) -> Result<Vec<u8>, KeyCustodyError> {
    let key_pair = Ed25519KeyPair::from_pkcs8(pkcs8).map_err(|_| KeyCustodyError::CorruptKey)?;
    Ok(key_pair.sign(data).as_ref().to_vec())
}

fn verify_ed25519(public_key: &[u8], data: &[u8], signature: &[u8]) -> Result<(), KeyCustodyError> {
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(data, signature)
        .map_err(|_| KeyCustodyError::Crypto)
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn decode_hex(value: &str, expected_len: usize) -> Result<Vec<u8>, KeyCustodyError> {
    if value.len() != expected_len * 2 {
        return Err(KeyCustodyError::CorruptKey);
    }
    let mut output = Vec::with_capacity(expected_len);
    let bytes = value.as_bytes();
    for index in (0..bytes.len()).step_by(2) {
        let high = hex_value(bytes[index]).ok_or(KeyCustodyError::CorruptKey)?;
        let low = hex_value(bytes[index + 1]).ok_or(KeyCustodyError::CorruptKey)?;
        output.push((high << 4) | low);
    }
    Ok(output)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// File provider
// ---------------------------------------------------------------------------

/// A `0700`/`0600` file-backed provider with atomic replacement and `flock`.
///
/// The private key never appears in `Debug`, serialized metadata, or errors.
/// This is a development/single-host provider; it is not an HSM.
pub struct FileKeyCustody {
    root: PathBuf,
    lock_file: File,
    process_lock: Mutex<()>,
    strict_permissions: bool,
}

impl std::fmt::Debug for FileKeyCustody {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FileKeyCustody")
            .field("root", &self.root)
            .field("strict_permissions", &self.strict_permissions)
            .finish_non_exhaustive()
    }
}

struct FileLock<'a> {
    file: &'a File,
}

impl Drop for FileLock<'_> {
    fn drop(&mut self) {
        // SAFETY: the descriptor belongs to `lock_file` and stays open.
        unsafe {
            libc::flock(
                std::os::unix::io::AsRawFd::as_raw_fd(self.file),
                libc::LOCK_UN,
            );
        }
    }
}

impl FileKeyCustody {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, KeyCustodyError> {
        Self::open_with_permissions(root, true)
    }

    /// Open with strict `0700`/`0600` enforcement. Disabling strict mode is for
    /// tests that need to simulate a misconfigured filesystem.
    pub fn open_with_permissions(
        root: impl AsRef<Path>,
        strict_permissions: bool,
    ) -> Result<Self, KeyCustodyError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        fs::create_dir_all(root.join("keys"))?;
        fs::set_permissions(root.join("keys"), fs::Permissions::from_mode(0o700))?;
        let lock_path = root.join(".lock");
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&lock_path)?;
        let metadata = lock_file.metadata()?;
        if strict_permissions && metadata.permissions().mode() & 0o077 != 0 {
            return Err(KeyCustodyError::InsecurePermissions);
        }
        Ok(Self {
            root,
            lock_file,
            process_lock: Mutex::new(()),
            strict_permissions,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn acquire(&self, exclusive: bool) -> Result<FileLock<'_>, KeyCustodyError> {
        let _guard = self
            .process_lock
            .lock()
            .map_err(|_| KeyCustodyError::LockPoisoned)?;
        let operation = if exclusive {
            libc::LOCK_EX
        } else {
            libc::LOCK_SH
        };
        // SAFETY: the descriptor is valid for the lifetime of `self`.
        let result = unsafe {
            libc::flock(
                std::os::unix::io::AsRawFd::as_raw_fd(&self.lock_file),
                operation,
            )
        };
        if result != 0 {
            return Err(KeyCustodyError::Io(std::io::Error::last_os_error()));
        }
        Ok(FileLock {
            file: &self.lock_file,
        })
    }

    fn key_dir(&self, key_id: &str) -> PathBuf {
        self.root.join("keys").join(key_id)
    }

    fn metadata_path(&self, key_id: &str) -> PathBuf {
        self.key_dir(key_id).join("meta.json")
    }

    fn private_path(&self, key_id: &str, version: u32) -> PathBuf {
        self.key_dir(key_id).join(format!("v{version}.key"))
    }

    fn ensure_key_dir(&self, key_id: &str) -> Result<(), KeyCustodyError> {
        let dir = self.key_dir(key_id);
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }

    fn load_metadata(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        let path = self.metadata_path(key_id);
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(KeyCustodyError::NotFound(key_id.to_owned()));
            }
            Err(error) => return Err(KeyCustodyError::Io(error)),
        };
        let mut buffer = Vec::new();
        std::io::Read::by_ref(&mut file)
            .take((MAX_METADATA_BYTES + 1) as u64)
            .read_to_end(&mut buffer)?;
        if buffer.len() > MAX_METADATA_BYTES {
            return Err(KeyCustodyError::CorruptMetadata);
        }
        let metadata: KeyMetadata = serde_json::from_slice(&buffer)?;
        metadata.validate()?;
        if metadata.key_id != key_id {
            return Err(KeyCustodyError::CorruptMetadata);
        }
        Ok(metadata)
    }

    fn store_metadata(&self, metadata: &KeyMetadata) -> Result<(), KeyCustodyError> {
        metadata.validate()?;
        let bytes = serde_json::to_vec_pretty(metadata)?;
        if bytes.len() > MAX_METADATA_BYTES {
            return Err(KeyCustodyError::CorruptMetadata);
        }
        atomic_write(&self.metadata_path(&metadata.key_id), &bytes, 0o600)
    }

    fn read_private(&self, key_id: &str, version: u32) -> Result<Vec<u8>, KeyCustodyError> {
        let path = self.private_path(key_id, version);
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(KeyCustodyError::VersionNotFound {
                    key_id: key_id.to_owned(),
                    version,
                });
            }
            Err(error) => return Err(KeyCustodyError::Io(error)),
        };
        if self.strict_permissions && file.metadata()?.permissions().mode() & 0o077 != 0 {
            return Err(KeyCustodyError::InsecurePermissions);
        }
        let mut buffer = Vec::new();
        std::io::Read::by_ref(&mut file)
            .take((MAX_PRIVATE_KEY_BYTES + 1) as u64)
            .read_to_end(&mut buffer)?;
        if buffer.is_empty() || buffer.len() > MAX_PRIVATE_KEY_BYTES {
            return Err(KeyCustodyError::CorruptKey);
        }
        Ok(buffer)
    }

    fn write_private(
        &self,
        key_id: &str,
        version: u32,
        pkcs8: &[u8],
    ) -> Result<(), KeyCustodyError> {
        atomic_write(&self.private_path(key_id, version), pkcs8, 0o600)
    }

    fn new_version(version: u32, public_key: Vec<u8>) -> KeyVersion {
        KeyVersion {
            version,
            public_key_hex: encode_hex(&public_key),
            created_at_ms: now_ms(),
            rotated_at_ms: None,
            revoked: false,
            revoked_at_ms: None,
        }
    }
}

impl KeyCustody for FileKeyCustody {
    fn generate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        let _lock = self.acquire(true)?;
        if self.metadata_path(key_id).exists() {
            return Err(KeyCustodyError::AlreadyExists(key_id.to_owned()));
        }
        self.ensure_key_dir(key_id)?;
        let (pkcs8, public_key) = generate_ed25519()?;
        self.write_private(key_id, 1, &pkcs8)?;
        let metadata = KeyMetadata {
            schema_version: KEYCUSTODY_SCHEMA_VERSION,
            key_id: key_id.to_owned(),
            algorithm: KeyAlgorithm::Ed25519,
            current_version: 1,
            versions: vec![Self::new_version(1, public_key)],
        };
        self.store_metadata(&metadata)?;
        Ok(metadata)
    }

    fn metadata(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        let _lock = self.acquire(false)?;
        self.load_metadata(key_id)
    }

    fn keys(&self) -> Result<Vec<KeyMetadata>, KeyCustodyError> {
        let _lock = self.acquire(false)?;
        let entries = match fs::read_dir(self.root.join("keys")) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(KeyCustodyError::Io(error)),
        };
        let mut keys = Vec::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if validate_key_id(&name).is_err() {
                continue;
            }
            if let Ok(metadata) = self.load_metadata(&name) {
                keys.push(metadata);
            }
        }
        keys.sort_by(|left, right| left.key_id.cmp(&right.key_id));
        Ok(keys)
    }

    fn public_key(&self, key_id: &str, version: Option<u32>) -> Result<PublicKey, KeyCustodyError> {
        validate_key_id(key_id)?;
        let _lock = self.acquire(false)?;
        let metadata = self.load_metadata(key_id)?;
        let version_number = version.unwrap_or(metadata.current_version);
        let entry =
            metadata
                .version(version_number)
                .ok_or_else(|| KeyCustodyError::VersionNotFound {
                    key_id: key_id.to_owned(),
                    version: version_number,
                })?;
        Ok(PublicKey {
            key_id: key_id.to_owned(),
            version: version_number,
            algorithm: metadata.algorithm,
            bytes: decode_hex(&entry.public_key_hex, 32)?,
            revoked: entry.revoked,
        })
    }

    fn sign(&self, key_id: &str, data: &[u8]) -> Result<Signature, KeyCustodyError> {
        validate_key_id(key_id)?;
        let _lock = self.acquire(false)?;
        let metadata = self.load_metadata(key_id)?;
        let version = metadata.current().ok_or(KeyCustodyError::CorruptMetadata)?;
        if version.revoked {
            return Err(KeyCustodyError::Revoked(key_id.to_owned()));
        }
        let pkcs8 = self.read_private(key_id, version.version)?;
        let signature = sign_ed25519(&pkcs8, data)?;
        Ok(Signature {
            key_id: key_id.to_owned(),
            version: version.version,
            algorithm: metadata.algorithm,
            signature_hex: encode_hex(&signature),
        })
    }

    fn verify(&self, signature: &Signature, data: &[u8]) -> Result<(), KeyCustodyError> {
        validate_key_id(&signature.key_id)?;
        let _lock = self.acquire(false)?;
        let metadata = self.load_metadata(&signature.key_id)?;
        let version = metadata.version(signature.version).ok_or_else(|| {
            KeyCustodyError::VersionNotFound {
                key_id: signature.key_id.clone(),
                version: signature.version,
            }
        })?;
        if version.revoked {
            return Err(KeyCustodyError::Revoked(signature.key_id.clone()));
        }
        let public_key = decode_hex(&version.public_key_hex, 32)?;
        let signature_bytes = signature.bytes()?;
        verify_ed25519(&public_key, data, &signature_bytes)
    }

    fn rotate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        let _lock = self.acquire(true)?;
        let mut metadata = self.load_metadata(key_id)?;
        if metadata.is_revoked() {
            return Err(KeyCustodyError::Revoked(key_id.to_owned()));
        }
        if metadata.versions.len() >= MAX_KEY_VERSIONS {
            return Err(KeyCustodyError::TooManyVersions(key_id.to_owned()));
        }
        let next = metadata.current_version.saturating_add(1);
        let (pkcs8, public_key) = generate_ed25519()?;
        self.write_private(key_id, next, &pkcs8)?;
        if let Some(current) = metadata
            .versions
            .iter_mut()
            .find(|version| version.version == metadata.current_version)
        {
            current.rotated_at_ms = Some(now_ms());
        }
        metadata.versions.push(Self::new_version(next, public_key));
        metadata.current_version = next;
        self.store_metadata(&metadata)?;
        Ok(metadata)
    }

    fn revoke(&self, key_id: &str, version: Option<u32>) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        let _lock = self.acquire(true)?;
        let mut metadata = self.load_metadata(key_id)?;
        let target = version.unwrap_or(metadata.current_version);
        let entry = metadata
            .versions
            .iter_mut()
            .find(|entry| entry.version == target)
            .ok_or_else(|| KeyCustodyError::VersionNotFound {
                key_id: key_id.to_owned(),
                version: target,
            })?;
        if !entry.revoked {
            entry.revoked = true;
            entry.revoked_at_ms = Some(now_ms());
            self.store_metadata(&metadata)?;
        }
        Ok(metadata)
    }
}

fn atomic_write(path: &Path, bytes: &[u8], mode: u32) -> Result<(), KeyCustodyError> {
    let parent = path.parent().ok_or(KeyCustodyError::CorruptKey)?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(KeyCustodyError::CorruptKey)?;
    let temp_path = parent.join(format!(
        ".{file_name}.tmp.{}.{}",
        std::process::id(),
        random_suffix()
    ));
    let result = (|| -> Result<(), KeyCustodyError> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&temp_path)?;
        file.set_permissions(fs::Permissions::from_mode(mode))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp_path, path)?;
        let directory = File::open(parent)?;
        directory.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    result
}

fn random_suffix() -> u64 {
    let mut bytes = [0u8; 8];
    if SystemRandom::new().fill(&mut bytes).is_err() {
        return now_ms();
    }
    u64::from_le_bytes(bytes)
}

// ---------------------------------------------------------------------------
// In-process provider
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemoryState {
    keys: BTreeMap<String, MemoryKey>,
}

impl std::fmt::Debug for MemoryState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MemoryState")
            .field("keys", &self.keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

struct MemoryKey {
    metadata: KeyMetadata,
    private: BTreeMap<u32, Vec<u8>>,
}

/// An in-process provider for tests and development. It has the same version
/// and revocation semantics as the file provider but no persistence.
#[derive(Debug, Default)]
pub struct MemoryKeyCustody {
    state: Mutex<MemoryState>,
}

impl MemoryKeyCustody {
    pub fn new() -> Self {
        Self::default()
    }

    fn with_state<T>(
        &self,
        operation: impl FnOnce(&mut MemoryState) -> Result<T, KeyCustodyError>,
    ) -> Result<T, KeyCustodyError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| KeyCustodyError::LockPoisoned)?;
        operation(&mut state)
    }
}

impl KeyCustody for MemoryKeyCustody {
    fn generate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            if state.keys.contains_key(key_id) {
                return Err(KeyCustodyError::AlreadyExists(key_id.to_owned()));
            }
            let (pkcs8, public_key) = generate_ed25519()?;
            let metadata = KeyMetadata {
                schema_version: KEYCUSTODY_SCHEMA_VERSION,
                key_id: key_id.to_owned(),
                algorithm: KeyAlgorithm::Ed25519,
                current_version: 1,
                versions: vec![KeyVersion {
                    version: 1,
                    public_key_hex: encode_hex(&public_key),
                    created_at_ms: now_ms(),
                    rotated_at_ms: None,
                    revoked: false,
                    revoked_at_ms: None,
                }],
            };
            let mut private = BTreeMap::new();
            private.insert(1, pkcs8);
            state.keys.insert(
                key_id.to_owned(),
                MemoryKey {
                    metadata: metadata.clone(),
                    private,
                },
            );
            Ok(metadata)
        })
    }

    fn metadata(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            state
                .keys
                .get(key_id)
                .map(|key| key.metadata.clone())
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))
        })
    }

    fn keys(&self) -> Result<Vec<KeyMetadata>, KeyCustodyError> {
        self.with_state(|state| {
            Ok(state
                .keys
                .values()
                .map(|key| key.metadata.clone())
                .collect())
        })
    }

    fn public_key(&self, key_id: &str, version: Option<u32>) -> Result<PublicKey, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            let key = state
                .keys
                .get(key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))?;
            let version_number = version.unwrap_or(key.metadata.current_version);
            let entry = key.metadata.version(version_number).ok_or_else(|| {
                KeyCustodyError::VersionNotFound {
                    key_id: key_id.to_owned(),
                    version: version_number,
                }
            })?;
            Ok(PublicKey {
                key_id: key_id.to_owned(),
                version: version_number,
                algorithm: key.metadata.algorithm,
                bytes: decode_hex(&entry.public_key_hex, 32)?,
                revoked: entry.revoked,
            })
        })
    }

    fn sign(&self, key_id: &str, data: &[u8]) -> Result<Signature, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            let key = state
                .keys
                .get(key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))?;
            let version = key
                .metadata
                .current()
                .ok_or(KeyCustodyError::CorruptMetadata)?;
            if version.revoked {
                return Err(KeyCustodyError::Revoked(key_id.to_owned()));
            }
            let private = key
                .private
                .get(&version.version)
                .ok_or(KeyCustodyError::CorruptKey)?;
            let signature = sign_ed25519(private, data)?;
            Ok(Signature {
                key_id: key_id.to_owned(),
                version: version.version,
                algorithm: key.metadata.algorithm,
                signature_hex: encode_hex(&signature),
            })
        })
    }

    fn verify(&self, signature: &Signature, data: &[u8]) -> Result<(), KeyCustodyError> {
        validate_key_id(&signature.key_id)?;
        self.with_state(|state| {
            let key = state
                .keys
                .get(&signature.key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(signature.key_id.clone()))?;
            let version = key.metadata.version(signature.version).ok_or_else(|| {
                KeyCustodyError::VersionNotFound {
                    key_id: signature.key_id.clone(),
                    version: signature.version,
                }
            })?;
            if version.revoked {
                return Err(KeyCustodyError::Revoked(signature.key_id.clone()));
            }
            let public_key = decode_hex(&version.public_key_hex, 32)?;
            let signature_bytes = signature.bytes()?;
            verify_ed25519(&public_key, data, &signature_bytes)
        })
    }

    fn rotate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            let key = state
                .keys
                .get_mut(key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))?;
            if key.metadata.is_revoked() {
                return Err(KeyCustodyError::Revoked(key_id.to_owned()));
            }
            if key.metadata.versions.len() >= MAX_KEY_VERSIONS {
                return Err(KeyCustodyError::TooManyVersions(key_id.to_owned()));
            }
            let next = key.metadata.current_version.saturating_add(1);
            let (pkcs8, public_key) = generate_ed25519()?;
            if let Some(current) = key
                .metadata
                .versions
                .iter_mut()
                .find(|version| version.version == key.metadata.current_version)
            {
                current.rotated_at_ms = Some(now_ms());
            }
            key.metadata.versions.push(KeyVersion {
                version: next,
                public_key_hex: encode_hex(&public_key),
                created_at_ms: now_ms(),
                rotated_at_ms: None,
                revoked: false,
                revoked_at_ms: None,
            });
            key.metadata.current_version = next;
            key.private.insert(next, pkcs8);
            Ok(key.metadata.clone())
        })
    }

    fn revoke(&self, key_id: &str, version: Option<u32>) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            let key = state
                .keys
                .get_mut(key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))?;
            let target = version.unwrap_or(key.metadata.current_version);
            let entry = key
                .metadata
                .versions
                .iter_mut()
                .find(|entry| entry.version == target)
                .ok_or_else(|| KeyCustodyError::VersionNotFound {
                    key_id: key_id.to_owned(),
                    version: target,
                })?;
            if !entry.revoked {
                entry.revoked = true;
                entry.revoked_at_ms = Some(now_ms());
            }
            Ok(key.metadata.clone())
        })
    }
}

// ---------------------------------------------------------------------------
// Opaque token provider (PKCS#11-shaped)
// ---------------------------------------------------------------------------

/// An opaque signing token. A real PKCS#11/HSM adapter implements this trait by
/// using `C_Sign`/`C_Verify` against a session; key material never leaves the
/// token.
pub trait TokenSigner: Send + Sync + std::fmt::Debug {
    fn provider_name(&self) -> &'static str;
    /// Create a new key under `label` and return its raw Ed25519 public key.
    fn generate(&self, label: &str) -> Result<Vec<u8>, KeyCustodyError>;
    fn sign(&self, label: &str, data: &[u8]) -> Result<Vec<u8>, KeyCustodyError>;
    fn delete(&self, label: &str) -> Result<(), KeyCustodyError>;
}

#[derive(Debug, Default)]
struct MockTokenState {
    keys: BTreeMap<String, Vec<u8>>,
}

/// An in-memory stand-in for a PKCS#11 token. It stores key material privately
/// and only exposes generation, signing, and deletion. It is a test double, not
/// a hardware module.
#[derive(Debug, Default)]
pub struct MockPkcs11Token {
    state: Mutex<MockTokenState>,
}

impl MockPkcs11Token {
    pub fn new() -> Self {
        Self::default()
    }
}

impl TokenSigner for MockPkcs11Token {
    fn provider_name(&self) -> &'static str {
        "mock-pkcs11"
    }

    fn generate(&self, label: &str) -> Result<Vec<u8>, KeyCustodyError> {
        validate_key_id(label)?;
        let (pkcs8, public_key) = generate_ed25519()?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| KeyCustodyError::LockPoisoned)?;
        if state.keys.insert(label.to_owned(), pkcs8).is_some() {
            return Err(KeyCustodyError::AlreadyExists(label.to_owned()));
        }
        Ok(public_key)
    }

    fn sign(&self, label: &str, data: &[u8]) -> Result<Vec<u8>, KeyCustodyError> {
        let state = self
            .state
            .lock()
            .map_err(|_| KeyCustodyError::LockPoisoned)?;
        let pkcs8 = state
            .keys
            .get(label)
            .ok_or_else(|| KeyCustodyError::NotFound(label.to_owned()))?;
        sign_ed25519(pkcs8, data)
    }

    fn delete(&self, label: &str) -> Result<(), KeyCustodyError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| KeyCustodyError::LockPoisoned)?;
        state
            .keys
            .remove(label)
            .map(|_| ())
            .ok_or_else(|| KeyCustodyError::NotFound(label.to_owned()))
    }
}

/// A [`KeyCustody`] backed by an opaque [`TokenSigner`].
///
/// Metadata lives in memory because a token does not need to store caller
/// bookkeeping. Callers that need durable metadata can persist
/// [`KeyMetadata`] themselves.
pub struct TokenKeyCustody<T: TokenSigner> {
    token: T,
    state: Mutex<BTreeMap<String, KeyMetadata>>,
}

impl<T: TokenSigner> std::fmt::Debug for TokenKeyCustody<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TokenKeyCustody")
            .field("provider", &self.token.provider_name())
            .finish_non_exhaustive()
    }
}

impl<T: TokenSigner> TokenKeyCustody<T> {
    pub fn new(token: T) -> Self {
        Self {
            token,
            state: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn provider_name(&self) -> &'static str {
        self.token.provider_name()
    }

    fn token_label(key_id: &str, version: u32) -> String {
        format!("{key_id}:v{version}")
    }

    fn with_state<U>(
        &self,
        operation: impl FnOnce(&mut BTreeMap<String, KeyMetadata>) -> Result<U, KeyCustodyError>,
    ) -> Result<U, KeyCustodyError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| KeyCustodyError::LockPoisoned)?;
        operation(&mut state)
    }
}

impl<T: TokenSigner> KeyCustody for TokenKeyCustody<T> {
    fn generate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            if state.contains_key(key_id) {
                return Err(KeyCustodyError::AlreadyExists(key_id.to_owned()));
            }
            let label = Self::token_label(key_id, 1);
            let public_key = self.token.generate(&label)?;
            let metadata = KeyMetadata {
                schema_version: KEYCUSTODY_SCHEMA_VERSION,
                key_id: key_id.to_owned(),
                algorithm: KeyAlgorithm::Ed25519,
                current_version: 1,
                versions: vec![KeyVersion {
                    version: 1,
                    public_key_hex: encode_hex(&public_key),
                    created_at_ms: now_ms(),
                    rotated_at_ms: None,
                    revoked: false,
                    revoked_at_ms: None,
                }],
            };
            state.insert(key_id.to_owned(), metadata.clone());
            Ok(metadata)
        })
    }

    fn metadata(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        validate_key_id(key_id)?;
        self.with_state(|state| {
            state
                .get(key_id)
                .cloned()
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))
        })
    }

    fn keys(&self) -> Result<Vec<KeyMetadata>, KeyCustodyError> {
        self.with_state(|state| Ok(state.values().cloned().collect()))
    }

    fn public_key(&self, key_id: &str, version: Option<u32>) -> Result<PublicKey, KeyCustodyError> {
        let metadata = self.metadata(key_id)?;
        let version_number = version.unwrap_or(metadata.current_version);
        let entry =
            metadata
                .version(version_number)
                .ok_or_else(|| KeyCustodyError::VersionNotFound {
                    key_id: key_id.to_owned(),
                    version: version_number,
                })?;
        Ok(PublicKey {
            key_id: key_id.to_owned(),
            version: version_number,
            algorithm: metadata.algorithm,
            bytes: decode_hex(&entry.public_key_hex, 32)?,
            revoked: entry.revoked,
        })
    }

    fn sign(&self, key_id: &str, data: &[u8]) -> Result<Signature, KeyCustodyError> {
        let metadata = self.metadata(key_id)?;
        let version = metadata.current().ok_or(KeyCustodyError::CorruptMetadata)?;
        if version.revoked {
            return Err(KeyCustodyError::Revoked(key_id.to_owned()));
        }
        let label = Self::token_label(key_id, version.version);
        let signature = self.token.sign(&label, data)?;
        Ok(Signature {
            key_id: key_id.to_owned(),
            version: version.version,
            algorithm: metadata.algorithm,
            signature_hex: encode_hex(&signature),
        })
    }

    fn verify(&self, signature: &Signature, data: &[u8]) -> Result<(), KeyCustodyError> {
        let metadata = self.metadata(&signature.key_id)?;
        let version = metadata.version(signature.version).ok_or_else(|| {
            KeyCustodyError::VersionNotFound {
                key_id: signature.key_id.clone(),
                version: signature.version,
            }
        })?;
        if version.revoked {
            return Err(KeyCustodyError::Revoked(signature.key_id.clone()));
        }
        let public_key = decode_hex(&version.public_key_hex, 32)?;
        let signature_bytes = signature.bytes()?;
        verify_ed25519(&public_key, data, &signature_bytes)
    }

    fn rotate(&self, key_id: &str) -> Result<KeyMetadata, KeyCustodyError> {
        self.with_state(|state| {
            let metadata = state
                .get_mut(key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))?;
            if metadata.is_revoked() {
                return Err(KeyCustodyError::Revoked(key_id.to_owned()));
            }
            if metadata.versions.len() >= MAX_KEY_VERSIONS {
                return Err(KeyCustodyError::TooManyVersions(key_id.to_owned()));
            }
            let next = metadata.current_version.saturating_add(1);
            let label = Self::token_label(key_id, next);
            let public_key = self.token.generate(&label)?;
            if let Some(current) = metadata
                .versions
                .iter_mut()
                .find(|version| version.version == metadata.current_version)
            {
                current.rotated_at_ms = Some(now_ms());
            }
            metadata.versions.push(KeyVersion {
                version: next,
                public_key_hex: encode_hex(&public_key),
                created_at_ms: now_ms(),
                rotated_at_ms: None,
                revoked: false,
                revoked_at_ms: None,
            });
            metadata.current_version = next;
            Ok(metadata.clone())
        })
    }

    fn revoke(&self, key_id: &str, version: Option<u32>) -> Result<KeyMetadata, KeyCustodyError> {
        let metadata = self.with_state(|state| {
            let metadata = state
                .get_mut(key_id)
                .ok_or_else(|| KeyCustodyError::NotFound(key_id.to_owned()))?;
            let target = version.unwrap_or(metadata.current_version);
            let entry = metadata
                .versions
                .iter_mut()
                .find(|entry| entry.version == target)
                .ok_or_else(|| KeyCustodyError::VersionNotFound {
                    key_id: key_id.to_owned(),
                    version: target,
                })?;
            if !entry.revoked {
                entry.revoked = true;
                entry.revoked_at_ms = Some(now_ms());
            }
            Ok(metadata.clone())
        })?;
        let target = version.unwrap_or(metadata.current_version);
        let _ = self.token.delete(&Self::token_label(key_id, target));
        Ok(metadata)
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "keycustody-{name}-{}-{}",
            std::process::id(),
            random_suffix()
        ));
        let _ = fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn file_provider_signs_verifies_and_rotates() {
        let root = temp_root("sign");
        let custody = FileKeyCustody::open(&root).expect("open");
        let metadata = custody.generate("grant-signing").expect("generate");
        assert_eq!(metadata.current_version, 1);
        assert_eq!(metadata.versions.len(), 1);

        let signature = custody.sign("grant-signing", b"payload").expect("sign");
        custody.verify(&signature, b"payload").expect("verify");
        assert!(custody.verify(&signature, b"other").is_err());

        let rotated = custody.rotate("grant-signing").expect("rotate");
        assert_eq!(rotated.current_version, 2);
        assert_eq!(rotated.versions.len(), 2);
        assert!(rotated.versions[0].rotated_at_ms.is_some());

        let new_signature = custody.sign("grant-signing", b"payload").expect("sign");
        assert_eq!(new_signature.version, 2);
        custody
            .verify(&new_signature, b"payload")
            .expect("verify new");
        // The old signature remains verifiable while the version is not revoked.
        custody.verify(&signature, b"payload").expect("verify old");

        let public = custody.public_key("grant-signing", None).expect("public");
        assert_eq!(public.bytes.len(), 32);
        assert_eq!(public.version, 2);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn file_provider_enforces_permissions() {
        let root = temp_root("perms");
        let custody = FileKeyCustody::open(&root).expect("open");
        custody.generate("audit-signing").expect("generate");
        let key_path = root.join("keys/audit-signing/v1.key");
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o644)).expect("chmod");
        let error = custody
            .sign("audit-signing", b"x")
            .expect_err("permissions");
        assert!(matches!(error, KeyCustodyError::InsecurePermissions));

        let dir_mode = fs::metadata(root.join("keys/audit-signing"))
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn file_provider_rejects_corruption_and_missing_keys() {
        let root = temp_root("corrupt");
        let custody = FileKeyCustody::open(&root).expect("open");
        custody.generate("k1").expect("generate");
        assert!(matches!(
            custody.sign("missing", b"x"),
            Err(KeyCustodyError::NotFound(_))
        ));
        fs::write(root.join("keys/k1/v1.key"), b"not-a-key").expect("write");
        assert!(matches!(
            custody.sign("k1", b"x"),
            Err(KeyCustodyError::CorruptKey)
        ));

        fs::write(root.join("keys/k1/v1.key"), b"short").expect("write");
        fs::write(root.join("keys/k1/meta.json"), b"{not json").expect("write");
        assert!(matches!(
            custody.metadata("k1"),
            Err(KeyCustodyError::Json(_))
        ));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn file_provider_ignores_interrupted_temporary_files() {
        let root = temp_root("interrupted");
        let custody = FileKeyCustody::open(&root).expect("open");
        custody.generate("k1").expect("generate");
        // A crash between write and rename leaves a dot-prefixed temp file.
        fs::write(root.join("keys/k1/.v1.key.tmp.1.2"), b"partial").expect("temp");
        let keys = custody.keys().expect("keys");
        assert_eq!(keys.len(), 1);
        custody
            .verify(&custody.sign("k1", b"data").expect("sign"), b"data")
            .expect("verify");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn revocation_blocks_signing_and_verification() {
        let root = temp_root("revoke");
        let custody = FileKeyCustody::open(&root).expect("open");
        custody.generate("k1").expect("generate");
        let signature = custody.sign("k1", b"data").expect("sign");
        let revoked = custody.revoke("k1", None).expect("revoke");
        assert!(revoked.is_revoked());
        assert!(matches!(
            custody.sign("k1", b"data"),
            Err(KeyCustodyError::Revoked(_))
        ));
        assert!(matches!(
            custody.verify(&signature, b"data"),
            Err(KeyCustodyError::Revoked(_))
        ));
        assert!(matches!(
            custody.rotate("k1"),
            Err(KeyCustodyError::Revoked(_))
        ));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn key_versioning_is_bounded() {
        let root = temp_root("bounded");
        let custody = FileKeyCustody::open(&root).expect("open");
        custody.generate("k1").expect("generate");
        for _ in 1..MAX_KEY_VERSIONS {
            custody.rotate("k1").expect("rotate");
        }
        assert!(matches!(
            custody.rotate("k1"),
            Err(KeyCustodyError::TooManyVersions(_))
        ));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn concurrent_signing_and_rotation_do_not_corrupt_metadata() {
        let root = temp_root("concurrent");
        let custody = std::sync::Arc::new(FileKeyCustody::open(&root).expect("open"));
        custody.generate("k1").expect("generate");
        let mut handles = Vec::new();
        for index in 0..4 {
            let custody = custody.clone();
            handles.push(std::thread::spawn(move || {
                for _ in 0..20 {
                    let signature = custody.sign("k1", b"data").expect("sign");
                    custody.verify(&signature, b"data").expect("verify");
                }
                index
            }));
        }
        let rotator = std::thread::spawn({
            let custody = custody.clone();
            move || custody.rotate("k1").expect("rotate")
        });
        for handle in handles {
            handle.join().expect("join");
        }
        rotator.join().expect("rotate join");
        let metadata = custody.metadata("k1").expect("metadata");
        assert_eq!(metadata.current_version, 2);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn token_provider_hides_private_material_and_versions() {
        let custody = TokenKeyCustody::new(MockPkcs11Token::new());
        assert_eq!(custody.provider_name(), "mock-pkcs11");
        custody.generate("hsm-key").expect("generate");
        let first = custody.sign("hsm-key", b"data").expect("sign");
        custody.verify(&first, b"data").expect("verify");

        let rotated = custody.rotate("hsm-key").expect("rotate");
        assert_eq!(rotated.current_version, 2);
        let second = custody.sign("hsm-key", b"data").expect("sign");
        assert_eq!(second.version, 2);
        custody.verify(&second, b"data").expect("verify");
        custody.verify(&first, b"data").expect("verify old");

        custody.revoke("hsm-key", None).expect("revoke");
        assert!(matches!(
            custody.sign("hsm-key", b"data"),
            Err(KeyCustodyError::Revoked(_))
        ));
    }

    #[test]
    fn invalid_key_ids_are_rejected() {
        let custody = MemoryKeyCustody::new();
        assert!(matches!(
            custody.generate("../escape"),
            Err(KeyCustodyError::InvalidKeyId)
        ));
        assert!(matches!(
            custody.generate(""),
            Err(KeyCustodyError::InvalidKeyId)
        ));
        assert!(matches!(
            custody.generate(&"a".repeat(MAX_KEY_ID_CHARS + 1)),
            Err(KeyCustodyError::InvalidKeyId)
        ));
    }

    #[test]
    fn debug_output_does_not_include_key_material() {
        let root = temp_root("debug");
        let custody = FileKeyCustody::open(&root).expect("open");
        custody.generate("k1").expect("generate");
        let rendered = format!("{custody:?}");
        assert!(!rendered.contains("v1.key"));
        assert!(!rendered.contains(root.join("keys").to_str().unwrap()));
        let _ = fs::remove_dir_all(root);
    }
}
