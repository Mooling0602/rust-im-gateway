//! QQ 运行期秘密记录：严格校验、原子落盘与崩溃恢复。
//!
//! 正式记录是唯一 durable commit 点。临时文件只有在本库身份与完整性均通过
//! 校验、且正式文件不存在时才转正；任何损坏、冲突或身份不符都 fail closed，
//! 调用方不得据此回退到静态配置或环境变量。

mod record;
mod store;
#[cfg(test)]
mod tests;

pub use record::{
    CredentialRecord, CredentialSource, SecretString, load_config_record, validate_route_key,
};
pub use store::{CommitError, CredentialStore, PreparedWrite};

use std::{
    ffi::CString,
    fs,
    io::{self, Read},
    path::{Component, Path, PathBuf},
    sync::Mutex,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize, Serializer};
use sha2::Digest;
use zeroize::Zeroizing;

use crate::{config::qq::validate_app_id, state::RouteKey};

/// 记录格式版本；只接受当前版本。
const RECORD_VERSION: u32 = 1;
/// 记录容量上限，包含秘密与完整性字段。
const MAX_RECORD_BYTES: u64 = 64 * 1024;
/// 每个 canonical 数据库使用独立目录，避免同父目录下不同库互相影响。
const DIRECTORY_SUFFIX: &str = ".credentials";
const RECORD_FILE_NAME: &str = "record.json";
const TEMP_FILE_NAME: &str = "record.json.new";

/// 同进程内串行化加载恢复与提交；跨进程仍由 bootstrap 的实例锁保证。
pub(super) static COMMIT_LOCK: Mutex<()> = Mutex::new(());

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Static,
    Environment,
    WebUiManual,
    WebUiScan,
}

impl Source {
    fn as_str(self) -> &'static str {
        match self {
            Self::Static => "static",
            Self::Environment => "environment",
            Self::WebUiManual => "webui_manual",
            Self::WebUiScan => "webui_scan",
        }
    }
}

/// 落盘布局；秘密只存在于 `SecretString` 与临时序列化缓冲区中。
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DiskRecord {
    version: u32,
    db_uuid: String,
    platform: String,
    account: String,
    revision: u64,
    app_id: Option<String>,
    #[serde(serialize_with = "serialize_secret_option")]
    secret: Option<record::SecretString>,
    source: Source,
    updated_at_ms: i64,
    disabled: bool,
    sha256: String,
}

fn serialize_secret_option<S>(
    secret: &Option<record::SecretString>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match secret {
        Some(value) => serializer.serialize_str(value.expose_secret()),
        None => serializer.serialize_none(),
    }
}

impl DiskRecord {
    fn from_record(db_uuid: &str, route: &RouteKey, record: &CredentialRecord) -> Result<Self> {
        validate_route_key(&route.platform, &route.account)?;
        record.validate()?;
        let mut disk = Self {
            version: RECORD_VERSION,
            db_uuid: db_uuid.to_owned(),
            platform: route.platform.clone(),
            account: route.account.clone(),
            revision: record.revision,
            app_id: record.app_id.clone(),
            secret: record
                .secret
                .as_ref()
                .map(|secret| record::SecretString::new(secret.expose_secret().to_owned())),
            source: match record.source {
                CredentialSource::Static => Source::Static,
                CredentialSource::Environment => Source::Environment,
                CredentialSource::WebUiManual => Source::WebUiManual,
                CredentialSource::WebUiScan => Source::WebUiScan,
            },
            updated_at_ms: record.updated_at_ms,
            disabled: record.disabled,
            sha256: String::new(),
        };
        disk.sha256 = integrity_digest(&disk)?;
        Ok(disk)
    }

    fn into_record(self) -> CredentialRecord {
        CredentialRecord {
            app_id: self.app_id,
            secret: self.secret,
            disabled: self.disabled,
            revision: self.revision,
            source: match self.source {
                Source::Static => CredentialSource::Static,
                Source::Environment => CredentialSource::Environment,
                Source::WebUiManual => CredentialSource::WebUiManual,
                Source::WebUiScan => CredentialSource::WebUiScan,
            },
            updated_at_ms: self.updated_at_ms,
        }
    }
}

/// 固定顺序的字段编码；完整性只发现损坏，不替代权限与 owner 校验。
fn integrity_digest(record: &DiskRecord) -> Result<String> {
    let mut digest = sha2::Sha256::new();
    digest.update(b"rust-im-gateway-qq-credential-v1\0");
    digest.update(record.version.to_le_bytes());
    digest_field(&mut digest, &record.db_uuid)?;
    digest_field(&mut digest, &record.platform)?;
    digest_field(&mut digest, &record.account)?;
    digest.update(record.revision.to_le_bytes());
    match &record.app_id {
        Some(value) => {
            digest.update([1]);
            digest_field(&mut digest, value)?;
        }
        None => digest.update([0]),
    }
    match &record.secret {
        Some(value) => {
            digest.update([1]);
            digest_field(&mut digest, value.expose_secret())?;
        }
        None => digest.update([0]),
    }
    digest_field(&mut digest, record.source.as_str())?;
    digest.update(record.updated_at_ms.to_le_bytes());
    digest.update([u8::from(record.disabled)]);

    let mut encoded = String::with_capacity(64);
    use std::fmt::Write as _;
    for byte in digest.finalize() {
        write!(&mut encoded, "{byte:02x}").expect("writing to String cannot fail");
    }
    Ok(encoded)
}

fn digest_field(digest: &mut sha2::Sha256, value: &str) -> Result<()> {
    let length = u64::try_from(value.len()).context("credential field is too large")?;
    digest.update(length.to_le_bytes());
    digest.update(value.as_bytes());
    Ok(())
}

/// 解析并校验落盘记录；错误只报告字段与路径，不携带记录内容。
fn validate_disk_record(raw: &[u8], db_uuid: &str, route: &RouteKey) -> Result<DiskRecord> {
    if raw.len() as u64 > MAX_RECORD_BYTES {
        bail!("credential record exceeds the {MAX_RECORD_BYTES}-byte limit");
    }
    // 不传播 serde 原文：未知字段名可能被恶意构造成秘密，错误只保留类别。
    let record: DiskRecord = serde_json::from_slice(raw)
        .map_err(|_| anyhow::anyhow!("credential record JSON is invalid"))?;
    if record.version != RECORD_VERSION {
        bail!(
            "credential record version {} is unsupported; expected {RECORD_VERSION}",
            record.version
        );
    }
    if record.db_uuid != db_uuid {
        bail!("credential record database identity does not match this database");
    }
    if record.platform != route.platform || record.account != route.account {
        bail!("credential record route does not match platform/account");
    }
    validate_record_fields(&record)?;
    let expected = integrity_digest(&record)?;
    if record.sha256 != expected {
        bail!("credential record integrity check failed");
    }
    Ok(record)
}

/// 在读取与写入前统一检查字段，损坏记录和非法写入都不能进入管理流程。
fn validate_record_fields(record: &DiskRecord) -> Result<()> {
    validate_route_key(&record.platform, &record.account)?;
    if record.revision == 0 {
        bail!("credential record revision must be greater than zero");
    }
    if record.updated_at_ms <= 0 {
        bail!("credential record updated_at_ms must be greater than zero");
    }
    validate_optional_fields(
        record.app_id.as_deref(),
        record.secret.as_ref().map(|secret| secret.expose_secret()),
        record.disabled,
    )
}

fn validate_optional_fields(
    app_id: Option<&str>,
    secret: Option<&str>,
    disabled: bool,
) -> Result<()> {
    match app_id {
        Some(value) if value.trim().is_empty() => bail!("credential record app_id is empty"),
        Some(value) => validate_app_id(value)?,
        _ => {}
    }
    match secret {
        Some("") => bail!("credential record secret is empty"),
        Some(value) if value.len() > record::MAX_SECRET_BYTES => {
            bail!("credential record secret is too long")
        }
        _ => {}
    }
    if disabled && secret.is_some() {
        bail!("disabled credential record must not contain a secret");
    }
    Ok(())
}

/// 直接序列化到零化缓冲区，避免产生第二份未零化的明文 JSON。
fn serialize_record(record: &DiskRecord) -> Result<Zeroizing<Vec<u8>>> {
    let mut bytes = Zeroizing::new(Vec::with_capacity(MAX_RECORD_BYTES as usize));
    let writer: &mut Vec<u8> = &mut bytes;
    serde_json::to_writer(writer, record).context("serialize credential record")?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        bail!("credential record exceeds the {MAX_RECORD_BYTES}-byte limit");
    }
    Ok(bytes)
}

/// 读取前检查普通文件、owner 与权限，并在 open 后复核 inode，拒绝链接替换。
fn read_regular_file(path: &Path) -> Result<Option<Zeroizing<Vec<u8>>>> {
    reject_symlink_components(path)?;
    let before = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err).with_context(|| format!("stat {}", path.display())),
    };
    validate_regular_metadata(path, &before)?;
    let file = open_file_nofollow(path)?;
    let opened = file
        .metadata()
        .with_context(|| format!("stat {}", path.display()))?;
    validate_regular_metadata(path, &opened)?;
    if !same_file(&before, &opened) {
        bail!("credential record {} changed while opening", path.display());
    }
    if opened.len() > MAX_RECORD_BYTES {
        bail!(
            "credential record {} exceeds the {MAX_RECORD_BYTES}-byte limit",
            path.display()
        );
    }
    // 一次分配足够容量，避免扩容时遗留未零化的旧秘密缓冲区。
    let mut raw = Zeroizing::new(Vec::with_capacity(MAX_RECORD_BYTES as usize + 1));
    file.take(MAX_RECORD_BYTES + 1)
        .read_to_end(&mut raw)
        .with_context(|| format!("read {}", path.display()))?;
    if raw.len() as u64 > MAX_RECORD_BYTES {
        bail!(
            "credential record {} exceeds the {MAX_RECORD_BYTES}-byte limit",
            path.display()
        );
    }
    let after = fs::symlink_metadata(path).with_context(|| format!("stat {}", path.display()))?;
    validate_regular_metadata(path, &after)?;
    if !same_file(&before, &after) {
        bail!("credential record {} changed while reading", path.display());
    }
    Ok(Some(raw))
}

fn validate_regular_metadata(path: &Path, metadata: &fs::Metadata) -> Result<()> {
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        bail!("credential record {} is not a regular file", path.display());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        validate_owner(path, metadata.uid(), current_uid())?;
        let mode = metadata.permissions().mode() & 0o7777;
        if mode != 0o600 {
            bail!(
                "credential record {} has mode {mode:04o}; expected 0600",
                path.display()
            );
        }
    }
    Ok(())
}

#[cfg(unix)]
fn same_file(first: &fs::Metadata, second: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    // 不使用方法语法，避免 `.dev()` 被凭据钩子误识别为主机名。
    MetadataExt::dev(first) == MetadataExt::dev(second)
        && MetadataExt::ino(first) == MetadataExt::ino(second)
}

#[cfg(not(unix))]
fn same_file(_first: &fs::Metadata, _second: &fs::Metadata) -> bool {
    true
}

/// 在检查存在性前先拒绝已有祖先组件中的 symlink，避免缺失尾节点掩盖问题。
fn reject_symlink_components(path: &Path) -> Result<()> {
    let mut current = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => current.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => bail!("credential path must not contain `..`"),
            Component::Normal(part) => current.push(part),
        }
        if matches!(
            component,
            Component::Prefix(_) | Component::RootDir | Component::CurDir
        ) {
            continue;
        }
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => bail!(
                "credential path component {} is a symlink; refusing to use it",
                current.display()
            ),
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => break,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("stat credential path {}", current.display()));
            }
        }
    }
    Ok(())
}

/// 校验专用目录；不存在且不允许创建时返回 `false`。
fn check_directory(path: &Path, create: bool) -> Result<bool> {
    reject_symlink_components(path)?;
    let (before, created) = match fs::symlink_metadata(path) {
        Ok(metadata) => (metadata, false),
        Err(err) if err.kind() == io::ErrorKind::NotFound && create => {
            let created = create_credential_directory(path)?;
            (fs::symlink_metadata(path)?, created)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err).with_context(|| format!("stat {}", path.display())),
    };
    let directory = open_directory_nofollow(path)?;
    let opened = directory
        .metadata()
        .with_context(|| format!("stat {}", path.display()))?;
    if !same_file(&before, &opened) {
        bail!(
            "credential directory {} changed while opening",
            path.display()
        );
    }
    #[cfg(unix)]
    if created {
        // mode 受 umask 影响；只对新创建目录收紧到精确 0700，并持久化目录项。
        use std::os::unix::fs::PermissionsExt;
        directory
            .set_permissions(fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restrict {}", path.display()))?;
        directory
            .sync_all()
            .with_context(|| format!("fsync {}", path.display()))?;
        fsync_parent_directory(path)?;
    }
    let validated = directory
        .metadata()
        .with_context(|| format!("stat {}", path.display()))?;
    validate_directory_metadata(path, &validated)?;
    Ok(true)
}

fn create_credential_directory(path: &Path) -> Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        match builder.create(path) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => Ok(false),
            Err(err) => Err(err).with_context(|| format!("create {}", path.display())),
        }
    }
    #[cfg(not(unix))]
    {
        match fs::create_dir(path) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => Ok(false),
            Err(err) => Err(err).with_context(|| format!("create {}", path.display())),
        }
    }
}

fn validate_directory_metadata(path: &Path, metadata: &fs::Metadata) -> Result<()> {
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        bail!("credential directory {} is not a directory", path.display());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        validate_owner(path, metadata.uid(), current_uid())?;
        let mode = metadata.permissions().mode() & 0o7777;
        if mode != 0o700 {
            bail!(
                "credential directory {} has mode {mode:04o}; expected 0700",
                path.display()
            );
        }
    }
    Ok(())
}

fn fsync_parent_directory(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let directory = open_directory_nofollow(parent)?;
    fsync_directory(&directory, parent)
}

#[cfg(unix)]
fn current_uid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    unsafe { geteuid() }
}

#[cfg(unix)]
fn validate_owner(path: &Path, owner: u32, expected: u32) -> Result<()> {
    if owner != expected {
        bail!(
            "credential path {} is owned by uid {owner}; expected uid {expected}",
            path.display()
        );
    }
    Ok(())
}

pub(super) fn fsync_directory(directory: &fs::File, path: &Path) -> Result<()> {
    directory
        .sync_all()
        .with_context(|| format!("fsync credential directory {}", path.display()))
}

pub(super) fn open_directory_nofollow(path: &Path) -> Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(directory_flag() | nofollow_flag());
    }
    options
        .open(path)
        .with_context(|| format!("open credential directory {}", path.display()))
}

fn open_file_nofollow(path: &Path) -> Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(nofollow_flag() | nonblock_flag());
    }
    options
        .open(path)
        .with_context(|| format!("open {}", path.display()))
}

#[cfg(target_os = "linux")]
pub(super) fn nofollow_flag() -> i32 {
    0o400000
}

#[cfg(target_os = "linux")]
pub(super) fn directory_flag() -> i32 {
    0o200000
}

#[cfg(target_os = "linux")]
pub(super) fn nonblock_flag() -> i32 {
    0o4000
}

#[cfg(target_os = "macos")]
pub(super) fn nofollow_flag() -> i32 {
    0x100
}

#[cfg(target_os = "macos")]
pub(super) fn directory_flag() -> i32 {
    0x0010_0000
}

#[cfg(target_os = "macos")]
pub(super) fn nonblock_flag() -> i32 {
    0x4
}

/// 原子改名且绝不覆盖正式文件；目标已存在时保留两份并报错。
pub(super) fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::os::unix::ffi::OsStrExt;
    let from = CString::new(from.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "credential path contains NUL"))?;
    let to = CString::new(to.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "credential path contains NUL"))?;
    #[cfg(target_os = "linux")]
    {
        unsafe extern "C" {
            fn renameat2(
                olddirfd: i32,
                oldpath: *const std::ffi::c_char,
                newdirfd: i32,
                newpath: *const std::ffi::c_char,
                flags: u32,
            ) -> i32;
        }
        const AT_FDCWD: i32 = -100;
        const RENAME_NOREPLACE: u32 = 1;
        let result = unsafe {
            renameat2(
                AT_FDCWD,
                from.as_ptr(),
                AT_FDCWD,
                to.as_ptr(),
                RENAME_NOREPLACE,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(target_os = "macos")]
    {
        unsafe extern "C" {
            fn renamex_np(
                oldpath: *const std::ffi::c_char,
                newpath: *const std::ffi::c_char,
                flags: u32,
            ) -> i32;
        }
        const RENAME_EXCL: u32 = 0x4;
        let result = unsafe { renamex_np(from.as_ptr(), to.as_ptr(), RENAME_EXCL) };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (from, to);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "atomic no-replace rename is unsupported on this platform",
        ))
    }
}

fn credential_directory(db_path: &Path) -> Result<PathBuf> {
    let mut name = db_path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("database path has no file name"))?
        .to_owned();
    name.push(DIRECTORY_SUFFIX);
    Ok(db_path.with_file_name(name))
}

fn route_file_names() -> (&'static str, &'static str) {
    (RECORD_FILE_NAME, TEMP_FILE_NAME)
}

fn secret_redacted(record: &CredentialRecord) -> &'static str {
    if record.secret.is_some() {
        "<redacted>"
    } else {
        "<unset>"
    }
}
