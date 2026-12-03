use std::{
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::state::RouteKey;

use super::{
    COMMIT_LOCK, CredentialRecord, DiskRecord, MAX_RECORD_BYTES, check_directory,
    credential_directory, fsync_directory, open_directory_nofollow, read_regular_file,
    reject_symlink_components, rename_noreplace, route_file_names, serialize_record,
    validate_disk_record, validate_route_key,
};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

/// 最终授权 sidecar；只记录非秘密身份与摘要，供崩溃恢复判定 temp 是否已授权。
pub(super) const AUTHORIZATION_FILE_NAME: &str = "record.json.authorized";
const AUTHORIZATION_VERSION: u32 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AuthorizationMarker {
    version: u32,
    db_uuid: String,
    platform: String,
    account: String,
    expected_revision: u64,
    next_revision: u64,
    temp_len: u64,
    temp_sha256: String,
    expected_final_sha256: Option<String>,
}

impl AuthorizationMarker {
    pub(super) fn new(
        db_uuid: &str,
        route: &RouteKey,
        expected_revision: u64,
        next_revision: u64,
        temp_bytes: &[u8],
        expected_final_digest: Option<&str>,
    ) -> Self {
        Self {
            version: AUTHORIZATION_VERSION,
            db_uuid: db_uuid.to_owned(),
            platform: route.platform.clone(),
            account: route.account.clone(),
            expected_revision,
            next_revision,
            temp_len: temp_bytes.len() as u64,
            temp_sha256: authorization_digest(temp_bytes),
            expected_final_sha256: expected_final_digest.map(str::to_owned),
        }
    }
}

/// 带域前缀摘要；不会把原始记录或秘密写入 marker。
fn authorization_digest(bytes: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"igc-credential-authorization-v1\0");
    digest.update(bytes);
    format!("{:x}", digest.finalize())
}

fn parse_authorization_marker(bytes: &[u8], path: &Path) -> Result<AuthorizationMarker> {
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        bail!(
            "credential authorization marker {} exceeds the {MAX_RECORD_BYTES}-byte limit",
            path.display()
        );
    }
    let marker: AuthorizationMarker = serde_json::from_slice(bytes)
        .map_err(|_| anyhow::anyhow!("credential authorization marker JSON is invalid"))?;
    if marker.version != AUTHORIZATION_VERSION {
        bail!("credential authorization marker version is unsupported");
    }
    if marker.next_revision == 0
        || marker.expected_revision.checked_add(1) != Some(marker.next_revision)
    {
        bail!("credential authorization marker revision relationship is invalid");
    }
    Ok(marker)
}

fn validate_marker_identity(
    marker: &AuthorizationMarker,
    db_uuid: &str,
    route: &RouteKey,
) -> Result<()> {
    validate_route_key(&marker.platform, &marker.account)?;
    if marker.db_uuid != db_uuid {
        bail!("credential authorization marker database identity does not match this database");
    }
    if marker.platform != route.platform || marker.account != route.account {
        bail!("credential authorization marker route does not match platform/account");
    }
    Ok(())
}

pub(super) fn write_authorization_marker(
    directory: &Path,
    path: &Path,
    marker: &AuthorizationMarker,
) -> Result<()> {
    let bytes = serde_json::to_vec(marker).context("serialize credential authorization marker")?;
    let mut file = create_temp_file(path)?;
    if let Err(error) = file
        .write_all(&bytes)
        .and_then(|()| file.sync_all())
        .and_then(|()| file.set_permissions(fs::Permissions::from_mode(0o600)))
    {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(error).with_context(|| format!("write {}", path.display()));
    }
    drop(file);
    let handle = open_directory_nofollow(directory)?;
    fsync_directory(&handle, directory)
}

pub(super) fn remove_authorization_marker(directory: &Path, path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            // rename 已失败时，残留的有效 marker 可能在 temp 也未能销毁时授权恢复
            // 一次已报告失败的写入；删除失败必须尽量把原 inode 清零并持久化。
            let invalidate = (|| -> Result<()> {
                reject_symlink_components(path)?;
                let mut options = fs::OpenOptions::new();
                options.write(true);
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                options.custom_flags(super::nofollow_flag() | super::nonblock_flag());
                let file = match options.open(path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(error) => {
                        return Err(error).with_context(|| format!("open {}", path.display()));
                    }
                };
                invalidate_authorization_marker(&file, path)?;
                Ok(())
            })();
            if let Err(cleanup) = invalidate {
                return Err(error)
                    .with_context(|| format!("remove {}", path.display()))
                    .context(format!(
                        "credential authorization marker invalidation also failed: {cleanup:#}"
                    ));
            }
        }
    }
    let handle = open_directory_nofollow(directory)?;
    fsync_directory(&handle, directory)
}

pub(super) fn invalidate_authorization_marker(file: &fs::File, path: &Path) -> Result<()> {
    let metadata = file
        .metadata()
        .with_context(|| format!("stat {}", path.display()))?;
    super::validate_regular_metadata(path, &metadata)?;
    file.set_len(0)
        .with_context(|| format!("truncate {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("fsync {}", path.display()))?;
    Ok(())
}

/// 由 canonical SQLite 路径派生的运行期秘密存储。
///
/// 本类型不缓存秘密，`load` 每次重新读取并验证；第二实例必须由调用方持有的
/// bootstrap 实例锁保证，文件层只能拒绝已经发生的目标冲突。
pub struct CredentialStore {
    directory: PathBuf,
    db_uuid: String,
}

impl std::fmt::Debug for CredentialStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CredentialStore")
            .field("directory", &self.directory)
            .field("db_uuid", &self.db_uuid)
            .finish()
    }
}

/// 尚未 durable commit 的写入；`commit` 是唯一提交点。
///
/// 结构体不实现 `Clone`，只保留一份零化序列化缓冲区。
pub struct PreparedWrite {
    directory: PathBuf,
    db_uuid: String,
    final_path: PathBuf,
    temp_path: PathBuf,
    marker_path: PathBuf,
    route: RouteKey,
    expected_revision: u64,
    next_revision: u64,
    payload: Zeroizing<Vec<u8>>,
}

/// 提交错误明确区分 rename 前后，调用方不得仅凭版本号猜测提交结果。
pub struct CommitError {
    error: anyhow::Error,
    after_rename: bool,
}

impl CommitError {
    /// rename 是否已完成；只有 `true` 表示正式记录已替换，调用方只能向前恢复。
    pub fn after_rename(&self) -> bool {
        self.after_rename
    }

    /// 取回脱敏的底层错误；错误文本只包含固定阶段与路径。
    pub fn into_inner(self) -> anyhow::Error {
        self.error
    }
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, formatter)
    }
}

impl std::fmt::Debug for CommitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CommitError")
            .field("after_rename", &self.after_rename)
            .field("error", &self.error)
            .finish()
    }
}

impl std::error::Error for CommitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

impl std::fmt::Debug for PreparedWrite {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedWrite")
            .field("directory", &self.directory)
            .field("expected_revision", &self.expected_revision)
            .field("next_revision", &self.next_revision)
            .field("durable", &false)
            .finish_non_exhaustive()
    }
}

impl CredentialStore {
    /// 为 canonical 数据库路径建立存储句柄；不会创建目录或读取秘密。
    pub fn new(db_path: &Path, db_uuid: &str) -> Result<Self> {
        if db_path.as_os_str().is_empty() || db_path.file_name().is_none() {
            bail!("canonical database path has no file name");
        }
        Uuid::parse_str(db_uuid).context("database identity is not a valid UUID")?;
        reject_symlink_components(db_path)?;
        Ok(Self {
            directory: credential_directory(db_path)?,
            db_uuid: db_uuid.to_owned(),
        })
    }

    /// 返回专用目录路径；只用于启动诊断，不回显秘密。
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// 创建并校验 0700 专用目录；不创建记录或临时文件。
    pub fn ensure_directory(&self) -> Result<()> {
        let _guard = COMMIT_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        check_directory(&self.directory, true)?;
        Ok(())
    }

    /// 读取并验证精确路由记录；损坏、冲突、权限或身份错误全部返回 `Err`。
    ///
    /// `Ok(None)` 表示没有正式记录，或未授权临时文件已被安全销毁。调用方只能在
    /// 这个分支回退到静态配置与环境变量。只有身份与摘要全部匹配的授权 sidecar
    /// 才能恢复临时文件；损坏或不匹配的证据保留并返回错误。
    pub fn load(&self, route: &RouteKey) -> Result<Option<CredentialRecord>> {
        validate_route_key(&route.platform, &route.account)?;
        let _guard = COMMIT_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        self.load_locked(route)
    }

    fn load_locked(&self, route: &RouteKey) -> Result<Option<CredentialRecord>> {
        if !check_directory(&self.directory, false)? {
            return Ok(None);
        }
        let (final_name, temp_name) = route_file_names();
        let final_path = self.directory.join(final_name);
        let temp_path = self.directory.join(temp_name);
        let marker_path = self.directory.join(AUTHORIZATION_FILE_NAME);
        let final_bytes = read_regular_file(&final_path)?;
        let temp_bytes = read_regular_file(&temp_path)?;
        if let Some(final_bytes) = final_bytes {
            if temp_bytes.is_none() {
                let record = validate_disk_record(&final_bytes, &self.db_uuid, route)
                    .with_context(|| {
                        format!("invalid credential record {}", final_path.display())
                    })?;
                // rename 已完成后的 marker 只是残留证据，不能阻止正式记录读取。
                let _ = remove_authorization_marker(&self.directory, &marker_path);
                return Ok(Some(record.into_record()));
            }
            let Some(marker_bytes) = read_regular_file(&marker_path)? else {
                // 正式记录仍在；未授权 temp 只能销毁，不能覆盖或阻止旧记录。
                invalidate_temp_file(&temp_path)?;
                let record = validate_disk_record(&final_bytes, &self.db_uuid, route)
                    .with_context(|| {
                        format!("invalid credential record {}", final_path.display())
                    })?;
                return Ok(Some(record.into_record()));
            };
            let marker = parse_authorization_marker(&marker_bytes, &marker_path)?;
            validate_marker_identity(&marker, &self.db_uuid, route)?;
            let expected_final = marker.expected_final_sha256.as_deref().ok_or_else(|| {
                anyhow::anyhow!("credential authorization marker does not authorize replacement")
            })?;
            if expected_final != authorization_digest(&final_bytes) {
                bail!("credential authorization marker does not match the formal record");
            }
            let current = validate_disk_record(&final_bytes, &self.db_uuid, route)
                .with_context(|| format!("invalid credential record {}", final_path.display()))?;
            if current.revision != marker.expected_revision {
                bail!("credential authorization marker revision is stale");
            }
            return self.recover_authorized_temp(
                route,
                &final_path,
                &temp_path,
                &marker_path,
                &marker,
                temp_bytes.as_deref().expect("checked above"),
                true,
            );
        }

        let Some(temp_bytes) = temp_bytes else {
            if read_regular_file(&marker_path)?.is_some() {
                bail!(
                    "credential authorization marker {} exists without a temp or formal record",
                    marker_path.display()
                );
            }
            return Ok(None);
        };
        let Some(marker_bytes) = read_regular_file(&marker_path)? else {
            // 没有 marker 的 temp 可能崩溃于授权前，也可能崩溃于授权后 marker 尚
            // 未 durable 的窗口；两种情况下都只能丢弃，绝不能提升未授权秘密。
            invalidate_temp_file(&temp_path)?;
            return Ok(None);
        };
        let marker = parse_authorization_marker(&marker_bytes, &marker_path)?;
        validate_marker_identity(&marker, &self.db_uuid, route)?;
        if marker.expected_revision != 0 || marker.expected_final_sha256.is_some() {
            bail!("credential authorization marker does not authorize a first commit");
        }
        self.recover_authorized_temp(
            route,
            &final_path,
            &temp_path,
            &marker_path,
            &marker,
            &temp_bytes,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn recover_authorized_temp(
        &self,
        route: &RouteKey,
        final_path: &Path,
        temp_path: &Path,
        marker_path: &Path,
        marker: &AuthorizationMarker,
        temp_bytes: &[u8],
        replace: bool,
    ) -> Result<Option<CredentialRecord>> {
        if marker.expected_revision.checked_add(1) != Some(marker.next_revision) {
            bail!("credential authorization marker revision relationship is invalid");
        }
        if marker.temp_len != temp_bytes.len() as u64
            || marker.temp_sha256 != authorization_digest(temp_bytes)
        {
            bail!("credential authorization marker does not match the temp file");
        }
        let record = validate_disk_record(temp_bytes, &self.db_uuid, route)
            .with_context(|| format!("invalid credential temp file {}", temp_path.display()))?;
        if record.revision != marker.next_revision {
            bail!("credential authorization marker revision does not match the temp file");
        }

        // 崩溃可能发生在 temp fsync 之前；转正前再次持久化已验证内容。
        let temp_file = super::open_file_nofollow(temp_path)?;
        let temp_metadata = temp_file
            .metadata()
            .with_context(|| format!("stat {}", temp_path.display()))?;
        super::validate_regular_metadata(temp_path, &temp_metadata)?;
        let mut opened_bytes = Zeroizing::new(Vec::with_capacity(temp_bytes.len()));
        let reader = &temp_file;
        reader
            .take(MAX_RECORD_BYTES + 1)
            .read_to_end(&mut opened_bytes)
            .with_context(|| format!("read {}", temp_path.display()))?;
        if opened_bytes.as_slice() != temp_bytes {
            bail!("credential temp file changed while recovering");
        }
        temp_file
            .sync_all()
            .with_context(|| format!("fsync {}", temp_path.display()))?;
        let after = fs::symlink_metadata(temp_path)
            .with_context(|| format!("stat {}", temp_path.display()))?;
        super::validate_regular_metadata(temp_path, &after)?;
        if !super::same_file(&temp_metadata, &after) {
            bail!("credential temp file changed while recovering");
        }
        drop(temp_file);

        if replace {
            // 正式文件可能在读取后发生变化；替换前再次验证预期摘要与版本。
            let current_bytes = read_regular_file(final_path)?.ok_or_else(|| {
                anyhow::anyhow!("credential formal record disappeared while recovering")
            })?;
            if authorization_digest(&current_bytes)
                != marker.expected_final_sha256.clone().unwrap_or_default()
            {
                bail!("credential authorization marker does not match the formal record");
            }
            let current = validate_disk_record(&current_bytes, &self.db_uuid, route)
                .with_context(|| format!("invalid credential record {}", final_path.display()))?;
            if current.revision != marker.expected_revision {
                bail!("credential authorization marker revision is stale");
            }
        }

        // rename 失败会销毁 temp 并留下 marker-only 证据，下次加载仍然 fail closed。
        rename_prepared(temp_path, final_path, replace)?;
        let directory = open_directory_nofollow(&self.directory)?;
        fsync_directory(&directory, &self.directory)?;
        let _ = remove_authorization_marker(&self.directory, marker_path);
        Ok(Some(record.into_record()))
    }

    /// 校验所有字段与完整性，并准备一次原子写入；此时不写正式文件或临时文件。
    ///
    /// `expected_revision` 是当前版本，新记录必须恰好为 `expected + 1`。
    /// 首次写入可以创建 0700 专用目录，但目录创建不是凭据提交点。
    pub fn prepare_write(
        &self,
        route: &RouteKey,
        expected_revision: u64,
        record: &CredentialRecord,
    ) -> Result<PreparedWrite> {
        validate_route_key(&route.platform, &route.account)?;
        record.validate()?;
        let next_revision = expected_revision
            .checked_add(1)
            .context("credential revision overflow")?;
        if record.revision != next_revision {
            bail!("credential revision must be {next_revision} after expected {expected_revision}");
        }
        let disk = DiskRecord::from_record(&self.db_uuid, route, record)?;
        let payload = serialize_record(&disk)?;
        // 反序列化后重新校验同一份字节，保证完整性覆盖实际落盘字段。
        let checked = validate_disk_record(&payload, &self.db_uuid, route)?;
        if checked.revision != record.revision {
            bail!("credential record changed during preparation");
        }
        let _guard = COMMIT_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        let directory_exists = check_directory(&self.directory, false)?;
        if !directory_exists {
            if expected_revision != 0 {
                bail!("credential record is missing for expected revision {expected_revision}");
            }
            check_directory(&self.directory, true)?;
        }
        // prepare 阶段只读取并校验；临时文件恢复必须由显式 load 完成，
        // 否则 prepare_write 会通过转正临时文件而意外写入正式记录。
        let current = read_record_for_prepare(&self.directory, route, &self.db_uuid)?;
        let current_revision = current.as_ref().map_or(0, |record| record.revision);
        if current_revision != expected_revision {
            bail!(
                "credential revision changed during preparation; expected {expected_revision}, found {current_revision}"
            );
        }
        let (final_name, temp_name) = route_file_names();
        Ok(PreparedWrite {
            directory: self.directory.clone(),
            db_uuid: self.db_uuid.clone(),
            final_path: self.directory.join(final_name),
            temp_path: self.directory.join(temp_name),
            marker_path: self.directory.join(AUTHORIZATION_FILE_NAME),
            route: route.clone(),
            expected_revision,
            next_revision,
            payload,
        })
    }
}

impl PreparedWrite {
    /// 创建 0600 临时文件、写入并 fsync，原子 rename 后 fsync 目录。
    ///
    /// rename 完成即不可回滚；此后 directory fsync 失败会返回错误，但记录已经
    /// 是正式文件，调用方必须重新 `load` 并不得重试覆盖。
    pub fn commit(self) -> Result<(), CommitError> {
        self.commit_with(|| Ok(()))
    }

    /// 在临时内容 durable 且身份复核通过后、原子 rename 前执行最终授权。
    ///
    /// 授权失败会销毁临时内容并返回 `after_rename = false`；授权成功后必须继续
    /// 提交，后续 directory fsync 失败只允许向前恢复，不能回滚正式记录。
    pub fn commit_with(
        self,
        authorize: impl FnOnce() -> anyhow::Result<()>,
    ) -> Result<(), CommitError> {
        let _guard = COMMIT_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        let after_rename = AtomicBool::new(false);
        let result = (|| -> Result<()> {
            if !check_directory(&self.directory, false)? {
                bail!("credential directory disappeared before commit");
            }
            // prepare 与 commit 之间可能已有其他提交；临时文件不能在此阶段被自动转正。
            let current = self.read_existing_locked()?;
            let current_revision = current.as_ref().map_or(0, |(record, _)| record.revision);
            if current_revision != self.expected_revision {
                bail!(
                    "credential revision changed before commit; expected {}, found {current_revision}",
                    self.expected_revision
                );
            }
            let checked = validate_disk_record(&self.payload, &self.db_uuid, &self.route)?;
            if checked.revision != self.next_revision {
                bail!("prepared credential revision does not match commit");
            }
            let mut file = create_temp_file(&self.temp_path)?;
            let opened_temp = file
                .metadata()
                .with_context(|| format!("stat {}", self.temp_path.display()))?;
            super::validate_regular_metadata(&self.temp_path, &opened_temp)?;
            if let Err(err) = file.write_all(&self.payload) {
                invalidate_temp(&mut file);
                drop(file);
                let _ = fs::remove_file(&self.temp_path);
                return Err(err).with_context(|| format!("write {}", self.temp_path.display()));
            }
            if let Err(err) = file.sync_all() {
                invalidate_temp(&mut file);
                drop(file);
                let _ = fs::remove_file(&self.temp_path);
                return Err(err).with_context(|| format!("fsync {}", self.temp_path.display()));
            }
            let temp_metadata = fs::symlink_metadata(&self.temp_path)
                .with_context(|| format!("stat {}", self.temp_path.display()))?;
            super::validate_regular_metadata(&self.temp_path, &temp_metadata)?;
            if !super::same_file(&opened_temp, &temp_metadata) {
                bail!("credential temp file changed while committing");
            }
            let marker = AuthorizationMarker::new(
                &self.db_uuid,
                &self.route,
                self.expected_revision,
                self.next_revision,
                &self.payload,
                current.as_ref().map(|(_, digest)| digest.as_str()),
            );
            if let Err(error) = authorize() {
                // 已打开的原 inode 先清零，避免删除失败或路径竞争留下完整秘密。
                invalidate_temp(&mut file);
                drop(file);
                let _ = remove_authorization_marker(&self.directory, &self.marker_path);
                if let Err(cleanup) = invalidate_temp_file(&self.temp_path) {
                    return Err(error.context(format!(
                        "credential temp invalidation also failed: {cleanup}"
                    )));
                }
                return Err(error);
            }
            drop(file);
            // marker 失败只能作为错误候选报告；授权已经成功，必须继续尝试 rename。
            let marker_error =
                write_authorization_marker(&self.directory, &self.marker_path, &marker).err();
            if let Err(error) =
                rename_prepared(&self.temp_path, &self.final_path, current.is_some())
            {
                let cleanup_error = remove_authorization_marker(&self.directory, &self.marker_path);
                if let Some(marker_error) = marker_error {
                    return Err(error.context(format!(
                        "credential authorization marker write also failed: {marker_error:#}"
                    )));
                }
                if let Err(cleanup_error) = cleanup_error {
                    return Err(error.context(format!(
                        "credential authorization marker cleanup also failed: {cleanup_error:#}"
                    )));
                }
                return Err(error);
            }
            // 此处之后只允许向前恢复；marker 清理与目录 fsync 失败均不得回滚。
            after_rename.store(true, Ordering::Release);
            let directory = open_directory_nofollow(&self.directory)?;
            let cleanup_error =
                remove_authorization_marker(&self.directory, &self.marker_path).err();
            fsync_directory(&directory, &self.directory).and_then(|()| {
                match (marker_error, cleanup_error) {
                    (Some(error), _) | (None, Some(error)) => Err(error),
                    (None, None) => Ok(()),
                }
            })
        })();
        result.map_err(|error| CommitError {
            error,
            after_rename: after_rename.load(Ordering::Acquire),
        })
    }

    fn read_existing_locked(&self) -> Result<Option<(DiskRecord, String)>> {
        let final_bytes = read_regular_file(&self.final_path)?;
        let temp_exists = read_regular_file(&self.temp_path)?.is_some();
        let marker_exists = read_regular_file(&self.marker_path)?.is_some();
        if let Some(final_bytes) = final_bytes {
            if temp_exists {
                bail!(
                    "credential files {} and {} conflict; call load to recover it before committing",
                    self.final_path.display(),
                    self.temp_path.display()
                );
            }
            let record = validate_disk_record(&final_bytes, &self.db_uuid, &self.route)?;
            // 旧 marker 不能授权新的 temp；无法清除时必须在创建 temp 前失败。
            if marker_exists {
                remove_authorization_marker(&self.directory, &self.marker_path)?;
            }
            return Ok(Some((record, authorization_digest(&final_bytes))));
        }
        if temp_exists {
            bail!(
                "credential temp file {} exists without a formal record; resolve manually",
                self.temp_path.display()
            );
        }
        if marker_exists {
            bail!(
                "credential authorization marker {} exists without a formal or temp record; resolve manually",
                self.marker_path.display()
            );
        }
        Ok(None)
    }
}

/// 原子替换或首次创建；失败时销毁未提交 temp，防止 load 自动提升。
pub(super) fn rename_prepared(temp_path: &Path, final_path: &Path, replace: bool) -> Result<()> {
    let renamed = if replace {
        // bootstrap 实例锁与 COMMIT_LOCK 保证只有本进程能改这份记录；
        // 已复核 expected revision 后，正常 rename 原子替换上一版正式记录。
        fs::rename(temp_path, final_path)
            .with_context(|| format!("finalize {}", final_path.display()))
    } else {
        // 首次提交绝不覆盖检查后突然出现的文件；两份保留并报冲突。
        rename_noreplace(temp_path, final_path)
            .with_context(|| format!("finalize {}", final_path.display()))
    };
    if let Err(error) = renamed {
        // 清理失败时截断并 fsync，使残留内容不可恢复。
        if let Err(cleanup) = invalidate_temp_file(temp_path) {
            return Err(error.context(format!(
                "credential temp invalidation also failed: {cleanup}"
            )));
        }
        return Err(error);
    }
    Ok(())
}

/// 未提交的临时秘密必须不可恢复；删除失败时截断并持久化，阻止 load 自动转正。
fn invalidate_temp_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            let mut options = fs::OpenOptions::new();
            options.write(true);
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            options.custom_flags(super::nofollow_flag() | super::nonblock_flag());
            let file = options.open(path).map_err(|_| error)?;
            let metadata = file
                .metadata()
                .with_context(|| format!("stat {}", path.display()))?;
            super::validate_regular_metadata(path, &metadata)?;
            file.set_len(0)
                .with_context(|| format!("invalidate {}", path.display()))?;
            file.sync_all()?;
        }
    }
    let directory = path.parent().context("credential temp has no parent")?;
    let handle = open_directory_nofollow(directory)?;
    fsync_directory(&handle, directory)
}

fn read_record_for_prepare(
    directory: &Path,
    route: &RouteKey,
    db_uuid: &str,
) -> Result<Option<DiskRecord>> {
    if !check_directory(directory, false)? {
        return Ok(None);
    }
    let (final_name, temp_name) = route_file_names();
    let final_path = directory.join(final_name);
    let temp_path = directory.join(temp_name);
    let marker_path = directory.join(AUTHORIZATION_FILE_NAME);
    let final_bytes = read_regular_file(&final_path)?;
    if final_bytes.is_some() {
        if read_regular_file(&temp_path)?.is_some() || read_regular_file(&marker_path)?.is_some() {
            bail!(
                "credential files {} and {} or authorization marker conflict; call load to recover it before preparing a write",
                final_path.display(),
                temp_path.display()
            );
        }
        return validate_disk_record(
            final_bytes.as_deref().expect("checked above"),
            db_uuid,
            route,
        )
        .map(Some);
    }
    if read_regular_file(&temp_path)?.is_some() || read_regular_file(&marker_path)?.is_some() {
        bail!(
            "credential temp file {} or authorization marker exists without a formal record; call load to recover it before preparing a write",
            temp_path.display()
        );
    }
    Ok(None)
}

fn create_temp_file(path: &Path) -> Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true).mode(0o600);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    options.custom_flags(super::nofollow_flag());
    let file = options
        .open(path)
        .with_context(|| format!("create {}", path.display()))?;
    if let Err(err) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(err).with_context(|| format!("restrict {}", path.display()));
    }
    Ok(file)
}

/// 提交失败时先清空已打开的临时文件，避免删除失败留下可被恢复的完整秘密。
fn invalidate_temp(file: &mut fs::File) {
    let _ = file.set_len(0);
    let _ = file.sync_all();
}
