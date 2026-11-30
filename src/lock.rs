//! 进程级实例锁：同一个 SQLite 数据库只允许一个 daemon 实例。
//!
//! 用标准库的文件锁（flock）实现，不引入新依赖；锁由操作系统随进程管理，
//! 崩溃后自动释放，遗留的空锁文件不影响再次启动。

use std::{fs, path::PathBuf};

use anyhow::{Context, Result, bail};

/// 实例锁；持有到进程退出，`drop` 只作兜底释放。
#[derive(Debug)]
pub struct InstanceLock {
    _file: fs::File,
}

/// 按数据库 URL 取实例锁；内存库返回 `None`，供测试与短命令跳过。
pub fn acquire_for_database(url: &str) -> Result<Option<InstanceLock>> {
    let Some(path) = crate::bootstrap::sqlite_file_path(url) else {
        return Ok(None);
    };
    // 符号链接与原路径指向同一份数据：用真实路径做锁身份，避免旁路锁。
    // 库尚未创建时 canonicalize 失败，保持解析路径即可。
    let path = path.canonicalize().unwrap_or(path);
    // 锁文件按解析后的真实路径命名，URL 写法不同也能落到同一把锁。
    let path_display = path.display().to_string();
    let mut lock_name = path.into_os_string();
    lock_name.push(".lock");
    let lock_path = PathBuf::from(lock_name);
    if let Some(parent) = lock_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&lock_path)
        .with_context(|| format!("open lock {}", lock_path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod {}", lock_path.display()))?;
    }
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            bail!("another im-gateway instance is already using this database: {path_display}");
        }
        Err(std::fs::TryLockError::Error(err)) => {
            return Err(anyhow::anyhow!("lock {}: {err}", lock_path.display()));
        }
    }
    Ok(Some(InstanceLock { _file: file }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn second_lock_on_the_same_database_is_rejected() {
        let dir = std::env::temp_dir().join(format!("im-gateway-lock-{}", uuid::Uuid::now_v7()));
        fs::create_dir_all(&dir).expect("create temp dir");
        let url = format!("sqlite://{}/test.db?mode=rwc", dir.display());

        let first = acquire_for_database(&url).expect("first lock");
        assert!(first.is_some(), "file database must be locked");
        let err = acquire_for_database(&url).expect_err("second lock must fail");
        assert!(format!("{err:#}").contains("another im-gateway instance"));

        drop(first);
        let third = acquire_for_database(&url).expect("lock after release");
        assert!(third.is_some());
        drop(third);
        fs::remove_dir_all(&dir).expect("cleanup");
    }

    #[test]
    fn in_memory_databases_are_not_locked() {
        assert!(
            acquire_for_database("sqlite::memory:")
                .expect("memory lock")
                .is_none()
        );
    }
}
