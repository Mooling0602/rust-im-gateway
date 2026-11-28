//! XDG 基础目录解析。
//!
//! 按项目约定，配置、SQLite、主密钥和日志统一放在
//! `$XDG_CONFIG_HOME/rust-im-gateway`；未设置时使用 `$HOME/.config/rust-im-gateway`。

use std::{
    env,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};

const APP_DIR: &str = "rust-im-gateway";
const CONFIG_FILE: &str = "im-gateway.toml";
const DATABASE_FILE: &str = "im-gateway.db";
const MASTER_KEY_FILE: &str = "master.key";

/// 应用全局目录。
pub fn global_dir() -> Result<PathBuf> {
    Ok(config_home()?.join(APP_DIR))
}

/// 默认配置文件路径。
pub fn config_file() -> Result<PathBuf> {
    Ok(global_dir()?.join(CONFIG_FILE))
}

/// 默认 SQLite URL。
pub fn database_url() -> Result<String> {
    Ok(database_url_in(&global_dir()?))
}

/// 默认主密钥文件路径。
pub fn master_key_file() -> Result<String> {
    Ok(master_key_file_in(&global_dir()?)
        .to_string_lossy()
        .into_owned())
}

/// 确保全局目录存在，并收紧为仅当前用户可访问。
pub fn ensure_global_dir() -> Result<PathBuf> {
    let dir = global_dir()?;
    fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("chmod {}", dir.display()))?;
    }
    Ok(dir)
}

fn config_home() -> Result<PathBuf> {
    resolve_config_home(env::var_os("XDG_CONFIG_HOME"), env::var_os("HOME"))
}

fn resolve_config_home(xdg: Option<OsString>, home: Option<OsString>) -> Result<PathBuf> {
    if let Some(value) = xdg.filter(|value| !value.is_empty()) {
        let path = PathBuf::from(value);
        if path.is_absolute() {
            return Ok(path);
        }
    }

    let home = home
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .context(
            "cannot resolve XDG config home: set XDG_CONFIG_HOME or HOME to an absolute path",
        )?;
    Ok(home.join(".config"))
}

fn database_url_in(dir: &Path) -> String {
    format!("sqlite://{}?mode=rwc", dir.join(DATABASE_FILE).display())
}

fn master_key_file_in(dir: &Path) -> PathBuf {
    dir.join(MASTER_KEY_FILE)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(value: &str) -> Option<OsString> {
        Some(OsString::from(value))
    }

    #[test]
    fn absolute_xdg_config_home_wins() {
        let path = resolve_config_home(os("/tmp/xdg-config"), os("/home/alice")).unwrap();
        assert_eq!(path, PathBuf::from("/tmp/xdg-config"));
    }

    #[test]
    fn relative_xdg_config_home_is_ignored() {
        let path = resolve_config_home(os("relative/config"), os("/home/alice")).unwrap();
        assert_eq!(path, PathBuf::from("/home/alice/.config"));
    }

    #[test]
    fn empty_xdg_config_home_falls_back_to_home() {
        let path = resolve_config_home(os(""), os("/home/alice")).unwrap();
        assert_eq!(path, PathBuf::from("/home/alice/.config"));
    }

    #[test]
    fn home_must_be_absolute() {
        assert!(resolve_config_home(None, os("relative/home")).is_err());
        assert!(resolve_config_home(None, None).is_err());
    }

    #[test]
    fn defaults_live_in_global_dir() {
        let dir = Path::new("/home/alice/.config/rust-im-gateway");
        assert_eq!(
            database_url_in(dir),
            "sqlite:///home/alice/.config/rust-im-gateway/im-gateway.db?mode=rwc"
        );
        assert_eq!(
            master_key_file_in(dir),
            PathBuf::from("/home/alice/.config/rust-im-gateway/master.key")
        );
    }
}
