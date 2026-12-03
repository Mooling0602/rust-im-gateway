use std::{
    fs, io,
    os::{
        fd::AsRawFd,
        unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    },
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use serde_json::Value;

use super::*;
use crate::{config::Config, state::RouteKey};

const DB_UUID: &str = "0195f47c-58ce-7b01-8ad4-a907cc59d2d0";
const OTHER_UUID: &str = "0195f47c-58ce-7b01-8ad4-a907cc59d2d1";
const FAKE_SECRET: &str = "FAKE-only-credential-secret";
const FAKE_APP_ID: &str = "1020FAKE";

struct TestWorkspace {
    root: PathBuf,
}

impl TestWorkspace {
    fn new(label: &str) -> Self {
        let root = std::env::temp_dir().join(format!("igc-{label}-{}", uuid::Uuid::now_v7()));
        fs::create_dir(&root).expect("create test root");
        Self { root }
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("gateway.db")
    }

    fn store(&self) -> CredentialStore {
        CredentialStore::new(&self.db_path(), DB_UUID).expect("credential store")
    }

    fn directory(&self) -> PathBuf {
        self.root.join("gateway.db.credentials")
    }

    fn record_path(&self) -> PathBuf {
        self.directory().join(RECORD_FILE_NAME)
    }

    fn temp_path(&self) -> PathBuf {
        self.directory().join(TEMP_FILE_NAME)
    }

    fn marker_path(&self) -> PathBuf {
        self.directory().join(store::AUTHORIZATION_FILE_NAME)
    }

    fn route(&self) -> RouteKey {
        RouteKey::new("qq", "primary")
    }

    fn write_json(&self, path: &Path, value: &Value) {
        let bytes = serde_json::to_vec(value).expect("serialize test record");
        fs::write(path, bytes).expect("write test record");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("restrict test record");
    }

    fn write_bytes(&self, path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).expect("write test bytes");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("restrict test bytes");
    }

    fn write_corrupt(&self, path: &Path) {
        self.write_bytes(path, b"{not-json");
    }

    fn root_mode(&self) -> u32 {
        mode(&self.root)
    }
}

impl Drop for TestWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn record(revision: u64) -> CredentialRecord {
    CredentialRecord {
        app_id: Some(FAKE_APP_ID.to_owned()),
        secret: Some(SecretString::new(FAKE_SECRET.to_owned())),
        disabled: false,
        revision,
        source: CredentialSource::WebUiManual,
        updated_at_ms: 1_800_000_000_000,
    }
}

fn disk_value() -> Value {
    let route = RouteKey::new("qq", "primary");
    let disk = DiskRecord::from_record(DB_UUID, &route, &record(1)).expect("disk record");
    serde_json::to_value(disk).expect("disk JSON")
}

fn record_bytes(revision: u64) -> Vec<u8> {
    let disk = DiskRecord::from_record(DB_UUID, &RouteKey::new("qq", "primary"), &record(revision))
        .expect("disk record");
    serialize_record(&disk).expect("serialize").to_vec()
}

fn test_digest(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"igc-credential-authorization-v1\0");
    digest.update(bytes);
    format!("{:x}", digest.finalize())
}

fn marker_value(temp_bytes: &[u8], expected_revision: u64, expected_final: Option<&[u8]>) -> Value {
    serde_json::json!({
        "version": 1,
        "db_uuid": DB_UUID,
        "platform": "qq",
        "account": "primary",
        "expected_revision": expected_revision,
        "next_revision": expected_revision + 1,
        "temp_len": temp_bytes.len(),
        "temp_sha256": test_digest(temp_bytes),
        "expected_final_sha256": expected_final.map(test_digest),
    })
}

fn write_authorized_temp(
    workspace: &TestWorkspace,
    temp_bytes: &[u8],
    expected_revision: u64,
    expected_final: Option<&[u8]>,
) {
    workspace.write_bytes(&workspace.temp_path(), temp_bytes);
    workspace.write_json(
        &workspace.marker_path(),
        &marker_value(temp_bytes, expected_revision, expected_final),
    );
}

fn assert_error_without_secret(error: &anyhow::Error) {
    let rendered = format!("{error:#}");
    assert!(!rendered.contains(FAKE_SECRET), "error leaked secret");
    assert!(!rendered.contains(FAKE_APP_ID), "error leaked AppID");
}

struct ReleaseOnDrop(mpsc::Sender<()>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[test]
fn absent_directory_is_none_and_first_commit_uses_exact_permissions() {
    let workspace = TestWorkspace::new("permissions");
    let store = workspace.store();
    let route = workspace.route();
    let parent_mode = workspace.root_mode();
    assert!(store.load(&route).expect("initial load").is_none());
    assert!(!workspace.directory().exists());

    let prepared = store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare first");
    assert!(
        !workspace.record_path().exists(),
        "prepare wrote formal file"
    );
    assert!(!workspace.temp_path().exists(), "prepare wrote temp file");
    assert_eq!(mode(&workspace.directory()), 0o700);
    // 专用目录创建不得改变数据库父目录权限。
    assert_eq!(workspace.root_mode(), parent_mode);

    prepared.commit().expect("commit first");
    assert_eq!(mode(&workspace.record_path()), 0o600);
    assert!(!workspace.temp_path().exists());
    let loaded = store.load(&route).expect("reload").expect("record");
    assert_eq!(loaded.revision, 1);
    assert_eq!(loaded.source, CredentialSource::WebUiManual);
    assert_eq!(loaded.secret.as_ref().unwrap().expose_secret(), FAKE_SECRET);
}

#[test]
fn rejected_commit_authorization_leaves_no_formal_record_or_temp() {
    for replace in [false, true] {
        let workspace = TestWorkspace::new(if replace {
            "reject-replace"
        } else {
            "reject-create"
        });
        let store = workspace.store();
        let route = workspace.route();
        let expected = if replace {
            store
                .prepare_write(&route, 0, &record(1))
                .expect("prepare original")
                .commit()
                .expect("commit original");
            1
        } else {
            0
        };
        let prepared = store
            .prepare_write(&route, expected, &record(expected + 1))
            .expect("prepare authorized write");
        let error = prepared
            .commit_with(|| {
                assert!(
                    workspace.temp_path().exists(),
                    "authorization ran before temp"
                );
                assert_eq!(
                    workspace.record_path().exists(),
                    replace,
                    "authorization must not change the formal record"
                );
                assert!(
                    !workspace.marker_path().exists(),
                    "authorization ran after the marker was written"
                );
                anyhow::bail!("authorization rejected")
            })
            .expect_err("authorization rejection must fail");
        assert!(!error.after_rename());
        assert_error_without_secret(&error.into_inner());
        assert!(
            !workspace.temp_path().exists(),
            "rejected authorization left a recoverable temp"
        );
        assert!(!workspace.marker_path().exists(), "rejection left a marker");
        assert_eq!(workspace.record_path().exists(), replace);
        assert_eq!(
            store
                .load(&route)
                .expect("load after rejection")
                .map(|record| record.revision),
            replace.then_some(1)
        );
    }
}

#[test]
fn accepted_commit_authorization_runs_once_and_persists() {
    let workspace = TestWorkspace::new("accept-authorization");
    let store = workspace.store();
    let route = workspace.route();
    let prepared = store.prepare_write(&route, 0, &record(1)).expect("prepare");
    let calls = AtomicUsize::new(0);
    prepared
        .commit_with(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .expect("authorized commit");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!workspace.temp_path().exists());
    let loaded = store.load(&route).expect("reload").expect("record");
    assert_eq!(loaded.revision, 1);
    assert_eq!(loaded.secret.unwrap().expose_secret(), FAKE_SECRET);
}

#[test]
fn blocked_commit_authorization_hides_temp_and_blocks_load_prepare_and_commit() {
    let workspace = TestWorkspace::new("blocked-authorization");
    let store = Arc::new(workspace.store());
    let route = workspace.route();
    let prepared = store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare authorized write");
    let competing = store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare competing write");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_guard = ReleaseOnDrop(release_tx);
    let (committed_tx, committed_rx) = mpsc::channel();
    let commit = std::thread::spawn(move || {
        let result = prepared.commit_with(|| {
            entered_tx.send(()).expect("signal authorization");
            release_rx.recv().expect("release authorization");
            Ok(())
        });
        committed_tx.send(result).expect("report commit");
    });
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("authorization did not start");
    assert!(workspace.temp_path().exists());
    assert!(!workspace.record_path().exists());
    assert!(
        !workspace.marker_path().exists(),
        "blocked authorization must run before the marker"
    );

    let (loaded_tx, loaded_rx) = mpsc::channel();
    let load_store = Arc::clone(&store);
    let load_route = route.clone();
    let loader = std::thread::spawn(move || {
        loaded_tx
            .send(load_store.load(&load_route))
            .expect("report load");
    });
    let (prepared_tx, prepared_rx) = mpsc::channel();
    let prepare_store = Arc::clone(&store);
    let prepare_route = route.clone();
    let preparer = std::thread::spawn(move || {
        prepared_tx
            .send(prepare_store.prepare_write(&prepare_route, 0, &record(1)))
            .expect("report prepare");
    });
    let (competing_tx, competing_rx) = mpsc::channel();
    let competing_commit = std::thread::spawn(move || {
        let result = competing.commit().map_err(|error| error.after_rename());
        competing_tx.send(result).expect("report competing commit");
    });

    assert!(matches!(
        loaded_rx.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(matches!(
        prepared_rx.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(matches!(
        competing_rx.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(
        !workspace.record_path().exists(),
        "another commit passed the blocked authorization"
    );
    drop(release_guard);

    committed_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("commit did not finish")
        .expect("authorized commit");
    let loaded = loaded_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("load did not finish")
        .expect("load after commit")
        .expect("record");
    assert_eq!(loaded.revision, 1);
    assert!(
        prepared_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("prepare did not finish")
            .is_err(),
        "prepare used the stale revision"
    );
    assert_eq!(
        competing_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("competing commit did not finish"),
        Err(false),
        "competing commit observed a commit error before rename"
    );
    for thread in [commit, loader, preparer, competing_commit] {
        thread.join().expect("credential test thread panicked");
    }
}

#[test]
fn debug_and_errors_never_echo_secret_or_app_id() {
    let value = record(1);
    let debug = format!("{value:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains(FAKE_SECRET));
    assert!(!debug.contains(FAKE_APP_ID));
    let prepared = TestWorkspace::new("debug")
        .store()
        .prepare_write(&RouteKey::new("qq", "primary"), 0, &value)
        .expect("prepare");
    assert!(!format!("{prepared:?}").contains(FAKE_SECRET));

    let workspace = TestWorkspace::new("secret-error");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    workspace.write_corrupt(&workspace.record_path());
    assert_error_without_secret(&store.load(&workspace.route()).expect_err("corruption"));
}

#[test]
fn wrong_file_and_directory_permissions_fail_closed() {
    let workspace = TestWorkspace::new("bad-mode");
    let store = workspace.store();
    let route = workspace.route();
    store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare")
        .commit()
        .expect("commit");
    fs::set_permissions(workspace.record_path(), fs::Permissions::from_mode(0o644))
        .expect("loosen record");
    let error = store.load(&route).expect_err("loose record must fail");
    assert_error_without_secret(&error);
    fs::set_permissions(workspace.record_path(), fs::Permissions::from_mode(0o600))
        .expect("restore record");
    fs::set_permissions(workspace.directory(), fs::Permissions::from_mode(0o755))
        .expect("loosen directory");
    let error = store.load(&route).expect_err("loose directory must fail");
    assert_error_without_secret(&error);
}

#[cfg(unix)]
#[test]
fn symlink_and_non_regular_files_are_rejected() {
    let workspace = TestWorkspace::new("file-type");
    let store = workspace.store();
    let route = workspace.route();
    store.ensure_directory().expect("directory");
    let outside = workspace.root.join("outside.json");
    fs::write(&outside, serde_json::to_vec(&disk_value()).expect("JSON")).expect("outside");

    symlink(&outside, workspace.record_path()).expect("symlink record");
    let error = store.load(&route).expect_err("symlink record");
    assert_error_without_secret(&error);
    assert!(
        fs::symlink_metadata(&outside).is_ok(),
        "target must be untouched"
    );
    fs::remove_file(workspace.record_path()).expect("remove symlink");

    fs::write(workspace.record_path(), b"not a credential").expect("placeholder");
    fs::remove_file(workspace.record_path()).expect("remove placeholder");
    std::os::unix::net::UnixListener::bind(workspace.record_path()).expect("socket");
    let error = store.load(&route).expect_err("socket record");
    assert_error_without_secret(&error);
}

#[cfg(unix)]
#[test]
fn symlink_components_are_rejected_even_when_target_is_missing() {
    let workspace = TestWorkspace::new("component-symlink");
    let actual = workspace.root.join("actual");
    fs::create_dir(&actual).expect("actual directory");
    let alias = workspace.root.join("alias");
    symlink(&actual, &alias).expect("alias");
    let db_path = alias.join("gateway.db");
    let error = CredentialStore::new(&db_path, DB_UUID).expect_err("symlink ancestor");
    assert!(format!("{error:#}").contains("symlink"));

    let store = workspace.store();
    store.ensure_directory().expect("credential directory");
    fs::remove_dir(workspace.directory()).expect("remove directory");
    symlink(&actual, workspace.directory()).expect("directory symlink");
    let error = store
        .load(&workspace.route())
        .expect_err("directory symlink");
    assert_error_without_secret(&error);
}

#[test]
fn unauthorized_temp_is_destroyed_without_promotion() {
    let workspace = TestWorkspace::new("unauthorized-temp");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    workspace.write_json(&workspace.temp_path(), &disk_value());
    assert!(store.load(&workspace.route()).expect("load").is_none());
    assert!(!workspace.record_path().exists());
    assert!(!workspace.temp_path().exists());
    assert!(!workspace.marker_path().exists());
}

#[test]
fn unauthorized_temp_with_formal_record_is_destroyed_and_old_record_survives() {
    let workspace = TestWorkspace::new("unauthorized-temp-with-final");
    let store = workspace.store();
    let route = workspace.route();
    store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare original")
        .commit()
        .expect("commit original");
    workspace.write_bytes(&workspace.temp_path(), &record_bytes(2));
    let loaded = store.load(&route).expect("load").expect("old record");
    assert_eq!(loaded.revision, 1);
    assert_eq!(loaded.secret.unwrap().expose_secret(), FAKE_SECRET);
    assert!(!workspace.temp_path().exists());
    assert!(!workspace.marker_path().exists());
    assert_eq!(
        fs::read(workspace.record_path()).expect("final"),
        record_bytes(1)
    );
}

#[test]
fn stale_authorized_temp_preserves_formal_record_and_evidence() {
    let workspace = TestWorkspace::new("stale-authorized-temp");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let final_bytes = record_bytes(1);
    workspace.write_bytes(&workspace.record_path(), &final_bytes);
    let other = record_bytes(2);
    write_authorized_temp(&workspace, &other, 0, Some(&final_bytes));
    let error = store.load(&workspace.route()).expect_err("conflict");
    assert_error_without_secret(&error);
    assert!(format!("{error:#}").contains("stale"));
    assert!(workspace.marker_path().exists());
    assert!(workspace.record_path().exists());
    assert!(workspace.temp_path().exists());
    assert_eq!(
        fs::read(workspace.record_path()).expect("final"),
        final_bytes
    );
}

#[test]
fn authorized_temp_recovers_first_and_replacement_commits() {
    for replace in [false, true] {
        let workspace = TestWorkspace::new(if replace {
            "recover-replacement"
        } else {
            "recover-first"
        });
        let store = workspace.store();
        let route = workspace.route();
        store.ensure_directory().expect("directory");
        let expected = if replace {
            let original = record_bytes(1);
            workspace.write_bytes(&workspace.record_path(), &original);
            original
        } else {
            Vec::new()
        };
        let expected_final = replace.then_some(expected.as_slice());
        let next = record_bytes(if replace { 2 } else { 1 });
        write_authorized_temp(&workspace, &next, u64::from(replace), expected_final);
        assert_eq!(mode(&workspace.marker_path()), 0o600);

        let loaded = store.load(&route).expect("recover").expect("record");
        assert_eq!(loaded.revision, if replace { 2 } else { 1 });
        assert_eq!(loaded.secret.unwrap().expose_secret(), FAKE_SECRET);
        assert_eq!(fs::read(workspace.record_path()).expect("final"), next);
        assert!(!workspace.temp_path().exists());
        assert!(!workspace.marker_path().exists());
        assert_eq!(
            store.load(&route).expect("reload").unwrap().revision,
            loaded.revision
        );
    }
}

#[test]
fn mismatched_authorization_markers_fail_closed_and_preserve_evidence() {
    for case in [
        "temp-digest",
        "temp-length",
        "temp-changed",
        "final-digest",
        "stale-revision",
        "identity",
        "route",
        "version",
        "unknown-field",
        "missing-final-digest",
    ] {
        let workspace = TestWorkspace::new(&format!("marker-{case}"));
        let store = workspace.store();
        store.ensure_directory().expect("directory");
        let final_bytes = record_bytes(1);
        workspace.write_bytes(&workspace.record_path(), &final_bytes);
        let temp_bytes = record_bytes(2);
        write_authorized_temp(&workspace, &temp_bytes, 1, Some(&final_bytes));
        let marker_path = workspace.marker_path();
        let mut marker: Value =
            serde_json::from_slice(&fs::read(&marker_path).expect("marker")).expect("marker JSON");
        match case {
            "temp-digest" => marker["temp_sha256"] = Value::from("0".repeat(64)),
            "temp-length" => marker["temp_len"] = Value::from(temp_bytes.len() as u64 + 1),
            "temp-changed" => workspace.write_bytes(&workspace.temp_path(), &record_bytes(3)),
            "final-digest" => {
                marker["expected_final_sha256"] = Value::from(test_digest(&record_bytes(3)))
            }
            "stale-revision" => {
                marker["expected_revision"] = Value::from(0);
                marker["next_revision"] = Value::from(1);
            }
            "identity" => marker["db_uuid"] = Value::from(OTHER_UUID),
            "route" => marker["account"] = Value::from("another-account"),
            "version" => marker["version"] = Value::from(99),
            "unknown-field" => marker["unexpected"] = Value::from("field"),
            "missing-final-digest" => marker["expected_final_sha256"] = Value::Null,
            _ => unreachable!(),
        }
        workspace.write_json(&marker_path, &marker);

        let error = store.load(&workspace.route()).expect_err(case);
        assert_error_without_secret(&error);
        assert!(
            workspace.temp_path().exists(),
            "{case} deleted temp evidence"
        );
        assert!(marker_path.exists(), "{case} deleted marker evidence");
        assert_eq!(
            fs::read(workspace.record_path()).expect("final"),
            final_bytes
        );
        assert!(
            store
                .prepare_write(&workspace.route(), 1, &record(2))
                .is_err(),
            "{case} allowed prepare through conflicting evidence"
        );
    }
}

#[test]
fn marker_without_temp_or_formal_record_fails_closed() {
    let workspace = TestWorkspace::new("marker-only");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    workspace.write_json(
        &workspace.marker_path(),
        &marker_value(&record_bytes(1), 0, None),
    );
    let error = store.load(&workspace.route()).expect_err("marker-only");
    assert_error_without_secret(&error);
    assert!(workspace.marker_path().exists());
    assert!(!workspace.record_path().exists());
    assert!(
        store
            .prepare_write(&workspace.route(), 0, &record(1))
            .is_err(),
        "prepare ignored marker-only evidence"
    );
}

#[test]
fn residual_marker_never_blocks_or_changes_formal_record() {
    let workspace = TestWorkspace::new("residual-marker");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let final_bytes = record_bytes(1);
    workspace.write_bytes(&workspace.record_path(), &final_bytes);
    workspace.write_corrupt(&workspace.marker_path());
    let loaded = store
        .load(&workspace.route())
        .expect("load final")
        .expect("record");
    assert_eq!(loaded.revision, 1);
    assert_eq!(
        fs::read(workspace.record_path()).expect("final"),
        final_bytes
    );
    assert!(!workspace.marker_path().exists());
}

#[test]
fn marker_write_failure_does_not_prevent_authorized_rename() {
    let workspace = TestWorkspace::new("marker-write-failure");
    let store = workspace.store();
    let route = workspace.route();
    let prepared = store.prepare_write(&route, 0, &record(1)).expect("prepare");
    let marker_path = workspace.marker_path();
    let error = prepared
        .commit_with(|| {
            fs::create_dir(&marker_path).expect("block marker creation");
            Ok(())
        })
        .expect_err("marker failure must be reported");
    assert!(error.after_rename(), "authorized rename was rolled back");
    assert_error_without_secret(&error.into_inner());
    assert!(!workspace.temp_path().exists());
    assert_eq!(store.load(&route).expect("reload").unwrap().revision, 1);
    fs::remove_dir(marker_path).expect("remove marker blocker");
    assert!(store.load(&route).expect("reload").is_some());
}

#[test]
fn rename_failure_after_authorization_invalidates_temp_and_marker() {
    let workspace = TestWorkspace::new("marker-rename-failure");
    let store = workspace.store();
    let route = workspace.route();
    let prepared = store.prepare_write(&route, 0, &record(1)).expect("prepare");
    let final_path = workspace.record_path();
    let marker_path = workspace.marker_path();
    let error = prepared
        .commit_with(|| {
            fs::create_dir(&final_path).expect("block first rename");
            Ok(())
        })
        .expect_err("rename must fail");
    assert!(!error.after_rename());
    assert_error_without_secret(&error.into_inner());
    assert!(!workspace.temp_path().exists());
    assert!(
        !marker_path.exists(),
        "rename failure left an authorization marker"
    );
    assert!(final_path.is_dir(), "test blocker disappeared");
}

#[test]
fn marker_document_contains_only_non_secret_identity_and_digests() {
    let workspace = TestWorkspace::new("marker-format");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let temp = record_bytes(1);
    let final_bytes = record_bytes(2);
    let marker = store::AuthorizationMarker::new(
        DB_UUID,
        &workspace.route(),
        1,
        2,
        &temp,
        Some(&test_digest(&final_bytes)),
    );
    store::write_authorization_marker(store.directory(), &workspace.marker_path(), &marker)
        .expect("write marker");
    assert_eq!(mode(&workspace.marker_path()), 0o600);
    let raw = fs::read_to_string(workspace.marker_path()).expect("read marker");
    assert!(!raw.contains(FAKE_SECRET));
    assert!(!raw.contains(FAKE_APP_ID));
    let value: Value = serde_json::from_str(&raw).expect("marker JSON");
    assert_eq!(value.as_object().expect("object").len(), 9);
    assert_eq!(value["version"], 1);
    assert_eq!(value["db_uuid"], DB_UUID);
    assert_eq!(value["platform"], "qq");
    assert_eq!(value["account"], "primary");
    assert_eq!(value["expected_revision"], 1);
    assert_eq!(value["next_revision"], 2);
    assert_eq!(value["temp_len"], temp.len());
    assert_eq!(value["temp_sha256"], test_digest(&temp));
    assert_eq!(value["expected_final_sha256"], test_digest(&final_bytes));
}

#[test]
fn authorization_marker_remove_failure_truncates_and_invalidates_original_file() {
    let workspace = TestWorkspace::new("marker-remove-truncate");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let path = workspace.marker_path();
    workspace.write_json(&path, &marker_value(&record_bytes(1), 0, None));
    fs::set_permissions(workspace.directory(), fs::Permissions::from_mode(0o500))
        .expect("deny directory removal");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        store::remove_authorization_marker(store.directory(), &path)
            .expect("fallback invalidates marker");
    }));
    fs::set_permissions(workspace.directory(), fs::Permissions::from_mode(0o700))
        .expect("restore directory mode");
    result.expect("fallback returned");
    assert!(path.exists(), "fallback removed instead of truncating");
    assert_eq!(fs::read(&path).expect("marker"), b"");
    let error = store
        .load(&workspace.route())
        .expect_err("empty marker-only evidence must still fail closed");
    assert!(format!("{error:#}").contains("without a temp or formal record"));
    assert!(path.exists(), "load removed marker-only evidence");

    fs::remove_file(&path).expect("remove empty marker");
    workspace.write_bytes(&workspace.temp_path(), &record_bytes(1));
    assert!(store.load(&workspace.route()).expect("load").is_none());
    assert!(!workspace.temp_path().exists());
}

#[test]
fn authorization_marker_truncate_failure_preserves_marker_only_evidence() {
    let workspace = TestWorkspace::new("marker-truncate-failure");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let path = workspace.marker_path();
    workspace.write_corrupt(&path);
    let mut open_options = fs::OpenOptions::new();
    open_options.read(true);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    open_options.custom_flags(super::nofollow_flag() | super::nonblock_flag());
    let file = open_options.open(&path).expect("open read-only marker");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        store::invalidate_authorization_marker(&file, &path).map_err(|error| format!("{error:#}"))
    }));
    drop(file);
    let rendered = result
        .expect("truncate returned")
        .expect_err("read-only truncate must fail");
    assert!(rendered.contains("truncate"), "{rendered}");
    assert_eq!(fs::read_to_string(&path).expect("marker"), "{not-json");

    workspace.write_json(&path, &marker_value(&record_bytes(1), 0, None));
    let error = store
        .load(&workspace.route())
        .expect_err("marker-only must fail closed");
    assert!(format!("{error:#}").contains("without a temp or formal record"));
    assert!(path.exists(), "marker-only evidence was deleted");
}

#[test]
fn authorization_marker_truncate_syscall_failure_preserves_valid_evidence() {
    let workspace = TestWorkspace::new("marker-open-failure");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let path = workspace.marker_path();
    let temp_bytes = record_bytes(1);
    write_authorized_temp(&workspace, &temp_bytes, 0, None);
    let marker_bytes = fs::read(&path).expect("marker bytes");
    let mut open_options = fs::OpenOptions::new();
    open_options.read(true);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    open_options.custom_flags(super::nofollow_flag() | super::nonblock_flag());
    let file = open_options.open(&path).expect("open read-only marker");
    let error =
        store::invalidate_authorization_marker(&file, &path).expect_err("truncate must fail");
    assert!(format!("{error:#}").contains("truncate"));
    assert_eq!(fs::read(&path).expect("marker"), marker_bytes);
    assert_eq!(fs::read(workspace.temp_path()).expect("temp"), temp_bytes);
}

#[test]
fn corrupt_record_and_authorized_temp_fail_closed_without_deleting_evidence() {
    for temp_only in [false, true] {
        let workspace = TestWorkspace::new(if temp_only {
            "corrupt-temp"
        } else {
            "corrupt-final"
        });
        let store = workspace.store();
        store.ensure_directory().expect("directory");
        let path = if temp_only {
            workspace.temp_path()
        } else {
            workspace.record_path()
        };
        if temp_only {
            // 摘要可匹配损坏字节，恢复阶段仍必须验证记录完整性。
            write_authorized_temp(&workspace, b"{not-json", 0, None);
        } else {
            workspace.write_corrupt(&path);
        }
        let error = store.load(&workspace.route()).expect_err("corruption");
        assert_error_without_secret(&error);
        assert!(
            path.exists(),
            "corrupt file must remain for manual resolution"
        );
        assert!(!workspace.record_path().exists() || !temp_only);
    }
}

#[test]
fn identity_version_route_and_integrity_mismatches_fail_closed() {
    for case in ["identity", "version", "route", "integrity"] {
        let workspace = TestWorkspace::new(case);
        let store = workspace.store();
        store.ensure_directory().expect("directory");
        let mut value = disk_value();
        match case {
            "identity" => value["db_uuid"] = Value::from(OTHER_UUID),
            "version" => value["version"] = Value::from(99),
            "route" => value["account"] = Value::from("another-account"),
            "integrity" => value["revision"] = Value::from(2),
            _ => unreachable!(),
        }
        workspace.write_json(&workspace.record_path(), &value);
        let error = store.load(&workspace.route()).expect_err(case);
        assert_error_without_secret(&error);
    }
}

#[test]
fn database_identity_mismatch_on_temp_does_not_promote() {
    let workspace = TestWorkspace::new("temp-identity");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let mut value = disk_value();
    value["db_uuid"] = Value::from(OTHER_UUID);
    workspace.write_json(&workspace.temp_path(), &value);
    workspace.write_json(
        &workspace.marker_path(),
        &marker_value(&serde_json::to_vec(&value).expect("JSON"), 0, None),
    );
    assert_error_without_secret(&store.load(&workspace.route()).expect_err("identity"));
    assert!(workspace.temp_path().exists());
    assert!(!workspace.record_path().exists());
}

#[test]
fn tombstone_has_no_secret_and_survives_reload_with_priority_metadata() {
    let workspace = TestWorkspace::new("disabled");
    let store = workspace.store();
    let route = workspace.route();
    store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare binding")
        .commit()
        .expect("bind");
    let disabled = CredentialRecord {
        app_id: Some(FAKE_APP_ID.to_owned()),
        secret: None,
        disabled: true,
        revision: 2,
        source: CredentialSource::WebUiManual,
        updated_at_ms: 1_800_000_001_000,
    };
    store
        .prepare_write(&route, 1, &disabled)
        .expect("prepare tombstone")
        .commit()
        .expect("disable");
    let reloaded = store.load(&route).expect("reload").expect("tombstone");
    assert!(reloaded.disabled);
    assert!(reloaded.secret.is_none());
    assert_eq!(reloaded.revision, 2);
    let raw = fs::read_to_string(workspace.record_path()).expect("read raw");
    assert!(!raw.contains(FAKE_SECRET), "tombstone retained old secret");
}

#[test]
fn prepare_validates_revision_and_all_fields_without_writing() {
    let workspace = TestWorkspace::new("prepare-validation");
    let store = workspace.store();
    let route = workspace.route();
    assert!(store.prepare_write(&route, 0, &record(2)).is_err());
    assert!(store.prepare_write(&route, 1, &record(2)).is_err());
    let mut empty = record(1);
    empty.secret = Some(SecretString::new(String::new()));
    assert!(store.prepare_write(&route, 0, &empty).is_err());
    let mut disabled = record(1);
    disabled.disabled = true;
    assert!(store.prepare_write(&route, 0, &disabled).is_err());
    let mut bad_app_id = record(1);
    bad_app_id.app_id = Some("bad app id".to_owned());
    assert!(store.prepare_write(&route, 0, &bad_app_id).is_err());
    let mut bad_time = record(1);
    bad_time.updated_at_ms = 0;
    assert!(store.prepare_write(&route, 0, &bad_time).is_err());
    assert!(!workspace.record_path().exists());
    assert!(!workspace.temp_path().exists());
}

#[test]
fn stale_prepared_write_cannot_overwrite_new_revision() {
    let workspace = TestWorkspace::new("stale-prepare");
    let store = workspace.store();
    let route = workspace.route();
    let stale = store
        .prepare_write(&route, 0, &record(1))
        .expect("first prepare");
    let newer = record(1);
    store
        .prepare_write(&route, 0, &newer)
        .expect("second prepare")
        .commit()
        .expect("first durable commit");
    let error = stale.commit().expect_err("stale commit must fail");
    assert!(!error.after_rename());
    assert_eq!(store.load(&route).expect("reload").unwrap().revision, 1);
    assert!(!workspace.temp_path().exists());
}

#[test]
fn rename_failure_invalidates_temp_so_load_cannot_promote_it() {
    let workspace = TestWorkspace::new("rename-failure");
    let store = workspace.store();
    let route = workspace.route();
    store.ensure_directory().expect("directory");
    workspace.write_json(&workspace.temp_path(), &disk_value());
    fs::create_dir(workspace.record_path()).expect("make final path a directory");
    super::store::rename_prepared(&workspace.temp_path(), &workspace.record_path(), false)
        .expect_err("rename over a directory must fail");
    assert!(
        !workspace.temp_path().exists(),
        "uncommitted secret temp must be removed"
    );
    fs::remove_dir(workspace.record_path()).expect("remove blocking directory");
    assert!(
        store
            .load(&route)
            .expect("load after invalidation")
            .is_none()
    );
}

#[test]
fn temp_appearing_after_prepare_blocks_commit_without_overwriting_it() {
    let workspace = TestWorkspace::new("temp-before-commit");
    let store = workspace.store();
    let route = workspace.route();
    let prepared = store.prepare_write(&route, 0, &record(1)).expect("prepare");
    workspace.write_json(&workspace.temp_path(), &disk_value());
    assert!(prepared.commit().is_err());
    assert!(workspace.temp_path().exists());
    assert!(!workspace.record_path().exists());
}

#[test]
fn prepare_does_not_promote_temp_only_file() {
    let workspace = TestWorkspace::new("prepare-temp-only");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    workspace.write_json(&workspace.temp_path(), &disk_value());
    assert!(
        store
            .prepare_write(&workspace.route(), 1, &record(2))
            .is_err()
    );
    assert!(workspace.temp_path().exists());
    assert!(!workspace.record_path().exists());
}

#[test]
fn existing_temp_blocks_commit_and_preserves_formal_record() {
    let workspace = TestWorkspace::new("temp-conflict");
    let store = workspace.store();
    let route = workspace.route();
    store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare")
        .commit()
        .expect("first");
    let stale_temp = record_bytes(2);
    write_authorized_temp(&workspace, &stale_temp, 1, None);
    assert_error_without_secret(
        &store
            .prepare_write(&route, 1, &record(2))
            .expect_err("temp conflict"),
    );
    let error = store.load(&route).expect_err("load conflict");
    assert_error_without_secret(&error);
    assert!(format!("{error:#}").contains("authorization marker"));
    assert!(workspace.record_path().exists());
    assert!(workspace.temp_path().exists());
}

#[test]
fn oversized_and_unknown_fields_are_rejected() {
    let workspace = TestWorkspace::new("oversized");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    workspace.write_bytes(
        &workspace.record_path(),
        &vec![b'x'; MAX_RECORD_BYTES as usize + 1],
    );
    assert!(store.load(&workspace.route()).is_err());
    fs::remove_file(workspace.record_path()).expect("remove oversize");
    let mut value = disk_value();
    value["unexpected"] = Value::from("field");
    workspace.write_json(&workspace.record_path(), &value);
    assert!(store.load(&workspace.route()).is_err());
}

#[test]
fn changed_file_between_prepare_and_commit_fails_without_changing_formal_record() {
    let workspace = TestWorkspace::new("changed-before-commit");
    let store = workspace.store();
    let route = workspace.route();
    let prepared = store.prepare_write(&route, 0, &record(1)).expect("prepare");
    let mut other = record(1);
    other.secret = Some(SecretString::new("FAKE-out-of-band-secret".to_owned()));
    let disk = DiskRecord::from_record(DB_UUID, &route, &other).expect("out-of-band record");
    workspace.write_bytes(
        &workspace.record_path(),
        &serialize_record(&disk).expect("serialize"),
    );
    // 文件并非完整布局，load 必须 fail closed，commit 不得覆盖它。
    assert!(prepared.commit().is_err());
    assert!(workspace.record_path().exists());
    assert!(!workspace.temp_path().exists());
}

#[test]
#[cfg(target_os = "linux")]
fn file_open_uses_nofollow_and_directory_uses_nofollow() {
    let workspace = TestWorkspace::new("open-flags");
    let store = workspace.store();
    store.ensure_directory().expect("directory");
    let directory = open_directory_nofollow(&workspace.directory()).expect("open directory");
    let flags = unsafe { libc_fcntl(directory.as_raw_fd(), 3) };
    assert!(flags & super::directory_flag() != 0);
    assert!(flags & super::nofollow_flag() != 0);

    fs::write(
        workspace.record_path(),
        serde_json::to_vec(&disk_value()).expect("JSON"),
    )
    .expect("record");
    fs::set_permissions(workspace.record_path(), fs::Permissions::from_mode(0o600))
        .expect("permissions");
    let file = open_file_nofollow(&workspace.record_path()).expect("open record");
    let flags = unsafe { libc_fcntl(file.as_raw_fd(), 3) };
    assert!(flags & super::nofollow_flag() != 0);
}

#[test]
fn rename_noreplace_keeps_existing_target() {
    let workspace = TestWorkspace::new("rename-noreplace");
    let from = workspace.root.join("from");
    let to = workspace.root.join("to");
    fs::write(&from, b"new").expect("from");
    fs::write(&to, b"old").expect("to");
    let error = rename_noreplace(&from, &to).expect_err("must not replace");
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read(&to).expect("target"), b"old");
    assert_eq!(fs::read(&from).expect("source"), b"new");
}

#[test]
fn load_config_record_reads_environment_only_for_matching_enabled_qq_route() {
    let workspace = TestWorkspace::new("config-record");
    let store = workspace.store();
    let route = workspace.route();
    let mut config = Config::default();
    config.channels = vec![crate::config::ChannelConfig {
        platform: "qq".to_owned(),
        account: "primary".to_owned(),
        adapter: "qq".to_owned(),
        enabled: true,
        ..crate::config::ChannelConfig::default()
    }];
    let env_name = format!(
        "IM_GATEWAY_CREDENTIAL_TEST_{}",
        uuid::Uuid::now_v7().simple()
    );
    // 测试进程内串行修改环境变量，避免并行用例互相污染。
    let _guard = ENV_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    unsafe { std::env::set_var(&env_name, FAKE_SECRET) };
    config.channels[0].options.insert(
        "app_id".to_owned(),
        toml::Value::String(FAKE_APP_ID.to_owned()),
    );
    config.channels[0].options.insert(
        "app_secret_env".to_owned(),
        toml::Value::String(env_name.clone()),
    );
    let loaded = load_config_record(&config, &route)
        .expect("config record")
        .expect("qq");
    assert_eq!(loaded.source, CredentialSource::Environment);
    assert_eq!(loaded.secret.unwrap().expose_secret(), FAKE_SECRET);
    assert_eq!(loaded.revision, 0);

    store
        .prepare_write(&route, 0, &record(1))
        .expect("prepare")
        .commit()
        .expect("commit");
    // 调用方必须先用 store.load；运行期记录不会在本函数内被配置覆盖。
    let persisted = store.load(&route).expect("store").expect("persisted");
    assert_eq!(persisted.secret.unwrap().expose_secret(), FAKE_SECRET);
    assert_eq!(persisted.source, CredentialSource::WebUiManual);

    config.channels[0].enabled = false;
    let persisted = store.load(&route).expect("reload").expect("persisted");
    assert!(!persisted.disabled, "static config overrode runtime record");
    assert_eq!(persisted.source, CredentialSource::WebUiManual);
    let disabled = load_config_record(&config, &route)
        .expect("disabled")
        .expect("record");
    assert!(disabled.disabled);
    assert!(disabled.secret.is_none());
    assert!(
        load_config_record(&config, &RouteKey::new("mock", "primary"))
            .expect("mock")
            .is_none()
    );
    unsafe { std::env::remove_var(&env_name) };
}

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn mode(path: &Path) -> u32 {
    fs::metadata(path).expect("metadata").permissions().mode() & 0o7777
}

#[cfg(target_os = "linux")]
unsafe fn libc_fcntl(fd: std::os::fd::RawFd, command: i32) -> i32 {
    unsafe extern "C" {
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }
    unsafe { fcntl(fd, command) }
}

#[cfg(unix)]
#[test]
fn owner_validation_accepts_current_uid_and_rejects_foreign_uid() {
    let current = current_uid();
    let path = Path::new("/unused/credential-owner-test");
    validate_owner(path, current, current).expect("current owner");
    let foreign = current.wrapping_add(1);
    let error = validate_owner(path, foreign, current).expect_err("foreign owner");
    assert!(format!("{error:#}").contains("owned by uid"));
}

#[test]
fn explicit_zeroize_clears_secret_container() {
    use zeroize::Zeroize;
    let mut secret = SecretString::new(FAKE_SECRET.to_owned());
    assert_eq!(secret.expose_secret(), FAKE_SECRET);
    secret.zeroize();
    assert!(secret.expose_secret().is_empty());
}
