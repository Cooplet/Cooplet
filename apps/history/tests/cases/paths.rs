use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use cooplet_platform::PrivateFs;
use cooplet_protocol::{NodeId, ServiceScope, SourceId};

use super::{Fixture, TOKEN, snapshot};
use crate::support::{
    Scratch, TestResult, config, export, history, require_success, start_archive, status,
};

#[tokio::test]
async fn all_operator_file_paths_reserve_sqlite_sidecars_across_archives() -> TestResult {
    let root = Scratch::new()?;
    let fixture_token = root.0.join("ordinary-token");
    PrivateFs::write_private_file_atomic(&root.0, "ordinary-token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let primary = root.0.join("archive-b");
    let secondary = root.0.join("archive-a");
    let primary_settings = root.0.join("primary.toml");
    let secondary_settings = root.0.join("secondary.toml");

    config(
        &primary_settings,
        &primary,
        &[(&fixture.id, &fixture.server.origin, &fixture_token)],
    )?;
    let mut archive = start_archive(&primary_settings, true)?;
    fixture.page(0, snapshot(Vec::new(), 1, 0)).await?;
    assert!(archive.wait().await?.success());
    let initial = fs::read(&primary)?;

    for suffix in ["-wal", "-ShM", "-JOURNAL", ".Lock"] {
        let name = if suffix == ".Lock" {
            "other-db"
        } else {
            "archive-b"
        };
        let reserved = root.0.join(format!("{name}{suffix}"));
        config(
            &secondary_settings,
            &reserved,
            &[(&fixture.id, &fixture.server.origin, &fixture_token)],
        )?;
        assert!(rejected(&secondary_settings)?);
        assert!(!reserved.exists());
        assert!(!sidecar_lock(&reserved).exists());
        assert!(export_rejected(&primary, &reserved)?);
        assert!(!reserved.exists());

        let reserved_name = reserved
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or("invalid fixture filename")?;
        PrivateFs::write_private_file_atomic(&root.0, reserved_name, TOKEN.as_bytes())?;
        config(
            &secondary_settings,
            &secondary,
            &[(&fixture.id, &fixture.server.origin, &reserved)],
        )?;
        assert!(rejected(&secondary_settings)?);
        assert_eq!(fs::read(&reserved)?, TOKEN.as_bytes());
        assert!(!secondary.exists());
        assert!(!sidecar_lock(&secondary).exists());
        fs::remove_file(&reserved)?;

        config(
            &reserved,
            &secondary,
            &[(&fixture.id, &fixture.server.origin, &fixture_token)],
        )?;
        let original_config = fs::read(&reserved)?;
        assert!(rejected(&reserved)?);
        assert_eq!(fs::read(&reserved)?, original_config);
        assert!(!secondary.exists());
        assert!(!sidecar_lock(&secondary).exists());
        let alias = root.0.join("alias.toml");
        symlink(&reserved, &alias)?;
        assert!(rejected(&alias)?);
        fs::remove_file(alias)?;
        fs::remove_file(&reserved)?;

        assert!(export(&primary)?.is_empty());
        assert_eq!(fs::read(&primary)?, initial);
    }

    assert!(export_rejected(&primary, &root.0.join("./archive-b"))?);
    let hardlink = root.0.join("output-alias");
    fs::hard_link(&primary, &hardlink)?;
    assert!(export_rejected(&primary, &hardlink)?);
    assert_eq!(fs::read(&hardlink)?, initial);
    fs::remove_file(hardlink)?;
    let missing = root.0.join("missing.sqlite3");
    assert!(export_rejected(&missing, &missing)?);
    assert!(!missing.exists());

    config(
        &secondary_settings,
        &secondary,
        &[(&fixture.id, &fixture.server.origin, &fixture_token)],
    )?;
    let mut other = start_archive(&secondary_settings, true)?;
    fixture.page(0, snapshot(Vec::new(), 1, 0)).await?;
    assert!(other.wait().await?.success());
    assert!(export(&secondary)?.is_empty());
    assert_eq!(
        fs::metadata(&secondary)?.permissions().mode() & 0o777,
        0o600
    );
    let mut restart = start_archive(&primary_settings, true)?;
    fixture.page(0, snapshot(Vec::new(), 1, 0)).await?;
    assert!(restart.wait().await?.success());
    assert_eq!(status(&primary_settings)?.sources[0].last_seq, 0);
    Ok(())
}

#[test]
fn initial_validation_and_read_commands_leave_missing_and_aliased_inputs_alone() -> TestResult {
    let root = Scratch::new()?;
    let settings = root.0.join("history.toml");
    let missing = root.0.join("history.sqlite3");
    let token = root.0.join("missing-token");
    let node = SourceId::from(NodeId::generate()?);
    let source = (&node, "http://127.0.0.1:1", token.as_path());
    config(&settings, &missing, &[source])?;
    assert!(
        !history()
            .args(["status", "--config"])
            .arg(&settings)
            .output()?
            .status
            .success()
    );
    assert!(
        !history()
            .args(["query", "--db"])
            .arg(&missing)
            .output()?
            .status
            .success()
    );
    let output = root.0.join("incomplete.jsonl");
    assert!(export_rejected(&missing, &output)?);
    assert!(!output.exists());
    assert!(!missing.exists());
    assert!(!sidecar_lock(&missing).exists());

    config(&settings, &settings, &[source])?;
    let original = fs::read(&settings)?;
    assert!(rejected(&settings)?);
    assert_eq!(fs::read(&settings)?, original);
    assert!(!sidecar_lock(&settings).exists());

    PrivateFs::write_private_file_atomic(&root.0, "token", TOKEN.as_bytes())?;
    let token = root.0.join("token");
    config(&settings, &token, &[(&node, "http://127.0.0.1:1", &token)])?;
    assert!(rejected(&settings)?);
    assert_eq!(fs::read(&token)?, TOKEN.as_bytes());
    assert!(!sidecar_lock(&token).exists());

    config(
        &settings,
        &missing,
        &[(&node, "http://example.org", &token)],
    )?;
    assert!(rejected(&settings)?);
    config(&settings, &missing, &[(&node, "http://127.1:1", &token)])?;
    assert!(rejected(&settings)?);
    config(&settings, &missing, &[source, source])?;
    assert!(rejected(&settings)?);
    assert!(!missing.exists());

    let version = require_success(history().arg("--version").output()?)?;
    assert_eq!(
        std::str::from_utf8(&version)?.trim(),
        concat!("cooplet-history ", env!("CARGO_PKG_VERSION"))
    );
    assert!(
        !history()
            .args(["query", "--limit", "0", "--db"])
            .arg(&missing)
            .output()?
            .status
            .success()
    );
    assert!(
        !history()
            .args(["export", "--format", "csv", "--db"])
            .arg(&missing)
            .output()?
            .status
            .success()
    );
    Ok(())
}

fn sidecar_lock(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    name.into()
}

#[test]
fn group_or_other_writable_config_is_rejected_before_token_access() -> TestResult {
    let root = Scratch::new()?;
    let settings = root.0.join("history.toml");
    let db = root.0.join("archive.sqlite3");
    let missing_token = root.0.join("missing-token");
    let node = SourceId::from(NodeId::generate()?);
    config(
        &settings,
        &db,
        &[(&node, "http://127.0.0.1:1", &missing_token)],
    )?;
    for mode in [0o664, 0o646] {
        fs::set_permissions(&settings, fs::Permissions::from_mode(mode))?;
        let output = history()
            .args(["run", "--once", "--config"])
            .arg(&settings)
            .output()?;
        assert!(!output.status.success());
        assert!(std::str::from_utf8(&output.stderr)?.contains("writable by group or others"));
        assert!(!db.exists());
        assert!(!sidecar_lock(&db).exists());
    }
    Ok(())
}

fn rejected(config: &Path) -> TestResult<bool> {
    Ok(!history()
        .args(["run", "--once", "--config"])
        .arg(config)
        .output()?
        .status
        .success())
}

fn export_rejected(db: &Path, output: &Path) -> TestResult<bool> {
    Ok(!history()
        .args(["export", "--format", "jsonl", "--db"])
        .arg(db)
        .arg("--out")
        .arg(output)
        .output()?
        .status
        .success())
}
