use std::{
    fs,
    os::unix::fs::PermissionsExt,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use cooplet_protocol::EventEnvelope;
use serde_json::json;

use super::*;
use crate::test_support::{Archive, event, short_event};

#[test]
fn exact_schema_pager_settings_and_exclusive_writer() -> Result<()> {
    let archive = Archive::new()?;
    let path = &archive.config.db;
    let db = open_writer(path, 256)?;
    assert_eq!(pragma::<String>(&db.conn, "journal_mode")?, "wal");
    assert_eq!(pragma::<u32>(&db.conn, "foreign_keys")?, 1);
    assert_eq!(pragma::<u32>(&db.conn, "synchronous")?, 2);
    assert_eq!(pragma::<u32>(&db.conn, "auto_vacuum")?, 2);
    assert_eq!(pragma::<u32>(&db.conn, "max_page_count")?, 256);
    assert_eq!(pragma::<u32>(&db.conn, "user_version")?, 1);
    assert_eq!(
        objects(&db.conn, "table")?,
        ["archive_events", "archive_gaps", "archive_sources"]
    );
    assert_eq!(
        objects(&db.conn, "index")?,
        [
            "idx_archive_actor_time",
            "idx_archive_aggregate_time",
            "idx_archive_source_kind_time"
        ]
    );
    assert!(objects(&db.conn, "trigger")?.is_empty());
    assert!(open_writer(path, 256).is_err());
    assert_eq!(fs::metadata(path)?.permissions().mode() & 0o777, 0o600);
    assert_eq!(
        fs::metadata(sidecar(path, ".lock"))?.permissions().mode() & 0o777,
        0o600
    );
    drop(db);
    open_writer(path, 256)?;
    Ok(())
}

fn objects(connection: &Connection, kind: &str) -> Result<Vec<String>> {
    let mut query = connection.prepare(
        "SELECT name FROM sqlite_schema WHERE type=?1 AND substr(name,1,7) <> 'sqlite_' ORDER BY name"
    )?;
    Ok(query
        .query_map([kind], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

#[test]
fn foreign_database_is_left_intact() -> Result<()> {
    let archive = Archive::new()?;
    let path = &archive.config.db;
    create_private_file(path)?;
    let foreign = open(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    foreign.execute_batch(
        "CREATE TABLE foreign_data (x INTEGER); INSERT INTO foreign_data VALUES (42);",
    )?;
    drop(foreign);
    let bytes = fs::read(path)?;
    assert!(open_writer(path, 100).is_err());
    assert_eq!(fs::read(path)?, bytes);
    let foreign = open(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    assert_eq!(
        foreign.query_row("SELECT x FROM foreign_data", [], |row| row.get::<_, u64>(0))?,
        42
    );
    assert_eq!(pragma::<String>(&foreign, "journal_mode")?, "delete");
    Ok(())
}

#[test]
fn restart_recovers_first_schema_transaction_on_both_sides_of_commit() -> Result<()> {
    for stage in ["before", "after"] {
        let archive = Archive::new()?;
        let path = &archive.config.db;
        let marker = archive.dir.join("stage-ready");
        let child = Command::new(std::env::current_exe()?)
            .args(["--exact", "store::writer::tests::schema_crash_fixture"])
            .env("COOPLET_HISTORY_TEST_DB", path)
            .env("COOPLET_HISTORY_TEST_STAGE", stage)
            .env("COOPLET_HISTORY_TEST_READY", &marker)
            .stdout(Stdio::null())
            .spawn()?;
        let mut child = KillOnDrop(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !marker.exists() {
            if let Some(status) = child.0.try_wait()? {
                return Err(format!("schema crash fixture exited: {status}").into());
            }
            if Instant::now() >= deadline {
                return Err(format!("schema crash fixture timed out at {stage}").into());
            }
            thread::sleep(Duration::from_millis(10));
        }
        if stage == "before" {
            assert!(
                sidecar(path, "-journal").exists(),
                "fixture did not reach a first-write journal"
            );
        } else {
            let reader = open(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            validate_schema(&reader)?;
            assert_eq!(pragma::<String>(&reader, "journal_mode")?, "delete");
        }
        child.0.kill()?;
        assert!(!child.0.wait()?.success());
        let db = open_writer(path, 256)?;
        validate_schema(&db.conn)?;
        assert_eq!(pragma::<String>(&db.conn, "journal_mode")?, "wal");
        assert_eq!(pragma::<u32>(&db.conn, "auto_vacuum")?, 2);
    }
    Ok(())
}

struct KillOnDrop(std::process::Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[test]
fn schema_crash_fixture() -> Result<()> {
    let Some(path) = std::env::var_os("COOPLET_HISTORY_TEST_DB").map(PathBuf::from) else {
        return Ok(());
    };
    let stage = std::env::var("COOPLET_HISTORY_TEST_STAGE")?;
    let ready =
        std::env::var_os("COOPLET_HISTORY_TEST_READY").ok_or("fixture readiness path missing")?;
    let _lock = FileLock::acquire_exclusive(&sidecar(&path, ".lock"))?;
    create_private_file(&path)?;
    let mut conn = open(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "cache_size", 1)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    initialize_schema(&tx, 256)?;
    let _pending = if stage == "after" {
        tx.commit()?;
        None
    } else {
        Some(tx)
    };
    fs::write(ready, [])?;
    loop {
        thread::park();
    }
}

#[test]
fn disk_full_rolls_back_envelopes_gap_and_cursor() -> Result<()> {
    let archive = Archive::new()?;
    let source = &archive.config.sources[0];
    let path = &archive.config.db;
    let mut db = open_writer(path, 256)?;
    register(&db.conn, source)?;
    let occupied: u32 = pragma(&db.conn, "page_count")?;
    set_page_cap(&db.conn, occupied + 2)?;
    let too_big = event(&source.id, 4, json!({"long":"x".repeat(128 * 1024)}))?;
    let batch = Batch {
        after: 0,
        through: 4,
        gap_end: Some(2),
        events: vec![
            PendingEvent::new(short_event(&source.id, 3)?)?,
            PendingEvent::new(too_big)?,
        ],
    };
    let error = commit(&mut db.conn, &source.id, batch)
        .err()
        .ok_or("SQLite accepted an oversized transaction")?;
    assert!(matches!(error.downcast_ref::<rusqlite::Error>(),
        Some(rusqlite::Error::SqliteFailure(error, _)) if error.code == rusqlite::ErrorCode::DiskFull));
    drop(db);
    let db = open_writer(path, 256)?;
    assert_eq!(archive_state(&db.conn, &source.id)?, (0, 0, 0));
    Ok(())
}

#[test]
fn conflicting_or_unrecorded_replay_does_not_advance_the_archive() -> Result<()> {
    let archive = Archive::new()?;
    let source = &archive.config.sources[0];
    let mut db = open_writer(&archive.config.db, 256)?;
    register(&db.conn, source)?;
    let original = short_event(&source.id, 2)?;
    assert_eq!(
        commit(
            &mut db.conn,
            &source.id,
            batch(0, 4, vec![original.clone()])?
        )?,
        4
    );
    assert_eq!(
        commit(&mut db.conn, &source.id, batch(4, 4, vec![original])?)?,
        4
    );

    let valid = short_event(&source.id, 5)?;
    for replay in [short_event(&source.id, 2)?, short_event(&source.id, 3)?] {
        let invalid = batch(4, 5, vec![valid.clone(), replay])?;
        assert!(commit(&mut db.conn, &source.id, invalid).is_err());
        assert_eq!(archive_state(&db.conn, &source.id)?, (4, 1, 0));
    }
    Ok(())
}

fn batch(after: u64, through: u64, events: Vec<EventEnvelope>) -> Result<Batch> {
    Ok(Batch {
        after,
        through,
        gap_end: None,
        events: events
            .into_iter()
            .map(PendingEvent::new)
            .collect::<Result<_>>()?,
    })
}

fn archive_state(connection: &Connection, id: &SourceId) -> Result<(u64, u64, u64)> {
    let state = connection.query_row(
        "SELECT last_seq, (SELECT count(*) FROM archive_events), (SELECT count(*) FROM archive_gaps)
         FROM archive_sources WHERE source_id = ?1",
        [id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok(state)
}
