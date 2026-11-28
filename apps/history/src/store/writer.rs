use std::{
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use cooplet_platform::FileLock;
use cooplet_protocol::{EventEnvelope, SourceId};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::{self, JoinHandle},
};

use super::{
    SCHEMA, SCHEMA_VERSION, database_path, open, pragma, private_file_len, validate_schema,
    validate_sidecars,
};
use crate::{
    Result,
    config::{Source, create_private_file, sidecar},
};

#[derive(Clone)]
pub struct Writer(mpsc::Sender<Command>);

struct OpenWriter {
    conn: Connection,
    lock: FileLock,
}

enum Command {
    Register {
        source: Source,
        done: oneshot::Sender<u64>,
    },
    Commit {
        source: SourceId,
        batch: Batch,
        done: oneshot::Sender<u64>,
    },
}

pub struct PendingEvent {
    envelope: EventEnvelope,
    json: String,
}

impl PendingEvent {
    pub fn new(envelope: EventEnvelope) -> Result<Self> {
        let json = serde_json::to_string(&envelope)?;
        Ok(Self { envelope, json })
    }

    pub fn seq(&self) -> u64 {
        self.envelope.seq
    }

    pub fn bytes(&self) -> usize {
        self.json.len()
    }
}

pub struct Batch {
    pub after: u64,
    pub through: u64,
    pub gap_end: Option<u64>,
    pub events: Vec<PendingEvent>,
}

impl Writer {
    pub async fn start(path: PathBuf, max_pages: u32) -> Result<(Self, JoinHandle<Result<()>>)> {
        let (commands, mut receiver) = mpsc::channel(1);
        let (ready, started) = oneshot::channel();
        let worker = task::spawn_blocking(move || {
            let mut database = open_writer(&path, max_pages)?;
            let _ = ready.send(());
            while let Some(command) = receiver.blocking_recv() {
                database.lock.verify_path()?;
                match command {
                    Command::Register { source, done } => {
                        let cursor = register(&database.conn, &source)
                            .map_err(|error| format!("registering {}: {error}", source.id))?;
                        let _ = done.send(cursor);
                    }
                    Command::Commit {
                        source,
                        batch,
                        done,
                    } => {
                        let cursor = commit(&mut database.conn, &source, batch)
                            .map_err(|error| format!("committing archive for {source}: {error}"))?;
                        let _ = done.send(cursor);
                    }
                }
            }
            database.conn.close().map_err(|(_, error)| error)?;
            Ok(())
        });
        if started.await.is_err() {
            worker.await??;
            return Err("archive writer stopped during initialization".into());
        }
        Ok((Self(commands), worker))
    }

    pub async fn register(&self, source: &Source) -> Result<u64> {
        let (done, reply) = oneshot::channel();
        self.0
            .send(Command::Register {
                source: source.clone(),
                done,
            })
            .await
            .map_err(|_| "archive writer stopped")?;
        Ok(reply.await.map_err(|_| "archive writer stopped")?)
    }

    pub async fn commit(&self, source: &SourceId, batch: Batch) -> Result<u64> {
        let (done, reply) = oneshot::channel();
        self.0
            .send(Command::Commit {
                source: source.clone(),
                batch,
                done,
            })
            .await
            .map_err(|_| "archive writer stopped")?;
        Ok(reply.await.map_err(|_| "archive writer stopped")?)
    }
}

fn open_writer(path: &Path, max_pages: u32) -> Result<OpenWriter> {
    let path = database_path(path, true)?;
    let lock = FileLock::acquire_exclusive(&sidecar(&path, ".lock"))?;
    validate_sidecars(&path)?;
    if private_file_len(&path)?.is_none() {
        create_private_file(&path)?;
    }

    let mut conn = open(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    if pragma::<u32>(&conn, "foreign_keys")? != 1 || pragma::<u32>(&conn, "synchronous")? != 2 {
        return Err("SQLite did not enable foreign keys and FULL synchronization".into());
    }

    // Reading the header first lets SQLite roll back any hot first-write journal.
    let version: u32 = pragma(&conn, "user_version")?;
    if version == 0 && private_file_len(&path)? == Some(0) {
        initialize(&mut conn, max_pages)?;
    }
    validate_schema(&conn)?;

    set_page_cap(&conn, max_pages)?;
    let journal: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal.eq_ignore_ascii_case("wal") {
        return Err("SQLite did not enable WAL journaling".into());
    }
    set_page_cap(&conn, max_pages)?;
    Ok(OpenWriter { conn, lock })
}

fn initialize(conn: &mut Connection, max_pages: u32) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    initialize_schema(&tx, max_pages)?;
    tx.commit()?;
    Ok(())
}

fn initialize_schema(tx: &Transaction<'_>, max_pages: u32) -> Result<()> {
    tx.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    set_page_cap(tx, max_pages)?;
    tx.execute_batch(SCHEMA)?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    Ok(())
}

fn set_page_cap(conn: &Connection, cap: u32) -> Result<()> {
    let actual: u32 =
        conn.pragma_update_and_check(None, "max_page_count", cap, |row| row.get(0))?;
    if actual != cap {
        return Err(
            format!("SQLite could not set max_page_count to {cap} (actual {actual})").into(),
        );
    }
    Ok(())
}

fn now_ms() -> Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

fn register(conn: &Connection, source: &Source) -> Result<u64> {
    conn.execute(
        "INSERT INTO archive_sources (source_id, kind, endpoint, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(source_id) DO UPDATE SET
             endpoint = excluded.endpoint, updated_at_ms = excluded.updated_at_ms
         WHERE endpoint <> excluded.endpoint",
        params![
            source.id.as_str(),
            source.id.kind().as_str(),
            source.endpoint.as_str(),
            now_ms()?
        ],
    )?;
    Ok(cursor(conn, &source.id)?)
}

fn cursor(conn: &Connection, source: &SourceId) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT last_seq FROM archive_sources WHERE source_id = ?1",
        [source.as_str()],
        |row| row.get(0),
    )
}

fn commit(conn: &mut Connection, source: &SourceId, batch: Batch) -> Result<u64> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if cursor(&tx, source)? != batch.after || batch.through < batch.after {
        return Err("archive cursor changed unexpectedly".into());
    }
    let now = now_ms()?;
    let mut tail = batch.after;
    if let Some(end) = batch.gap_end {
        if end <= tail || end > batch.through {
            return Err("invalid archive gap".into());
        }
        tx.execute(
            "INSERT INTO archive_gaps (source_id, from_seq, to_seq, detected_at_ms, reason)
             VALUES (?1, ?2, ?3, ?4, 'cursor_pruned')",
            params![source.as_str(), tail + 1, end, now],
        )?;
        tail = end;
    }
    {
        let mut insert = tx.prepare_cached(
            "INSERT INTO archive_events
             (source_id, seq, event_id, kind, aggregate_id, actor_id, created_at_ms, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(source_id, seq) DO NOTHING",
        )?;
        let mut find = tx.prepare_cached(
            "SELECT payload_json FROM archive_events WHERE source_id = ?1 AND seq = ?2",
        )?;
        for event in batch.events {
            let envelope = event.envelope;
            let seq = envelope.seq;
            if &envelope.source_id != source || seq == 0 || seq > batch.through {
                return Err("invalid event in archive batch".into());
            }
            if seq > tail {
                tail = seq;
                if insert.execute(params![
                    source.as_str(),
                    seq,
                    envelope.event_id.as_str(),
                    envelope.kind.as_str(),
                    envelope.aggregate_id,
                    envelope.actor_id,
                    envelope.created_at_ms,
                    event.json,
                ])? == 1
                {
                    continue;
                }
            }
            let previous: Option<String> = find
                .query_row(params![source.as_str(), seq], |row| row.get(0))
                .optional()?;
            let previous = previous
                .ok_or_else(|| format!("event {seq} has no archived row behind the cursor"))?;
            let previous: EventEnvelope = serde_json::from_str(&previous)
                .map_err(|_| "previously archived event is malformed")?;
            if previous != envelope {
                return Err(format!("conflicting event at sequence {seq}").into());
            }
        }
    }
    if batch.through != batch.after {
        tx.execute(
            "UPDATE archive_sources
             SET last_seq = ?2, updated_at_ms = ?3, gap_count = gap_count + ?4
             WHERE source_id = ?1",
            params![source.as_str(), batch.through, now, batch.gap_end.is_some()],
        )?;
    }
    tx.commit()?;
    Ok(batch.through)
}

#[cfg(test)]
mod tests;
