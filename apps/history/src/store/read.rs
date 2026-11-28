use std::{collections::BTreeMap, io::Write, path::Path};

use cooplet_protocol::{EventKind, SourceId};
use rusqlite::{Connection, OpenFlags, ToSql, params_from_iter};
use serde::Serialize;

use super::{database_path, open, private_file_len, validate_schema, validate_sidecars};
use crate::Result;

#[derive(Default)]
pub struct Filters {
    pub source: Option<SourceId>,
    pub aggregate: Option<String>,
    pub kind: Option<EventKind>,
    pub actor: Option<String>,
    pub since_ms: Option<i64>,
    pub contains: Option<String>,
}

pub enum OutputOrder {
    Recent(i64),
    Journal,
}

#[derive(Serialize)]
pub struct Status {
    sources: Vec<SourceStatus>,
}

#[derive(Serialize)]
struct SourceStatus {
    source_id: SourceId,
    last_seq: u64,
    gap_count: u64,
    event_count: u64,
}

fn reader(path: &Path) -> Result<Connection> {
    let path = database_path(path, false)?;
    if private_file_len(&path)?.is_none() {
        return Err(format!("archive database does not exist: {}", path.display()).into());
    }
    validate_sidecars(&path)?;
    let conn = open(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.pragma_update(None, "query_only", "ON")?;
    Ok(conn)
}

pub fn status(path: &Path, configured: impl IntoIterator<Item = SourceId>) -> Result<Status> {
    let mut statuses = BTreeMap::new();
    for source_id in configured {
        statuses.insert(
            source_id.clone(),
            SourceStatus {
                source_id,
                last_seq: 0,
                gap_count: 0,
                event_count: 0,
            },
        );
    }
    let mut conn = reader(path)?;
    let tx = conn.transaction()?;
    validate_schema(&tx)?;
    let mut statement = tx.prepare(
        "SELECT s.source_id, s.last_seq, s.gap_count,
             (SELECT count(*) FROM archive_events e WHERE e.source_id = s.source_id)
         FROM archive_sources s",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let source_id = SourceId::parse(row.get_ref(0)?.as_str()?)?;
        statuses.insert(
            source_id.clone(),
            SourceStatus {
                source_id,
                last_seq: row.get(1)?,
                gap_count: row.get(2)?,
                event_count: row.get(3)?,
            },
        );
    }
    Ok(Status {
        sources: statuses.into_values().collect(),
    })
}

pub fn read_events(
    path: &Path,
    filters: Filters,
    order: OutputOrder,
    mut output: impl Write,
) -> Result<()> {
    let mut conn = reader(path)?;
    let tx = conn.transaction()?;
    validate_schema(&tx)?;
    // A plain journal export can stream directly from the (source_id, seq)
    // index. Other plans can require a temporary sort. Keep payloads out of
    // that sort and fetch them by primary key in the same read transaction.
    let direct = matches!(order, OutputOrder::Journal)
        && filters.aggregate.is_none()
        && filters.since_ms.is_none();
    let column = if direct { "payload_json" } else { "id" };
    let mut sql = format!("SELECT {column} FROM archive_events WHERE 1");
    let mut binds: Vec<&dyn ToSql> = Vec::new();
    let source = filters.source.as_ref().map(|id| id.as_str());
    let kind = filters.kind.as_ref().map(|kind| kind.as_str());
    for (clause, value) in [
        (
            " AND source_id = ?",
            source.as_ref().map(|id| id as &dyn ToSql),
        ),
        (
            " AND aggregate_id = ?",
            filters.aggregate.as_ref().map(|id| id as &dyn ToSql),
        ),
        (
            " AND kind = ?",
            kind.as_ref().map(|kind| kind as &dyn ToSql),
        ),
        (
            " AND actor_id = ?",
            filters.actor.as_ref().map(|id| id as &dyn ToSql),
        ),
        (
            " AND created_at_ms >= ?",
            filters.since_ms.as_ref().map(|since| since as &dyn ToSql),
        ),
        (
            " AND instr(payload_json, ?) > 0",
            filters.contains.as_ref().map(|text| text as &dyn ToSql),
        ),
    ] {
        if let Some(value) = value {
            sql.push_str(clause);
            binds.push(value);
        }
    }
    match &order {
        OutputOrder::Recent(limit) => {
            sql.push_str(" ORDER BY created_at_ms DESC, source_id ASC, seq DESC LIMIT ?");
            binds.push(limit);
        }
        OutputOrder::Journal => sql.push_str(" ORDER BY source_id, seq"),
    }
    let mut statement = tx.prepare(&sql)?;
    let mut lookup = if direct {
        None
    } else {
        Some(tx.prepare("SELECT payload_json FROM archive_events WHERE id = ?")?)
    };
    let mut rows = statement.query(params_from_iter(binds))?;
    while let Some(row) = rows.next()? {
        if let Some(payload) = &mut lookup {
            let id: i64 = row.get(0)?;
            let value: String = payload.query_row([id], |row| row.get(0))?;
            output.write_all(value.as_bytes())?;
        } else {
            output.write_all(row.get_ref(0)?.as_str()?.as_bytes())?;
        }
        output.write_all(b"\n")?;
    }
    output.flush()?;
    Ok(())
}
