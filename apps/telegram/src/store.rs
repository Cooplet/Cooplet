use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use cooplet_platform::PrivateFs;
use cooplet_protocol::{
    AnswerPayload, EventEnvelope, MessageId, NodeId, ParticipantId, QuestionPayload, RunId,
    SourceId,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::Mutex;

use crate::{Result, egress::Action, ingress::PendingUpdate, source::Target};

pub const DAY_MS: i64 = 24 * 60 * 60 * 1000;
pub const RETENTION_MS: i64 = 30 * DAY_MS;
pub const UNKNOWN_LIMIT: usize = 32;
const SCHEMA: &str = include_str!("store/schema.sql");

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct Pin {
    pub bot_id: i64,
    pub owner_id: i64,
    pub source_id: SourceId,
    pub actor_id: String,
    pub participant_id: ParticipantId,
}

#[derive(Default, Deserialize, Serialize)]
pub struct BotState {
    pub chat: Option<i64>,
    pub offset: Option<i64>,
    pub updated_ms: i64,
    pub offset_epoch: i64,
    pub active_target: Option<Target>,
    pub active_update: Option<PendingUpdate>,
    pub blocked: bool,
    pub topics_mode: Option<bool>,
    pub retained_unknowns: Vec<UnknownUpdate>,
    pub acknowledged_approvals: BTreeMap<String, ApprovalEffect>,
    pub runs: BTreeMap<RunId, RunRoute>,
}

#[derive(Deserialize, Serialize)]
pub struct RunRoute {
    pub node: NodeId,
    pub created_ms: i64,
}

#[derive(Deserialize, Serialize)]
pub struct UnknownUpdate {
    pub id: i64,
    pub label: String,
    pub stage: String,
    pub created_ms: i64,
}

#[derive(Default)]
pub struct Cursor {
    pub last_seq: u64,
    pub snapshot_id: u64,
    pub pending: Option<Delivery>,
}

#[derive(Deserialize, Serialize)]
pub struct Delivery {
    pub kind: DeliveryKind,
    pub position: usize,
    pub phase: Phase,
    pub approval_in_flight: Option<ApprovalEffect>,
}

impl Delivery {
    pub fn new(kind: DeliveryKind) -> Self {
        Self {
            kind,
            position: 0,
            phase: Phase::Ready,
            approval_in_flight: None,
        }
    }

    pub fn ready(&mut self) {
        self.phase = Phase::Ready;
        self.approval_in_flight = None;
    }

    pub fn address(&self) -> String {
        match &self.kind {
            DeliveryKind::Event { event, .. } => event.seq.to_string(),
            DeliveryKind::Snapshot { id, .. } => format!("snapshot {id}.{}", self.position + 1),
        }
    }
}

#[derive(Deserialize, Serialize)]
pub enum DeliveryKind {
    Event {
        event: Box<EventEnvelope>,
        actions: Vec<Action>,
    },
    Snapshot {
        id: u64,
        head: u64,
        stale: bool,
        actions: Option<Vec<Action>>,
    },
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
pub enum Phase {
    Ready,
    InFlight,
    Unknown,
}

#[derive(Clone)]
pub struct Store(Arc<Mutex<Connection>>);

impl Store {
    pub async fn open(dir: PathBuf, pin: Pin) -> Result<Self> {
        let connection = tokio::task::spawn_blocking(move || open(dir, pin)).await??;
        Ok(Self(Arc::new(Mutex::new(connection))))
    }

    pub async fn tx<T, F>(&self, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        let mut connection = self.0.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let transaction = connection.transaction()?;
            let value = operation(&transaction)?;
            transaction.commit()?;
            Ok(value)
        })
        .await?
    }

    pub async fn drain(&self) {
        // A cancelled caller drops its future, but its blocking SQLite work
        // keeps the owned guard. Wait for that transaction before releasing
        // the process and state leases.
        drop(self.0.lock().await);
    }
}

fn open(dir: PathBuf, pin: Pin) -> Result<Connection> {
    let path = dir.join("telegram.sqlite3");
    match fs::symlink_metadata(&path) {
        Ok(_) => {
            PrivateFs::open_private_file(&path)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let directory = PrivateFs::open_dir_nofollow(&dir)?;
            PrivateFs::create_private_file_at(&directory, "telegram.sqlite3")?.sync_all()?;
            directory.sync_all()?;
        }
        Err(error) => return Err(error.into()),
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = dir.join(format!("telegram.sqlite3{suffix}"));
        match fs::symlink_metadata(&sidecar) {
            Ok(_) => {
                PrivateFs::open_private_file(&sidecar)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    let mut conn = Connection::open(&path)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    {
        let mut statement = conn.prepare(
            "SELECT type, name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'
             AND type IN ('table','trigger') ORDER BY name",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let objects: Vec<_> = rows.collect::<rusqlite::Result<_>>()?;
        let expected = [
            "bindings",
            "bot_state",
            "event_cursor",
            "message_map",
            "question_cards",
        ];
        let valid = match version {
            0 => objects.is_empty(),
            1 => objects
                .iter()
                .map(|(kind, name)| (kind.as_str(), name.as_str()))
                .eq(expected.into_iter().map(|name| ("table", name))),
            _ => false,
        };
        if !valid {
            return Err("Unsupported Telegram state schema; use a fresh state directory".into());
        }
    }
    if version == 1 {
        let existing = conn.query_row(
            "SELECT pin_json FROM bot_state WHERE singleton=1",
            [],
            |row| row.get::<_, String>(0),
        )?;
        if decode::<Pin>(&existing)? != pin {
            return Err("Telegram state belongs to a different bot, owner, or Cooplet identity; use a fresh state directory".into());
        }
    }
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    let tx = conn.transaction()?;
    if version == 0 {
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT INTO bot_state VALUES (1, ?1, ?2)",
            params![encode(&pin)?, encode(&BotState::default())?],
        )?;
        tx.execute(
            "INSERT INTO event_cursor (source_id,last_seq) VALUES (?1,0)",
            [pin.source_id.as_str()],
        )?;
    }
    tx.commit()?;
    Ok(conn)
}

pub fn now_ms() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn encode(value: &impl Serialize) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}

fn decode<T: DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|_| "Telegram state contains invalid local data".into())
}

pub fn bot(conn: &Connection) -> Result<BotState> {
    let json: String = conn.query_row(
        "SELECT state_json FROM bot_state WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    decode(&json)
}

pub fn save_bot(conn: &Connection, state: &BotState) -> Result<()> {
    conn.execute(
        "UPDATE bot_state SET state_json=?1 WHERE singleton=1",
        [encode(state)?],
    )?;
    Ok(())
}

pub fn cursor(conn: &Connection) -> Result<Cursor> {
    let (last_seq, snapshot_id, pending) = conn.query_row(
        "SELECT last_seq,snapshot_id,pending_json FROM event_cursor",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, Option<String>>(2)?)),
    )?;
    Ok(Cursor {
        last_seq,
        snapshot_id,
        pending: pending.as_deref().map(decode).transpose()?,
    })
}

pub fn save_cursor(conn: &Connection, cursor: &Cursor) -> Result<()> {
    let pending = cursor.pending.as_ref().map(encode).transpose()?;
    conn.execute(
        "UPDATE event_cursor SET last_seq=?1,snapshot_id=?2,pending_json=?3",
        params![cursor.last_seq, cursor.snapshot_id, pending],
    )?;
    Ok(())
}

pub fn prune(conn: &Connection, now: i64) -> Result<()> {
    conn.execute(
        "DELETE FROM message_map WHERE rowid IN (
        SELECT rowid FROM message_map WHERE expires_at_ms<=?1 ORDER BY expires_at_ms LIMIT 128)",
        [now],
    )?;
    // Cards outlive their reply routes by one day, so a retained reply can never
    // turn into a regular DM when its question record expires.
    conn.execute(
        "DELETE FROM question_cards WHERE card_id IN (
        SELECT card_id FROM question_cards WHERE expires_at_ms<=?1
        AND NOT EXISTS (SELECT 1 FROM message_map AS m WHERE m.chat_id=question_cards.chat_id
            AND m.tg_msg_id=question_cards.tg_msg_id)
        ORDER BY expires_at_ms LIMIT 128)",
        [now],
    )?;
    Ok(())
}

#[derive(Clone)]
pub struct Binding {
    pub topic: Option<i64>,
    pub status: BindingStatus,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum BindingStatus {
    Active,
    TopicDeleted,
    Creating,
    Unknown,
}

impl BindingStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::TopicDeleted => "topic_deleted",
            Self::Creating => "creating",
            Self::Unknown => "unknown",
        }
    }
}

pub fn binding(conn: &Connection, target: &Target) -> Result<Option<Binding>> {
    let row = conn
        .query_row(
            "SELECT topic_id,status FROM bindings WHERE target_key=?1",
            [target.key()],
            |r| Ok((r.get(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    row.map(|(topic, status)| {
        let status = match status.as_str() {
            "active" => BindingStatus::Active,
            "topic_deleted" => BindingStatus::TopicDeleted,
            "creating" => BindingStatus::Creating,
            "unknown" => BindingStatus::Unknown,
            _ => return Err("Invalid Telegram binding status".into()),
        };
        Ok(Binding { topic, status })
    })
    .transpose()
}

pub fn topic_target(conn: &Connection, chat: i64, topic: i64) -> Result<Option<Target>> {
    let row: Option<String> = conn
        .query_row(
            "SELECT target_json FROM bindings WHERE chat_id=?1 AND topic_id=?2 AND status='active'",
            params![chat, topic],
            |r| r.get(0),
        )
        .optional()?;
    row.as_deref().map(decode).transpose()
}

pub fn set_binding(
    conn: &Connection,
    target: &Target,
    chat: i64,
    topic: Option<i64>,
    status: BindingStatus,
) -> Result<()> {
    conn.execute(
        "INSERT INTO bindings VALUES (?1,?2,?3,?4,?5)
        ON CONFLICT(target_key) DO UPDATE SET topic_id=excluded.topic_id,status=excluded.status",
        params![target.key(), encode(target)?, chat, topic, status.as_str()],
    )?;
    Ok(())
}

pub fn delete_topic(conn: &Connection, chat: i64, topic: i64) -> Result<()> {
    if topic > 0 {
        conn.execute(
            "UPDATE bindings SET topic_id=NULL,status='topic_deleted'
            WHERE chat_id=?1 AND topic_id=?2",
            params![chat, topic],
        )?;
    }
    Ok(())
}

pub fn recover_topics(conn: &Connection) -> Result<()> {
    conn.execute(
        "UPDATE bindings SET status='unknown' WHERE status='creating'",
        [],
    )?;
    Ok(())
}

pub fn forget_topic_ids(conn: &Connection) -> Result<()> {
    conn.execute(
        "UPDATE bindings SET topic_id=NULL WHERE topic_id IS NOT NULL",
        [],
    )?;
    Ok(())
}

pub fn reconcile_bindings(conn: &Connection, visible: &[Target], topics: bool) -> Result<()> {
    let mut stmt = conn.prepare("SELECT target_key,target_json FROM bindings")?;
    let mut rows = stmt.query([])?;
    let mut removed = Vec::new();
    while let Some(row) = rows.next()? {
        let target: Target = decode(&row.get::<_, String>(1)?)?;
        if !visible.contains(&target) {
            removed.push(row.get::<_, String>(0)?);
        }
    }
    drop(rows);
    for key in removed {
        conn.execute("DELETE FROM bindings WHERE target_key=?1", [key])?;
    }
    if !topics {
        forget_topic_ids(conn)?;
    }
    Ok(())
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Route {
    pub target: Target,
    pub parent: Option<MessageId>,
    pub approval: Option<Approval>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Approval {
    pub short_id: String,
    pub full_id: Option<String>,
    pub remote: bool,
    pub text: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct ApprovalEffect {
    pub target: Target,
    pub approval: Approval,
    pub created_ms: i64,
}

impl ApprovalEffect {
    pub fn matches(&self, approval: &Approval) -> bool {
        self.created_ms.saturating_add(RETENTION_MS) > now_ms()
            && self.approval.full_id == approval.full_id
            && (approval.full_id.is_some() || self.approval.text == approval.text)
    }
}

#[derive(Clone)]
pub struct Mapped {
    pub message: i64,
    pub topic: i64,
    pub route: Route,
}

pub fn mapped(conn: &Connection, chat: i64, message: i64, now: i64) -> Result<Option<Mapped>> {
    let row = conn
        .query_row(
            "SELECT topic_id,route_json FROM message_map
        WHERE chat_id=?1 AND tg_msg_id=?2 AND expires_at_ms>?3",
            params![chat, message, now],
            |r| Ok((r.get(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    row.map(|(topic, route)| {
        Ok(Mapped {
            message,
            topic,
            route: decode(&route)?,
        })
    })
    .transpose()
}

pub fn record_message(
    conn: &Connection,
    chat: i64,
    message: i64,
    topic: i64,
    event: Option<u64>,
    position: usize,
    route: &Route,
) -> Result<()> {
    conn.execute(
        "INSERT INTO message_map VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            chat,
            message,
            event,
            position,
            topic,
            now_ms().saturating_add(RETENTION_MS),
            encode(route)?
        ],
    )?;
    Ok(())
}

pub fn approvals(conn: &Connection, chat: i64, target: &Target) -> Result<Vec<Mapped>> {
    let mut stmt = conn.prepare(
        "SELECT tg_msg_id,topic_id,route_json FROM message_map
        WHERE chat_id=?1 AND expires_at_ms>?2
        AND json_type(route_json,'$.approval')='object' ORDER BY tg_msg_id DESC",
    )?;
    let mut rows = stmt.query(params![chat, now_ms()])?;
    let mut approvals = Vec::new();
    while let Some(row) = rows.next()? {
        let route: Route = decode(&row.get::<_, String>(2)?)?;
        if route.target == *target {
            approvals.push(Mapped {
                message: row.get(0)?,
                topic: row.get(1)?,
                route,
            });
        }
    }
    Ok(approvals)
}

pub fn approval_targets(conn: &Connection, chat: i64) -> Result<Vec<Target>> {
    let mut statement = conn.prepare(
        "SELECT DISTINCT json_extract(route_json,'$.target') FROM message_map
         WHERE chat_id=?1 AND expires_at_ms>?2 AND json_type(route_json,'$.approval')='object'",
    )?;
    let records = statement.query_map(params![chat, now_ms()], |row| row.get::<_, String>(0))?;
    records.map(|record| decode(&record?)).collect()
}

pub fn update_mapping(conn: &Connection, chat: i64, message: &Mapped) -> Result<()> {
    conn.execute(
        "UPDATE message_map SET route_json=?1 WHERE chat_id=?2 AND tg_msg_id=?3",
        params![encode(&message.route)?, chat, message.message],
    )?;
    Ok(())
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Card {
    pub id: i64,
    pub question_id: MessageId,
    pub chat: i64,
    pub topic: i64,
    pub message: Option<i64>,
    pub target: Target,
    pub question: QuestionPayload,
    pub heading: String,
    pub deadline_ms: i64,
    pub selected: Vec<usize>,
    pub comment: Option<String>,
    pub closed: Option<Closure>,
    pub ui_dirty: bool,
    pub ui_unknown: bool,
}

#[derive(Clone, Deserialize, Serialize)]
pub enum Closure {
    Answered {
        id: MessageId,
        answer: AnswerPayload,
    },
    AnsweredElsewhere {
        id: Option<MessageId>,
    },
    Stale,
    Expired,
}

pub fn create_card(conn: &Connection, card: &mut Card) -> Result<()> {
    let expires_at_ms = now_ms().saturating_add(RETENTION_MS + DAY_MS);
    card.id = conn.query_row(
        "INSERT INTO question_cards(question_id,chat_id,expires_at_ms,data_json)
        VALUES (?1,?2,?3,?4) RETURNING card_id",
        params![
            card.question_id.as_str(),
            card.chat,
            expires_at_ms,
            encode(card)?
        ],
        |row| row.get(0),
    )?;
    save_card(conn, card)
}

pub fn save_card(conn: &Connection, card: &Card) -> Result<()> {
    conn.execute(
        "UPDATE question_cards SET tg_msg_id=?1,data_json=?2 WHERE card_id=?3",
        params![card.message, encode(card)?, card.id],
    )?;
    Ok(())
}

pub enum CardKey {
    Id(i64),
    Question(MessageId),
    Message(i64, i64),
}

pub fn card(conn: &Connection, key: CardKey) -> Result<Option<Card>> {
    let row: Option<String> = match key {
        CardKey::Id(id) => conn
            .query_row(
                "SELECT data_json FROM question_cards WHERE card_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?,
        CardKey::Question(id) => conn
            .query_row(
                "SELECT data_json FROM question_cards WHERE question_id=?1",
                [id.as_str()],
                |r| r.get(0),
            )
            .optional()?,
        CardKey::Message(chat, message) => conn
            .query_row(
                "SELECT data_json FROM question_cards WHERE chat_id=?1 AND tg_msg_id=?2",
                params![chat, message],
                |r| r.get(0),
            )
            .optional()?,
    };
    row.as_deref().map(decode).transpose()
}

pub fn cards(conn: &Connection) -> Result<Vec<Card>> {
    let mut stmt = conn.prepare("SELECT data_json FROM question_cards ORDER BY card_id")?;
    let mut rows = stmt.query([])?;
    let mut cards = Vec::new();
    while let Some(row) = rows.next()? {
        cards.push(decode(&row.get::<_, String>(0)?)?);
    }
    Ok(cards)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cooplet_protocol::ThreadId;

    #[test]
    fn confirmed_chunks_keep_their_parent_and_topic() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        let target = Target::Thread {
            id: ThreadId::generate()?,
        };
        let parent = MessageId::generate()?;
        let route = Route {
            target: target.clone(),
            parent: Some(parent.clone()),
            approval: None,
        };
        record_message(&conn, 42, 101, 3, Some(8), 0, &route)?;
        record_message(&conn, 42, 102, 3, Some(8), 1, &route)?;
        for message in [101, 102] {
            let mapped = mapped(&conn, 42, message, now_ms())?.ok_or("missing reply route")?;
            assert_eq!(mapped.route.target, target);
            assert_eq!(mapped.route.parent, Some(parent.clone()));
            assert_eq!(mapped.topic, 3);
        }
        assert!(mapped(&conn, 43, 101, now_ms())?.is_none());
        Ok(())
    }

    #[test]
    fn stale_topic_deletion_does_not_remove_a_new_binding() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        let target = Target::Thread {
            id: ThreadId::generate()?,
        };
        set_binding(&conn, &target, 42, Some(3), BindingStatus::Active)?;
        delete_topic(&conn, 42, 3)?;
        set_binding(&conn, &target, 42, Some(4), BindingStatus::Active)?;
        delete_topic(&conn, 42, 3)?;
        assert_eq!(topic_target(&conn, 42, 4)?, Some(target));
        Ok(())
    }
}
