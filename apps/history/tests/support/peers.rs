use std::{
    fs, io,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::Stdio,
    sync::OnceLock,
};

use cooplet_client::{BearerToken, ClientConfig, CoopletClient, Destination, EventsQuery};
use cooplet_platform::{PrivateFs, random_bytes};
use cooplet_protocol::{
    AggregateType, BlobId, EventEnvelope, EventId, EventKind, EventsPage, HubId, InfoResponse,
    MessageId, NodeId, ParticipantId, RunId, SourceId, ThreadId, TokenId,
};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{sync::oneshot, task::spawn_blocking, time::timeout};

use super::{Process, TestResult, WAIT, command, now, require_success};

pub async fn peers() -> TestResult<&'static Path> {
    static PEERS: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    let path =
        spawn_blocking(|| PEERS.get_or_init(|| compile_peers().map_err(|error| error.to_string())))
            .await?;
    path.as_deref().map_err(|error| error.clone().into())
}

fn compile_peers() -> TestResult<PathBuf> {
    let executable = std::env::current_exe()?;
    let profile = executable
        .parent()
        .and_then(Path::parent)
        .ok_or("missing Cargo profile directory")?;
    let target = profile.parent().ok_or("missing Cargo target directory")?;
    let mut cargo = command(env!("CARGO"));
    cargo
        .args([
            "build",
            "--offline",
            "--locked",
            "-p",
            "cooplet-node",
            "-p",
            "cooplet-hub",
        ])
        .env("CARGO_TARGET_DIR", target);
    if profile.ends_with("release") {
        cargo.arg("--release");
    }
    let status = cargo.status()?;
    assert!(
        status.success(),
        "building real Node and Hub fixtures failed"
    );
    Ok(profile.to_owned())
}

pub struct Node {
    process: Option<Process>,
    state: PathBuf,
    pub id: SourceId,
    pub origin: String,
    pub token_path: PathBuf,
    pub reader: CoopletClient,
    operator: Operator,
}

#[derive(Deserialize)]
struct Operator {
    node_id: NodeId,
    participant_id: ParticipantId,
    endpoint: String,
    token: String,
}

impl Node {
    pub async fn new(root: &Path) -> TestResult<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let state = root.join("node-state");
        let (mut process, operator) = Self::launch(&state).await?;
        process.signal("TERM")?;
        assert!(process.wait().await?.success());
        let token = Self::seed_reader(&state)?;
        PrivateFs::write_private_file_atomic(root, "node.token", token.as_bytes())?;
        let reader = node_client(&operator.endpoint, &token)?;
        let mut result = Self {
            process: None,
            state,
            origin: operator.endpoint.clone(),
            id: operator.node_id.clone().into(),
            token_path: root.join("node.token"),
            reader,
            operator,
        };
        result.restart().await?;
        Ok(result)
    }

    async fn launch(state: &Path) -> TestResult<(Process, Operator)> {
        let executable = peers().await?.join("cooplet");
        let mut process = Process(
            command(executable)
                .args(["node", "run", "--state-dir"])
                .arg(state)
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let stdout = process.0.stdout.take().ok_or("Node stdout not captured")?;
        let operator = timeout(
            WAIT,
            spawn_blocking(move || {
                let mut ready = String::new();
                BufReader::new(stdout).read_line(&mut ready)?;
                let ready: Value = serde_json::from_str(&ready)?;
                let credential = ready["operator_credential"]
                    .as_str()
                    .ok_or("Node credential path missing")?;
                Ok::<Operator, super::TestResultError>(serde_json::from_reader(fs::File::open(
                    credential,
                )?)?)
            }),
        )
        .await???;
        Ok((process, operator))
    }

    fn seed_reader(state: &Path) -> TestResult<String> {
        let key = fs::read(state.join("node.master.key"))?;
        let mut secret = [0; 32];
        random_bytes(&mut secret)?;
        let token = hex(&secret)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).map_err(io::Error::other)?;
        for segment in [b"cooplet.node.v0".as_slice(), b"adapter", token.as_bytes()] {
            mac.update(&(segment.len() as u64).to_be_bytes());
            mac.update(segment);
        }
        let verifier = hex(&mac.finalize().into_bytes())?;
        let db = Connection::open(state.join("node.sqlite3"))?;
        db.execute(
            "INSERT INTO participant_credentials
             (token_id, principal_kind, actor_id, scopes_json, verifier_hmac, created_at_ms)
             VALUES (?1, 'adapter', 'history-test', '[\"read\"]', ?2, ?3)",
            params![TokenId::generate()?.as_str(), verifier, now()?],
        )?;
        Ok(token)
    }

    pub async fn stop(&mut self) -> TestResult {
        let mut process = self.process.take().ok_or("Node is already stopped")?;
        process.signal("TERM")?;
        assert!(process.wait().await?.success());
        Ok(())
    }

    pub async fn restart(&mut self) -> TestResult {
        assert!(self.process.is_none());
        let (process, operator) = Self::launch(&self.state).await?;
        assert_eq!(self.id.as_str(), operator.node_id.as_str());
        self.origin.clone_from(&operator.endpoint);
        self.reader = node_client(&self.origin, &fs::read_to_string(&self.token_path)?)?;
        self.operator = operator;
        self.process = Some(process);
        Ok(())
    }

    pub async fn message(&self, key: &str) -> TestResult {
        let operator = node_client(&self.origin, &self.operator.token)?;
        let _: Value = operator
            .post_json(
                "/v1/messages",
                &json!({"to":self.operator.participant_id,"body":"history acceptance"}),
                Some(key),
            )
            .await?;
        Ok(())
    }

    pub fn seed(
        &self,
        kinds: impl IntoIterator<Item = EventKind>,
    ) -> TestResult<Vec<EventEnvelope>> {
        assert!(self.process.is_none());
        let mut db = Connection::open(self.state.join("node.sqlite3"))?;
        let tx = db.transaction()?;
        let mut seq = tx.query_row("SELECT events_head_seq FROM node_meta", [], |row| {
            row.get::<_, u64>(0)
        })?;
        let mut events = Vec::new();
        for kind in kinds {
            seq += 1;
            let event = event(&self.id, seq, kind)?;
            tx.execute(
                "INSERT INTO events (seq,event_id,kind,aggregate_type,aggregate_id,actor_id,payload_json,created_at_ms)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![seq, event.event_id.as_str(), kind.as_str(), event.aggregate_type.as_str(),
                    event.aggregate_id, event.actor_id, event.payload.to_string(), event.created_at_ms],
            )?;
            events.push(event);
        }
        tx.execute("UPDATE node_meta SET events_head_seq = ?1", [seq])?;
        tx.commit()?;
        Ok(events)
    }

    pub fn prune_through(&self, seq: u64) -> TestResult {
        assert!(self.process.is_none());
        let mut db = Connection::open(self.state.join("node.sqlite3"))?;
        let tx = db.transaction()?;
        tx.execute("DELETE FROM events WHERE seq <= ?1", [seq])?;
        tx.execute("UPDATE node_meta SET events_pruned_through_seq = ?1", [seq])?;
        tx.commit()?;
        Ok(())
    }
}

pub struct Hub {
    _process: Process,
    pub id: SourceId,
    pub origin: String,
    pub token_path: PathBuf,
    pub reader: CoopletClient,
    admin: CoopletClient,
}

impl Hub {
    pub async fn new(root: &Path) -> TestResult<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let executable = peers().await?.join("cooplet-hub");
        let state = root.join("hub-state");
        require_success(
            command(&executable)
                .args(["init", "--state-dir"])
                .arg(&state)
                .output()?,
        )?;
        let mut process = Process(
            command(executable)
                .args(["run", "--state-dir"])
                .arg(&state)
                .args([
                    "--listen",
                    "127.0.0.1:0",
                    "--public-origin",
                    "http://127.0.0.1:0",
                ])
                .stderr(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()?,
        );
        let stderr = process.0.stderr.take().ok_or("Hub stderr not captured")?;
        let (ready, listening) = oneshot::channel();
        std::thread::spawn(move || {
            let mut ready = Some(ready);
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if let Some(addr) = line.strip_prefix("Hub listening on ")
                    && let Some(sender) = ready.take()
                {
                    let _ = sender.send(addr.to_owned());
                } else {
                    eprintln!("{line}");
                }
            }
        });
        let origin = format!("http://{}", timeout(WAIT, listening).await??);
        let InfoResponse::Hub(info) = CoopletClient::discover_info(&origin.parse()?).await? else {
            return Err("expected a real Hub".into());
        };
        let admin = hub_client(
            &origin,
            &info.hub_id,
            fs::read_to_string(state.join("admin.token"))?.trim(),
        )?;
        let principal: Value = admin
            .post_json(
                "/v1/principals",
                &json!({
                    "kind":"service","username":"history","display_name":"History",
                    "scopes":["read"],"allowed_nodes":null
                }),
                Some("create-history-principal"),
            )
            .await?;
        let principal = principal["principal_id"]
            .as_str()
            .ok_or("missing principal ID")?;
        let credential: Value = admin.post_json(
            &format!("/v1/principals/{principal}/tokens"),
            &json!({"label":"history","scopes":["read"],"allowed_nodes":null,"expires_at_ms":now()?+3_600_000}),
            Some("issue-history-token"),
        ).await?;
        let token = credential["token"].as_str().ok_or("missing issued token")?;
        PrivateFs::write_private_file_atomic(root, "hub.token", token.as_bytes())?;
        Ok(Self {
            _process: process,
            reader: hub_client(&origin, &info.hub_id, token)?,
            id: info.hub_id.into(),
            origin,
            token_path: root.join("hub.token"),
            admin,
        })
    }

    pub async fn thread(&self, key: &str) -> TestResult {
        let _: Value = self
            .admin
            .post_json(
                "/v1/threads",
                &json!({"title":"History acceptance"}),
                Some(key),
            )
            .await?;
        Ok(())
    }
}

fn hub_client(origin: &str, id: &HubId, token: &str) -> TestResult<CoopletClient> {
    Ok(CoopletClient::new(ClientConfig::new(
        origin.parse()?,
        Destination::Hub {
            expected_hub_id: id.clone(),
        },
        Some(BearerToken::new(token)?),
    ))?)
}

fn node_client(origin: &str, token: &str) -> TestResult<CoopletClient> {
    Ok(CoopletClient::new(ClientConfig::new(
        origin.parse()?,
        Destination::LocalNode,
        Some(BearerToken::new(token)?),
    ))?)
}

pub async fn page(reader: &CoopletClient, after: u64) -> TestResult<EventsPage> {
    Ok(reader
        .list_events(&EventsQuery {
            after,
            limit: Some(100),
            kinds: Vec::new(),
        })
        .await?)
}

fn hex(bytes: &[u8]) -> TestResult<String> {
    use std::fmt::Write;
    let mut encoded = String::new();
    for byte in bytes {
        write!(encoded, "{byte:02x}")?;
    }
    Ok(encoded)
}

pub fn event(source: &SourceId, seq: u64, kind: EventKind) -> TestResult<EventEnvelope> {
    use EventKind::*;
    let (aggregate_type, aggregate_id) = match kind {
        NodeConnected | NodeDisconnected | NodeStatus => {
            (AggregateType::Node, NodeId::generate()?.to_string())
        }
        ParticipantCreated
        | ParticipantStateChanged
        | ParticipantAwaitingApproval
        | ParticipantStopped => (
            AggregateType::Participant,
            ParticipantId::generate()?.to_string(),
        ),
        MessageCreated | MessageDeliveryUpdated | QuestionAnswered => {
            (AggregateType::Message, MessageId::generate()?.to_string())
        }
        ThreadCreated | ThreadUpdated | ThreadClosed | ThreadMemberUpdated | ThreadPostCreated
        | ThreadPinUpdated => (AggregateType::Thread, ThreadId::generate()?.to_string()),
        BlobStored | BlobDeleted => (AggregateType::Blob, BlobId::generate()?.to_string()),
        WorkflowRunStarted
        | WorkflowRunFinished
        | WorkflowStepStarted
        | WorkflowStepCompleted
        | WorkflowOperationFinished
        | WorkflowLog => (AggregateType::WorkflowRun, RunId::generate()?.to_string()),
    };
    let actor_id = Some("fixture-actor".to_owned());
    let mut payload = match kind {
        ParticipantStateChanged => json!({"state":"working"}),
        ParticipantAwaitingApproval => {
            json!({"state":"awaiting_approval","can_respond_remotely":true,"approval_id":"approval-1"})
        }
        QuestionAnswered => json!({
            "question_message_id":MessageId::generate()?, "answer_message_id":MessageId::generate()?,
            "answered_by":actor_id, "answer":{"text":"resolved"}
        }),
        _ => json!({}),
    };
    payload["detail"] = json!("Fixture %_ \"payload\"");
    payload["correlation"] = json!(seq);
    let envelope = EventEnvelope {
        seq,
        event_id: EventId::generate()?,
        source_kind: source.kind(),
        source_id: source.clone(),
        aggregate_type,
        aggregate_id,
        kind,
        actor_id,
        created_at_ms: now()?,
        payload,
    };
    envelope.validate()?;
    Ok(envelope)
}
