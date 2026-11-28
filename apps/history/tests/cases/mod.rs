mod paths;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::get,
};
use cooplet_platform::PrivateFs;
use cooplet_protocol::{
    ErrorCode, EventEnvelope, EventKind, EventStreamFrame, EventsPage, NodeId, NodeInfoResponse,
    PrincipalKind, ProblemDetails, ServiceScope, SourceId, WhoamiResponse,
};
use futures_util::stream;
use serde_json::json;
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

use crate::support::{
    Scratch, Server, TestResult, WAIT, config, export, gaps, peers::event, start_archive, status,
    wait_status,
};

const TOKEN: &str = "fixture-history-bearer";

struct Fixture {
    server: Server,
    state: StateData,
    id: SourceId,
    requests: mpsc::UnboundedReceiver<Request>,
}

#[derive(Clone)]
struct StateData {
    id: NodeId,
    ready: Arc<AtomicBool>,
    saw_bearer: Arc<AtomicBool>,
    scopes: Vec<ServiceScope>,
    observed: mpsc::UnboundedSender<Request>,
}

struct Request {
    uri: Uri,
    respond: oneshot::Sender<Response>,
}

impl Fixture {
    async fn start(scopes: Vec<ServiceScope>) -> TestResult<Self> {
        let (observed, requests) = mpsc::unbounded_channel();
        let node = NodeId::generate()?;
        let state = StateData {
            id: node.clone(),
            ready: Arc::new(AtomicBool::new(true)),
            saw_bearer: Arc::new(AtomicBool::new(false)),
            scopes,
            observed,
        };
        let server = Server::start(
            Router::new()
                .route("/v1/info", get(info))
                .route("/v1/whoami", get(whoami))
                .route("/v1/events", get(events))
                .route("/v1/events/stream", get(events))
                .with_state(state.clone()),
        )
        .await?;
        Ok(Self {
            server,
            state,
            id: node.into(),
            requests,
        })
    }

    async fn next(&mut self, path: &str, after: u64) -> TestResult<Request> {
        let request = timeout(WAIT, self.requests.recv())
            .await?
            .ok_or("fixture requests closed")?;
        assert_eq!(request.uri.path(), path);
        let query = if path == "/v1/events" {
            format!("after={after}&limit=100")
        } else {
            format!("after={after}")
        };
        assert_eq!(request.uri.query(), Some(query.as_str()));
        Ok(request)
    }

    async fn page(&mut self, after: u64, page: EventsPage) -> TestResult {
        self.next("/v1/events", after)
            .await?
            .reply(Json(page).into_response())
    }

    async fn subscribe(&mut self, after: u64) -> TestResult<Frames> {
        let (send, recv) = mpsc::unbounded_channel::<Bytes>();
        let body = Body::from_stream(stream::unfold(recv, |mut rx| async {
            rx.recv()
                .await
                .map(|bytes| (Ok::<_, std::convert::Infallible>(bytes), rx))
        }));
        let response = (
            [(header::CONTENT_TYPE, cooplet_client::NDJSON_MEDIA_TYPE)],
            body,
        )
            .into_response();
        self.next("/v1/events/stream", after)
            .await?
            .reply(response)?;
        let frames = Frames(send);
        frames.send(EventStreamFrame::Ping {})?;
        Ok(frames)
    }
}

struct Frames(mpsc::UnboundedSender<Bytes>);

impl Frames {
    fn send(&self, frame: EventStreamFrame) -> TestResult {
        let mut line = serde_json::to_vec(&frame)?;
        line.push(b'\n');
        self.raw(Bytes::from(line))
    }

    fn raw(&self, bytes: Bytes) -> TestResult {
        self.0.send(bytes).map_err(|_| "fixture stream closed")?;
        Ok(())
    }

    fn event(&self, event: &EventEnvelope) -> TestResult {
        self.send(EventStreamFrame::Event {
            event: event.clone(),
        })
    }

    fn resync(&self, oldest: u64, latest: u64) -> TestResult {
        self.send(EventStreamFrame::ResyncRequired {
            oldest_available_seq: oldest,
            latest_seq: latest,
            reason: "untrusted upstream detail".to_owned(),
        })
    }
}

impl Request {
    fn reply(self, response: Response) -> TestResult {
        self.respond
            .send(response)
            .map_err(|_| "fixture request was dropped".into())
    }

    fn resync(self, oldest: u64, latest: u64) -> TestResult {
        let mut problem = ProblemDetails::new(ErrorCode::ResyncRequired, "fixture pruned");
        problem
            .extensions
            .insert("oldest_available_seq".into(), json!(oldest));
        problem
            .extensions
            .insert("latest_seq".into(), json!(latest));
        self.reply(
            (
                StatusCode::GONE,
                [(header::CONTENT_TYPE, "application/problem+json")],
                serde_json::to_vec(&problem)?,
            )
                .into_response(),
        )
    }
}

async fn info(State(state): State<StateData>, headers: HeaderMap) -> Response {
    if headers.contains_key(header::AUTHORIZATION) {
        state.saw_bearer.store(true, Ordering::Release);
        return StatusCode::BAD_REQUEST.into_response();
    }
    if !state.ready.load(Ordering::Acquire) {
        return gateway_problem(StatusCode::SERVICE_UNAVAILABLE);
    }
    Json(NodeInfoResponse {
        node_id: state.id,
        display_name: "Fixture".into(),
        protocol_version: 1,
    })
    .into_response()
}

fn gateway_problem(status: StatusCode) -> Response {
    let body = json!({
        "type": "https://gateway.example/problems/upstream",
        "title": "Gateway response",
        "status": status.as_u16(),
        "code": "UPSTREAM_DRAINING"
    });
    (
        status,
        [(header::CONTENT_TYPE, "application/problem+json")],
        body.to_string(),
    )
        .into_response()
}

fn authorized(state: &StateData, headers: &HeaderMap) -> bool {
    if headers.contains_key(header::AUTHORIZATION) {
        state.saw_bearer.store(true, Ordering::Release);
    }
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        == Some("Bearer fixture-history-bearer")
}

async fn whoami(State(state): State<StateData>, headers: HeaderMap) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    Json(WhoamiResponse {
        actor_id: "fixture".to_owned(),
        principal_kind: PrincipalKind::Adapter,
        node_id: Some(state.id),
        participant_id: None,
        name: "Fixture".into(),
        scopes: state.scopes,
    })
    .into_response()
}

async fn events(State(state): State<StateData>, uri: Uri, headers: HeaderMap) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (respond, response) = oneshot::channel();
    if state.observed.send(Request { uri, respond }).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    response
        .await
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn snapshot(items: Vec<EventEnvelope>, oldest: u64, latest: u64) -> EventsPage {
    EventsPage {
        items,
        next_seq: latest,
        oldest_available_seq: oldest,
        latest_seq: latest,
        has_more: false,
    }
}

#[tokio::test]
async fn terminal_resync_flushes_the_tail_deduplicates_and_rejects_a_rewound_source() -> TestResult
{
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut once = start_archive(&settings, true)?;
    let initial = event(&fixture.id, 10, EventKind::MessageCreated)?;
    fixture
        .page(0, snapshot(vec![initial.clone()], 1, 10))
        .await?;
    assert!(once.wait().await?.success());

    let mut archive = start_archive(&settings, false)?;
    let stream = fixture.subscribe(10).await?;
    let tail = event(&fixture.id, 12, EventKind::BlobDeleted)?;
    stream.event(&initial)?;
    stream.event(&tail)?;
    stream.event(&tail)?;
    stream.resync(17, 20)?;
    let repeated = fixture.subscribe(16).await?;
    assert_eq!(export(&db)?, [initial.clone(), tail.clone()]);
    assert_eq!(gaps(&db)?, [(13, 16, "cursor_pruned".into())]);
    assert_eq!(status(&settings)?.sources[0].gap_count, 1);

    repeated.resync(17, 20)?;
    let resumed = fixture.subscribe(16).await?;
    let live = event(&fixture.id, 20, EventKind::WorkflowLog)?;
    resumed.event(&live)?;
    assert_eq!(
        wait_status(&settings, &fixture.id, 20).await?.event_count,
        3
    );
    resumed.resync(2, 7)?;
    assert!(!archive.wait().await?.success());
    assert_eq!(export(&db)?, [initial, tail, live]);
    assert_eq!(gaps(&db)?, [(13, 16, "cursor_pruned".into())]);
    assert_eq!(status(&settings)?.sources[0].last_seq, 20);
    Ok(())
}

#[tokio::test]
async fn once_records_a_pruned_prefix_and_caps_later_gaps_at_its_snapshot() -> TestResult {
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut zero = start_archive(&settings, true)?;
    fixture.page(0, snapshot(Vec::new(), 1, 0)).await?;
    assert!(zero.wait().await?.success());
    assert_eq!(status(&settings)?.sources[0].last_seq, 0);

    let mut erased = start_archive(&settings, true)?;
    fixture.page(0, snapshot(Vec::new(), 4, 3)).await?;
    assert!(erased.wait().await?.success());
    assert_eq!(gaps(&db)?, [(1, 3, "cursor_pruned".into())]);
    assert_eq!(status(&settings)?.sources[0].event_count, 0);

    let mut capped = start_archive(&settings, true)?;
    fixture.next("/v1/events", 3).await?.resync(6, 10)?;
    fixture.next("/v1/events", 5).await?.resync(13, 13)?;
    assert!(capped.wait().await?.success());
    assert_eq!(status(&settings)?.sources[0].last_seq, 10);
    assert_eq!(
        gaps(&db)?,
        [
            (1, 3, "cursor_pruned".into()),
            (4, 5, "cursor_pruned".into()),
            (6, 10, "cursor_pruned".into())
        ]
    );

    let visible = event(&fixture.id, 14, EventKind::WorkflowStepCompleted)?;
    let mut visible_tail = start_archive(&settings, true)?;
    fixture.next("/v1/events", 10).await?.resync(13, 16)?;
    fixture
        .page(12, snapshot(vec![visible.clone()], 13, 16))
        .await?;
    assert!(visible_tail.wait().await?.success());
    let final_status = &status(&settings)?.sources[0];
    assert_eq!(
        (
            final_status.last_seq,
            final_status.gap_count,
            final_status.event_count
        ),
        (16, 4, 1)
    );
    assert_eq!(gaps(&db)?.last(), Some(&(11, 12, "cursor_pruned".into())));
    assert_eq!(export(&db)?, [visible]);
    Ok(())
}

#[tokio::test]
async fn live_kinds_and_signals_with_an_unavailable_neighbor() -> TestResult {
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut healthy = Fixture::start(vec![ServiceScope::Read]).await?;
    let mut neighbor = Fixture::start(vec![ServiceScope::Read]).await?;
    neighbor.state.ready.store(false, Ordering::Release);
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[
            (&healthy.id, &healthy.server.origin, &token),
            (&neighbor.id, &neighbor.server.origin, &token),
        ],
    )?;
    let mut archive = start_archive(&settings, false)?;
    healthy.page(0, snapshot(Vec::new(), 1, 1)).await?;
    let stream = healthy.subscribe(1).await?;
    let mut corpus = Vec::new();
    for (offset, kind) in EventKind::ALL.iter().enumerate() {
        let live = event(&healthy.id, offset as u64 + 2, *kind)?;
        stream.event(&live)?;
        corpus.push(live);
    }
    let sentinel = event(
        &healthy.id,
        corpus.len() as u64 + 2,
        EventKind::WorkflowRunFinished,
    )?;
    stream.event(&sentinel)?;
    let head = sentinel.seq;
    corpus.push(sentinel);
    wait_status(&settings, &healthy.id, head).await?;
    assert_eq!(export(&db)?, corpus);
    assert_eq!(
        status(&settings)?
            .sources
            .iter()
            .find(|source| source.source_id == neighbor.id)
            .ok_or("neighbor missing")?
            .last_seq,
        0
    );

    neighbor.state.ready.store(true, Ordering::Release);
    let second = event(&neighbor.id, 1, EventKind::MessageCreated)?;
    neighbor
        .page(0, snapshot(vec![second.clone()], 1, 1))
        .await?;
    let _neighbor_stream = neighbor.subscribe(1).await?;
    wait_status(&settings, &neighbor.id, 1).await?;
    let short = event(&healthy.id, head + 1, EventKind::WorkflowLog)?;
    stream.event(&short)?;
    wait_status(&settings, &healthy.id, head + 1).await?;
    archive.signal("INT")?;
    assert!(archive.wait().await?.success());
    corpus.push(short);
    corpus.push(second);
    corpus.sort_by_key(|event| (event.source_id.clone(), event.seq));
    assert_eq!(export(&db)?, corpus);

    let mut restarted = start_archive(&settings, false)?;
    let stream = healthy.subscribe(head + 1).await?;
    let _neighbor_stream = neighbor.subscribe(1).await?;
    let final_event = event(&healthy.id, head + 2, EventKind::BlobStored)?;
    stream.event(&final_event)?;
    wait_status(&settings, &healthy.id, head + 2).await?;
    restarted.signal("TERM")?;
    assert!(restarted.wait().await?.success());
    let committed = export(&db)?;
    assert_eq!(committed.len(), corpus.len() + 1);
    assert!(committed.contains(&final_event));
    assert!(gaps(&db)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn interrupted_once_is_unsuccessful_and_identity_is_checked_before_bearer_use() -> TestResult
{
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    let wrong_id = SourceId::from(NodeId::generate()?);
    config(
        &settings,
        &db,
        &[(&wrong_id, &fixture.server.origin, &token)],
    )?;
    let mut wrong = start_archive(&settings, true)?;
    assert!(!wrong.wait().await?.success());
    assert!(!fixture.state.saw_bearer.load(Ordering::Acquire));

    let mut overprivileged = Fixture::start(vec![ServiceScope::Read, ServiceScope::Manage]).await?;
    config(
        &settings,
        &db,
        &[(&overprivileged.id, &overprivileged.server.origin, &token)],
    )?;
    let mut refused = start_archive(&settings, true)?;
    assert!(!refused.wait().await?.success());
    assert!(
        timeout(Duration::from_millis(100), overprivileged.requests.recv())
            .await
            .is_err()
    );

    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut once = start_archive(&settings, true)?;
    let _pending = fixture.next("/v1/events", 0).await?;
    once.signal("TERM")?;
    assert!(!once.wait().await?.success());
    assert_eq!(status(&settings)?.sources[0].last_seq, 0);
    assert!(export(&db)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn query_orders_ties_and_export_preserves_sequence_when_clocks_go_back() -> TestResult {
    use crate::support::{envelopes, history, require_success};

    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let first = Fixture::start(vec![ServiceScope::Read]).await?;
    let second = Fixture::start(vec![ServiceScope::Read]).await?;
    let (mut a, mut b) = if first.id < second.id {
        (first, second)
    } else {
        (second, first)
    };
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[
            (&a.id, &a.server.origin, &token),
            (&b.id, &b.server.origin, &token),
        ],
    )?;
    let mut child = start_archive(&settings, true)?;
    let mut a1 = event(&a.id, 1, EventKind::WorkflowLog)?;
    let mut a2 = event(&a.id, 2, EventKind::WorkflowLog)?;
    let mut a3 = event(&a.id, 3, EventKind::WorkflowLog)?;
    let mut b1 = event(&b.id, 1, EventKind::WorkflowLog)?;
    a1.created_at_ms = 1;
    a2.created_at_ms = 1;
    a3.created_at_ms = 0;
    b1.created_at_ms = 1;
    a.page(0, snapshot(vec![a1.clone(), a2.clone(), a3.clone()], 1, 3))
        .await?;
    b.page(0, snapshot(vec![b1.clone()], 1, 1)).await?;
    assert!(child.wait().await?.success());
    assert_eq!(export(&db)?, [a1.clone(), a2.clone(), a3, b1.clone()]);
    let query = |limit: &str| {
        history()
            .args(["query", "--db"])
            .arg(&db)
            .args([
                "--since",
                "1970-01-01T01:00:00.00000000001+01:00",
                "--limit",
                limit,
            ])
            .output()
    };
    assert_eq!(
        envelopes(&require_success(query("50")?)?)?,
        [a2.clone(), a1, b1]
    );
    assert_eq!(envelopes(&require_success(query("1")?)?)?, [a2]);
    Ok(())
}

#[tokio::test]
async fn large_envelopes_sort_and_export_under_file_size_limits() -> TestResult {
    use crate::support::{command, history, require_success};

    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut archive = start_archive(&settings, true)?;
    let mut items = Vec::new();
    for seq in 1..=100 {
        let mut item = event(&fixture.id, seq, EventKind::WorkflowLog)?;
        item.aggregate_id = "same-run".into();
        item.payload = json!({"text": "x".repeat(32 * 1024)});
        items.push(item);
    }
    fixture.page(0, snapshot(items, 1, 100)).await?;
    assert!(archive.wait().await?.success());

    let file_limited_history = || {
        let mut limited = command("sh");
        limited.args([
            "-c",
            r#"ulimit -c 0 && ulimit -f 256 && exec "$@""#,
            "history",
        ]);
        limited.arg(env!("CARGO_BIN_EXE_cooplet-history"));
        limited.env("SQLITE_TMPDIR", &root.0);
        limited
    };
    // The pipe can carry the entire archive. A SQLite sort that copies all
    // three MiB of JSON into a temporary file exceeds the child's file limit.
    for args in [
        &["export", "--format", "jsonl", "--aggregate", "same-run"][..],
        &["query", "--limit", "100"],
    ] {
        let output = file_limited_history()
            .args(args)
            .arg("--db")
            .arg(&db)
            .output()?;
        let jsonl = require_success(output)?;
        assert_eq!(jsonl.iter().filter(|&&byte| byte == b'\n').count(), 100);
    }
    let output_path = root.0.join("history.jsonl");
    let export_file = |mut cmd: std::process::Command| {
        cmd.args(["export", "--db"])
            .arg(&db)
            .args(["--format", "jsonl", "--out"])
            .arg(&output_path)
            .output()
    };
    // The same limit on the destination itself must leave the path reusable.
    let failed = export_file(file_limited_history())?;
    assert_eq!(failed.status.code(), Some(1));
    assert!(!output_path.exists());
    require_success(export_file(history())?)?;
    assert!(std::fs::metadata(output_path)?.len() > 3 * 1024 * 1024);
    Ok(())
}

#[tokio::test]
async fn empty_continuous_source_obtains_a_positive_cursor_before_subscribing() -> TestResult {
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut archive = start_archive(&settings, false)?;
    fixture.page(0, snapshot(Vec::new(), 1, 0)).await?;
    assert_eq!(status(&settings)?.sources[0].last_seq, 0);
    let first = event(&fixture.id, 2, EventKind::MessageCreated)?;
    fixture.page(0, snapshot(vec![first.clone()], 2, 2)).await?;
    let stream = fixture.subscribe(2).await?;
    let next = event(&fixture.id, 3, EventKind::MessageCreated)?;
    stream.event(&next)?;
    wait_status(&settings, &fixture.id, 3).await?;
    archive.signal("TERM")?;
    assert!(archive.wait().await?.success());
    assert_eq!(export(&db)?, [first, next]);
    assert_eq!(gaps(&db)?, [(1, 1, "cursor_pruned".into())]);
    Ok(())
}

#[tokio::test]
async fn incomplete_stream_line_reconnects_from_the_last_committed_frame() -> TestResult {
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut archive = start_archive(&settings, false)?;
    fixture.page(0, snapshot(Vec::new(), 1, 1)).await?;

    let first = event(&fixture.id, 2, EventKind::MessageCreated)?;
    let second = event(&fixture.id, 3, EventKind::WorkflowLog)?;
    let stream = fixture.subscribe(1).await?;
    stream.event(&first)?;
    stream.raw(Bytes::from_static(b"{\"type\":\"event\",\"event\":{"))?;
    drop(stream);

    let resumed = fixture.subscribe(2).await?;
    assert_eq!(export(&db)?, std::slice::from_ref(&first));
    resumed.event(&second)?;
    resumed.raw(Bytes::from_static(b"{invalid frame}\n"))?;
    assert!(!archive.wait().await?.success());
    assert_eq!(status(&settings)?.sources[0].last_seq, 3);
    assert_eq!(export(&db)?, [first, second]);
    assert!(gaps(&db)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn floating_point_payloads_round_trip_and_identical_replays_remain_idempotent() -> TestResult
{
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;

    let mut original = event(&fixture.id, 1, EventKind::ThreadPinUpdated)?;
    let ordinary = "938.5958677423489".parse::<f64>()?;
    let large = "2.2790121708605243e+274".parse::<f64>()?;
    original.payload["value_json"] = json!([ordinary, large]);
    let mut first = start_archive(&settings, true)?;
    fixture
        .page(0, snapshot(vec![original.clone()], 1, 1))
        .await?;
    assert!(first.wait().await?.success());

    let archived = export(&db)?;
    assert_eq!(
        archived[0].payload["value_json"][0]
            .as_f64()
            .map(f64::to_bits),
        Some(ordinary.to_bits())
    );
    assert_eq!(
        archived[0].payload["value_json"][1]
            .as_f64()
            .map(f64::to_bits),
        Some(large.to_bits())
    );

    let mut archive = start_archive(&settings, false)?;
    let stream = fixture.subscribe(1).await?;
    stream.event(&original)?;
    let next = event(&fixture.id, 2, EventKind::ThreadPostCreated)?;
    stream.event(&next)?;
    assert_eq!(wait_status(&settings, &fixture.id, 2).await?.event_count, 2);
    archive.signal("TERM")?;
    assert!(archive.wait().await?.success());
    assert_eq!(export(&db)?, [original, next]);
    Ok(())
}

#[tokio::test]
async fn gateway_problem_statuses_retry_a_subscription_from_the_same_cursor() -> TestResult {
    let root = Scratch::new()?;
    let token = root.0.join("source.token");
    PrivateFs::write_private_file_atomic(&root.0, "source.token", TOKEN.as_bytes())?;
    let mut fixture = Fixture::start(vec![ServiceScope::Read]).await?;
    let db = root.0.join("archive.sqlite3");
    let settings = root.0.join("history.toml");
    config(
        &settings,
        &db,
        &[(&fixture.id, &fixture.server.origin, &token)],
    )?;
    let mut archive = start_archive(&settings, false)?;
    let first = event(&fixture.id, 1, EventKind::MessageCreated)?;
    fixture.page(0, snapshot(vec![first.clone()], 1, 1)).await?;

    for status in [
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::TOO_MANY_REQUESTS,
    ] {
        fixture
            .next("/v1/events/stream", 1)
            .await?
            .reply(gateway_problem(status))?;
    }
    let stream = fixture.subscribe(1).await?;
    let next = event(&fixture.id, 2, EventKind::WorkflowLog)?;
    stream.event(&next)?;
    assert_eq!(wait_status(&settings, &fixture.id, 2).await?.event_count, 2);
    archive.signal("TERM")?;
    assert!(archive.wait().await?.success());
    assert_eq!(export(&db)?, [first, next]);
    assert!(gaps(&db)?.is_empty());
    Ok(())
}
