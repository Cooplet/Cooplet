use std::{env, os::unix::fs::symlink};

use cooplet_node::{auth::Credential, config::operator_path};
use cooplet_protocol::{PrincipalKind, RunId};
use rusqlite::{Connection, OpenFlags};

use super::*;
use crate::bridge_hub::Scratch;

const WORKFLOW: &str = "approve-deployment";
const PROMPT: &str = "Approve the fixture deployment?";

pub(super) struct Runner {
    state: PathBuf,
    pub(super) workspace: PathBuf,
    runtime_bin: PathBuf,
    _scratch: Scratch,
}

impl Runner {
    fn new(runtime: &Path) -> TestResult<Self> {
        Self::with_workflow(runtime, WORKFLOW, include_str!("bridge-ask.ts"))
    }

    pub(super) fn with_workflow(runtime: &Path, name: &str, source: &str) -> TestResult<Self> {
        let scratch = Scratch::new()?;
        let state = scratch.0.join("state");
        let workspace = scratch.0.join("workflow repository");
        let runtime_bin = scratch.0.join("runtime");
        fs::create_dir(&runtime_bin)?;
        symlink(runtime, runtime_bin.join("node"))?;
        let definition = workspace.join(".cooplet/workflows").join(name);
        fs::create_dir_all(&definition)?;
        fs::write(definition.join("main.ts"), source)?;
        let initialized = node_cli(&state)
            .args(["workflow", "init", "--workspace-dir"])
            .arg(&workspace)
            .output()?;
        assert!(
            initialized.status.success(),
            "Init failed: {}",
            String::from_utf8_lossy(&initialized.stderr)
        );
        assert!(!workspace.join("node_modules").exists());
        Ok(Self {
            state,
            workspace,
            runtime_bin,
            _scratch: scratch,
        })
    }

    pub(super) async fn start(&self) -> TestResult<(Process, CoopletClient)> {
        let mut paths = vec![self.runtime_bin.clone()];
        paths.extend(env::split_paths(&env::var_os("PATH").unwrap_or_default()));
        let log = self.state.join("test-daemon.log");
        let mut daemon = Process(
            node_cli(&self.state)
                .args(["node", "run", "--workspace-dir"])
                .arg(&self.workspace)
                .env("PATH", env::join_paths(paths)?)
                .stdout(Stdio::null())
                .stderr(fs::File::create(&log)?)
                .spawn()?,
        );
        let client = timeout(WAIT, async {
            loop {
                if daemon.0.try_wait()?.is_some() {
                    return Err(io::Error::other(fs::read_to_string(&log)?));
                }
                if let Ok(credential) = Credential::read(&operator_path(&self.state))
                    && let Ok((client, _)) = credential.connect(PrincipalKind::Operator).await
                    && client.health().await.is_ok()
                {
                    return Ok(client);
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        Ok((daemon, client))
    }

    pub(super) fn hold_writer(&self) -> TestResult<Connection> {
        let db = Connection::open_with_flags(
            self.state.join("node.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("BEGIN IMMEDIATE")?;
        Ok(db)
    }

    fn worker_group(&self, run: &RunId) -> TestResult<i32> {
        let connection = Connection::open_with_flags(
            self.state.join("node.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let pgid = connection.query_row(
            "SELECT runner_pgid FROM workflow_runs WHERE run_id = ?1",
            [run.as_str()],
            |row| row.get(0),
        )?;
        Ok(pgid)
    }
}

pub(super) async fn release_after_busy_timeout(writer: Connection) -> TestResult {
    // Force at least one failed transaction at the normal five-second busy timeout.
    sleep(Duration::from_secs(6)).await;
    writer.execute_batch("ROLLBACK")?;
    Ok(())
}

async fn hub_start(
    caller: &CoopletClient,
    node: &NodeId,
    workspace: &Path,
    key: &str,
) -> TestResult<RunId> {
    let receipt: Value = caller
        .post_json(
            "/v1/workflows/runs",
            &json!({
                "target_node_id": node,
                "workflow_name": WORKFLOW,
                "workspace_dir": workspace,
                "params": {},
            }),
            Some(key),
        )
        .await?;
    Ok(RunId::parse(field(&receipt, "resource_id")?)?)
}

async fn hub_questions(hub: &BridgeHub, run: &RunId) -> TestResult<Vec<MessageId>> {
    let sender = run.system_participant();
    let page = hub
        .admin
        .list_events(&EventsQuery {
            kinds: vec![EventKind::MessageCreated],
            ..EventsQuery::default()
        })
        .await?;
    page.items
        .iter()
        .filter(|event| {
            event.payload["sender_id"] == sender.as_str()
                && event.payload["question"]["prompt"] == PROMPT
        })
        .map(|event| MessageId::parse(&event.aggregate_id))
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

async fn hub_question(hub: &BridgeHub, run: &RunId) -> TestResult<MessageId> {
    wait_for(async || Ok(hub_questions(hub, run).await?.into_iter().next())).await
}

async fn hub_answer(
    caller: &CoopletClient,
    node: &NodeId,
    run: &RunId,
    question: &MessageId,
    text: &str,
) -> TestResult {
    let receipt: Value = caller
        .post_json(
            "/v1/messages",
            &hub_answer_body(node, run, question, text),
            Some(&format!("workflow-test-answer:{run}")),
        )
        .await?;
    assert_eq!(receipt["delivery_state"], "delivered");
    Ok(())
}

fn hub_answer_body(node: &NodeId, run: &RunId, question: &MessageId, text: &str) -> Value {
    json!({
        "target_node_id": node,
        "target_participant_id": run.system_participant(),
        "body": "",
        "in_reply_to": question,
        "answer": {"text": text},
    })
}

async fn service_client(
    hub: &BridgeHub,
    node: &NodeId,
    name: &str,
    with_mailbox: bool,
) -> TestResult<CoopletClient> {
    let service = post(
        &hub.admin,
        "/v1/principals",
        &json!({
            "kind": "service",
            "username": name,
            "display_name": name,
            "scopes": ["manage"],
            "allowed_nodes": [node],
            "with_participant": with_mailbox,
        }),
        &format!("create-service:{name}"),
    )
    .await?;
    let actor = field(&service, "principal_id")?;
    let token = post(
        &hub.admin,
        &format!("/v1/principals/{actor}/tokens"),
        &json!({
            "label": "workflow test",
            "scopes": ["manage"],
            "allowed_nodes": [node],
            "expires_at_ms": cooplet_node::now_ms()? + 600_000,
        }),
        &format!("mint-service:{name}"),
    )
    .await?;
    hub.client(field(&token, "token")?)
}

async fn local_question(node: &CoopletClient, workspace: &Path) -> TestResult<RunId> {
    let receipt: Value = node
        .post_json(
            "/v1/workflows/runs",
            &json!({"workflow_name": WORKFLOW, "workspace_dir": workspace, "params": {}}),
            Some("workflow-ask-local"),
        )
        .await?;
    let run = RunId::parse(field(&receipt, "run_id")?)?;
    let sender = run.system_participant();
    let identity = node.whoami().await?;
    let operator = identity
        .participant_id
        .ok_or("Missing local operator identity")?;
    let question = wait_for(async || {
        let page: Value = node.get_json("/v1/messages", &[]).await?;
        for item in items(&page)? {
            if item["sender_id"] == sender.as_str() && item["question"]["prompt"] == PROMPT {
                assert_eq!(item["recipient_id"], operator.as_str());
                return Ok(Some(MessageId::parse(field(item, "message_id")?)?));
            }
        }
        Ok(None)
    })
    .await?;
    let answer: Value = node
        .post_json(
            "/v1/messages",
            &json!({
                "to": sender,
                "body": "",
                "in_reply_to": question,
                "answer": {"text": "Approved locally"},
            }),
            Some("workflow-answer-local"),
        )
        .await?;
    assert_eq!(answer["delivery_state"], "delivered");
    let completed = run_state(node, &run, "completed").await?;
    assert_eq!(completed["result"]["text"], "Approved locally");
    Ok(run)
}

pub(super) async fn run_state(
    node: &CoopletClient,
    run: &RunId,
    expected: &str,
) -> TestResult<Value> {
    let path = format!("/v1/workflows/runs/{run}");
    wait_for(async || {
        let status: Value = node.get_json(&path, &[]).await?;
        if status["state"] == expected && status["cleanup_unverified"] == false {
            return Ok(Some(status));
        }
        if matches!(
            status["state"].as_str(),
            Some("failed" | "cancelled" | "completed")
        ) {
            return Err(format!("Expected {expected}, got {status}").into());
        }
        Ok(None)
    })
    .await
}

fn signal(target: &str, name: &str) -> TestResult {
    let status = Command::new("sh")
        .args(["-c", r#"kill -s "$1" -- "$2""#, "kill", name, target])
        .status()?;
    if !status.success() {
        return Err(format!("Could not send {name} to fixture process {target}: {status}").into());
    }
    Ok(())
}

pub(super) async fn stop_node(daemon: &mut Process) -> TestResult {
    signal(&daemon.0.id().to_string(), "TERM")?;
    let status = wait_for(async || Ok(daemon.0.try_wait()?)).await?;
    assert!(status.success(), "Node failed to drain: {status}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_ask_resolves_live_and_offline_hub_answers_without_redelivery() -> TestResult {
    let Some(runtime) = env::var_os("COOPLET_WORKFLOW_TEST_NODE") else {
        eprintln!("Set COOPLET_WORKFLOW_TEST_NODE to run the external workflow tests");
        return Ok(());
    };
    let runtime = fs::canonicalize(runtime)?;
    let runner = Runner::new(&runtime)?;
    let mut hub = BridgeHub::start().await?;
    let (mut daemon, mut node) = runner.start().await?;
    let enrollment = hub.issue("workflow-questions").await?;
    let _: Value = node
        .post_json("/v1/bridge/enroll", &hub.binding(&enrollment), None)
        .await?;
    let epoch = online_epoch(&hub.admin, &enrollment.node_id).await?;

    let local = local_question(&node, &runner.workspace).await?;
    assert!(hub_questions(&hub, &local).await?.is_empty());

    let live = hub_start(
        &hub.admin,
        &enrollment.node_id,
        &runner.workspace,
        "workflow-ask-live",
    )
    .await?;
    let question = hub_question(&hub, &live).await?;
    problem(
        node.post_json(
            "/v1/messages",
            &json!({
                "to": live.system_participant(),
                "body": "",
                "in_reply_to": question,
                "answer": {"text": "Wrong authority"},
            }),
            Some("workflow-answer-wrong-authority"),
        )
        .await,
        ErrorCode::NotFound,
        404,
    )?;
    let writer = runner.hold_writer()?;
    hub_answer(
        &hub.admin,
        &enrollment.node_id,
        &live,
        &question,
        "Approved live",
    )
    .await?;
    release_after_busy_timeout(writer).await?;
    let completed = run_state(&node, &live, "completed").await?;
    assert_eq!(completed["result"]["text"], "Approved live");
    assert_eq!(online_epoch(&hub.admin, &enrollment.node_id).await?, epoch);

    let interrupted = hub_start(
        &hub.admin,
        &enrollment.node_id,
        &runner.workspace,
        "workflow-ask-offline",
    )
    .await?;
    let pending = hub_question(&hub, &interrupted).await?;
    signal(&format!("-{}", runner.worker_group(&interrupted)?), "KILL")?;
    run_state(&node, &interrupted, "interrupted").await?;
    stop_node(&mut daemon).await?;
    wait_for(async || {
        let nodes: Value = hub.admin.get_json("/v1/nodes", &[]).await?;
        Ok(items(&nodes)?
            .iter()
            .any(|node| {
                node["node_id"] == enrollment.node_id.as_str() && node["status"] == "offline"
            })
            .then_some(()))
    })
    .await?;
    hub_answer(
        &hub.admin,
        &enrollment.node_id,
        &interrupted,
        &pending,
        "Approved offline",
    )
    .await?;

    (daemon, node) = runner.start().await?;
    assert!(online_epoch(&hub.admin, &enrollment.node_id).await? > epoch);
    let resumed: Value = node
        .post_json(
            &format!("/v1/workflows/runs/{interrupted}/resume"),
            &json!({}),
            Some("resume-ask-offline"),
        )
        .await?;
    assert_eq!(resumed["run_id"], interrupted.as_str());
    let completed = run_state(&node, &interrupted, "completed").await?;
    assert_eq!(completed["result"]["text"], "Approved offline");
    assert_eq!(hub_questions(&hub, &live).await?, [question]);
    assert_eq!(hub_questions(&hub, &interrupted).await?, [pending]);
    stop_node(&mut daemon).await?;
    hub.stop().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_ask_service_mailbox_controls_who_can_answer() -> TestResult {
    let Some(runtime) = env::var_os("COOPLET_WORKFLOW_TEST_NODE") else {
        eprintln!("Set COOPLET_WORKFLOW_TEST_NODE to run the external workflow tests");
        return Ok(());
    };
    let runner = Runner::new(&fs::canonicalize(runtime)?)?;
    let mut hub = BridgeHub::start().await?;
    let (mut daemon, node) = runner.start().await?;
    let enrollment = hub.issue("workflow-service-questions").await?;
    let _: Value = node
        .post_json("/v1/bridge/enroll", &hub.binding(&enrollment), None)
        .await?;
    let target = &enrollment.node_id;
    online(&hub.admin, target).await?;

    let mailbox = service_client(&hub, target, "workflow-with-mailbox", true).await?;
    let run = hub_start(&mailbox, target, &runner.workspace, "service-question").await?;
    let question = hub_question(&hub, &run).await?;
    problem(
        hub.admin
            .post_json(
                "/v1/messages",
                &hub_answer_body(target, &run, &question, "A different actor"),
                Some("wrong-question-respondent"),
            )
            .await,
        ErrorCode::Forbidden,
        403,
    )?;
    hub_answer(&mailbox, target, &run, &question, "The service answered").await?;
    let completed = run_state(&node, &run, "completed").await?;
    assert_eq!(completed["result"]["text"], "The service answered");

    let no_mailbox = service_client(&hub, target, "workflow-without-mailbox", false).await?;
    let rejected = hub_start(
        &no_mailbox,
        target,
        &runner.workspace,
        "no-mailbox-question",
    )
    .await?;
    let failed = run_state(&node, &rejected, "failed").await?;
    assert_eq!(failed["error"]["code"], "forbidden");
    assert!(hub_questions(&hub, &rejected).await?.is_empty());
    stop_node(&mut daemon).await?;
    hub.stop().await
}
