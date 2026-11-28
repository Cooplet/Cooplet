use std::env;

use cooplet_protocol::{RunId, ServicePrincipalId, ThreadReadResponse};
use tokio::io::AsyncReadExt;

use super::workflow_ask::{Runner, release_after_busy_timeout, run_state, stop_node};
use super::*;

const WORKFLOW: &str = "thread-attachments";
const RELAY_AUTH: &str = "relay-authorization";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_thread_relays_files_once_after_a_lost_http_ack() -> TestResult {
    let Some(runtime) = env::var_os("COOPLET_WORKFLOW_TEST_NODE") else {
        eprintln!("Set COOPLET_WORKFLOW_TEST_NODE to run the external workflow tests");
        return Ok(());
    };
    let runner = Runner::with_workflow(
        &fs::canonicalize(runtime)?,
        WORKFLOW,
        include_str!("bridge-threads.ts"),
    )?;
    let mut hub = BridgeHub::start().await?;
    let blobs = hub.lose_first_blob_upload_ack().await?;
    let (mut daemon, node) = runner.start().await?;
    let enrollment = hub.issue("workflow-files").await?;
    let _: Value = node
        .post_json("/v1/bridge/enroll", &hub.binding(&enrollment), None)
        .await?;
    let epoch = online_epoch(&hub.admin, &enrollment.node_id).await?;

    let (owner, launcher) = service(&hub, "workflow-owner", &enrollment.node_id, false).await?;
    let (outsider, other) = service(&hub, "workflow-outsider", &enrollment.node_id, false).await?;
    let receipt: Value = launcher
        .post_json(
            "/v1/workflows/runs",
            &json!({
                "target_node_id": enrollment.node_id,
                "workflow_name": WORKFLOW,
                "workspace_dir": runner.workspace,
                "params": { "owner_override": outsider },
            }),
            Some("start-thread-files"),
        )
        .await?;
    let id = RunId::parse(field(&receipt, "resource_id")?)?;
    let completed = run_state(&node, &id, "completed").await?;
    let output = &completed["result"];
    let thread_id = field(output, "thread_id")?;
    assert_eq!(output["pin"]["version"], 2);
    assert_eq!(
        output["large_output"].as_str().map(str::len),
        Some(300 * 1024)
    );
    verify_next_workflow_event(&hub, &node, &runner, &enrollment.node_id, &id, epoch).await?;
    let post_path = format!("/v1/threads/{thread_id}/posts");
    let board: ThreadReadResponse = launcher
        .get_json(&post_path, &[("include_pins", "true".into())])
        .await?;
    assert_eq!(board.posts.len(), 1);
    assert_eq!(board.pins.len(), 1);
    assert_eq!(board.pins[0].value_json, "validated");
    let post = &board.posts[0];
    assert_eq!(post.author_kind, AuthorKind::Service);
    assert_eq!(
        post.author_actor_id,
        format!("{}/{}", enrollment.node_id, id.system_participant())
    );
    assert_eq!(post.attachments.len(), 2);
    let local: Vec<AttachmentRef> = serde_json::from_value(output["uploaded"].clone())?;
    assert_eq!(local.len(), post.attachments.len());
    for ((mapped, source), bytes) in post.attachments.iter().zip(local).zip([
        b"inline attachment".as_slice(),
        b"file attachment".as_slice(),
    ]) {
        assert_ne!(mapped.blob_id, source.blob_id);
        assert_eq!(mapped.sha256, source.sha256);
        let mut download = launcher
            .open_blob_download(&mapped.blob_id, Some(&mapped.sha256), 1024)
            .await?;
        let mut body = Vec::new();
        download.read_to_end(&mut body).await?;
        assert_eq!(body, bytes);
    }

    assert_eq!(
        blobs
            .snapshot()
            .iter()
            .filter(|call| *call == "POST /v1/blobs")
            .count(),
        2
    );
    assert!(blobs.first_upload_ack_dropped());
    assert_eq!(online_epoch(&hub.admin, &enrollment.node_id).await?, epoch);
    let rejected = other.get_json::<Value>(&post_path, &[]).await;
    assert!(
        matches!(rejected, Err(ClientError::Problem(problem)) if problem.code == ErrorCode::NotFound)
    );
    let membership: Value = launcher
        .get_json(&format!("/v1/threads/{thread_id}/members"), &[])
        .await?;
    assert!(membership["items"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["member_key"] == owner.as_str() && item["role"] == "owner")
    }));
    let closed: Value = launcher
        .post_json(
            &format!("/v1/threads/{thread_id}/close"),
            &json!({}),
            Some("close-thread-files"),
        )
        .await?;
    assert_eq!(closed["status"], "closed");
    stop_node(&mut daemon).await?;
    hub.stop().await
}

async fn verify_next_workflow_event(
    hub: &BridgeHub,
    node: &CoopletClient,
    runner: &Runner,
    node_id: &NodeId,
    large_run: &RunId,
    epoch: u64,
) -> TestResult {
    let dir = runner
        .workspace
        .join(".cooplet/workflows/after-large-result");
    fs::create_dir_all(&dir)?;
    fs::write(
        dir.join("main.ts"),
        "import { defineWorkflow } from '@cooplet/workflow'; defineWorkflow({ async run() { return 42; } });",
    )?;
    let started: Value = node
        .post_json(
            "/v1/workflows/runs",
            &json!({ "workflow_name": "after-large-result", "workspace_dir": runner.workspace }),
            Some("start-after-large-result"),
        )
        .await?;
    let small_run = RunId::parse(field(&started, "run_id")?)?;
    let query = EventsQuery {
        kinds: vec![EventKind::WorkflowRunFinished],
        ..EventsQuery::default()
    };
    let (large, small) = wait_for(async || {
        let page = hub.admin.list_events(&query).await?;
        let large = page
            .items
            .iter()
            .find(|item| item.aggregate_id == large_run.as_str());
        let small = page
            .items
            .iter()
            .find(|item| item.aggregate_id == small_run.as_str());
        Ok(large.cloned().zip(small.cloned()))
    })
    .await?;
    assert_eq!(large.payload["state"], "completed");
    assert!(large.payload.get("result").is_none());
    assert_eq!(small.payload["result"], 42);
    assert!(large.seq < small.seq);
    assert_eq!(online_epoch(&hub.admin, node_id).await?, epoch);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_thread_revoked_hub_origin_settles_the_pending_relay() -> TestResult {
    let Some(runtime) = env::var_os("COOPLET_WORKFLOW_TEST_NODE") else {
        eprintln!("Set COOPLET_WORKFLOW_TEST_NODE to run the external workflow tests");
        return Ok(());
    };
    let runner = Runner::with_workflow(
        &fs::canonicalize(runtime)?,
        RELAY_AUTH,
        include_str!("revoked-relay.ts"),
    )?;
    let mut hub = BridgeHub::start().await?;
    let (blobs, mut pause) = hub.pause_first_blob_upload().await?;
    let (mut daemon, node) = runner.start().await?;
    let enrollment = hub.issue("workflow-relay-auth").await?;
    let _: Value = node
        .post_json("/v1/bridge/enroll", &hub.binding(&enrollment), None)
        .await?;
    online_epoch(&hub.admin, &enrollment.node_id).await?;
    let (owner, launcher) = service(&hub, "relay-owner", &enrollment.node_id, true).await?;
    let tokens: Value = hub
        .admin
        .get_json(&format!("/v1/principals/{owner}/tokens"), &[])
        .await?;
    let token = items(&tokens)?
        .first()
        .ok_or("Missing workflow launch token")?;
    let token_id = field(token, "token_id")?;
    let launch: Value = launcher
        .post_json(
            "/v1/workflows/runs",
            &json!({
                "target_node_id": enrollment.node_id,
                "workflow_name": RELAY_AUTH,
                "workspace_dir": runner.workspace,
                "params": {},
            }),
            Some("start-relay-authorization"),
        )
        .await?;
    let run_id = RunId::parse(field(&launch, "resource_id")?)?;
    pause.wait().await?;
    let marker = runner.workspace.join("relay-pending.json");
    let pending = wait_for(async || match fs::read(&marker) {
        Ok(bytes) => Ok(Some(serde_json::from_slice::<Value>(&bytes)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    })
    .await?;
    let operation_id = field(&pending, "operation_id")?;
    let operation = format!("/v1/workflows/runs/{run_id}/operations/{operation_id}");
    let waiting: Value = node.get_json(&operation, &[]).await?;
    assert_eq!(waiting["state"], "pending");

    let _: Value = hub
        .admin
        .post_json(
            &format!("/v1/principals/{owner}/tokens/{token_id}/revoke"),
            &json!({}),
            Some("revoke-relay-authority"),
        )
        .await?;
    let writer = runner.hold_writer()?;
    pause.release()?;
    release_after_busy_timeout(writer).await?;
    let completed = run_state(&node, &run_id, "completed").await?;
    assert_eq!(completed["result"]["rejection"], "forbidden");
    assert_eq!(completed["result"]["local_size_bytes"], 3);
    assert_eq!(completed["result"]["ask_replay"], 403);
    let settled: Value = node.get_json(&operation, &[]).await?;
    assert_eq!(settled["state"], "failed");
    assert_eq!(
        settled["problem"]["extensions"]["reason"],
        "hub_authorization_rejected"
    );
    let thread_id = field(&completed["result"], "thread_id")?;
    let board: ThreadReadResponse = hub
        .admin
        .get_json(&format!("/v1/threads/{thread_id}/posts"), &[])
        .await?;
    assert!(board.posts.is_empty());
    assert_eq!(
        blobs
            .snapshot()
            .iter()
            .filter(|call| *call == "POST /v1/blobs")
            .count(),
        1
    );

    stop_node(&mut daemon).await?;
    hub.stop().await
}

async fn service(
    hub: &BridgeHub,
    name: &str,
    node_id: &NodeId,
    with_mailbox: bool,
) -> TestResult<(ServicePrincipalId, CoopletClient)> {
    let scopes = ["manage"];
    let principal: Value = hub.admin.post_json(
        "/v1/principals",
        &json!({ "kind": "service", "username": name, "display_name": name, "with_participant": with_mailbox, "scopes": scopes, "allowed_nodes": [node_id] }),
        Some(&format!("create-{name}")),
    ).await?;
    let id = ServicePrincipalId::parse(field(&principal, "principal_id")?)?;
    let token: Value = hub
        .admin
        .post_json(
            &format!("/v1/principals/{id}/tokens"),
            &json!({ "label": name, "scopes": scopes, "allowed_nodes": [node_id],
            "expires_at_ms": cooplet_node::now_ms()? + 600_000 }),
            Some(&format!("mint-{name}")),
        )
        .await?;
    Ok((id, hub.client(field(&token, "token")?)?))
}
