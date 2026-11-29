use cooplet_client::EventsQuery;
use cooplet_protocol::{ErrorCode, EventKind, MessageId, NodeId, ThreadId};

use super::*;
use crate::bridge_hub::BridgeHub;

const FEATURE: &str = "feature-delivery";
const ALPHA_TASK: &str = "Implement alpha";
const BETA_TASK: &str = "Implement beta";
const ALPHA_FINDING: &str = "Alpha must preserve the prior value";
const BETA_FINDING: &str = "Beta needs an operator decision";

const EXAMPLE: &[(&str, &[u8])] = &[
    (
        ".cooplet/workflows/feature-delivery/main.ts",
        include_bytes!("../../../../.cooplet/workflows/feature-delivery/main.ts"),
    ),
    (
        ".cooplet/workflows/feature-delivery/workflow.json",
        include_bytes!("../../../../.cooplet/workflows/feature-delivery/workflow.json"),
    ),
    (
        ".cooplet/agents/rust-implementer/agent.json",
        include_bytes!("../../../../.cooplet/agents/rust-implementer/agent.json"),
    ),
    (
        ".cooplet/agents/rust-implementer/instructions.md",
        include_bytes!("../../../../.cooplet/agents/rust-implementer/instructions.md"),
    ),
    (
        ".cooplet/agents/code-reviewer/agent.json",
        include_bytes!("../../../../.cooplet/agents/code-reviewer/agent.json"),
    ),
    (
        ".cooplet/agents/code-reviewer/instructions.md",
        include_bytes!("../../../../.cooplet/agents/code-reviewer/instructions.md"),
    ),
];

pub(crate) async fn feature_turn(root: &Path, cwd: &Path, request: &Value) -> Test<String> {
    let prompt = required_string(&request["params"]["input"][0], "text")?;
    let alpha = cwd == root.join("work");
    let task = if alpha { ALPHA_TASK } else { BETA_TASK };
    if request["params"].get("outputSchema").is_some() {
        assert!(prompt.contains(task), "wrong review workspace: {prompt}");
        assert_eq!(
            request["params"]["outputSchema"]["required"],
            json!(["approved", "summary", "blockers"])
        );
        let approved = alpha && prompt.contains("Alpha fixed report");
        let summary = if approved {
            "Alpha passed the final review"
        } else if alpha {
            ALPHA_FINDING
        } else {
            BETA_FINDING
        };
        return Ok(
            json!({"approved": approved, "summary": summary, "blockers": [" ", ""]}).to_string(),
        );
    }
    if alpha && prompt.contains(ALPHA_FINDING) {
        return Ok("Alpha fixed report".into());
    }
    assert!(
        prompt.contains(task),
        "wrong implementation workspace: {prompt}"
    );
    let variant = if alpha { "alpha" } else { "beta" };
    fs::write(root.join(format!("feature-{variant}-initial")), "")?;
    // Two workspaces must both reach their first managed turn before either can finish.
    timeout(WAIT, async {
        while !root.join("feature-alpha-initial").exists()
            || !root.join("feature-beta-initial").exists()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(format!("{variant} implementation report"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_feature_delivery_runs_the_reference_and_keeps_threads_operator_owned() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let primary = fixture.root.join("work");
    let alternate = fixture.root.join("alternate workspace");
    for workspace in [&primary, &alternate] {
        install_reference(&fixture, workspace).await?;
    }
    let mut hub = BridgeHub::start().await?;
    let (_daemon, node) = start_runtime(&fixture, &runtime, "workflow-feature").await?;
    let enrollment = hub.issue("feature-runner").await?;
    let _: Value = node
        .post_json("/v1/bridge/enroll", &hub.binding(&enrollment), None)
        .await?;
    timeout(WAIT, async {
        loop {
            let listed: Value = hub.admin.get_json("/v1/nodes", &[]).await?;
            if let Some(nodes) = listed["items"].as_array()
                && nodes.iter().any(|item| {
                    item["node_id"] == enrollment.node_id.as_str()
                        && item["status"] == "online"
                        && item["workflows"].as_array().is_some_and(|workflows| {
                            workflows
                                .iter()
                                .any(|workflow| workflow["workflow_name"] == FEATURE)
                        })
                })
            {
                return Ok::<_, ClientError>(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    let (owner, restricted) = service(&hub, &enrollment.node_id, "feature-owner").await?;
    let (other, outsider) = service(&hub, &enrollment.node_id, "feature-visitor").await?;

    let hub_request = json!({
        "workflow_name": FEATURE,
        "workspace_dir": primary,
        "target_node_id": enrollment.node_id,
        "params": { "task": ALPHA_TASK, "max_fix_rounds": 1, "local_owner_member_key": other },
    });
    let local_request = json!({
        "workflow_name": FEATURE,
        "workspace_dir": alternate,
        "params": { "task": BETA_TASK, "max_fix_rounds": 0, "local_owner_member_key": owner },
    });
    let (a, b): (Value, Value) = tokio::try_join!(
        restricted.post_json(
            "/v1/workflows/runs",
            &hub_request,
            Some("feature-hub-start")
        ),
        node.post_json(
            "/v1/workflows/runs",
            &local_request,
            Some("feature-local-start")
        ),
    )?;
    let remote = RunId::parse(required_string(&a, "resource_id")?)?;
    let local = RunId::parse(required_string(&b, "run_id")?)?;
    assert_ne!(remote, local);

    let question = local_question(&node, &local).await?;
    let answer: Value = node
        .post_json(
            "/v1/messages",
            &json!({
                "to": local.system_participant(),
                "body": "",
                "in_reply_to": question,
                "answer": {"selected_option_ids": ["manual"]},
            }),
            Some("feature-local-answer"),
        )
        .await?;
    assert_eq!(answer["delivery_state"], "delivered");
    let (remote_status, local_status) = tokio::try_join!(
        status_until(&node, &remote, "completed"),
        status_until(&node, &local, "completed"),
    )?;
    let remote_result = &remote_status["result"];
    let local_result = &local_status["result"];
    assert_eq!(remote_result["status"], "merged_ready");
    assert_eq!(remote_result["rounds_used"], 1);
    assert_eq!(remote_result["summary"], "Alpha passed the final review");
    assert_eq!(local_result["status"], "escalated");
    assert_eq!(local_result["rounds_used"], 0);
    assert_eq!(local_result["summary"], BETA_FINDING);

    let alpha_thread = ThreadId::parse(required_string(remote_result, "thread_id")?)?;
    let beta_thread = ThreadId::parse(required_string(local_result, "thread_id")?)?;
    assert_ne!(alpha_thread, beta_thread);
    for id in [alpha_thread, beta_thread] {
        let path = format!("/v1/threads/{id}");
        let failure = outsider.get_json::<Value>(&path, &[]).await;
        assert!(matches!(failure, Err(ClientError::Problem(problem))
            if problem.code == ErrorCode::NotFound));
        let thread: Value = restricted.get_json(&path, &[]).await?;
        assert_eq!(thread["status"], "open");
        let closed: Value = restricted
            .post_json(
                &format!("{path}/close"),
                &json!({}),
                Some(&format!("feature-close:{id}")),
            )
            .await?;
        assert_eq!(closed["status"], "closed");
    }

    let no_owner: Value = node
        .post_json(
            "/v1/workflows/runs",
            &json!({
                "workflow_name": FEATURE,
                "workspace_dir": alternate,
                "params": { "task": "A local run without an owner" },
            }),
            Some("feature-missing-owner"),
        )
        .await?;
    let failed = RunId::parse(required_string(&no_owner, "run_id")?)?;
    let failure = status_until(&node, &failed, "failed").await?;
    let message = required_string(&failure["error"], "message")?;
    assert!(message.contains("permanent thread owner"), "{failure}");
    let creates = hub
        .admin
        .list_events(&EventsQuery {
            kinds: vec![EventKind::ThreadCreated],
            ..EventsQuery::default()
        })
        .await?;
    assert_eq!(
        creates.items.len(),
        2,
        "The failed local run created a thread"
    );

    let records = fixture.records()?;
    assert_eq!(
        records
            .iter()
            .filter(|row| row["method"] == "turn/start")
            .count(),
        6
    );
    let opened_in = |workspace: &Path| {
        records
            .iter()
            .filter(|row| {
                row["method"] == "thread/start"
                    && row["params"]["cwd"]
                        .as_str()
                        .is_some_and(|p| Path::new(p) == workspace)
            })
            .count()
    };
    assert_eq!(opened_in(&primary), 4);
    assert_eq!(opened_in(&alternate), 2);
    hub.stop().await?;
    Ok(())
}

async fn install_reference(fixture: &Fixture, workspace: &Path) -> Test {
    for (name, source) in EXAMPLE {
        let path = workspace.join(name);
        let parent = path.parent().ok_or("The example has an invalid path")?;
        fs::create_dir_all(parent)?;
        fs::write(&path, source)?;
    }
    workflow_cli(fixture, ["init", "--workspace-dir"], Some(workspace)).await?;
    assert!(!workspace.join("node_modules").exists());
    Ok(())
}

async fn service(hub: &BridgeHub, node: &NodeId, name: &str) -> Test<(String, CoopletClient)> {
    let principal: Value = hub
        .admin
        .post_json(
            "/v1/principals",
            &json!({
                "kind": "service", "username": name, "display_name": name,
                "scopes": ["read", "collaborate", "manage"], "allowed_nodes": [node],
                "with_participant": true,
            }),
            Some(&format!("principal:{name}")),
        )
        .await?;
    let owner = required_string(&principal, "principal_id")?.to_owned();
    let token: Value = hub
        .admin
        .post_json(
            &format!("/v1/principals/{owner}/tokens"),
            &json!({
                "label": "feature test",
                "scopes": ["read", "collaborate", "manage"],
                "allowed_nodes": [node],
                "expires_at_ms": cooplet_node::now_ms()? + 600_000,
            }),
            Some(&format!("credential:{name}")),
        )
        .await?;
    Ok((owner, hub.client(required_string(&token, "token")?)?))
}

async fn local_question(node: &CoopletClient, run: &RunId) -> Test<MessageId> {
    let sender = run.system_participant();
    let operator = node
        .whoami()
        .await?
        .participant_id
        .ok_or("Missing Node operator")?;
    timeout(WAIT, async {
        loop {
            let messages: Value = node.get_json("/v1/messages", &[]).await?;
            if let Some(items) = messages["items"].as_array()
                && let Some(question) = items.iter().find(|item| {
                    item["sender_id"] == sender.as_str() && item["question"]["mode"] == "single"
                })
            {
                assert_eq!(question["recipient_id"], operator.as_str());
                assert!(required_string(&question["question"], "prompt")?.contains(BETA_FINDING));
                return Ok(MessageId::parse(required_string(question, "message_id")?)?);
            }
            let status: Value = node
                .get_json(&format!("/v1/workflows/runs/{run}"), &[])
                .await?;
            if status["state"] != "running" {
                return Err(
                    format!("The local workflow never asked its question: {status}").into(),
                );
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

fn required_string<'a>(value: &'a Value, field: &str) -> Test<&'a str> {
    value[field]
        .as_str()
        .ok_or_else(|| format!("Missing {field} in {value}").into())
}
