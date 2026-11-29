use std::{ffi::OsStr, os::unix::fs::symlink};

use cooplet_client::{BearerToken, ClientConfig, Destination};
use cooplet_node::storage::{MIGRATIONS, NodeGcHooks};
use cooplet_protocol::{ErrorCode, RunId};
use cooplet_storage::{BlobStoreConfig, StorageConfig, StorageEngine};
use rusqlite::{Connection, OpenFlags};

use super::*;

#[path = "agent_outcomes.rs"]
mod agent_outcomes;
#[path = "feature_delivery.rs"]
mod feature_delivery;
pub(super) use feature_delivery::feature_turn;

const FIXTURE_NAME: &str = "runner-check";

async fn required_runtime() -> Test<Option<PathBuf>> {
    let Some(path) = env::var_os("COOPLET_WORKFLOW_TEST_NODE") else {
        eprintln!("Set COOPLET_WORKFLOW_TEST_NODE to run the external workflow tests");
        return Ok(None);
    };
    let path = fs::canonicalize(path)?;
    let output = tokio::process::Command::new(&path)
        .arg("--version")
        .output()
        .await?;
    assert!(
        output.status.success(),
        "The supplied Node binary could not run"
    );
    assert!(output.stdout.starts_with(b"v"), "Expected a Node.js binary");
    Ok(Some(path))
}

async fn start_fixture(
    fixture: &Fixture,
    runtime: &Path,
    mode: &str,
    source: &str,
) -> Test<(Daemon, CoopletClient)> {
    let workspace = fixture.root.join("work");
    let workflow = workspace.join(".cooplet/workflows").join(FIXTURE_NAME);
    fs::create_dir_all(&workflow)?;
    fs::write(workflow.join("main.ts"), source)?;
    // Exercise the generated ESM boundary in a CommonJS workspace with no modules.
    fs::write(workspace.join("package.json"), br#"{"type":"commonjs"}"#)?;
    workflow_cli(fixture, ["init", "--workspace-dir"], Some(&workspace)).await?;
    assert!(!workspace.join("node_modules").exists());

    start_runtime(fixture, runtime, mode).await
}

async fn start_runtime(
    fixture: &Fixture,
    runtime: &Path,
    mode: &str,
) -> Test<(Daemon, CoopletClient)> {
    let bin = fixture.root.join("runtime");
    fs::create_dir_all(&bin)?;
    let link = bin.join("node");
    if !link.try_exists()? {
        symlink(runtime, link)?;
    }
    let mut dirs = vec![bin];
    dirs.extend(env::split_paths(&env::var_os("PATH").unwrap_or_default()));
    let mut command = fixture.command(mode)?;
    command.env("PATH", env::join_paths(dirs)?);
    fixture.start_with(command).await
}

async fn workflow_cli<I, S>(fixture: &Fixture, args: I, last_path: Option<&Path>) -> Test<Value>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = tokio::process::Command::from(fixture.command("workflow")?);
    command.arg("workflow").args(args);
    if let Some(path) = last_path {
        command.arg(path);
    }
    let output = timeout(WAIT, command.kill_on_drop(true).output()).await??;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}

async fn start_run(fixture: &Fixture) -> Test<RunId> {
    let started = workflow_cli(
        fixture,
        [
            "run",
            FIXTURE_NAME,
            "--operation-key",
            "fixture-workflow-start",
            "--workspace-dir",
        ],
        Some(&fixture.root.join("work")),
    )
    .await?;
    assert_eq!(started["state"], "running");
    Ok(serde_json::from_value(started["run_id"].clone())?)
}

async fn marker(fixture: &Fixture, name: &str) -> Test<String> {
    let path = fixture.root.join("work").join(name);
    timeout(WAIT, async {
        loop {
            match fs::read_to_string(&path) {
                Ok(text) if !text.is_empty() => return Ok(text),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

async fn status_until(client: &CoopletClient, id: &RunId, expected: &str) -> Test<Value> {
    status_until_cleanup(client, id, expected, false).await
}

async fn status_until_cleanup(
    client: &CoopletClient,
    id: &RunId,
    expected: &str,
    cleanup_unverified: bool,
) -> Test<Value> {
    let path = format!("/v1/workflows/runs/{id}");
    timeout(WAIT, async {
        loop {
            let status: Value = client.get_json(&path, &[]).await?;
            if status["state"] == expected && status["cleanup_unverified"] == cleanup_unverified {
                return Ok(status);
            }
            if let Some(state) = status["state"].as_str()
                && matches!(state, "completed" | "failed" | "cancelled")
            {
                return Err(io::Error::other(format!("unexpected terminal state {status}")).into());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

async fn age_workflow(fixture: &Fixture, run_id: &RunId, days: i64) -> Test<(u64, u64, u64)> {
    let hooks = std::sync::Arc::new(NodeGcHooks::default());
    hooks.mark_ready();
    let engine = StorageEngine::open_existing_managed_checked(
        StorageConfig::new(fixture.state.join("node.sqlite3")),
        MIGRATIONS,
        hooks,
        Some(BlobStoreConfig::new(fixture.state.join("blobs"))),
        |_| Ok(()),
    )
    .await?;
    engine
        .gc_once(cooplet_node::now_ms()? + days * 86_400_000)
        .await?;
    let run_id = run_id.clone();
    let counts = engine
        .reads()
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT (SELECT count(*) FROM workflow_runs WHERE run_id = ?1),
                        (SELECT count(*) FROM workflow_steps WHERE run_id = ?1),
                        (SELECT count(*) FROM operations WHERE actor_id = ?1)",
                [run_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?)
        })
        .await?;
    engine.shutdown().await?;
    Ok(counts)
}

async fn stop_daemon(daemon: &mut Daemon) -> Test {
    signal(&daemon.0.id().to_string(), "TERM")?;
    let exit = timeout(Duration::from_secs(6), async {
        loop {
            if let Some(exit) = daemon.0.try_wait()? {
                return Ok::<_, io::Error>(exit);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert!(exit.success(), "Node shutdown exited with {exit}");
    Ok(())
}

fn database(fixture: &Fixture) -> Test<Connection> {
    let conn = Connection::open_with_flags(
        fixture.state.join("node.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    conn.busy_timeout(Duration::from_secs(1))?;
    Ok(conn)
}

fn worker_group(fixture: &Fixture, id: &RunId) -> Test<u32> {
    Ok(database(fixture)?.query_row(
        "SELECT runner_pgid FROM workflow_runs WHERE run_id = ?1",
        [id.as_str()],
        |row| row.get(0),
    )?)
}

fn signal(target: &str, sig: &str) -> Test {
    let status = Command::new("/bin/sh")
        .args(["-c", "kill -s \"$1\" -- \"$2\"", "kill", sig, target])
        .status()?;
    if !status.success() {
        return Err(
            io::Error::other(format!("could not send {sig} to fixture process {target}")).into(),
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn process_alive(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|stat| {
            stat.rsplit_once(") ")
                .map(|(_, rest)| rest.starts_with('Z'))
        })
        .is_some_and(|zombie| !zombie)
}

fn scoped_client(fixture: &Fixture, token_path: &str) -> Test<CoopletClient> {
    assert_eq!(
        fs::metadata(token_path)?.permissions().mode() & 0o777,
        0o600
    );
    let credential = Credential::read(&operator_path(&fixture.state))?;
    Ok(CoopletClient::new(ClientConfig::new(
        credential.endpoint().parse()?,
        Destination::LocalNode,
        Some(BearerToken::new(&fs::read_to_string(token_path)?)?),
    ))?)
}

fn child_counts(fixture: &Fixture, id: &RunId) -> Test<(i64, i64)> {
    Ok(database(fixture)?.query_row(
        "SELECT count(*), count(*) FILTER (WHERE state = 'stopped' AND runtime_pid IS NULL)
         FROM participants WHERE ephemeral_for_run_id = ?1",
        [id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

#[tokio::test]
async fn workflow_resume_replays_checkpoints_and_the_turn_receipt() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (mut daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow",
        include_str!("crash-resume.ts"),
    )
    .await?;
    let id = start_run(&fixture).await?;
    let before = marker(&fixture, "before-effect").await?;
    let old_client = scoped_client(&fixture, &before)?;
    let status_path = format!("/v1/workflows/runs/{id}");
    let status: Value = old_client.get_json(&status_path, &[]).await?;
    assert_eq!(status["state"], "running");
    assert!(
        old_client
            .get_json::<Value>("/v1/events", &[])
            .await
            .is_err()
    );
    let another = RunId::generate()?;
    assert!(
        old_client
            .get_json::<Value>(&format!("/v1/workflows/runs/{another}"), &[])
            .await
            .is_err()
    );
    let seed_steps: Value = client
        .get_json(&format!("{status_path}/steps"), &[])
        .await?;
    assert_eq!(seed_steps["items"].as_array().map(Vec::len), Some(2));
    assert_eq!(seed_steps["items"][1]["result_json"], Value::Null);
    assert!(seed_steps["items"][1].get("result_json").is_some());
    signal(&format!("-{}", worker_group(&fixture, &id)?), "KILL")?;
    status_until(&client, &id, "interrupted").await?;
    assert!(!Path::new(&before).exists());
    assert!(
        old_client
            .get_json::<Value>(&status_path, &[])
            .await
            .is_err()
    );

    let workspace = fixture.root.join("work");
    fs::write(workspace.join("allow-effect"), b"")?;
    let resumed = workflow_cli(
        &fixture,
        ["resume", id.as_str(), "--operation-key", "fixture-resume-1"],
        None,
    )
    .await?;
    assert_eq!(resumed["run_id"], id.as_str());
    let after: Value = serde_json::from_str(&marker(&fixture, "after-effect").await?)?;
    let after_token = after["tokenFile"]
        .as_str()
        .ok_or("Worker did not record its new token path")?;
    assert_ne!(after_token, before);
    assert_eq!(after["outcome"]["structured"]["answer"], 42);
    assert_eq!(
        after["outcome"]["structured"]["payload"]
            .as_str()
            .map(str::len),
        Some(300 * 1024)
    );
    assert_eq!(child_counts(&fixture, &id)?, (1, 1));
    let (op_id, op_state, result, checkpoints): (String, String, String, i64) = database(&fixture)?
        .query_row(
            "SELECT operation_id, state, result_json,
                (SELECT count(*) FROM workflow_steps WHERE run_id = ?1 AND step_key = 'agent:turn')
         FROM operations WHERE actor_id = ?1",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    assert_eq!(op_state, "succeeded");
    assert!(
        serde_json::from_str::<Value>(&result)? == after["outcome"],
        "Durable result changed"
    );
    assert_eq!(checkpoints, 0);
    let second_client = scoped_client(&fixture, after_token)?;
    // Make unlink fail independently of the test runner's operating-system user.
    fs::remove_file(after_token)?;
    fs::create_dir(after_token)?;
    signal(&format!("-{}", worker_group(&fixture, &id)?), "KILL")?;
    status_until_cleanup(&client, &id, "interrupted", true).await?;
    assert_eq!(start_run(&fixture).await?, id);
    let blocked = client
        .post_json::<_, Value>(
            &format!("{status_path}/resume"),
            &json!({}),
            Some("fixture-blocked-resume"),
        )
        .await;
    assert!(matches!(
        blocked,
        Err(ClientError::Problem(problem)) if problem.code == ErrorCode::DeliveryUnknown
            && problem.extensions.get("reason") == Some(&json!("cleanup_unverified"))
    ));
    stop_daemon(&mut daemon).await?;
    assert_eq!(age_workflow(&fixture, &id, 40).await?, (1, 2, 1));
    fs::remove_dir(after_token)?;

    let (mut daemon, client) = start_runtime(&fixture, &runtime, "workflow").await?;
    status_until(&client, &id, "interrupted").await?;
    assert_eq!(start_run(&fixture).await?, id);
    assert!(
        second_client
            .get_json::<Value>(&status_path, &[])
            .await
            .is_err()
    );
    let saved: Value = client
        .get_json(&format!("{status_path}/operations/{op_id}"), &[])
        .await?;
    assert_eq!(saved["state"], "succeeded");
    assert!(
        saved["result"] == after["outcome"],
        "GC discarded the durable result"
    );

    fs::write(workspace.join("allow-checkpoint"), b"")?;
    let resumed = workflow_cli(
        &fixture,
        ["resume", id.as_str(), "--operation-key", "fixture-resume-2"],
        None,
    )
    .await?;
    assert_eq!(resumed["run_id"], id.as_str());
    let status = status_until(&client, &id, "completed").await?;
    assert_eq!(
        status["result"]["first"],
        json!({
            "seed": 21, "precise": 1.8972629168558235e-25,
            "labels": {"zeta": "first", "alpha": "second"}
        })
    );
    assert_eq!(status["result"]["second"], Value::Null);
    assert!(
        status["result"]["result"] == after["outcome"],
        "Replay returned a different turn result"
    );
    assert_eq!(fs::read_to_string(workspace.join("seed-a.count"))?, "a");
    assert_eq!(fs::read_to_string(workspace.join("seed-b.count"))?, "b");
    let records = fixture.records()?;
    assert_eq!(
        records
            .iter()
            .filter(|row| row["method"] == "thread/start")
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|row| row["method"] == "turn/start")
            .count(),
        1
    );
    assert_eq!(child_counts(&fixture, &id)?, (1, 1));
    stop_daemon(&mut daemon).await?;
    assert_eq!(age_workflow(&fixture, &id, 31).await?, (0, 0, 0));
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn workflow_cancel_and_daemon_stop_reap_workers_and_agents() -> Test {
    use std::time::Instant;
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    for (with_sigterm, mode, reject_stopping) in [
        (false, "workflow-hold", false),
        (true, "workflow-hold", false),
        (false, "workflow-hold-open", false),
        (false, "workflow-hold", true),
    ] {
        let fixture = Fixture::new()?;
        let (mut daemon, client) =
            start_fixture(&fixture, &runtime, mode, include_str!("cancel.ts")).await?;
        let id = start_run(&fixture).await?;
        let worker_info: Value = serde_json::from_str(&marker(&fixture, "active-worker").await?)?;
        let child = u32::try_from(
            worker_info["child"]
                .as_u64()
                .ok_or("Missing descendant PID")?,
        )?;
        let token = worker_info["tokenFile"]
            .as_str()
            .ok_or("Missing workflow token path")?;
        let worker = worker_group(&fixture, &id)?;
        let agent = if mode == "workflow-hold-open" {
            marker(&fixture, "opening-agent").await?.parse()?
        } else {
            native_turn_pid(&fixture).await?
        };
        assert!([worker, child, agent].into_iter().all(process_alive));
        assert!(Path::new(token).is_file());
        if reject_stopping {
            let writer = Connection::open_with_flags(
                fixture.state.join("node.sqlite3"),
                OpenFlags::SQLITE_OPEN_READ_WRITE,
            )?;
            writer.busy_timeout(Duration::from_secs(1))?;
            writer.execute_batch(
                "CREATE TRIGGER deny_stopping BEFORE UPDATE OF state ON participants
                 WHEN NEW.kind = 'agent' AND NEW.state = 'stopping'
                 BEGIN SELECT RAISE(ABORT, 'fixture stopping write rejected'); END;",
            )?;
        }
        if with_sigterm {
            let begin = Instant::now();
            stop_daemon(&mut daemon).await?;
            assert!(begin.elapsed() <= Duration::from_secs(6));
            let phase: String = database(&fixture)?.query_row(
                "SELECT state FROM workflow_runs WHERE run_id = ?1 AND finished_at_ms IS NOT NULL",
                [id.as_str()],
                |row| row.get(0),
            )?;
            assert_eq!(phase, "interrupted");
        } else {
            let cancelled = workflow_cli(
                &fixture,
                ["cancel", id.as_str(), "--operation-key", "fixture-cancel"],
                None,
            )
            .await?;
            assert_eq!(cancelled["state"], "cancelled");
            status_until(&client, &id, "cancelled").await?;
        }
        assert!(
            [worker, child, agent]
                .into_iter()
                .all(|pid| !process_alive(pid))
        );
        assert_eq!(child_counts(&fixture, &id)?, (1, 1));
        let valid_agent_tokens: i64 = database(&fixture)?.query_row(
            "SELECT count(*) FROM participant_credentials c JOIN participants p USING(participant_id)
             WHERE p.ephemeral_for_run_id = ?1 AND c.revoked_at_ms IS NULL",
            [id.as_str()], |row| row.get(0),
        )?;
        assert_eq!(valid_agent_tokens, 0);
        assert!(!Path::new(token).exists());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn workflow_unknown_turn_is_never_dispatched_twice() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (_daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow-hold",
        include_str!("cancel.ts"),
    )
    .await?;
    let id = start_run(&fixture).await?;
    native_turn_pid(&fixture).await?;
    let worker = worker_group(&fixture, &id)?;
    signal(&format!("-{worker}"), "KILL")?;
    status_until(&client, &id, "interrupted").await?;
    let (operation, state): (String, String) = database(&fixture)?.query_row(
        "SELECT operation_id, state FROM operations WHERE actor_id = ?1",
        [id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(state, "unknown");

    let resumed = workflow_cli(
        &fixture,
        [
            "resume",
            id.as_str(),
            "--operation-key",
            "fixture-resume-unknown",
        ],
        None,
    )
    .await?;
    assert_eq!(resumed["run_id"], id.as_str());
    status_until(&client, &id, "interrupted").await?;
    let record: Value = client
        .get_json(
            &format!("/v1/workflows/runs/{id}/operations/{operation}"),
            &[],
        )
        .await?;
    assert_eq!(record["state"], "unknown");
    assert_eq!(record["problem"]["code"], "delivery_unknown");
    let steps: Value = client
        .get_json(&format!("/v1/workflows/runs/{id}/steps"), &[])
        .await?;
    assert_eq!(steps["items"], json!([]));
    assert_eq!(
        fixture
            .records()?
            .iter()
            .filter(|row| row["method"] == "turn/start")
            .count(),
        1
    );
    Ok(())
}

#[cfg(target_os = "linux")]
async fn native_turn_pid(fixture: &Fixture) -> Test<u32> {
    let pid = timeout(WAIT, async {
        loop {
            if let Ok(records) = fixture.records()
                && records.iter().any(|row| row["method"] == "turn/start")
                && let Some(pid) = records.iter().find_map(|row| row["pid"].as_u64())
            {
                break pid;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(u32::try_from(pid)?)
}

#[tokio::test]
async fn workflow_result_budget_and_checkpoint_pagination() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (_daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow",
        include_str!("large-results.ts"),
    )
    .await?;
    let id = start_run(&fixture).await?;
    let status = status_until(&client, &id, "completed").await?;
    let result = status["result"]["result"]
        .as_str()
        .ok_or("Missing large result")?;
    assert_eq!(result.len(), 2_400_000);
    assert_eq!(status["result"]["oversizedRejected"], true);

    let steps = format!("/v1/workflows/runs/{id}/steps");
    let first: Value = client.get_json(&steps, &[]).await?;
    assert_eq!(first["next_after"], "large-a");
    assert_eq!(first["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(first["items"][0]["result_json"].as_str(), Some(result));
    let second: Value = client
        .get_json(&steps, &[("after", "large-a".into())])
        .await?;
    assert!(second.get("next_after").is_none());
    assert_eq!(second["items"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        second["items"][0]["result_json"]["text"].as_str(),
        Some(result)
    );
    assert_eq!(second["items"][1]["step_key"], "oversized");
    assert_eq!(second["items"][1]["status"], "failed");

    let events: Value = client
        .get_json("/v1/events", &[("kinds", "workflow.run_finished".into())])
        .await?;
    assert_eq!(events["items"].as_array().map(Vec::len), Some(1));
    let event = &events["items"][0];
    assert_eq!(event["aggregate_id"], id.as_str());
    assert_eq!(event["payload"]["state"], "completed");
    assert!(event["payload"].get("result").is_none());
    Ok(())
}

#[tokio::test]
async fn workflow_reopen_preserves_the_agent_and_drains_queued_structured_turns() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (_daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow-queue",
        include_str!("reopen.ts"),
    )
    .await?;
    let id = start_run(&fixture).await?;
    let first: Value = serde_json::from_str(&marker(&fixture, "first-turn").await?)?;
    let participant = first["agent"]["participant_id"]
        .as_str()
        .ok_or("missing agent")?;
    assert_eq!(first["first"]["structured"], json!({"answer":42}));
    let before: (u64, String, String) = database(&fixture)?.query_row(
        "SELECT generation, store_namespace, native_session_id FROM participants WHERE participant_id = ?1",
        [participant],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let first_group = worker_group(&fixture, &id)?;
    signal(&format!("-{first_group}"), "KILL")?;
    status_until(&client, &id, "interrupted").await?;
    assert_eq!(child_counts(&fixture, &id)?, (1, 1));

    fs::write(fixture.root.join("work/allow-second"), b"go")?;
    let resumed = workflow_cli(
        &fixture,
        ["resume", id.as_str(), "--operation-key", "resume-agent"],
        None,
    )
    .await?;
    assert_eq!(resumed["run_id"], id.as_str());
    timeout(WAIT, async {
        loop {
            let queue: (u32, u32) = database(&fixture)?.query_row(
                "SELECT COUNT(*) FILTER (WHERE q.state = 'queued'),
                        COUNT(*) FILTER (WHERE q.state = 'dispatched')
                 FROM intake_queue q WHERE q.participant_id = ?1",
                [participant],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if queue == (1, 1) {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    fs::write(fixture.root.join("release-queued-turn"), b"go")?;
    let status = status_until(&client, &id, "completed").await?;
    let result = &status["result"];
    assert_eq!(result["participant_id"], participant);
    for key in ["first", "second", "third"] {
        assert_eq!(result[key]["structured"], json!({"answer":42}));
    }
    let after: (u64, String, String) = database(&fixture)?.query_row(
        "SELECT generation, store_namespace, native_session_id FROM participants WHERE participant_id = ?1",
        [participant],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(after, (before.0 + 1, before.1, before.2));
    let calls = fixture.records()?;
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == "thread/start")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == "thread/resume")
            .count(),
        1
    );
    let turns: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "turn/start")
        .collect();
    assert_eq!(turns.len(), 3);
    assert!(
        turns
            .iter()
            .all(|turn| turn["params"]["outputSchema"]["type"] == "object")
    );
    let queued: i64 = database(&fixture)?.query_row(
        "SELECT COUNT(*) FROM intake_queue q JOIN messages m ON m.message_id = q.message_id
         JOIN operations o ON o.operation_id = m.operation_id WHERE o.actor_id = ?1
           AND o.kind = 'workflow.agent.run' AND o.state = 'succeeded' AND q.state = 'delivered'",
        [id.as_str()],
        |row| row.get(0),
    )?;
    assert_eq!(queued, 2);
    Ok(())
}
