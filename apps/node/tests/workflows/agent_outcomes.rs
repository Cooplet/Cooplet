use rusqlite::OptionalExtension;

use super::*;

const RUN_ONCE: &str = r#"
import { defineWorkflow } from "@cooplet/workflow";

defineWorkflow({
  run: (ctx) => ctx.step("turn", (step) =>
    step.agents.runOnce({ client_kind: "codex", prompt: "Return the fixture output" })),
});
"#;

const EXISTING_AGENT: &str = r#"
import { defineWorkflow } from "@cooplet/workflow";

defineWorkflow({
  async run(ctx) {
    const agent = await ctx.step("spawn", (step) => step.agents.spawn({ client_kind: "codex" }));
    return ctx.step("turn", (step) => step.agents.run(agent.participant_id, "Return the fixture output", {
      delivery_mode: "MODE",
      timeout_ms: 10_000,
    }));
  },
});
"#;

#[tokio::test]
async fn workflow_queued_native_busy_preserves_the_original_intake_and_deadline() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (_daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow-native-busy",
        &EXISTING_AGENT.replace("MODE", "queue_until_idle"),
    )
    .await?;
    let id = start_run(&fixture).await?;
    marker(&fixture, "native-busy").await?;
    let (operation, queue_id, deadline) = timeout(WAIT, async {
        loop {
            let receipt = database(&fixture)?.query_row(
                "SELECT o.operation_id, q.queue_id, q.deadline_at_ms
                 FROM operations o JOIN messages m ON m.operation_id = o.operation_id
                 JOIN intake_queue q ON q.message_id = m.message_id
                 WHERE o.actor_id = ?1 AND o.kind = 'workflow.agent.run'
                   AND o.state = 'in_progress' AND q.state = 'queued' AND q.dispatched_at_ms IS NULL",
                [id.as_str()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)),
            ).optional()?;
            if let Some(receipt) = receipt {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(receipt);
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await??;
    assert_eq!(
        fixture
            .records()?
            .iter()
            .filter(|row| row["method"] == "turn/start")
            .count(),
        1
    );
    fs::write(fixture.root.join("work/release-native-busy"), b"go")?;
    let completed = status_until(&client, &id, "completed").await?;
    assert_eq!(completed["result"]["text"], "Hello");
    let delivered: (i64, i64, String) = database(&fixture)?.query_row(
        "SELECT q.queue_id, q.deadline_at_ms, q.state
         FROM intake_queue q JOIN messages m ON m.message_id = q.message_id WHERE m.operation_id = ?1",
        [&operation],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    assert_eq!(delivered, (queue_id, deadline, "delivered".into()));
    assert_eq!(
        fixture
            .records()?
            .iter()
            .filter(|row| row["method"] == "turn/start")
            .count(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn workflow_keeps_a_timely_native_result_while_the_journal_is_locked() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let workflow = EXISTING_AGENT
        .replace("MODE", "direct_now")
        .replace("10_000", "4_000");
    let (_daemon, client) =
        start_fixture(&fixture, &runtime, "workflow-held-result", &workflow).await?;
    let id = start_run(&fixture).await?;
    marker(&fixture, "native-result-pending").await?;

    let writer = Connection::open_with_flags(
        fixture.state.join("node.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    writer.busy_timeout(Duration::from_secs(5))?;
    writer.execute_batch("BEGIN IMMEDIATE")?;
    fs::write(fixture.root.join("work/release-native-result"), b"go")?;
    sleep(Duration::from_secs(6)).await;
    writer.execute_batch("ROLLBACK")?;
    let completed = status_until(&client, &id, "completed").await?;
    assert_eq!(completed["result"]["text"], "Hello");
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
#[tokio::test]
async fn workflow_crash_preserves_an_ephemeral_agents_accepted_output() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    for workflow in [
        EXISTING_AGENT.replace("MODE", "direct_now"),
        RUN_ONCE.to_owned(),
    ] {
        let fixture = Fixture::new()?;
        let (_daemon, client) =
            start_fixture(&fixture, &runtime, "workflow-crash-held-result", &workflow).await?;
        let id = start_run(&fixture).await?;
        marker(&fixture, "native-result-pending").await?;
        let worker = worker_group(&fixture, &id)?;
        let agent: u32 = database(&fixture)?.query_row(
            "SELECT runtime_pid FROM participants WHERE ephemeral_for_run_id = ?1",
            [id.as_str()],
            |row| row.get(0),
        )?;
        let writer = Connection::open_with_flags(
            fixture.state.join("node.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        writer.busy_timeout(Duration::from_secs(5))?;
        writer.execute_batch("BEGIN IMMEDIATE")?;
        fs::write(fixture.root.join("work/release-native-result"), b"go")?;
        marker(&fixture, "terminal-received").await?;
        signal(&worker.to_string(), "KILL")?;
        // Cleanup stops the physical agent even while its receipt cannot be saved.
        timeout(WAIT, async {
            while process_alive(agent) {
                sleep(Duration::from_millis(15)).await;
            }
        })
        .await?;
        writer.execute_batch("ROLLBACK")?;
        status_until(&client, &id, "interrupted").await?;
        workflow_cli(&fixture, ["resume", id.as_str()], None).await?;
        let completed = status_until(&client, &id, "completed").await?;
        assert_eq!(completed["result"]["text"], "Hello");
        assert_eq!(
            fixture
                .records()?
                .iter()
                .filter(|row| row["method"] == "turn/start")
                .count(),
            1
        );
    }
    Ok(())
}

#[tokio::test]
async fn workflow_direct_native_busy_is_a_known_failure() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (_daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow-held-busy",
        &EXISTING_AGENT.replace("MODE", "direct_now"),
    )
    .await?;
    let id = start_run(&fixture).await?;
    marker(&fixture, "refusal-ready").await?;
    let writer = Connection::open_with_flags(
        fixture.state.join("node.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    writer.busy_timeout(Duration::from_secs(5))?;
    writer.execute_batch("BEGIN IMMEDIATE")?;
    fs::write(fixture.root.join("work/release-refusal"), b"go")?;
    sleep(Duration::from_secs(6)).await;
    writer.execute_batch("ROLLBACK")?;
    let failed = status_until(&client, &id, "failed").await?;
    assert_eq!(failed["error"]["code"], "participant_busy");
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

#[tokio::test]
async fn workflow_native_result_budget_preserves_large_success_and_terminal_size_errors() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    for (mode, expected_size) in [
        ("workflow-native-96-kib", Some(96 * 1024)),
        ("workflow-native-under-limit", Some(1_200_000)),
        ("workflow-native-over-limit", None),
        ("workflow-native-escaped-over-limit", None),
    ] {
        let fixture = Fixture::new()?;
        let (_daemon, client) = start_fixture(&fixture, &runtime, mode, RUN_ONCE).await?;
        let id = start_run(&fixture).await?;
        if let Some(length) = expected_size {
            let status = status_until(&client, &id, "completed").await?;
            assert_eq!(
                status["result"]["text"].as_str().map(str::len),
                Some(length)
            );
        } else {
            status_until(&client, &id, "failed").await?;
            let (state, error): (String, String) = database(&fixture)?.query_row(
                "SELECT state, error_json FROM operations WHERE actor_id = ?1 AND kind = 'workflow.agent.run_once'",
                [id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(state, "failed");
            let problem: Value = serde_json::from_str(&error)?;
            assert_eq!(problem["extensions"]["reason"], "result_too_large");
        }
        assert_eq!(child_counts(&fixture, &id)?, (1, 1));
        assert_eq!(
            fixture
                .records()?
                .iter()
                .filter(|row| row["method"] == "turn/start")
                .count(),
            1
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn workflow_run_once_cleanup_write_error_interrupts_and_preserves_candidate() -> Test {
    let Some(runtime) = required_runtime().await? else {
        return Ok(());
    };
    let fixture = Fixture::new()?;
    let (_daemon, client) = start_fixture(
        &fixture,
        &runtime,
        "workflow-native-cleanup-fault",
        RUN_ONCE,
    )
    .await?;
    let id = start_run(&fixture).await?;
    marker(&fixture, "native-result-pending").await?;
    let worker: u32 = database(&fixture)?.query_row(
        "SELECT runner_pid FROM workflow_runs WHERE run_id = ?1",
        [id.as_str()],
        |row| row.get(0),
    )?;
    let participant: String = database(&fixture)?.query_row(
        "SELECT resource_id FROM operations WHERE actor_id = ?1 AND kind = 'workflow.agent.run_once'",
        [id.as_str()],
        |row| row.get(0),
    )?;
    let writer = Connection::open_with_flags(
        fixture.state.join("node.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    writer.busy_timeout(Duration::from_secs(1))?;
    writer.execute_batch(
        "CREATE TRIGGER test_cleanup_failure BEFORE UPDATE ON participants
         WHEN new.state = 'stopped' AND old.ephemeral_for_run_id IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'fixture cleanup write failure'); END;",
    )?;
    fs::write(fixture.root.join("work/release-native-result"), b"go")?;

    let path = format!("/v1/workflows/runs/{id}");
    let interrupted = timeout(WAIT, async {
        loop {
            let run: Value = client.get_json(&path, &[]).await?;
            if run["state"] == "interrupted"
                && run["cleanup_unverified"] == true
                && !process_alive(worker)
            {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    // Release the injected fault and clean the managed group even if the
    // regression did not produce the expected interrupted state.
    writer.execute_batch("DROP TRIGGER test_cleanup_failure;")?;
    let stopped: Value = client
        .post_json(
            &format!("/v1/agents/{participant}/stop"),
            &json!({}),
            Some("cleanup-test-agent"),
        )
        .await?;
    assert_eq!(stopped["state"], "stopped");
    interrupted??;
    let (state, candidate): (String, String) = database(&fixture)?.query_row(
        "SELECT state, result_json FROM operations WHERE actor_id = ?1 AND kind = 'workflow.agent.run_once'",
        [id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(state, "in_progress");
    assert_eq!(serde_json::from_str::<Value>(&candidate)?["text"], "Hello");
    let steps: i64 = database(&fixture)?.query_row(
        "SELECT COUNT(*) FROM workflow_steps WHERE run_id = ?1",
        [id.as_str()],
        |row| row.get(0),
    )?;
    assert_eq!(steps, 0);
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
