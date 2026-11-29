use cooplet_platform::PrivateFs;
use cooplet_protocol::NodeId;
use rusqlite::{Connection, params};
use serde_json::Value;

use super::*;
use crate::{
    config::{NodeConfig, OpenNode},
    storage::{MIGRATIONS, recover},
};

type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn registered_run(
    conn: &Connection,
    auth: &Auth,
    run_id: &RunId,
    credential: &WorkflowCredential,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO workflow_runs(run_id, workflow_name, entry_path, workspace_dir,
             initiator_actor_id, state, runner_pid, runner_pgid, runner_start_token,
             started_at_ms, updated_at_ms, expires_at_ms)
         VALUES (?1,'sample','/example/main.ts','/example','operator','running',
                 7,7,'fixture',0,0,1000)",
        [run_id.as_str()],
    )?;
    auth.insert_workflow_credential(conn, credential, run_id, 1)
}

#[test]
fn expiring_an_effect_keeps_the_attempt_and_its_other_effects_open() -> TestResult {
    let attempt = Attempt::new(RunId::generate()?, &WorkflowCredential::new()?);
    let first = attempt.effect_admission();
    let second = attempt.effect_admission();
    first.expire();
    assert!(first.is_expired());
    assert!(!second.is_expired());
    assert!(!attempt.admission.is_expired());
    assert!(!*attempt.closing.borrow());
    attempt.close();
    assert!(second.is_expired());
    assert!(attempt.effect_admission().is_expired());
    Ok(())
}

#[test]
fn an_unknown_effect_closes_only_its_attempt_even_when_the_writer_rolls_back() -> TestResult {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(MIGRATIONS[0].sql)?;
    let auth = Auth::new([1; 32], NodeId::generate()?);
    let run_id = RunId::generate()?;
    let credential = WorkflowCredential::new()?;
    registered_run(&conn, &auth, &run_id, &credential)?;
    let attempt = Arc::new(Attempt::new(run_id.clone(), &credential));
    let fence = WorkflowAttemptFence(attempt.clone());
    let stale = WorkflowAttemptFence(Arc::new(Attempt::new(run_id, &WorkflowCredential::new()?)));

    let tx = conn.transaction()?;
    assert!(interrupt_in_tx(&tx, &attempt.access, 2, Some(&stale)).is_err());
    assert!(!attempt.admission.is_expired());
    assert!(!stale.0.admission.is_expired());
    assert!(!*attempt.closing.borrow());
    attempt.access.require_active(&tx, 2)?;

    interrupt_in_tx(&tx, &attempt.access, 3, Some(&fence))?;
    assert!(attempt.admission.is_expired());
    assert!(*attempt.closing.borrow());
    assert_eq!(*attempt.stop.borrow(), Some(StopRequest::Interrupt));
    tx.rollback()?;
    attempt.access.require_active(&conn, 4)?;
    assert_eq!(*attempt.stop.borrow(), Some(StopRequest::Interrupt));
    assert!(!stale.0.admission.is_expired());
    Ok(())
}

#[test]
fn cancel_fences_the_worker_before_commit_but_only_a_durable_intent_can_cancel() -> TestResult {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(MIGRATIONS[0].sql)?;
    let auth = Auth::new([1; 32], NodeId::generate()?);
    let run_id = RunId::generate()?;
    let credential = WorkflowCredential::new()?;
    registered_run(&conn, &auth, &run_id, &credential)?;
    let attempt = Arc::new(Attempt::new(run_id.clone(), &credential));
    let fence = WorkflowAttemptFence(attempt.clone());
    let operation = crate::operations::Operation {
        id: cooplet_protocol::OperationId::generate()?,
        actor_id: "operator".into(),
        key: "cancel-fixture".into(),
        kind: store::CANCEL_KIND,
        hash: "fixture".into(),
        bridge_origin: None,
    };

    let tx = conn.transaction()?;
    assert!(store::begin_cancel(&tx, &operation, 2, &run_id, None, Some(&fence)).is_ok());
    assert!(attempt.admission.is_expired());
    assert_eq!(*attempt.stop.borrow(), Some(StopRequest::Interrupt));
    let intent: String = tx.query_row(
        "SELECT error_json FROM workflow_runs WHERE run_id = ?1",
        [run_id.as_str()],
        |row| row.get(0),
    )?;
    assert!(store::cancellation_requested(Some(&intent)));
    tx.rollback()?;
    assert!(operation.lookup(&conn)?.is_none());
    attempt.access.require_active(&conn, 4)?;
    assert_eq!(*attempt.stop.borrow(), Some(StopRequest::Interrupt));
    Ok(())
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn worker_admission_requires_its_persisted_process_identity() -> TestResult {
    let root = Scratch(PrivateFs::ensure_private_dir(
        &std::env::temp_dir().join(NodeId::generate()?.as_str()),
    )?);
    let node = OpenNode::start(NodeConfig::new(root.0.join("state"), root.0.clone())).await?;
    let auth = node.auth.clone();
    let run = RunId::generate()?;
    let credential = WorkflowCredential::new()?;
    let attempt = Attempt::new(run.clone(), &credential);
    node.engine
        .db()
        .write(move |tx| -> store::WriteResult<()> {
            registered_run(tx, &auth, &run, &credential)?;
            tx.execute(
                "UPDATE workflow_runs SET runner_pid = NULL, runner_pgid = NULL,
                     runner_start_token = NULL WHERE run_id = ?1",
                [run.as_str()],
            )?;
            store::reserve_workflow_address(tx, &run, 1)?;
            Ok(WriteOutcome::new(()))
        })
        .await?;
    for (end, released) in [("ROLLBACK", false), ("COMMIT", true)] {
        let access = attempt.access.clone();
        let result = node
            .engine
            .db()
            .write(move |tx| -> store::WriteResult<()> {
                let identity = cooplet_platform::ProcessIdentity {
                    pid: 42,
                    pgid: 42,
                    start_token: "worker-fixture".into(),
                };
                let admission = store::publish_identity(tx, 2, &access, &identity)?;
                // Force the actor's following COMMIT to fail after a known outcome.
                tx.execute_batch(end)?;
                Ok(admission)
            })
            .await;
        assert_eq!(result.is_ok(), released, "{result:?}");
    }
    node.engine.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn verified_restart_cleanup_preserves_the_timeout_verdict() -> TestResult {
    let root = Scratch(PrivateFs::ensure_private_dir(
        &std::env::temp_dir().join(NodeId::generate()?.as_str()),
    )?);
    let node = OpenNode::start(NodeConfig::new(root.0.join("state"), root.0.clone())).await?;
    let auth = node.auth.clone();
    let run_id = RunId::generate()?;
    let credential = WorkflowCredential::new()?;
    let attempt = Attempt::new(run_id.clone(), &credential);
    let book = OperationBook::new(node.engine.db().clone(), node.engine.reads().clone());
    book.finalize(move |tx| {
        registered_run(tx, &auth, &attempt.access.run_id, &credential)?;
        store::begin_worker_cleanup(tx, &attempt.access, 2, true)?;
        store::finalize_attempt(
            tx,
            3,
            &attempt.access,
            &WorkerExit::TimedOut,
            &store::CleanupProof {
                worker_gone: true,
                agents_gone: true,
                token_removed: false,
            },
        )
    })
    .await?;
    let read_run = run_id.clone();
    let blocked = node
        .engine
        .reads()
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT error_json FROM workflow_runs WHERE run_id = ?1
             AND state = 'interrupted' AND finished_at_ms IS NULL",
                [read_run.as_str()],
                |row| row.get::<_, String>(0),
            )?)
        })
        .await?;
    assert!(timeout_requested(Some(&blocked)));
    assert!(worker_cleanup_confirmed(Some(&blocked)));
    recover(&node.engine, 4, &node.state_dir).await?;
    let (state, error, event) = node
        .engine
        .reads()
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT r.state, r.error_json, e.payload_json FROM workflow_runs r
             JOIN events e ON e.aggregate_id = r.run_id AND e.kind = 'workflow.run_finished'
             WHERE r.run_id = ?1 AND r.finished_at_ms = ?2",
                params![run_id.as_str(), 4],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )?)
        })
        .await?;
    let error: Value = serde_json::from_str(&error)?;
    let event: Value = serde_json::from_str(&event)?;
    assert_eq!(state, "failed");
    assert_eq!(error["code"], "timeout");
    assert_eq!(event["state"], "failed");
    assert_eq!(event["error"], error);
    assert!(require_resumable(&state, Some(4)).is_err());
    node.engine.shutdown().await?;
    Ok(())
}
