use std::{sync::Arc, time::Duration};

use cooplet_platform::AdmissionGuard;
use cooplet_protocol::{ErrorCode, OperationId, ParticipantId, ProblemDetails, RunId};
use cooplet_storage::{DbActor, EventNotice, WriteOutcome};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use crate::{
    auth::WorkflowAccess,
    clients::{
        LiveSession, SubmitOutcome, SubmitSlot, SubmitTurnRequest, TurnFinishStatus, TurnInput,
        apply_submit_outcome,
    },
    error::{NodeError, Result},
    now_ms,
    operations::{Operation, OperationBook, serialize_problem},
    storage::json_encoded_len,
    workflows::{
        MAX_RESULT_BYTES,
        lifecycle::{WorkflowService, interrupt_in_tx},
        publish_operation_finished,
    },
};

use super::{RUN, RUN_ONCE, SPAWN};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AgentTurnStatus {
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentTurnResult {
    status: AgentTurnStatus,
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    structured: Option<Value>,
}

pub(crate) struct TurnCompletion<'a> {
    pub participant_id: &'a ParticipantId,
    pub generation: u64,
    pub operation_key: &'a str,
    pub status: TurnFinishStatus,
    pub text: &'a str,
    pub structured: Option<&'a Value>,
}

pub(crate) enum TurnDispatch {
    Settled,
    RetryWhenIdle,
}

pub(crate) struct TurnWork {
    pub(crate) access: WorkflowAccess,
    pub(crate) operation: Operation,
    pub(crate) participant: ParticipantId,
    pub(crate) input: TurnInput,
    pub(crate) output_schema: Option<Value>,
    pub(crate) admission: AdmissionGuard,
    pub(crate) queued: bool,
}

impl TurnWork {
    pub(crate) async fn execute(
        self,
        workflows: &WorkflowService,
        db: &DbActor,
        ops: &OperationBook,
        live: Arc<LiveSession>,
        mut slot: SubmitSlot,
    ) -> Result<TurnDispatch> {
        let mut disconnected = live.workflow_disconnect();
        let mut uncertain = db.subscribe_uncertain_commits();
        let mut completions = ops.subscribe_workflow_completions();
        let deadline = tokio::time::sleep(Duration::from_millis(
            self.admission.remaining_ms().unwrap_or(0),
        ));
        tokio::pin!(deadline);

        let outcome = slot
            .submit(SubmitTurnRequest {
                purpose: crate::clients::TurnPurpose::Workflow,
                operation_key: self.operation.id.to_string(),
                // The direct input includes a Service author; it is not a question or
                // message expecting an agent MCP reply.
                message_id: None,
                input: self.input,
                output_schema: self.output_schema,
                steer: false,
                admission: self.admission.clone(),
            })
            .await;

        let operation = self.operation;
        let op = operation.clone();
        let access = self.access;
        let participant = self.participant;
        let generation = slot.generation();
        let after_seq = slot.submitted_after_seq();
        let lifecycle_access = access.clone();

        // Process any early terminal event before deciding that an ACK loss is
        // unknown: the same slot can contain independently correlated proof.
        if !matches!(outcome, SubmitOutcome::Accepted { .. }) {
            live.drain_terminal_events().await;
        }
        let approval = if matches!(
            outcome,
            SubmitOutcome::AwaitingApproval(_) | SubmitOutcome::Unknown(_)
        ) {
            let saved_outcome = outcome.clone();
            ops.record_proof(move |tx| {
                let mut events = Vec::new();
                let pending = apply_submit_outcome(
                    tx,
                    now_ms().map_err(NodeError::from)?,
                    &participant,
                    generation,
                    after_seq,
                    &saved_outcome,
                    &mut events,
                )?;
                Ok(WriteOutcome::with_events(pending.is_some(), events))
            })
            .await
            .unwrap_or(false)
        } else {
            false
        };
        slot.finish(&outcome, approval).await;

        if self.queued
            && matches!(
                outcome,
                SubmitOutcome::Busy | SubmitOutcome::AwaitingApproval(_)
            )
        {
            // These outcomes prove this submission did not take effect. The
            // queue owner can restore the same item with its original deadline.
            return Ok(TurnDispatch::RetryWhenIdle);
        }
        let problem = match outcome {
            SubmitOutcome::Accepted { .. } => None,
            SubmitOutcome::AwaitingApproval(_) => Some(NodeError::new(
                ErrorCode::AwaitingApproval,
                "The workflow agent is awaiting approval",
            )),
            SubmitOutcome::Unknown(_) => Some(unknown_turn("turn_intake_unconfirmed")),
            SubmitOutcome::Busy => Some(NodeError::new(
                ErrorCode::ParticipantBusy,
                "The agent is busy",
            )),
            SubmitOutcome::Unavailable(_) => Some(unavailable(
                "turn_unavailable",
                "The agent rejected the turn",
            )),
            SubmitOutcome::Expired => Some(unavailable(
                "turn_expired",
                "The turn expired before admission",
            )),
        };
        if let Some(problem) = problem {
            settle_problem(ops, workflows, &lifecycle_access, op, problem).await?;
            return Ok(TurnDispatch::Settled);
        }

        let outcome = loop {
            if ops.workflow_turn_is_settled(&operation.id).await? {
                return Ok(TurnDispatch::Settled);
            }
            let reason = tokio::select! {
                biased;
                _ = disconnected.changed() => Some("turn_completion_unconfirmed"),
                () = &mut deadline => Some("turn_deadline_after_intake"),
                _ = uncertain.changed() => None,
                () = async {
                    while completions.recv().await.is_ok_and(|id| id != operation.id) {}
                } => None,
            };
            if let Some(reason) = reason {
                live.drain_terminal_events().await;
                if ops.workflow_turn_is_settled(&operation.id).await? {
                    return Ok(TurnDispatch::Settled);
                }
                break reason;
            }
        };
        settle_problem(ops, workflows, &access, operation, unknown_turn(outcome)).await?;
        Ok(TurnDispatch::Settled)
    }
}

pub(crate) async fn on_turn_completed(ops: &OperationBook, event: TurnCompletion<'_>) {
    let Ok(operation_id) = OperationId::parse(event.operation_key) else {
        return;
    };
    let participant = event.participant_id.clone();
    let generation = event.generation;
    let status = match event.status {
        TurnFinishStatus::Completed => Some(AgentTurnStatus::Completed),
        TurnFinishStatus::Failed => Some(AgentTurnStatus::Failed),
        TurnFinishStatus::Cancelled => Some(AgentTurnStatus::Cancelled),
        TurnFinishStatus::ResultTooLarge => None,
    };
    let result = status.map(|status| AgentTurnResult {
        status,
        text: event.text.to_owned(),
        structured: event.structured.cloned(),
    });
    let wake = operation_id.clone();
    let recorded = ops
        .record_proof(move |tx| {
            let Some((run_id, kind)) = tx
                .query_row(
                    "SELECT o.actor_id, o.kind FROM operations o
             JOIN participants p ON p.participant_id = o.resource_id
             WHERE o.operation_id = ?1 AND p.participant_id = ?2 AND p.generation = ?3
               AND o.kind IN (?4, ?5) AND o.state = 'in_progress'
               AND o.result_json IS NULL AND o.error_json IS NULL",
                    params![
                        operation_id.as_str(),
                        participant.as_str(),
                        generation,
                        RUN,
                        RUN_ONCE
                    ],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?
            else {
                return Ok(WriteOutcome::new(()));
            };
            let run_id = RunId::parse(&run_id).map_err(NodeError::from)?;
            let (value, error) = if let Some(result) = &result
                && json_encoded_len(result).map_err(NodeError::internal)? <= MAX_RESULT_BYTES
            {
                (
                    Some(serde_json::to_string(result).map_err(NodeError::internal)?),
                    None,
                )
            } else {
                let error = NodeError::new(
                    ErrorCode::InvalidRequest,
                    "The turn result exceeds the workflow result limit",
                )
                .with_extension("reason", "result_too_large")
                .with_extension("limit_bytes", MAX_RESULT_BYTES);
                (
                    None,
                    Some(serialize_problem(&error.0).map_err(NodeError::internal)?),
                )
            };
            let notices = record_result(
                tx,
                &operation_id,
                &run_id,
                &kind,
                value.as_deref(),
                error.as_deref(),
                now_ms().map_err(NodeError::from)?,
            )?;
            Ok(WriteOutcome::with_events((), notices))
        })
        .await;
    match recorded {
        // The CAS may have been applied by an earlier unacknowledged commit.
        // A hint wakes the waiter to read the authoritative receipt in either case.
        Ok(_) => ops.notify_workflow_completion(wake),
        Err(error) => tracing::warn!(%error, "Could not persist a workflow turn completion"),
    }
}

fn record_result(
    tx: &Transaction<'_>,
    operation_id: &OperationId,
    run_id: &RunId,
    kind: &str,
    result: Option<&str>,
    error: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<EventNotice>> {
    let state = match (kind, error) {
        (RUN_ONCE, _) => "in_progress",
        (_, Some(_)) => "failed",
        (_, None) => "succeeded",
    };
    let updated = tx.execute(
        "UPDATE operations SET state = ?1, result_json = ?2, error_json = ?3, updated_at_ms = ?4
         WHERE operation_id = ?5 AND state = 'in_progress' AND result_json IS NULL AND error_json IS NULL",
        params![state, result, error, now, operation_id.as_str()],
    )?;
    if updated == 0 {
        return Ok(Vec::new());
    }
    if kind == RUN_ONCE {
        return Ok(Vec::new());
    }
    finish_intake(
        tx,
        operation_id,
        if state == "succeeded" {
            "delivered"
        } else {
            "cancelled"
        },
        now,
    )?;
    Ok(vec![publish_operation_finished(
        tx,
        run_id,
        operation_id,
        now,
    )?])
}

pub(crate) async fn settle_problem(
    ops: &OperationBook,
    workflows: &WorkflowService,
    access: &WorkflowAccess,
    operation: Operation,
    problem: NodeError,
) -> Result<()> {
    let access_in_tx = access.clone();
    let unknown = problem.code() == ErrorCode::DeliveryUnknown;
    let fence = if unknown {
        workflows.attempt_fence(access).await
    } else {
        None
    };
    let interrupted = ops.record_proof(move |tx| {
        let now = now_ms().map_err(NodeError::from)?;
        let problem = serialize_problem(&problem.0).map_err(NodeError::internal)?;
        let run_id = &access_in_tx.run_id;
        if !unknown {
            let notices = record_result(tx, &operation.id, run_id, operation.kind, None, Some(&problem), now)?;
            return Ok(WriteOutcome::with_events(false, notices));
        }
        let updated = tx.execute(
            "UPDATE operations SET state = 'unknown', error_json = ?2, updated_at_ms = ?3
             WHERE operation_id = ?1 AND state = 'in_progress' AND result_json IS NULL AND error_json IS NULL",
            params![operation.id.as_str(), problem, now],
        )?;
        if updated == 0 {
            return Ok(WriteOutcome::new(false));
        }
        finish_intake(tx, &operation.id, "unknown", now)?;
        let notice = publish_operation_finished(tx, run_id, &operation.id, now)?;
        let active = match access_in_tx.require_active(tx, now) {
            Ok(()) => true,
            Err(error) if error.code() == ErrorCode::Unauthorized => false,
            Err(error) => return Err(error.into()),
        };
        if active {
            interrupt_in_tx(tx, &access_in_tx, now, fence.as_ref())?;
        }
        Ok(WriteOutcome::with_events(active, vec![notice]))
    }).await;
    if unknown && !matches!(interrupted, Ok(false)) {
        workflows.interrupt(access).await;
    }
    interrupted.map(|_| ())
}

pub(crate) fn recover_run_once(
    tx: &Transaction<'_>,
    now: i64,
    run_id: &RunId,
) -> rusqlite::Result<Vec<EventNotice>> {
    let mut statement = tx.prepare(
        "SELECT o.operation_id, o.result_json, o.error_json FROM operations o
         JOIN participants p ON p.participant_id = o.resource_id AND p.ephemeral_for_run_id = o.actor_id
         WHERE o.actor_id = ?1 AND o.kind = ?2 AND o.state = 'in_progress'
           AND (o.result_json IS NOT NULL OR o.error_json IS NOT NULL)
           AND p.state = 'stopped' AND p.runtime_pid IS NULL",
    )?;
    let candidates = statement
        .query_map(params![run_id.as_str(), RUN_ONCE], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut notices = Vec::with_capacity(candidates.len());
    for (id, result, error) in candidates {
        let id = OperationId::parse(&id).map_err(super::sql_error)?;
        let state = match (result, error) {
            (Some(value), None) if serde_json::from_str::<AgentTurnResult>(&value).is_ok() => {
                "succeeded"
            }
            (None, Some(problem)) if serde_json::from_str::<ProblemDetails>(&problem).is_ok() => {
                "failed"
            }
            _ => "unknown",
        };
        tx.execute(
            "UPDATE operations SET state = ?1, updated_at_ms = ?2,
                result_json = CASE WHEN ?1 = 'succeeded' THEN result_json END,
                error_json = CASE WHEN ?1 = 'failed' THEN error_json END
             WHERE operation_id = ?3 AND state = 'in_progress'",
            params![state, now, id.as_str()],
        )?;
        notices.push(publish_operation_finished(tx, run_id, &id, now)?);
    }
    Ok(notices)
}

pub(crate) fn verify_owned(
    conn: &Connection,
    run: &RunId,
    participant: &ParticipantId,
) -> Result<()> {
    let owned: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM participants p
         WHERE p.participant_id = ?1 AND p.kind = 'agent'
           AND EXISTS(SELECT 1 FROM operations o WHERE o.actor_id = ?2 AND o.resource_id = ?1
                      AND o.kind = ?3 AND o.state = 'succeeded'))",
        params![participant.as_str(), run.as_str(), SPAWN],
        |row| row.get(0),
    )?;
    if owned {
        Ok(())
    } else {
        Err(NodeError::new(
            ErrorCode::NotFound,
            "Workflow-owned agent not found",
        ))
    }
}

pub(super) fn finish_intake(
    tx: &Transaction<'_>,
    operation: &OperationId,
    state: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let updated = tx.execute(
        "UPDATE intake_queue SET state = ?2, resolved_at_ms = ?3, payload_envelope = ''
         WHERE message_id = (SELECT message_id FROM messages WHERE operation_id = ?1)
           AND state IN ('queued', 'dispatched')",
        params![operation.as_str(), state, now],
    )?;
    if updated != 0 {
        let state = match state {
            "delivered" => "delivered",
            "unknown" => "unknown",
            _ => "unavailable",
        };
        tx.execute(
            "UPDATE messages SET delivery_state = ?2,
                  delivered_at_ms = CASE WHEN ?2 = 'delivered' THEN ?3 END WHERE operation_id = ?1",
            params![operation.as_str(), state, now],
        )?;
    }
    Ok(())
}

pub(crate) fn unavailable(reason: &'static str, detail: &'static str) -> NodeError {
    NodeError::new(ErrorCode::BridgeUnavailable, detail).with_extension("reason", reason)
}

pub(super) fn unknown_turn(reason: &'static str) -> NodeError {
    NodeError::new(
        ErrorCode::DeliveryUnknown,
        "The workflow turn may have taken effect",
    )
    .with_extension("reason", reason)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use cooplet_platform::PrivateFs;
    use cooplet_protocol::{AggregateType, EventKind, NodeId};
    use serde_json::json;

    use crate::config::{NodeConfig, OpenNode};

    use super::*;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn run_once_with_durable_candidate_stays_pending_until_verified_cleanup() -> TestResult {
        let root = std::env::temp_dir().join(NodeId::generate()?.as_str());
        let scratch = Scratch(PrivateFs::ensure_private_dir(&root)?);
        let node =
            OpenNode::start(NodeConfig::new(scratch.0.join("state"), scratch.0.clone())).await?;
        let book = OperationBook::new(node.engine.db().clone(), node.engine.reads().clone());
        let run = RunId::generate()?;
        let agent = ParticipantId::generate()?;
        let op = book.prepare(
            run.as_str(),
            "stable-turn-key",
            RUN_ONCE,
            &json!({"prompt":"once"}),
        )?;
        node.engine.db().write_sqlite({
            let run = run.clone();
            let agent = agent.clone();
            let op = op.clone();
            move |tx| {
                tx.execute(
                    "INSERT INTO workflow_runs(run_id,workflow_name,entry_path,workspace_dir,initiator_actor_id,
                        state,started_at_ms,updated_at_ms,expires_at_ms)
                     VALUES(?1,'test','entry.js','workspace','test','running',0,0,100)",
                    [run.as_str()],
                )?;
                tx.execute(
                    "INSERT INTO participants(participant_id,kind,name,ephemeral_for_run_id,state,
                        generation,created_at_ms,updated_at_ms,process_ownership)
                     VALUES(?1,'agent','worker',?2,'idle',3,0,0,'managed')",
                    params![agent.as_str(), run.as_str()],
                )?;
                op.reserve(tx, 0, Some(agent.as_str()))?;
                Ok(WriteOutcome::new(()))
            }
        }).await?;

        let mut notices = node.engine.db().subscribe();
        let structured = json!({"answer": 42});
        let event = |generation| TurnCompletion {
            participant_id: &agent,
            generation,
            operation_key: op.id.as_str(),
            status: TurnFinishStatus::Completed,
            text: "exact result",
            structured: Some(&structured),
        };
        on_turn_completed(&book, event(2)).await;
        assert!(!book.workflow_turn_is_settled(&op.id).await?);
        // Keep the sole writer and its queue occupied beyond the HTTP finalization window.
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, waiting) = std::sync::mpsc::channel();
        let db = node.engine.db().clone();
        let held = tokio::spawn(async move {
            db.write_sqlite(move |_| {
                let _ = started.send(());
                let _ = waiting.recv();
                Ok(WriteOutcome::new(()))
            })
            .await
        });
        ready.await?;
        use futures_util::FutureExt;
        while node
            .engine
            .db()
            .write_sqlite(|_| Ok(WriteOutcome::new(())))
            .now_or_never()
            .is_none()
        {}
        {
            let completion = on_turn_completed(&book, event(3));
            tokio::pin!(completion);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(250), &mut completion)
                    .await
                    .is_err()
            );
            release.send(())?;
            held.await??;
            completion.await;
        }
        assert!(book.workflow_turn_is_settled(&op.id).await?);
        assert!(matches!(
            book.lookup_state(&op).await?,
            crate::operations::ReceiptLookup::Pending { .. }
        ));
        assert!(notices.try_recv().is_err());

        node.engine
            .db()
            .write_sqlite({
                let run = run.clone();
                move |tx| {
                    assert!(recover_run_once(tx, 5, &run)?.is_empty());
                    Ok(WriteOutcome::new(()))
                }
            })
            .await?;
        assert!(matches!(
            book.lookup_state(&op).await?,
            crate::operations::ReceiptLookup::Pending { .. }
        ));
        node.engine.db().write_sqlite({
            let run = run.clone();
            move |tx| {
                tx.execute(
                    "UPDATE participants SET state = 'stopped', stopped_at_ms = 10 WHERE participant_id = ?1",
                    [agent.as_str()],
                )?;
                let notices = recover_run_once(tx, 10, &run)?;
                assert_eq!(notices.len(), 1);
                assert!(recover_run_once(tx, 10, &run)?.is_empty());
                Ok(WriteOutcome::with_events((), notices))
            }
        }).await?;
        let crate::operations::ReceiptLookup::Succeeded(value) = book.lookup_state(&op).await?
        else {
            return Err("Expected the recovered turn receipt".into());
        };
        assert_eq!(
            value,
            json!({"status":"completed","text":"exact result","structured":structured})
        );
        let notice = notices.try_recv()?;
        assert_eq!(notice.kind, EventKind::WorkflowOperationFinished);
        let (aggregate_type, aggregate_id, payload) = node
            .engine
            .reads()
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT aggregate_type, aggregate_id, payload_json FROM events WHERE seq = ?1",
                    [notice.seq],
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
        assert_eq!(aggregate_type, AggregateType::WorkflowRun.as_str());
        assert_eq!(aggregate_id, run.as_str());
        assert_eq!(
            serde_json::from_str::<Value>(&payload)?["operation_id"],
            op.id.as_str()
        );
        node.engine.shutdown().await?;
        Ok(())
    }
}
