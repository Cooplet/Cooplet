use cooplet_platform::ProcessIdentity;
use cooplet_protocol::{
    AggregateType, ErrorCode, EventKind, ParticipantState, RunId, WorkflowRunState,
};
use cooplet_storage::{EventNotice, WriteError, WriteOutcome};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};

use crate::{
    auth::WorkflowAccess,
    error::{NodeError, Result},
    operations::Operation,
    storage::{append_event, check_next_event, event_frame_too_large, read_node_id},
};

use super::{RunReceipt, WorkerExit, WorkflowAttemptFence};

pub(super) type WriteResult<T> = std::result::Result<WriteOutcome<T>, WriteError<NodeError>>;

pub(crate) const RUN_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;
pub(crate) const CANCEL_KIND: &str = "workflow.cancel";
const CLEANUP_CODE: &str = "cleanup_unverified";
const CANCEL_INTENT: &str = "cancellation_requested";
const TIMEOUT_INTENT: &str = "runtime_timeout";

pub(crate) fn cancellation_requested(error: Option<&str>) -> bool {
    cleanup_has_reason(error, CANCEL_INTENT)
}

pub(crate) fn timeout_requested(error: Option<&str>) -> bool {
    cleanup_has_reason(error, TIMEOUT_INTENT)
}

pub(crate) fn timeout_error() -> String {
    json!({ "code": "timeout", "detail": "The workflow runtime limit expired" }).to_string()
}

pub(crate) fn interrupted_error(error: Option<&str>) -> Option<String> {
    outcome_unknown(error).then(|| {
        json!({
            "code": "delivery_unknown",
            "detail": "effect_outcome_unknown",
        })
        .to_string()
    })
}

fn outcome_unknown(error: Option<&str>) -> bool {
    cleanup_has_reason(error, "effect_outcome_unknown")
}

fn cleanup_has_reason(error: Option<&str>, reason: &str) -> bool {
    let error = error.and_then(|json| serde_json::from_str::<Value>(json).ok());
    error
        .as_ref()
        .is_some_and(|json| json["code"] == CLEANUP_CODE && json["detail"] == reason)
}

pub(crate) fn worker_cleanup_confirmed(error: Option<&str>) -> bool {
    let error = error.and_then(|json| serde_json::from_str::<Value>(json).ok());
    error.as_ref().is_some_and(|json| {
        json["code"] == CLEANUP_CODE && json["worker_cleanup_confirmed"] == true
    })
}

pub(super) fn cleanup_error(detail: &str, worker_gone: bool) -> Value {
    json!({
        "code": CLEANUP_CODE,
        "detail": detail,
        "worker_cleanup_confirmed": worker_gone,
    })
}

pub(super) fn revoke(tx: &Transaction<'_>, id: &RunId, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE participant_credentials SET revoked_at_ms = ?2 WHERE workflow_run_id = ?1
         AND principal_kind = 'workflow_run' AND revoked_at_ms IS NULL",
        params![id.as_str(), now],
    )?;
    Ok(())
}

pub(super) fn revoke_attempt(
    tx: &Transaction<'_>,
    access: &WorkflowAccess,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE participant_credentials SET revoked_at_ms = ?3
         WHERE token_id = ?1 AND workflow_run_id = ?2 AND principal_kind = 'workflow_run'
           AND revoked_at_ms IS NULL",
        params![access.token_id.as_str(), access.run_id.as_str(), now],
    )?;
    Ok(())
}

pub(crate) fn interrupt_in_tx(
    tx: &Transaction<'_>,
    access: &WorkflowAccess,
    now: i64,
    fence: Option<&WorkflowAttemptFence>,
) -> Result<()> {
    access.require_active(tx, now)?;
    let fence = fence.filter(|fence| fence.matches(access)).ok_or_else(|| {
        NodeError::internal("An active workflow credential has no matching attempt fence")
    })?;
    revoke_attempt(tx, access, now)?;
    tx.execute(
        "UPDATE workflow_runs SET state = 'interrupted', updated_at_ms = ?2,
            finished_at_ms = NULL, result_json = NULL, error_json = ?3
         WHERE run_id = ?1 AND state = 'running'",
        params![
            access.run_id.as_str(),
            now,
            cleanup_error("effect_outcome_unknown", false).to_string(),
        ],
    )?;
    fence.interrupt_before_commit();
    Ok(())
}

pub(super) fn begin_worker_cleanup(
    tx: &Transaction<'_>,
    access: &WorkflowAccess,
    now: i64,
    timed_out: bool,
) -> rusqlite::Result<()> {
    revoke_attempt(tx, access, now)?;
    if timed_out {
        tx.execute(
            "UPDATE workflow_runs SET state = 'interrupted', updated_at_ms = ?3,
                 finished_at_ms = NULL, result_json = NULL, error_json = ?4
             WHERE run_id = ?1 AND state = 'running' AND ?2 = (
                 SELECT token_id FROM participant_credentials
                 WHERE workflow_run_id = ?1 AND principal_kind = 'workflow_run'
                 ORDER BY rowid DESC LIMIT 1
             )",
            params![
                access.run_id.as_str(),
                access.token_id.as_str(),
                now,
                cleanup_error(TIMEOUT_INTENT, false).to_string(),
            ],
        )?;
    }
    Ok(())
}

pub(super) fn reserve_workflow_address(tx: &Transaction<'_>, run: &RunId, now: i64) -> Result<()> {
    let id = run.system_participant();
    let inserted = tx.execute(
        "INSERT INTO participants (participant_id, kind, name, state, created_at_ms, updated_at_ms,
                                   stopped_at_ms)
         VALUES (?1, 'system', ?2, 'stopped', ?3, ?3, ?3)
         ON CONFLICT(participant_id) DO NOTHING",
        params![id.as_str(), run.as_str(), now],
    )?;
    if inserted == 0 {
        return Err(NodeError::new(
            ErrorCode::OperationConflict,
            "The workflow address is already reserved",
        ));
    }
    Ok(())
}

fn address_event(
    tx: &Transaction<'_>,
    now: i64,
    run: &RunId,
    generation: u64,
    state: ParticipantState,
    reason: &'static str,
) -> rusqlite::Result<EventNotice> {
    let id = run.system_participant();
    let node_id = read_node_id(tx)?;
    let kind = if state == ParticipantState::Idle {
        EventKind::ParticipantCreated
    } else {
        EventKind::ParticipantStopped
    };
    append_event(
        tx,
        now,
        kind,
        AggregateType::Participant,
        id.as_str(),
        None,
        json!({
            "node_id": node_id,
            "participant_id": id,
            "generation": generation,
            "name": run,
            "state": state,
            "intake_state": state.intake_state(),
            "reason": reason,
        }),
    )
}

pub(super) fn publish_identity(
    tx: &Transaction<'_>,
    now: i64,
    access: &WorkflowAccess,
    process: &ProcessIdentity,
) -> WriteResult<()> {
    let rows = tx.execute(
        "UPDATE workflow_runs SET runner_pid = ?3, runner_pgid = ?4, runner_start_token = ?5,
             updated_at_ms = ?6
         WHERE run_id = ?1 AND state = 'running' AND runner_pid IS NULL AND EXISTS (
             SELECT 1 FROM participant_credentials WHERE token_id = ?2 AND workflow_run_id = ?1
               AND principal_kind = 'workflow_run' AND revoked_at_ms IS NULL
         )",
        params![
            access.run_id.as_str(),
            access.token_id.as_str(),
            process.pid,
            process.pgid,
            process.start_token,
            now
        ],
    )?;
    if rows != 1 {
        return Err(NodeError::new(
            ErrorCode::OperationConflict,
            "The workflow run no longer admits a worker",
        )
        .into());
    }
    let id = access.run_id.system_participant();
    let generation: u64 = tx.query_row(
        "UPDATE participants SET state = 'idle', stopped_at_ms = NULL, updated_at_ms = ?2,
             generation = generation + 1
         WHERE participant_id = ?1 AND kind = 'system' AND state = 'stopped'
         RETURNING generation",
        params![id.as_str(), now],
        |row| row.get(0),
    )?;
    let notice = address_event(
        tx,
        now,
        &access.run_id,
        generation,
        ParticipantState::Idle,
        "workflow_started",
    )?;
    Ok(WriteOutcome::with_events((), vec![notice]).with_commit_witness(
        "SELECT 1 FROM workflow_runs r JOIN participant_credentials c ON c.workflow_run_id = r.run_id
         WHERE r.run_id = ?1 AND c.token_id = ?2 AND c.principal_kind = 'workflow_run'
           AND c.revoked_at_ms IS NULL AND r.state = 'running'
           AND r.runner_pid = ?3 AND r.runner_pgid = ?4 AND r.runner_start_token = ?5",
        [
            access.run_id.to_string().into(),
            access.token_id.to_string().into(),
            i64::from(process.pid).into(),
            i64::from(process.pgid).into(),
            process.start_token.clone().into(),
        ],
    ))
}

pub(crate) fn retire_workflow_address(
    tx: &Transaction<'_>,
    now: i64,
    run: &RunId,
) -> rusqlite::Result<Option<EventNotice>> {
    let id = run.system_participant();
    let generation: Option<u64> = tx
        .query_row(
            "UPDATE participants SET state = 'stopped', stopped_at_ms = ?2, updated_at_ms = ?2
             WHERE participant_id = ?1 AND kind = 'system' AND state != 'stopped'
             RETURNING generation",
            params![id.as_str(), now],
            |row| row.get(0),
        )
        .optional()?;
    generation
        .map(|generation| {
            address_event(
                tx,
                now,
                run,
                generation,
                ParticipantState::Stopped,
                "workflow_retired",
            )
        })
        .transpose()
}

pub(super) fn append_started(
    tx: &Transaction<'_>,
    now: i64,
    id: &RunId,
    name: &str,
    actor: &str,
) -> rusqlite::Result<EventNotice> {
    let node_id = read_node_id(tx)?;
    append_event(
        tx,
        now,
        EventKind::WorkflowRunStarted,
        AggregateType::WorkflowRun,
        id.as_str(),
        Some(actor),
        json!({ "node_id": node_id, "run_id": id, "workflow_name": name }),
    )
}

pub(crate) fn append_finished(
    tx: &Transaction<'_>,
    now: i64,
    id: &RunId,
    name: &str,
    state: WorkflowRunState,
    result: Option<&str>,
    error: Option<&str>,
) -> rusqlite::Result<EventNotice> {
    let node_id = read_node_id(tx)?;
    let summary = json!({
        "node_id": node_id,
        "run_id": id,
        "workflow_name": name,
        "state": state,
    });
    let mut payload = summary.clone();
    if let Some(result) = result {
        payload["result"] = serde_json::from_str::<Value>(result).map_err(sql_json)?;
    }
    if let Some(error) = error {
        payload["error"] = serde_json::from_str::<Value>(error).map_err(sql_json)?;
    }
    if let Err(error) = check_next_event(
        tx,
        now,
        EventKind::WorkflowRunFinished,
        AggregateType::WorkflowRun,
        id.as_str(),
        None,
        payload.clone(),
    ) {
        if !event_frame_too_large(&error) {
            return Err(error);
        }
        payload = summary;
    }
    append_event(
        tx,
        now,
        EventKind::WorkflowRunFinished,
        AggregateType::WorkflowRun,
        id.as_str(),
        None,
        payload,
    )
}

pub(super) fn begin_cancel(
    tx: &Transaction<'_>,
    op: &Operation,
    now: i64,
    id: &RunId,
    expected_origin: Option<&str>,
    fence: Option<&WorkflowAttemptFence>,
) -> WriteResult<Option<RunReceipt>> {
    let Some((state, finished, error, origin)) = tx
        .query_row(
            "SELECT state, finished_at_ms, error_json, origin_json FROM workflow_runs
             WHERE run_id = ?1",
            [id.as_str()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?
    else {
        return Err(not_found().into());
    };
    if let (Some(expected), Some(origin)) = (expected_origin, origin) {
        let origin: cooplet_protocol::WorkflowLaunchOrigin =
            serde_json::from_str(&origin).map_err(NodeError::internal)?;
        if expected != format!("{}/{}", origin.hub_id, origin.issued_node_id) {
            return Err(not_found().into());
        }
    }
    if state == WorkflowRunState::Interrupted.as_str()
        && (cancellation_requested(error.as_deref()) || timeout_requested(error.as_deref()))
        && finished.is_none()
    {
        return Err(cleanup_unverified().into());
    }
    let state: WorkflowRunState = state.parse().map_err(NodeError::internal)?;
    match state {
        WorkflowRunState::Cancelled => {
            op.reserve(tx, now, Some(id.as_str()))?;
            let receipt = RunReceipt {
                run_id: id.clone(),
                state,
            };
            op.succeed(tx, now, &receipt)?;
            Ok(op.confirm_reservation(WriteOutcome::new(Some(receipt))))
        }
        WorkflowRunState::Completed | WorkflowRunState::Failed => Err(NodeError::new(
            ErrorCode::OperationConflict,
            "A finished workflow run cannot be cancelled",
        )
        .into()),
        WorkflowRunState::Interrupted if finished.is_some() => {
            let name: String = tx.query_row(
                "SELECT workflow_name FROM workflow_runs WHERE run_id = ?1",
                [id.as_str()],
                |row| row.get(0),
            )?;
            op.reserve(tx, now, Some(id.as_str()))?;
            let receipt = RunReceipt {
                run_id: id.clone(),
                state: WorkflowRunState::Cancelled,
            };
            let events = persist_terminal(tx, now, &receipt, &name, None, None)?;
            Ok(op.confirm_reservation(WriteOutcome::with_events(Some(receipt), events)))
        }
        WorkflowRunState::Running | WorkflowRunState::Interrupted => {
            let worker_gone = state == WorkflowRunState::Interrupted
                && worker_cleanup_confirmed(error.as_deref());
            op.reserve(tx, now, Some(id.as_str()))?;
            revoke(tx, id, now)?;
            tx.execute(
                "UPDATE workflow_runs SET state = 'interrupted', result_json = NULL,
                     error_json = ?3, updated_at_ms = ?2, finished_at_ms = NULL
                 WHERE run_id = ?1",
                params![
                    id.as_str(),
                    now,
                    cleanup_error(CANCEL_INTENT, worker_gone).to_string()
                ],
            )?;
            if let Some(fence) = fence {
                fence.interrupt_before_commit();
            }
            Ok(op.confirm_reservation(WriteOutcome::new(None)))
        }
    }
}

pub(crate) fn finish_cancel_receipts(
    tx: &Transaction<'_>,
    now: i64,
    id: &RunId,
) -> rusqlite::Result<()> {
    let receipt = serde_json::to_string(&RunReceipt {
        run_id: id.clone(),
        state: WorkflowRunState::Cancelled,
    })
    .map_err(sql_json)?;
    // SQLite needs the partial index predicate verbatim to skip terminal operations.
    tx.execute(
        "UPDATE operations SET state = 'succeeded', updated_at_ms = ?3, result_json = ?4
         WHERE kind = ?1 AND resource_id = ?2 AND state = 'in_progress'
           AND state IN ('accepted','in_progress')",
        params![CANCEL_KIND, id.as_str(), now, receipt],
    )?;
    Ok(())
}

fn persist_terminal(
    tx: &Transaction<'_>,
    now: i64,
    receipt: &RunReceipt,
    name: &str,
    result: Option<&str>,
    error: Option<&str>,
) -> rusqlite::Result<Vec<EventNotice>> {
    let id = &receipt.run_id;
    tx.execute(
        "UPDATE workflow_runs SET state = ?3, result_json = ?4, error_json = ?5,
             updated_at_ms = ?2, finished_at_ms = ?2, expires_at_ms = ?6,
             runner_pid = NULL, runner_pgid = NULL, runner_start_token = NULL
         WHERE run_id = ?1",
        params![
            id.as_str(),
            now,
            receipt.state.as_str(),
            result,
            error,
            now.saturating_add(RUN_RETENTION_MS),
        ],
    )?;
    let mut notices = Vec::new();
    if let Some(notice) = retire_workflow_address(tx, now, id)? {
        notices.push(notice);
    }
    if receipt.state == WorkflowRunState::Cancelled {
        finish_cancel_receipts(tx, now, id)?;
    }
    if receipt.state != WorkflowRunState::Interrupted {
        crate::workflows::ask::retire_pending(tx, id, now)?;
        notices.extend(crate::workflows::agents::finish_queued_for_run(
            tx, now, id,
        )?);
    }
    notices.push(append_finished(
        tx,
        now,
        id,
        name,
        receipt.state,
        result,
        error,
    )?);
    Ok(notices)
}

pub(super) struct CleanupProof {
    pub worker_gone: bool,
    pub agents_gone: bool,
    pub token_removed: bool,
}

pub(super) fn finalize_attempt(
    tx: &Transaction<'_>,
    now: i64,
    access: &WorkflowAccess,
    exit: &WorkerExit,
    proof: &CleanupProof,
) -> WriteResult<()> {
    let id = &access.run_id;
    let Some((name, state, result, error)) = tx
        .query_row(
            "SELECT workflow_name, state, result_json, error_json FROM workflow_runs r
             WHERE run_id = ?1 AND r.finished_at_ms IS NULL AND r.state IN ('running','interrupted')
               AND ?2 = (
                   SELECT token_id FROM participant_credentials WHERE workflow_run_id = ?1
                      AND principal_kind = 'workflow_run' ORDER BY rowid DESC LIMIT 1
               )",
            params![id.as_str(), access.token_id.as_str()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(WriteOutcome::new(()));
    };
    revoke_attempt(tx, access, now)?;
    let was_interrupted = state == WorkflowRunState::Interrupted.as_str();
    let cancelling = was_interrupted && cancellation_requested(error.as_deref());
    let timed_out = if was_interrupted {
        timeout_requested(error.as_deref())
    } else {
        matches!(exit, WorkerExit::TimedOut)
    };
    let agents_absent: bool = tx.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM participants WHERE ephemeral_for_run_id = ?1
         AND process_ownership = 'managed' AND state != 'stopped')",
        [id.as_str()],
        |row| row.get(0),
    )?;
    if !(proof.worker_gone && proof.agents_gone && agents_absent && proof.token_removed) {
        let detail = if cancelling {
            CANCEL_INTENT
        } else if timed_out {
            TIMEOUT_INTENT
        } else if was_interrupted && outcome_unknown(error.as_deref()) {
            "effect_outcome_unknown"
        } else {
            "process_cleanup_unverified"
        };
        tx.execute(
            "UPDATE workflow_runs SET state = 'interrupted', result_json = NULL,
                 error_json = ?3, updated_at_ms = ?2 WHERE run_id = ?1",
            params![
                id.as_str(),
                now,
                cleanup_error(detail, proof.worker_gone).to_string()
            ],
        )?;
        return Ok(WriteOutcome::new(()));
    }
    let (final_state, result, error) = if cancelling {
        (WorkflowRunState::Cancelled, None, None)
    } else if timed_out {
        (WorkflowRunState::Failed, None, Some(timeout_error()))
    } else if was_interrupted {
        (
            WorkflowRunState::Interrupted,
            None,
            interrupted_error(error.as_deref()),
        )
    } else {
        exit.outcome(result, error)
    };
    let receipt = RunReceipt {
        run_id: id.clone(),
        state: final_state,
    };
    let mut notices = crate::workflows::agents::recover_run_once(tx, now, id)?;
    notices.extend(persist_terminal(
        tx,
        now,
        &receipt,
        &name,
        result.as_deref(),
        error.as_deref(),
    )?);
    Ok(WriteOutcome::with_events((), notices))
}

pub(super) fn not_found() -> NodeError {
    NodeError::new(ErrorCode::NotFound, "The workflow run was not found")
}

pub(super) fn cleanup_unverified() -> NodeError {
    NodeError::new(
        ErrorCode::DeliveryUnknown,
        "The Node could not verify workflow process cleanup",
    )
    .with_extension("reason", CLEANUP_CODE)
}

fn sql_json(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}
