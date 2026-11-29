use std::sync::Arc;

use axum::response::Response;
use cooplet_platform::AdmissionGuard;
use cooplet_protocol::{
    DeliveryMode, ErrorCode, MessageId, OperationId, ParticipantId, ParticipantState, RunId,
    TokenId,
};
use cooplet_storage::{EventNotice, WriteOutcome};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::{
    auth::WorkflowAccess,
    clients::{LiveSession, SlotDenial, TurnInput},
    error::{NodeError, Result},
    http::NodeState,
    now_ms,
    operations::{Operation, ReceiptLookup, serialize_problem},
    workflows::{lifecycle::interrupt_in_tx, pending_operation, publish_operation_finished},
};

use super::{
    AgentTurnInput, RUN, SQL_QUEUE_JOIN, attached_receipt, invalid,
    journal::{TurnWork, settle_problem, unavailable, verify_owned},
    receipt_response, sql_error,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueuedWorkflowTurn {
    pub run_id: RunId,
    pub token_id: TokenId,
    pub operation_id: OperationId,
    pub operation_key: String,
    pub request_sha256: String,
    pub output_schema: Option<Value>,
    pub input: TurnInput,
}

impl QueuedWorkflowTurn {
    pub(crate) fn access(&self) -> WorkflowAccess {
        WorkflowAccess {
            run_id: self.run_id.clone(),
            token_id: self.token_id.clone(),
        }
    }

    pub(crate) fn operation(&self) -> Operation {
        Operation {
            actor_id: self.run_id.to_string(),
            id: self.operation_id.clone(),
            key: self.operation_key.clone(),
            hash: self.request_sha256.clone(),
            kind: RUN,
            bridge_origin: None,
        }
    }

    pub(crate) fn valid_message(&self, message: &MessageId) -> bool {
        matches!(
            &self.input,
            TurnInput::Direct(input)
                if &input.message_id == message
                    && input.author.kind == cooplet_protocol::AuthorKind::Service
                    && input.author.actor_id == self.run_id.as_str()
                    && !input.expect_mcp_reply
        )
    }
}

pub(super) async fn run_existing_agent(
    state: NodeState,
    access: WorkflowAccess,
    op: Operation,
    participant: ParticipantId,
    input: AgentTurnInput,
    admission: AdmissionGuard,
    admitted: oneshot::Sender<OperationId>,
) -> Result<Response> {
    if input.delivery_mode == DeliveryMode::QueueUntilIdle {
        let (receipt, waiting_for_dispatch) = state
            .delivery
            .reserve_workflow_queue(&state.workflows, &access, &op, &participant, &input)
            .await?;
        let receipt = match receipt {
            ReceiptLookup::Pending { id, .. } => OperationId::parse(&id)?,
            other => return attached_receipt(&state, &access, &op, other).await,
        };
        let _ = admitted.send(receipt.clone());
        if !waiting_for_dispatch {
            return Ok(pending_operation(receipt));
        }
        if state.agents.live_session(&participant).is_none() {
            let mut current = op;
            current.id = receipt.clone();
            let reopened = state
                .agents
                .reopen_workflow_agent(
                    &access,
                    &current,
                    participant.clone(),
                    &admission,
                    input.output_schema.is_some(),
                    state.workflows.active_fence(&access).await?,
                )
                .await;
            if let Err(error) = reopened
                && !error
                    .0
                    .extensions
                    .get("reason")
                    .is_some_and(|reason| reason == "operation_in_flight")
            {
                settle_problem(
                    &state.operations,
                    &state.workflows,
                    &access,
                    current.clone(),
                    error,
                )
                .await?;
                return receipt_response(state.operations.lookup_state(&current).await?);
            }
        }
        state.delivery.wake(participant);
        return Ok(pending_operation(receipt));
    }

    let read = state.operations.lookup_state(&op).await?;
    if !matches!(read, ReceiptLookup::Missing) {
        return attached_receipt(&state, &access, &op, read).await;
    }
    state
        .delivery
        .check_workflow_attachments(&access, &input.attachments)
        .await?;
    let op_in_tx = op.clone();
    let access_in_tx = access.clone();
    let participant_in_tx = participant.clone();
    let receipt = state
        .operations
        .finalize(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            access_in_tx.require_active(tx, now)?;
            let receipt = op_in_tx.lookup_state(tx)?;
            if !matches!(receipt, ReceiptLookup::Missing) {
                return Ok(WriteOutcome::new(Some(receipt)));
            }
            verify_owned(tx, &access_in_tx.run_id, &participant_in_tx)?;
            op_in_tx.reserve(tx, now, Some(participant_in_tx.as_str()))?;
            Ok(op_in_tx.confirm_reservation(WriteOutcome::new(None)))
        })
        .await?;
    if let Some(receipt) = receipt {
        return attached_receipt(&state, &access, &op, receipt).await;
    }
    let _ = admitted.send(op.id.clone());

    let attempt = async {
        if state.agents.live_session(&participant).is_none() {
            state
                .agents
                .reopen_workflow_agent(
                    &access,
                    &op,
                    participant.clone(),
                    &admission,
                    input.output_schema.is_some(),
                    state.workflows.active_fence(&access).await?,
                )
                .await?;
        }
        execute_direct(&state, &access, &op, participant, input, admission).await
    }
    .await;
    if let Err(error) = attempt {
        settle_problem(
            &state.operations,
            &state.workflows,
            &access,
            op.clone(),
            error,
        )
        .await?;
    }
    receipt_response(state.operations.lookup_state(&op).await?)
}

pub(super) async fn execute_direct(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    participant: ParticipantId,
    input: AgentTurnInput,
    admission: AdmissionGuard,
) -> Result<()> {
    let admission = admission.with_limit(input.duration());
    let live = state
        .agents
        .live_session(&participant)
        .ok_or_else(|| unavailable("no_live_session", "The workflow agent has no live session"))?;
    check_schema(&live, input.output_schema.is_some())?;
    let slot = reserve_direct_slot(state, &live, operation, &input, &admission).await?;
    let turn = state
        .delivery
        .prepare_workflow_turn(
            access,
            &participant,
            slot.generation(),
            operation,
            &input,
            &admission,
        )
        .await?;

    TurnWork {
        access: access.clone(),
        operation: operation.clone(),
        participant,
        input: turn,
        output_schema: input.output_schema,
        admission,
        queued: false,
    }
    .execute(&state.workflows, &state.operations, live, slot)
    .await
    .map(|_| ())
    .map_err(|error| {
        tracing::warn!(%error, operation_id = %operation.id, "Could not confirm workflow turn receipt");
        super::journal::unknown_turn("turn_receipt_unconfirmed")
    })
}

async fn reserve_direct_slot(
    state: &NodeState,
    live: &Arc<LiveSession>,
    operation: &Operation,
    input: &AgentTurnInput,
    admission: &AdmissionGuard,
) -> Result<crate::clients::SubmitSlot> {
    let mut notices = state.db.subscribe();
    let mut disconnected = live.workflow_disconnect();
    let deadline = tokio::time::sleep(input.duration());
    tokio::pin!(deadline);
    loop {
        if admission.is_expired() {
            return Err(unavailable(
                "turn_expired",
                "The turn expired before admission",
            ));
        }
        match live.try_workflow_submit(operation.id.as_str()) {
            Ok(slot) => return Ok(slot),
            Err(SlotDenial::Unavailable)
                if !matches!(
                    live.state(),
                    ParticipantState::Working
                        | ParticipantState::AwaitingApproval
                        | ParticipantState::Idle
                ) =>
            {
                return Err(unavailable(
                    "no_live_session",
                    "The workflow agent has no live session",
                ));
            }
            Err(_) if input.delivery_mode == DeliveryMode::QueueUntilIdle => (),
            Err(SlotDenial::AwaitingApproval) => {
                return Err(NodeError::new(
                    ErrorCode::AwaitingApproval,
                    "The workflow agent is awaiting approval",
                ));
            }
            Err(SlotDenial::Busy | SlotDenial::Unavailable) => {
                return Err(NodeError::new(
                    ErrorCode::ParticipantBusy,
                    "The workflow agent is busy",
                ));
            }
        }
        tokio::select! {
            _ = disconnected.changed() => return Err(unavailable("no_live_session", "The workflow agent stopped before admission")),
            () = &mut deadline => return Err(unavailable("turn_expired", "The turn expired before admission")),
            _ = notices.recv() => (),
        }
    }
}

pub(crate) fn check_schema(live: &LiveSession, requested: bool) -> Result<()> {
    if requested && !live.capabilities().supports_structured_output {
        return Err(invalid(
            "unsupported_output_schema",
            "The adapter does not support structured output",
        ));
    }
    Ok(())
}

pub(super) async fn interrupt_unknown_open(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
) -> Result<()> {
    let receipt = state.operations.lookup_state(operation).await?;
    match receipt {
        ReceiptLookup::Unknown { .. } => {
            interrupt_cleanup(state, access).await?;
        }
        ReceiptLookup::Pending { id, .. } if id == operation.id.as_str() => {
            settle_problem(
                &state.operations,
                &state.workflows,
                access,
                operation.clone(),
                super::journal::unknown_turn("agent_open_unconfirmed"),
            )
            .await?;
        }
        _ => (),
    }
    Ok(())
}

pub(super) async fn interrupt_cleanup(state: &NodeState, access: &WorkflowAccess) -> Result<()> {
    let attempt = access.clone();
    let fence = state.workflows.attempt_fence(access).await;
    let interrupted = state
        .operations
        .finalize(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            match attempt.require_active(tx, now) {
                Ok(()) => interrupt_in_tx(tx, &attempt, now, fence.as_ref())
                    .map(|()| WriteOutcome::new(()))
                    .map_err(Into::into),
                Err(error) if error.code() == ErrorCode::Unauthorized => Ok(WriteOutcome::new(())),
                Err(error) => Err(error.into()),
            }
        })
        .await;
    // Request cleanup even when the write failed before closing the fence, or
    // when another writer already revoked this exact attempt.
    state.workflows.interrupt(access).await;
    interrupted
}

pub(crate) fn finish_queued_for_run(
    tx: &Transaction<'_>,
    now: i64,
    run: &RunId,
) -> rusqlite::Result<Vec<EventNotice>> {
    let sql = format!(
        "SELECT o.operation_id, q.queue_id FROM operations o {SQL_QUEUE_JOIN}
         WHERE o.actor_id = ?1 AND o.kind = ?2 AND o.state = 'in_progress' AND q.state = 'queued'",
    );
    let mut statement = tx.prepare(&sql)?;
    let rows = statement
        .query_map(params![run.as_str(), RUN], |row| {
            Ok((
                row.get::<_, String>(0)?
                    .parse::<OperationId>()
                    .map_err(sql_error)?,
                row.get::<_, i64>(1)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(operation, queue_id)| {
            let problem = unavailable(
                "workflow_finished",
                "The workflow finished before the turn was admitted",
            );
            finish_queued_problem(tx, &operation, queue_id, run, now, "cancelled", &problem)
        })
        .collect()
}

pub(crate) fn finish_queued_problem(
    tx: &Transaction<'_>,
    operation: &OperationId,
    queue_id: i64,
    run: &RunId,
    now: i64,
    queue_state: &'static str,
    problem: &NodeError,
) -> rusqlite::Result<EventNotice> {
    let json = serialize_problem(&problem.0).map_err(sql_error)?;
    tx.execute(
        "UPDATE operations SET state = 'failed', error_json = ?2, updated_at_ms = ?3 WHERE operation_id = ?1 AND state = 'in_progress'",
        params![operation.as_str(), json, now],
    )?;
    tx.execute(
        "UPDATE intake_queue SET state = ?2, resolved_at_ms = ?3, payload_envelope = '' WHERE queue_id = ?1 AND state IN ('queued', 'dispatched')",
        params![queue_id, queue_state, now],
    )?;
    tx.execute(
        "UPDATE messages SET delivery_state = ?2, delivery_detail = ?3 WHERE operation_id = ?1",
        params![
            operation.as_str(),
            if queue_state == "expired" {
                "expired"
            } else {
                "unavailable"
            },
            problem.0.extensions.get("reason").and_then(Value::as_str)
        ],
    )?;
    publish_operation_finished(tx, run, operation, now)
}

pub(crate) fn find_workflow_queue(
    conn: &rusqlite::Connection,
    operation: &OperationId,
) -> rusqlite::Result<Option<(i64, i64, String)>> {
    conn.query_row(
        "SELECT q.queue_id,q.deadline_at_ms,q.payload_envelope FROM intake_queue q
         JOIN messages m ON m.message_id = q.message_id WHERE m.operation_id = ?1 AND q.state = 'queued'",
        [operation.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).optional()
}

pub(crate) fn expire_workflow_message(
    tx: &Transaction<'_>,
    now: i64,
    message: &str,
) -> rusqlite::Result<Option<EventNotice>> {
    let candidate = tx
        .query_row(
            "SELECT o.operation_id, o.actor_id, q.queue_id
         FROM intake_queue q JOIN messages m ON m.message_id = q.message_id
         JOIN operations o ON o.operation_id = m.operation_id
         WHERE m.message_id = ?1 AND o.kind = ?2 AND o.state = 'in_progress'
           AND q.state = 'expired'",
            params![message, RUN],
            |row| {
                Ok((
                    row.get::<_, String>(0)?
                        .parse::<OperationId>()
                        .map_err(sql_error)?,
                    row.get::<_, String>(1)?
                        .parse::<RunId>()
                        .map_err(sql_error)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    candidate
        .map(|(operation, run, queue_id)| {
            finish_queued_problem(
                tx,
                &operation,
                queue_id,
                &run,
                now,
                "expired",
                &unavailable("turn_expired", "The queued turn expired before admission"),
            )
        })
        .transpose()
}
