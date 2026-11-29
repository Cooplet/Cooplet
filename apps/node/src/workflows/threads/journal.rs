use std::time::Duration;

use cooplet_platform::AdmissionGuard;
use cooplet_protocol::{
    AttachmentRef, ErrorCode, NodeRpcOperation, NodeRpcOutcome, NodeRpcResult, OperationId,
    ThreadId, WorkflowRpcReceipt, blob_upload_request_sha256, canonical_sha256,
};
use cooplet_storage::{WriteError, WriteOutcome};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    auth::WorkflowAccess,
    error::{NodeError, Result},
    http::NodeState,
    now_ms,
    operations::{Operation, OperationGuard, ReceiptLookup},
    workflows::{
        hub_problem,
        lifecycle::{WorkflowAttemptFence, interrupt_in_tx},
        publish_operation_finished,
    },
};

pub(super) enum JournalEntry {
    Active(Active),
    Settled(Result<Value>),
}

pub(super) struct Active {
    pub(super) guard: OperationGuard,
    pub(super) dispatched: Option<Dispatch>,
}

enum Reservation {
    Active {
        id: OperationId,
        dispatched: Option<Dispatch>,
    },
    Settled(Result<Value>),
}

pub(super) enum EffectError {
    Failed(NodeError),
    Stale(NodeError),
    Unconfirmed,
    Unknown,
}

impl From<NodeError> for EffectError {
    fn from(error: NodeError) -> Self {
        match error.code() {
            ErrorCode::Unauthorized => Self::Stale(error),
            ErrorCode::DeliveryUnknown => Self::Unconfirmed,
            _ => Self::Failed(error),
        }
    }
}

pub(super) type EffectResult = std::result::Result<Value, EffectError>;

#[derive(Serialize, Deserialize)]
pub(super) struct Dispatch {
    kind: String,
    request_sha256: String,
}

impl Dispatch {
    pub(super) fn for_thread(
        kind: &str,
        thread_id: Option<&ThreadId>,
        body: &impl Serialize,
    ) -> Result<Self> {
        Ok(Self {
            kind: kind.into(),
            request_sha256: canonical_sha256(&(thread_id, body)).map_err(NodeError::internal)?,
        })
    }

    pub(super) fn for_blob(body: &AttachmentRef) -> Result<Self> {
        Ok(Self {
            kind: "blob.put".into(),
            request_sha256: blob_upload_request_sha256(
                &body.name,
                &body.mime_type,
                body.size_bytes,
                &body.sha256,
            )
            .map_err(NodeError::internal)?,
        })
    }
}

pub(super) async fn reserve(
    state: &NodeState,
    access: &WorkflowAccess,
    mut guard: OperationGuard,
) -> Result<JournalEntry> {
    let caller = access.clone();
    let operation = guard.operation.clone();
    let reservation = state.db.write(move |tx| {
        let now = now_ms().map_err(NodeError::from)?;
        caller.require_active(tx, now)?;
        let reserved = match operation.lookup_state(tx)? {
            ReceiptLookup::Missing => {
                operation.reserve(tx, now, None)?;
                tx.execute(
                    "UPDATE operations SET state='accepted' WHERE operation_id=?1",
                    [operation.id.as_str()],
                )?;
                let active = Reservation::Active { id: operation.id.clone(), dispatched: None };
                return Ok(operation.confirm_reservation(WriteOutcome::new(active)));
            }
            ReceiptLookup::Pending { id, .. } => {
                let id = OperationId::parse(&id).map_err(NodeError::internal)?;
                let staged = tx.query_row(
                    "SELECT result_json FROM operations WHERE operation_id=?1 AND state='in_progress'",
                    [id.as_str()],
                    |row| row.get::<_, Option<String>>(0),
                ).optional()?;
                let dispatched = staged.map(|value| {
                    let value = value.ok_or_else(|| NodeError::internal("Missing workflow bridge dispatch"))?;
                    serde_json::from_str(&value).map_err(NodeError::internal)
                }).transpose()?;
                Reservation::Active { id, dispatched }
            }
            ReceiptLookup::Failed(problem) => Reservation::Settled(Err(problem)),
            ReceiptLookup::Succeeded(value) => Reservation::Settled(Ok(value)),
            ReceiptLookup::Unknown { id, problem, .. } => {
                let id = OperationId::parse(&id).map_err(NodeError::internal)?;
                Reservation::Settled(Err(problem.unwrap_or_else(|| unknown(&id))))
            }
        };
        Ok::<_, WriteError<NodeError>>(WriteOutcome::new(reserved))
    }).await?;
    Ok(match reservation {
        Reservation::Active { id, dispatched } => {
            guard.operation.id = id;
            guard.mark_committed();
            JournalEntry::Active(Active { guard, dispatched })
        }
        Reservation::Settled(result) => {
            if matches!(&result, Err(problem) if problem.code() == ErrorCode::DeliveryUnknown) {
                interrupt(state, access).await?;
            }
            JournalEntry::Settled(result)
        }
    })
}

pub(super) async fn begin_dispatch(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    dispatch: &Dispatch,
) -> Result<()> {
    let access = access.clone();
    let id = operation.id.clone();
    let staged = serde_json::to_string(dispatch).map_err(NodeError::internal)?;
    state
        .db
        .write(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            access.require_active(tx, now)?;
            let changed = tx.execute(
                "UPDATE operations SET state='in_progress',result_json=?2,updated_at_ms=?3
             WHERE operation_id=?1 AND state='accepted'",
                params![id.as_str(), staged, now],
            )?;
            if changed != 1 {
                return Err(NodeError::internal(
                    "Workflow bridge operation was already dispatched",
                )
                .into());
            }
            Ok::<_, WriteError<NodeError>>(WriteOutcome::new(()).with_commit_witness(
                "SELECT 1 FROM operations WHERE operation_id=?1 AND state='in_progress' AND result_json=?2",
                [id.to_string().into(), staged.into()],
            ))
        })
        .await?;
    Ok(())
}

pub(super) async fn reset_dispatch(state: &NodeState, operation: &Operation) -> Result<()> {
    let id = operation.id.clone();
    state
        .operations
        .finalize(move |tx| {
            let changed = tx.execute(
                "UPDATE operations SET state='accepted',result_json=NULL,updated_at_ms=?2
             WHERE operation_id=?1 AND state='in_progress'",
                params![id.as_str(), now_ms().map_err(NodeError::from)?],
            )?;
            if changed == 1 {
                return Ok(WriteOutcome::new(()).with_commit_witness(
                    "SELECT 1 FROM operations WHERE operation_id=?1 AND state='accepted'",
                    [id.to_string().into()],
                ));
            }
            Ok(WriteOutcome::new(()))
        })
        .await
}

/// The outer result covers local transport and admission. The inner result
/// contains the Hub's authoritative response.
pub(super) async fn rpc(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: NodeRpcOperation,
    admission: &AdmissionGuard,
) -> Result<Result<NodeRpcResult>> {
    let caller = state
        .bridge
        .workflow_caller(&access.run_id)
        .await
        .map_err(hub_problem)?;
    let reply = state
        .bridge
        .request_with_admission(caller, operation, admission.clone())
        .await
        .map_err(hub_problem)?;
    Ok(match reply.outcome {
        NodeRpcOutcome::Result { result } => Ok(result),
        NodeRpcOutcome::Problem { problem } => Err(hub_problem(NodeError(Box::new(problem)))),
    })
}

pub(super) async fn send_thread(
    state: &NodeState,
    access: &WorkflowAccess,
    admission: &AdmissionGuard,
    operation: &Operation,
    dispatch: Dispatch,
    request: NodeRpcOperation,
) -> EffectResult {
    begin_dispatch(state, access, operation, &dispatch).await?;
    match rpc(state, access, request, admission).await {
        Ok(Ok(NodeRpcResult::ThreadCreate { body })) if dispatch.kind == "thread.create" => {
            json(body)
        }
        Ok(Ok(NodeRpcResult::ThreadPost { body })) if dispatch.kind == "thread.post" => json(body),
        Ok(Ok(NodeRpcResult::ThreadPinSet { body })) if dispatch.kind == "thread.pin.set" => {
            json(body)
        }
        Ok(Err(error))
            if !matches!(
                error.code(),
                ErrorCode::DeliveryUnknown | ErrorCode::OperationInProgress
            ) =>
        {
            Err(EffectError::Failed(error))
        }
        Err(error) if error.code() != ErrorCode::DeliveryUnknown => {
            reset_dispatch(state, operation).await?;
            if admission.is_expired() {
                Err(EffectError::Stale(error))
            } else {
                Err(error.into())
            }
        }
        _ => confirm(state, access, admission, operation, &dispatch).await,
    }
}

pub(super) async fn confirm(
    state: &NodeState,
    access: &WorkflowAccess,
    admission: &AdmissionGuard,
    operation: &Operation,
    dispatch: &Dispatch,
) -> EffectResult {
    let mut connection = state.bridge.workflow_connection_changes();
    let before_query = *connection.borrow_and_update();
    if before_query.is_some() {
        let (result, can_reconnect) =
            read_receipt(state, access, admission, operation, dispatch).await;
        if !can_reconnect {
            return result;
        }
    }

    let mut shutdown = state.shutdown.subscribe();
    let connected = tokio::select! {
        result = connection.wait_for(|epoch| epoch.is_some() && *epoch != before_query) => result.is_ok(),
        _ = shutdown.wait_for(|stopping| *stopping) => false,
        () = tokio::time::sleep(Duration::from_secs(2)) => false,
    };
    if !connected || admission.is_expired() {
        return Err(EffectError::Unconfirmed);
    }

    read_receipt(state, access, admission, operation, dispatch)
        .await
        .0
}

async fn read_receipt(
    state: &NodeState,
    access: &WorkflowAccess,
    admission: &AdmissionGuard,
    operation: &Operation,
    dispatch: &Dispatch,
) -> (EffectResult, bool) {
    let lookup = NodeRpcOperation::WorkflowReceipt {
        operation_key: operation.key.clone(),
        kind: dispatch.kind.clone(),
        request_sha256: dispatch.request_sha256.clone(),
    };
    let receipt = match rpc(state, access, lookup, admission).await {
        Ok(Ok(NodeRpcResult::WorkflowReceipt { body })) => body,
        Err(_) => return (Err(EffectError::Unconfirmed), true),
        Ok(Err(error)) if error.0.retryable => return (Err(EffectError::Unconfirmed), false),
        Ok(_) => return (Err(EffectError::Unknown), false),
    };
    let result = match (dispatch.kind.as_str(), receipt) {
        ("thread.create", Some(WorkflowRpcReceipt::ThreadCreate { body })) => json(body),
        ("thread.post", Some(WorkflowRpcReceipt::ThreadPost { body })) => json(body),
        ("thread.pin.set", Some(WorkflowRpcReceipt::ThreadPinSet { body })) => json(body),
        ("blob.put", Some(WorkflowRpcReceipt::BlobUpload { body })) => json(body),
        _ => Err(EffectError::Unknown),
    };
    (result, false)
}

fn json(body: impl Serialize) -> EffectResult {
    serde_json::to_value(body)
        .map_err(NodeError::internal)
        .map_err(Into::into)
}

pub(super) async fn complete(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    outcome: EffectResult,
    interrupt_run: bool,
) -> Result<Value> {
    let operation_id = operation.id.clone();
    let unknown_problem = unknown(&operation_id);
    let (result, lost) = match outcome {
        Ok(value) => (Ok(value), false),
        Err(EffectError::Failed(error)) => (Err(error), false),
        Err(EffectError::Stale(error)) => return Err(error),
        Err(EffectError::Unconfirmed) => {
            if interrupt_run {
                interrupt(state, access).await?;
            }
            return Err(unknown_problem);
        }
        Err(EffectError::Unknown) => (Err(unknown_problem), true),
    };
    let caller = access.clone();
    let operation = operation.clone();
    let saved = match &result {
        Ok(value) => Ok(value.clone()),
        Err(error) => Err(error.0.clone()),
    };
    let stop_attempt = interrupt_run && lost;
    let fence = if stop_attempt {
        state.workflows.attempt_fence(access).await
    } else {
        None
    };
    let settled = state
        .operations
        .record_proof(move |tx| {
            // An earlier unacknowledged commit can already own the terminal
            // receipt and its event. Return its outcome without publishing twice.
            let prior = match operation.lookup_state(tx)? {
                ReceiptLookup::Pending { .. } => None,
                ReceiptLookup::Succeeded(value) => Some(Ok(value)),
                ReceiptLookup::Failed(error) => Some(Err(error)),
                ReceiptLookup::Unknown { problem, .. } => {
                    Some(Err(problem.unwrap_or_else(|| unknown(&operation.id))))
                }
                ReceiptLookup::Missing => {
                    return Err(NodeError::internal("Missing workflow bridge receipt").into());
                }
            };
            if prior.is_some() {
                return Ok(WriteOutcome::new(prior));
            }
            let now = now_ms().map_err(NodeError::from)?;
            match &saved {
                Ok(value) => operation.succeed(tx, now, value)?,
                Err(problem) if lost => {
                    operation.unknown(tx, now, Some(&NodeError(problem.clone())))?
                }
                Err(problem) => operation.fail(tx, now, &NodeError(problem.clone()))?,
            }
            let event = publish_operation_finished(tx, &caller.run_id, &operation.id, now)?;
            if stop_attempt {
                interrupt_if_active(tx, &caller, now, fence.as_ref())?;
            }
            Ok(WriteOutcome::with_events(None, vec![event]))
        })
        .await?;
    settled.unwrap_or(result)
}

async fn interrupt(state: &NodeState, access: &WorkflowAccess) -> Result<()> {
    let caller = access.clone();
    let fence = state.workflows.attempt_fence(access).await;
    state
        .operations
        .record_proof(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            interrupt_if_active(tx, &caller, now, fence.as_ref())?;
            Ok(WriteOutcome::new(()))
        })
        .await
}

fn interrupt_if_active(
    tx: &rusqlite::Transaction<'_>,
    access: &WorkflowAccess,
    now: i64,
    fence: Option<&WorkflowAttemptFence>,
) -> Result<()> {
    match access.require_active(tx, now) {
        Ok(()) => interrupt_in_tx(tx, access, now, fence),
        Err(error) if error.code() == ErrorCode::Unauthorized => Ok(()),
        Err(error) => Err(error),
    }
}

fn unknown(id: &OperationId) -> NodeError {
    NodeError::new(
        ErrorCode::DeliveryUnknown,
        "The Hub could not confirm the workflow operation",
    )
    .with_extension("operation_id", id.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_authorization_failure_does_not_look_like_a_stale_run_token() {
        let unauthorized = || NodeError::new(ErrorCode::Unauthorized, "Unauthorized");
        assert!(matches!(
            EffectError::from(unauthorized()),
            EffectError::Stale(_)
        ));
        assert!(matches!(
            EffectError::from(hub_problem(unauthorized())),
            EffectError::Failed(error) if error.code() == ErrorCode::Forbidden
        ));
        assert!(matches!(
            EffectError::from(hub_problem(NodeError::new(
                ErrorCode::DeliveryUnknown,
                "Unknown"
            ))),
            EffectError::Unconfirmed
        ));
    }
}
