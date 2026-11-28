use cooplet_protocol::{
    ErrorCode, NodeId, NodeRequestCaller, NodeRequestPayload, NodeResponsePayload,
    NodeRpcOperation, NodeRpcOutcome, NodeRpcResult, WorkflowBlobCaller, validate_idempotency_key,
    validate_sha256,
};

use crate::{
    AppState,
    auth::{attest_node_participant, attest_workflow_run},
    error::HubError,
    storage::sql::{read_tx, read_verified_tx_with_clock},
};

pub(crate) async fn dispatch_node_request(
    state: &AppState,
    node_id: &NodeId,
    generation: u64,
    epoch: u64,
    request: NodeRequestPayload,
) -> NodeResponsePayload {
    let outcome = match dispatch(
        state,
        node_id,
        generation,
        epoch,
        request.caller,
        request.operation,
    )
    .await
    {
        Ok(result) => NodeRpcOutcome::Result { result },
        Err(error) => NodeRpcOutcome::Problem {
            problem: error.into_problem(),
        },
    };
    NodeResponsePayload {
        request_id: request.request_id,
        outcome,
    }
}

async fn dispatch(
    state: &AppState,
    node_id: &NodeId,
    generation: u64,
    epoch: u64,
    caller: NodeRequestCaller,
    operation: NodeRpcOperation,
) -> Result<NodeRpcResult, HubError> {
    if matches!(caller, NodeRequestCaller::WorkflowRun { .. })
        && !state
            .bridge
            .workflow_session_current(node_id, generation, epoch)
    {
        return Err(HubError::new(
            ErrorCode::BridgeUnavailable,
            "The workflow bridge session has ended.",
        ));
    }
    let node_id = node_id.clone();
    let master = state.master.clone();
    let clock = state.wall_clock.clone();
    let caller = read_tx(&state.reads, move |db| match caller {
        NodeRequestCaller::Participant { participant_id } => {
            attest_node_participant(db, &node_id, &participant_id, Some((generation, epoch)))
        }
        NodeRequestCaller::WorkflowRun {
            run_id,
            attempt_generation,
            origin,
        } => {
            let bound = WorkflowBlobCaller {
                run_id,
                attempt_generation,
                generation,
                session_epoch: epoch,
                origin,
            };
            attest_workflow_run(db, &node_id, &bound, &master, clock())
        }
    })
    .await?;
    let workflow_only = matches!(
        &operation,
        NodeRpcOperation::WorkflowAttest { .. }
            | NodeRpcOperation::WorkflowReceipt { .. }
            | NodeRpcOperation::WorkflowThreadCreate { .. }
            | NodeRpcOperation::WorkflowAsk { .. }
            | NodeRpcOperation::WorkflowAskStatus { .. }
    );
    let workflow_allowed = workflow_only
        || matches!(
            &operation,
            NodeRpcOperation::ThreadPost { .. }
                | NodeRpcOperation::ThreadRead { .. }
                | NodeRpcOperation::ThreadPinSet { .. }
        );
    let scope_denied = if caller.is_workflow_run() {
        !workflow_allowed
    } else {
        workflow_only
    };
    if scope_denied {
        return Err(workflow_scope());
    }
    match operation {
        NodeRpcOperation::SendDirectMessage {
            operation_key,
            body,
        } => {
            let (_, body) =
                super::send_message(state, &caller, &operation_key, body.into()).await?;
            Ok(NodeRpcResult::SendDirectMessage { body: body.into() })
        }
        NodeRpcOperation::WorkflowAttest {} => Ok(NodeRpcResult::WorkflowAttest {}),
        NodeRpcOperation::WorkflowReceipt {
            operation_key,
            kind,
            request_sha256,
        } => {
            validate_idempotency_key(&operation_key)
                .map_err(|e| HubError::invalid(e.to_string()))?;
            validate_sha256(&request_sha256).map_err(|e| HubError::invalid(e.to_string()))?;
            let body = read_verified_tx_with_clock(
                &state.reads,
                &caller,
                state.wall_clock.clone(),
                move |tx, caller, now| match kind.as_str() {
                    "thread.create" | "thread.post" | "thread.pin.set" => {
                        crate::threads::workflow_receipt(
                            tx,
                            caller,
                            &operation_key,
                            &kind,
                            &request_sha256,
                            now,
                        )
                    }
                    "blob.put" => crate::blobs::workflow_upload_receipt(
                        tx,
                        caller,
                        &operation_key,
                        &kind,
                        &request_sha256,
                        now,
                    ),
                    _ => Err(HubError::invalid("This operation has no workflow receipt.")),
                },
            )
            .await?;
            Ok(NodeRpcResult::WorkflowReceipt { body })
        }
        NodeRpcOperation::WorkflowAsk {
            operation_key,
            question,
        } => super::workflow_questions::send(state, &caller, operation_key, question).await,
        NodeRpcOperation::WorkflowAskStatus {
            operation_key,
            request_sha256,
            message_id,
        } => {
            super::workflow_questions::status(
                state,
                &caller,
                operation_key,
                request_sha256,
                message_id,
            )
            .await
        }
        thread_op => crate::threads::dispatch_rpc(state, &caller, thread_op).await,
    }
}

fn workflow_scope() -> HubError {
    HubError::new(
        ErrorCode::Forbidden,
        "The bridge caller does not have this workflow scope.",
    )
}
