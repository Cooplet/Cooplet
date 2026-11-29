use std::{future::pending as wait_forever, time::Duration};

use cooplet_protocol::{
    ErrorCode, EventKind, MessageId, NodeRequestCaller, NodeRpcOperation, NodeRpcOutcome,
    NodeRpcResult, QuestionPayload, WorkflowQuestionDecision,
};
use cooplet_storage::WriteOutcome;
use rusqlite::params;
use tokio::sync::{broadcast, watch};

use crate::{
    auth::WorkflowAccess,
    error::{NodeError, Result},
    http::NodeState,
    now_ms,
    operations::Operation,
};

use super::{Decision, Pending, Phase, Route, WatchLease, expired, finish, pending};
use crate::workflows::hub_problem;

const FIRST_TRANSPORT_RETRY: Duration = Duration::from_millis(50);
const MAX_TRANSPORT_RETRY: Duration = Duration::from_secs(3);

pub(super) async fn run(
    state: NodeState,
    access: WorkflowAccess,
    operation: Operation,
    question: QuestionPayload,
    route: Route,
    mut closing: watch::Receiver<bool>,
    _lease: WatchLease,
) {
    let mut shutdown = state.shutdown.subscribe();
    let work = async {
        let mut backoff = FIRST_TRANSPORT_RETRY;
        loop {
            let result = match route {
                Route::Local { deadline_ms } => {
                    watch_local(&state, &access, &operation, deadline_ms).await
                }
                Route::Hub {
                    admission_deadline_ms,
                } => {
                    watch_hub(
                        &state,
                        &access,
                        &operation,
                        &question,
                        admission_deadline_ms,
                    )
                    .await
                }
            };
            match result {
                // The only observer of an admitted question stays attached until
                // it can read and settle the receipt, or its attempt is closed.
                Err(error)
                    if retryable_read(error.code()) || error.code() == ErrorCode::StorageFull =>
                {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_TRANSPORT_RETRY);
                }
                other => break other,
            }
        }
    };
    let result = tokio::select! {
        biased;
        _ = closing.wait_for(|closed| *closed) => return,
        _ = shutdown.wait_for(|closed| *closed) => return,
        result = work => result,
    };
    if let Err(error) = result
        && error.code() != ErrorCode::Unauthorized
    {
        tracing::warn!(
            run_id = %access.run_id,
            operation_id = %operation.id,
            %error,
            "Could not settle workflow question"
        );
    }
}

async fn watch_local(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    deadline_ms: i64,
) -> Result<()> {
    let mut events = state.db.subscribe();
    let mut uncertain_commit = state.db.subscribe_uncertain_commits();
    while pending(state, access, &operation.id).await?.is_some() {
        let delay = until(deadline_ms)?;
        if delay.is_zero() {
            return finish(state, access, operation, expired()).await;
        }
        tokio::select! {
            () = tokio::time::sleep(delay) => {},
            changed = uncertain_commit.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
            _ = wait_for_operation_event(&mut events, &access.run_id) => {}
        }
    }
    Ok(())
}

async fn wait_for_operation_event(
    events: &mut broadcast::Receiver<cooplet_storage::EventNotice>,
    run: &cooplet_protocol::RunId,
) {
    loop {
        match events.recv().await {
            Ok(event)
                if event.kind != EventKind::WorkflowOperationFinished
                    || event.aggregate_id.as_ref() != run.as_str() => {}
            _ => return,
        }
    }
}

async fn watch_hub(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    question: &QuestionPayload,
    admission_deadline_ms: i64,
) -> Result<()> {
    let mut committed = state.bridge.workflow_connection_changes();
    let mut hints = state.bridge.workflow_answer_hints();
    let mut backoff = FIRST_TRANSPORT_RETRY;
    loop {
        let connected = committed.borrow_and_update().is_some();
        let Some(current) = pending(state, access, &operation.id).await? else {
            return Ok(());
        };
        let admission_delay = (current.phase == Phase::Accepted)
            .then(|| until(admission_deadline_ms))
            .transpose()?;
        if admission_delay.is_some_and(|delay| delay.is_zero()) {
            return finish(state, access, operation, expired()).await;
        }
        let message_id = current.message_id.clone();
        let outcome = if connected {
            advance_hub(state, access, operation, question, current).await?
        } else {
            Progress::Wait(message_id.clone(), admission_delay)
        };
        let (message_id, delay) = match outcome {
            Progress::Done(decision) => return finish(state, access, operation, decision).await,
            Progress::Wait(message_id, delay) => {
                backoff = FIRST_TRANSPORT_RETRY;
                (message_id, delay)
            }
            Progress::Retry => {
                let wait = admission_delay.map_or(backoff, |delay| delay.min(backoff));
                backoff = (backoff * 2).min(MAX_TRANSPORT_RETRY);
                (message_id, Some(wait))
            }
        };
        tokio::select! {
            changed = committed.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
            () = wait_for_hint(&mut hints, message_id.as_ref()) => {}
            () = sleep_or_wait(delay) => {}
        }
    }
}

async fn sleep_or_wait(delay: Option<Duration>) {
    match delay {
        Some(delay) => tokio::time::sleep(delay).await,
        None => wait_forever().await,
    }
}

async fn wait_for_hint(hints: &mut broadcast::Receiver<MessageId>, message_id: Option<&MessageId>) {
    loop {
        match hints.recv().await {
            Ok(hint) if message_id.is_some_and(|id| *id != hint) => {}
            Err(broadcast::error::RecvError::Closed) => wait_forever::<()>().await,
            _ => return,
        }
    }
}

enum Progress {
    Done(Decision),
    Wait(Option<MessageId>, Option<Duration>),
    Retry,
}

async fn advance_hub(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    question: &QuestionPayload,
    mut current: Pending,
) -> Result<Progress> {
    let caller = match state.bridge.workflow_caller(&access.run_id).await {
        Ok(caller) => caller,
        Err(error) if retryable_read(error.code()) => return Ok(Progress::Retry),
        Err(error) => return Ok(Progress::Done(Decision::Failed(hub_problem(error).0))),
    };
    if current.phase == Phase::Accepted {
        let admission = state.workflows.admission(access).await?;
        if !transition(state, access, operation, Transition::Claim).await? {
            return Ok(Progress::Retry);
        }
        let response = state
            .bridge
            .request_with_admission(
                caller.clone(),
                NodeRpcOperation::WorkflowAsk {
                    operation_key: operation.key.clone(),
                    question: question.clone(),
                },
                admission,
            )
            .await;
        match response {
            Ok(response) => match response.outcome {
                NodeRpcOutcome::Result {
                    result: NodeRpcResult::WorkflowAsk { body },
                } => {
                    current.message_id = Some(body.message_id.clone());
                    transition(
                        state,
                        access,
                        operation,
                        Transition::Record(body.message_id),
                    )
                    .await?;
                }
                NodeRpcOutcome::Problem { problem } => match send_rejection(problem.code) {
                    SendRejection::Rearm => {
                        transition(state, access, operation, Transition::Unclaim).await?;
                        return Ok(Progress::Retry);
                    }
                    SendRejection::Probe => {}
                    SendRejection::Terminal => {
                        return Ok(Progress::Done(Decision::Failed(
                            hub_problem(NodeError(Box::new(problem))).0,
                        )));
                    }
                },
                _ => {}
            },
            Err(error) if definite_transport_rejection(error.code()) => {
                transition(state, access, operation, Transition::Unclaim).await?;
                return Ok(Progress::Retry);
            }
            Err(error) if error.code() == ErrorCode::DeliveryUnknown => {}
            Err(error) => return Ok(Progress::Done(Decision::Failed(hub_problem(error).0))),
        }
    }
    inspect_hub(state, access, operation, caller, current.message_id).await
}

async fn inspect_hub(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    caller: NodeRequestCaller,
    message_id: Option<MessageId>,
) -> Result<Progress> {
    let response = state
        .bridge
        .request(
            caller,
            NodeRpcOperation::WorkflowAskStatus {
                operation_key: operation.key.clone(),
                request_sha256: operation.hash.clone(),
                message_id: message_id.clone(),
            },
        )
        .await;
    let decision = match response {
        Ok(response) => match response.outcome {
            NodeRpcOutcome::Result {
                result: NodeRpcResult::WorkflowAskStatus { decision },
            } => decision,
            NodeRpcOutcome::Problem { problem } => {
                let error = NodeError(Box::new(problem));
                return if retryable_read(error.code()) {
                    Ok(Progress::Retry)
                } else {
                    Ok(Progress::Done(Decision::Failed(hub_problem(error).0)))
                };
            }
            _ => return Ok(Progress::Done(Decision::Unknown)),
        },
        Err(error) if retryable_read(error.code()) => return Ok(Progress::Retry),
        Err(error) => return Ok(Progress::Done(Decision::Failed(hub_problem(error).0))),
    };
    Ok(match decision {
        WorkflowQuestionDecision::Pending {
            message_id: id,
            wait_ms,
        } => {
            if message_id.is_none() {
                transition(state, access, operation, Transition::Record(id.clone())).await?;
            }
            Progress::Wait(Some(id), Some(Duration::from_millis(wait_ms)))
        }
        WorkflowQuestionDecision::Answered { answer } => Progress::Done(Decision::Answer(answer)),
        WorkflowQuestionDecision::Expired {} => Progress::Done(expired()),
        WorkflowQuestionDecision::Missing {} => Progress::Done(Decision::Unknown),
    })
}

#[derive(Debug, PartialEq, Eq)]
enum SendRejection {
    Rearm,
    Probe,
    Terminal,
}

fn send_rejection(code: ErrorCode) -> SendRejection {
    match code {
        // The Hub emits these before the question write is admitted.
        ErrorCode::BridgeUnavailable | ErrorCode::RateLimited | ErrorCode::Overloaded => {
            SendRejection::Rearm
        }
        // The write may already have run. Only an authoritative read can settle it.
        ErrorCode::DeliveryUnknown | ErrorCode::OperationInProgress | ErrorCode::InternalError => {
            SendRejection::Probe
        }
        _ => SendRejection::Terminal,
    }
}

fn definite_transport_rejection(code: ErrorCode) -> bool {
    matches!(code, ErrorCode::BridgeUnavailable | ErrorCode::RateLimited)
}

fn retryable_read(code: ErrorCode) -> bool {
    code.default_retryable() || code == ErrorCode::DeliveryUnknown
}

#[derive(Clone)]
enum Transition {
    Claim,
    Unclaim,
    Record(MessageId),
}

async fn transition(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    transition: Transition,
) -> Result<bool> {
    let access = access.clone();
    let id = operation.id.clone();
    state
        .operations
        .finalize(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            access.require_active(tx, now)?;
            let rows = match &transition {
                Transition::Claim => tx.execute(
                    "UPDATE operations SET state = 'in_progress', updated_at_ms = ?2
                     WHERE operation_id = ?1 AND state = 'accepted'",
                    params![id.as_str(), now],
                ),
                Transition::Unclaim => tx.execute(
                    "UPDATE operations SET state = 'accepted', updated_at_ms = ?2
                     WHERE operation_id = ?1 AND state = 'in_progress' AND resource_id IS NULL",
                    params![id.as_str(), now],
                ),
                Transition::Record(message_id) => tx.execute(
                    "UPDATE operations SET resource_id = ?3, updated_at_ms = ?2
                     WHERE operation_id = ?1 AND state = 'in_progress'
                       AND (resource_id IS NULL OR resource_id = ?3)",
                    params![id.as_str(), now, message_id.as_str()],
                ),
            }?;
            let outcome = WriteOutcome::new(rows == 1);
            if rows == 1 && matches!(transition, Transition::Claim) {
                return Ok(outcome.with_commit_witness(
                    "SELECT 1 FROM operations WHERE operation_id = ?1 AND state = 'in_progress'",
                    [id.to_string().into()],
                ));
            }
            Ok(outcome)
        })
        .await
}

fn until(deadline_ms: i64) -> Result<Duration> {
    let wait = deadline_ms.saturating_sub(now_ms()?);
    Ok(Duration::from_millis(
        u64::try_from(wait).unwrap_or_default(),
    ))
}

#[cfg(test)]
mod tests {
    use super::{SendRejection, retryable_read, send_rejection};
    use cooplet_protocol::ErrorCode;

    #[test]
    fn status_reads_retry_transient_errors_and_preserve_rejections() {
        assert!(retryable_read(ErrorCode::InternalError));
        assert!(retryable_read(ErrorCode::DeliveryUnknown));
        assert!(!retryable_read(ErrorCode::Forbidden));
        assert!(!retryable_read(ErrorCode::Unauthorized));
    }

    #[test]
    fn hub_ask_rearms_before_admission_and_only_probes_ambiguous_writes() {
        for code in [
            ErrorCode::BridgeUnavailable,
            ErrorCode::RateLimited,
            ErrorCode::Overloaded,
        ] {
            assert_eq!(send_rejection(code), SendRejection::Rearm);
        }
        for code in [
            ErrorCode::DeliveryUnknown,
            ErrorCode::OperationInProgress,
            ErrorCode::InternalError,
        ] {
            assert_eq!(send_rejection(code), SendRejection::Probe);
        }
        assert_eq!(
            send_rejection(ErrorCode::Forbidden),
            SendRejection::Terminal
        );
    }
}
