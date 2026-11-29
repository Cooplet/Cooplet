use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use axum::{
    extract::State,
    response::{IntoResponse, Response},
};
use cooplet_protocol::{
    AnswerPayload, ErrorCode, MessageId, OperationId, QuestionPayload, RunId, TokenId,
    WorkflowLaunchOrigin, canonical_sha256,
};
use cooplet_storage::{WriteError, WriteOutcome};
use http::HeaderMap;
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::{
    auth::WorkflowAccess,
    delivery::{local_workflow_deadline, reserve_workflow_question},
    error::{NodeError, Result},
    http::{Caller, Json, NodeState, Path, required_key},
    now_ms,
    operations::{Operation, ReceiptLookup, serialize_problem},
};

use super::{
    lifecycle::{WorkflowAttemptFence, interrupt_in_tx},
    pending_operation, publish_operation_finished,
};

mod watch;

pub(crate) const ASK_KIND: &str = "workflow.ask";

type WatchKey = (OperationId, TokenId);

#[derive(Clone, Default)]
pub(crate) struct AskWatchers(Arc<Mutex<HashSet<WatchKey>>>);

impl AskWatchers {
    fn register(&self, key: WatchKey) -> Option<WatchLease> {
        let inserted = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.clone());
        inserted.then(|| WatchLease {
            watchers: self.clone(),
            key,
        })
    }
}

struct WatchLease {
    watchers: AskWatchers,
    key: WatchKey,
}

impl Drop for WatchLease {
    fn drop(&mut self) {
        self.watchers
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.key);
    }
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/ask", tag = "Workflows",
    params(("run_id" = RunId, Path, description = "Workflow run ID"),
           ("Idempotency-Key" = String, Header, description = "Stable key for this question")),
    request_body = QuestionPayload,
    responses(
        (status = 200, description = "Authoritative answer.", body = AnswerPayload),
        (status = 202, description = "Question pending.", body = super::PendingOperation),
        (status = 400, description = "Invalid question.", body = cooplet_protocol::ProblemDetails, content_type = "application/problem+json"),
        (status = 401, description = "Invalid workflow credential.", body = cooplet_protocol::ProblemDetails, content_type = "application/problem+json"),
        (status = 403, description = "The run cannot ask this question.", body = cooplet_protocol::ProblemDetails, content_type = "application/problem+json"),
        (status = 409, description = "Conflicting key or expired question.", body = cooplet_protocol::ProblemDetails, content_type = "application/problem+json"),
        (status = 503, description = "Service unavailable or delivery unknown.", body = cooplet_protocol::ProblemDetails, content_type = "application/problem+json"),
    ),
    security(("bearer" = [])),
)]
pub(crate) async fn post(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    headers: HeaderMap,
    Json(question): Json<QuestionPayload>,
) -> Result<Response> {
    let access = caller.workflow_access(&run_id)?;
    let key = required_key(&headers)?;
    question
        .validate()
        .map_err(|error| NodeError::new(ErrorCode::InvalidRequest, error.to_string()))?;
    let operation = Operation {
        id: OperationId::generate()?,
        actor_id: run_id.to_string(),
        key,
        kind: ASK_KIND,
        hash: canonical_sha256(&question).map_err(NodeError::internal)?,
        bridge_origin: None,
    };
    state
        .tasks
        .clone()
        .run(begin(state, access, operation, question))
        .await
}

#[derive(Clone, Copy)]
enum Route {
    Local { deadline_ms: i64 },
    Hub { admission_deadline_ms: i64 },
}

enum Begin {
    Answer(Value),
    Pending(OperationId, Route),
    Unknown(NodeError),
}

async fn begin(
    state: NodeState,
    access: WorkflowAccess,
    mut operation: Operation,
    question: QuestionPayload,
) -> Result<Response> {
    let closing = state.workflows.attempt_closing(&access).await?;
    let fence = state.workflows.attempt_fence(&access).await;
    let reserve = || {
        let access = access.clone();
        let fence = fence.clone();
        let operation = operation.clone();
        let question = question.clone();
        state.operations.finalize(move |tx| {
            begin_in_tx(
                tx,
                &access,
                fence.as_ref(),
                operation.clone(),
                question.clone(),
            )
        })
    };
    let result = match reserve().await {
        Err(error) if error.code() == ErrorCode::DeliveryUnknown => {
            // Both local writes share a transaction. Replaying from the
            // journal can prove which result the disconnected writer left.
            match reserve().await {
                Err(replay) if replay.code() == ErrorCode::Unauthorized => {
                    if saved_unknown(&state, &operation).await {
                        state.workflows.interrupt(&access).await;
                    }
                    return Err(replay);
                }
                replay => replay?,
            }
        }
        other => other?,
    };
    match result {
        Begin::Answer(answer) => Ok(axum::Json(answer).into_response()),
        Begin::Unknown(error) => {
            state.workflows.interrupt(&access).await;
            Err(error)
        }
        Begin::Pending(id, route) => {
            operation.id = id.clone();
            if let Some(lease) = state
                .ask_watchers
                .register((id.clone(), access.token_id.clone()))
            {
                tokio::spawn(watch::run(
                    state, access, operation, question, route, closing, lease,
                ));
            }
            Ok(pending_operation(id))
        }
    }
}

fn begin_in_tx(
    tx: &Transaction<'_>,
    access: &WorkflowAccess,
    fence: Option<&WorkflowAttemptFence>,
    operation: Operation,
    question: QuestionPayload,
) -> std::result::Result<WriteOutcome<Begin>, WriteError<NodeError>> {
    let now = now_ms().map_err(NodeError::from)?;
    access.require_active(tx, now)?;
    match operation.lookup_state(tx)? {
        ReceiptLookup::Succeeded(answer) => Ok(WriteOutcome::new(Begin::Answer(answer))),
        ReceiptLookup::Failed(error) => Err(error.into()),
        ReceiptLookup::Unknown { id, problem, .. } => {
            let error = problem.unwrap_or_else(|| unknown_outcome(&id));
            interrupt_in_tx(tx, access, now, fence)?;
            Ok(WriteOutcome::new(Begin::Unknown(error)))
        }
        ReceiptLookup::Pending { id, .. } => {
            let id = OperationId::parse(&id).map_err(NodeError::from)?;
            let created_at = tx.query_row(
                "SELECT created_at_ms FROM operations WHERE operation_id = ?1",
                [id.as_str()],
                |row| row.get(0),
            )?;
            let route = route(tx, &access.run_id, &question, created_at)?;
            Ok(WriteOutcome::new(Begin::Pending(id, route)))
        }
        ReceiptLookup::Missing => {
            if question.expires_at_ms.is_some_and(|expires| expires <= now) {
                return Err(NodeError::new(
                    ErrorCode::InvalidRequest,
                    "Question expiry must be in the future",
                )
                .into());
            }
            let route = route(tx, &access.run_id, &question, now)?;
            let events = match route {
                Route::Local { .. } => vec![reserve_workflow_question(
                    tx,
                    &operation,
                    &access.run_id.system_participant(),
                    question,
                    now,
                )?],
                Route::Hub { .. } => {
                    operation.reserve(tx, now, None)?;
                    tx.execute(
                        "UPDATE operations SET state = 'accepted' WHERE operation_id = ?1",
                        [operation.id.as_str()],
                    )?;
                    Vec::new()
                }
            };
            Ok(operation.confirm_reservation(WriteOutcome::with_events(
                Begin::Pending(operation.id.clone(), route),
                events,
            )))
        }
    }
}

fn route(
    tx: &Transaction<'_>,
    run: &RunId,
    question: &QuestionPayload,
    created_at: i64,
) -> Result<Route> {
    let origin = tx.query_row(
        "SELECT origin_json FROM workflow_runs WHERE run_id = ?1",
        [run.as_str()],
        |row| row.get::<_, Option<String>>(0),
    )?;
    if let Some(origin) = origin {
        let origin: WorkflowLaunchOrigin =
            serde_json::from_str(&origin).map_err(NodeError::internal)?;
        if origin.mailbox_participant_id.is_none() {
            return Err(NodeError::new(
                ErrorCode::Forbidden,
                "The workflow initiator has no mailbox on this Hub",
            )
            .with_extension("reason", "workflow_mailbox_missing"));
        }
        Ok(Route::Hub {
            admission_deadline_ms: local_workflow_deadline(question, created_at),
        })
    } else {
        Ok(Route::Local {
            deadline_ms: local_workflow_deadline(question, created_at),
        })
    }
}

#[derive(PartialEq, Eq)]
enum Phase {
    Accepted,
    InProgress,
}

struct Pending {
    phase: Phase,
    message_id: Option<MessageId>,
}

async fn pending(
    state: &NodeState,
    access: &WorkflowAccess,
    operation_id: &OperationId,
) -> Result<Option<Pending>> {
    let access = access.clone();
    let operation_id = operation_id.clone();
    state
        .reads
        .read(move |db| {
            let read = || -> Result<Option<Pending>> {
                access.require_active(db, now_ms()?)?;
                let row = db
                    .query_row(
                        "SELECT state, resource_id FROM operations
                         WHERE operation_id = ?1 AND actor_id = ?2 AND kind = ?3
                           AND state IN ('accepted', 'in_progress')",
                        params![operation_id.as_str(), access.run_id.as_str(), ASK_KIND],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                    )
                    .optional()?;
                row.map(|(phase, id)| {
                    Ok(Pending {
                        phase: if phase == "accepted" {
                            Phase::Accepted
                        } else {
                            Phase::InProgress
                        },
                        message_id: id.as_deref().map(MessageId::parse).transpose()?,
                    })
                })
                .transpose()
            };
            Ok(read())
        })
        .await?
}

#[derive(Clone)]
enum Decision {
    Answer(AnswerPayload),
    Failed(Box<cooplet_protocol::ProblemDetails>),
    Unknown,
}

fn expired() -> Decision {
    Decision::Failed(NodeError::new(ErrorCode::QuestionExpired, "The question has expired").0)
}

fn unknown_outcome(id: &str) -> NodeError {
    NodeError::new(
        ErrorCode::DeliveryUnknown,
        "The Hub could not confirm the outcome of the workflow question",
    )
    .with_extension("operation_id", id)
}

async fn finish(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    decision: Decision,
) -> Result<()> {
    let unknown = matches!(decision, Decision::Unknown);
    let fence = if unknown {
        state.workflows.attempt_fence(access).await
    } else {
        None
    };
    let write_access = access.clone();
    let write_operation = operation.clone();
    let committed = state
        .operations
        .record_proof(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            write_access.require_active(tx, now)?;
            if !matches!(
                write_operation.lookup_state(tx)?,
                ReceiptLookup::Pending { .. }
            ) {
                return Ok(WriteOutcome::new(false));
            }
            match &decision {
                Decision::Answer(answer) => write_operation.succeed(tx, now, answer)?,
                Decision::Failed(problem) => {
                    write_operation.fail(tx, now, &NodeError(problem.clone()))?
                }
                Decision::Unknown => {
                    write_operation.unknown(
                        tx,
                        now,
                        Some(&unknown_outcome(write_operation.id.as_str())),
                    )?;
                    interrupt_in_tx(tx, &write_access, now, fence.as_ref())?;
                }
            }
            let event =
                publish_operation_finished(tx, &write_access.run_id, &write_operation.id, now)?;
            Ok(WriteOutcome::with_events(true, vec![event]))
        })
        .await;
    if unknown {
        let interrupt = match &committed {
            Ok(updated) => *updated,
            Err(error) if error.code() == ErrorCode::DeliveryUnknown => {
                saved_unknown(state, operation).await
            }
            Err(_) => false,
        };
        if interrupt {
            state.workflows.interrupt(access).await;
            return Ok(());
        }
    }
    committed.map(|_| ())
}

async fn saved_unknown(state: &NodeState, operation: &Operation) -> bool {
    matches!(
        state.operations.lookup_state(operation).await,
        Ok(ReceiptLookup::Unknown { .. })
    )
}

/// Called when a run has reached a state from which it cannot resume.
pub(crate) fn retire_pending(tx: &Transaction<'_>, run: &RunId, now: i64) -> rusqlite::Result<()> {
    let error = NodeError::new(ErrorCode::Forbidden, "The workflow run has finished")
        .with_extension("reason", "workflow_finished");
    let json = serialize_problem(&error.0)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    tx.execute(
        "UPDATE operations SET state = 'failed', error_json = ?4, updated_at_ms = ?3
         WHERE actor_id = ?1 AND kind = ?2 AND state IN ('accepted', 'in_progress')",
        params![run.as_str(), ASK_KIND, now, json],
    )?;
    Ok(())
}
