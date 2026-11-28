use axum::{Json as ResponseJson, extract::State};
use cooplet_protocol::{
    AggregateType, ErrorCode, EventKind, OperationId, PrincipalKind, ProblemDetails, RunId,
    WorkflowLogLevel, WorkflowRunState,
};
use cooplet_storage::WriteOutcome;
use http::{HeaderMap, StatusCode};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use utoipa::ToSchema;

use super::{
    Caller, Json, NodeState, OptionalJson, Path,
    extract::{idempotency_key, required_key},
    problem::{forbidden, invalid_request, payload_too_large},
    routes::EmptyRequest,
};
use crate::{
    auth::{Principal, WorkflowAccess},
    error::{NodeError, Result},
    now_ms,
    storage::{append_event, event_frame_too_large, json_encoded_len},
    workflows::{
        MAX_RESULT_BYTES, RESULT_BODY_LIMIT,
        lifecycle::{RunReceipt, RunRequest},
    },
};

pub(super) mod steps;

#[cfg(test)]
mod wire_tests;

#[derive(Serialize, ToSchema)]
pub(super) struct RunView {
    run_id: RunId,
    workflow_name: String,
    workspace_dir: String,
    #[schema(value_type = Object)]
    params: Value,
    state: WorkflowRunState,
    cleanup_unverified: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Value>,
    started_at_ms: i64,
    updated_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    finished_at_ms: Option<i64>,
}

#[derive(Deserialize, ToSchema)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum FinishRequest {
    Completed { result: Value },
    Failed { error: Value },
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct LogRequest {
    level: WorkflowLogLevel,
    message: String,
}

#[derive(Serialize, ToSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum OperationView {
    Pending {
        operation_id: OperationId,
    },
    Succeeded {
        operation_id: OperationId,
        result: Value,
    },
    Failed {
        operation_id: OperationId,
        problem: ProblemDetails,
    },
    Unknown {
        operation_id: OperationId,
        problem: ProblemDetails,
    },
}

#[utoipa::path(
    post, path = "/v1/workflows/runs", tag = "Workflows", security(("bearer" = [])),
    params(("Idempotency-Key" = String, Header)), request_body = RunRequest,
    responses((status = 201, description = "Workflow attempt registered", body = RunReceipt))
)]
pub(super) async fn start(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    headers: HeaderMap,
    Json(request): Json<RunRequest>,
) -> Result<(StatusCode, ResponseJson<RunReceipt>)> {
    require_operator(&caller)?;
    let key = required_key(&headers)?;
    let workflows = state.workflows.clone();
    let receipt = state
        .tasks
        .run(async move { workflows.start(caller.actor_id(), &key, request).await })
        .await?;
    Ok((StatusCode::CREATED, ResponseJson(receipt)))
}

#[utoipa::path(
    get, path = "/v1/workflows/runs/{run_id}", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path)),
    responses((status = 200, description = "Workflow run status and saved output", body = RunView))
)]
pub(super) async fn get(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
) -> Result<ResponseJson<RunView>> {
    let view =
        read_run(&state, &caller, run_id, |conn, run_id| {
            let stored = conn
            .query_row(
                "SELECT workflow_name, workspace_dir, params_json, state, result_json, error_json,
                        started_at_ms, updated_at_ms, finished_at_ms
                 FROM workflow_runs WHERE run_id = ?1",
                [run_id.as_str()],
                |row| {
                    Ok((
                        row.get(0)?, row.get(1)?, row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?, row.get::<_, Option<String>>(4)?,
                        row.get::<_, Option<String>>(5)?, row.get(6)?, row.get(7)?,
                        row.get::<_, Option<i64>>(8)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(run_not_found)?;
            let (
                workflow_name,
                workspace_dir,
                params_json,
                state,
                result,
                error,
                started_at_ms,
                updated_at_ms,
                finished_at_ms,
            ) = stored;
            let state = state.parse().map_err(NodeError::internal)?;
            let running = state == WorkflowRunState::Running;
            let cleanup_unverified =
                state == WorkflowRunState::Interrupted && finished_at_ms.is_none();
            let mut error = if running {
                None
            } else {
                error.as_deref().map(decode).transpose()?
            };
            if cleanup_unverified && let Some(Value::Object(error)) = &mut error {
                error.remove("worker_cleanup_confirmed");
            }
            Ok(RunView {
                run_id,
                workflow_name,
                workspace_dir,
                params: decode(&params_json)?,
                state,
                cleanup_unverified,
                result: if running {
                    None
                } else {
                    result.as_deref().map(decode).transpose()?
                },
                error,
                started_at_ms,
                updated_at_ms,
                finished_at_ms,
            })
        })
        .await?;
    Ok(ResponseJson(view))
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/cancel", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("Idempotency-Key" = String, Header)),
    request_body = Option<EmptyRequest>,
    responses((status = 200, description = "Workflow cancellation receipt", body = RunReceipt))
)]
pub(super) async fn cancel(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    headers: HeaderMap,
    OptionalJson(_): OptionalJson<EmptyRequest>,
) -> Result<ResponseJson<RunReceipt>> {
    require_operator(&caller)?;
    let key = required_key(&headers)?;
    let workflows = state.workflows.clone();
    Ok(ResponseJson(
        state
            .tasks
            .run(async move { workflows.cancel(caller.actor_id(), &key, run_id).await })
            .await?,
    ))
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/resume", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("Idempotency-Key" = String, Header)),
    request_body = Option<EmptyRequest>,
    responses((status = 200, description = "Workflow continuation receipt", body = RunReceipt))
)]
pub(super) async fn resume(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    headers: HeaderMap,
    OptionalJson(_): OptionalJson<EmptyRequest>,
) -> Result<ResponseJson<RunReceipt>> {
    require_operator(&caller)?;
    let key = required_key(&headers)?;
    let workflows = state.workflows.clone();
    Ok(ResponseJson(
        state
            .tasks
            .run(async move { workflows.resume(caller.actor_id(), &key, run_id).await })
            .await?,
    ))
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/finish", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path)), request_body = FinishRequest,
    responses((status = 204, description = "Worker output saved for finalization"))
)]
pub(super) async fn finish(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    Json(request): Json<FinishRequest>,
) -> Result<StatusCode> {
    let access = caller.workflow_access(&run_id)?;
    let (result, error) = match request {
        FinishRequest::Completed { result } => (Some(encode_result(&result)?), None),
        FinishRequest::Failed { error } => (None, Some(encode_result(&error)?)),
    };
    state
        .db
        .write::<_, NodeError, _>(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            access.require_active(tx, now)?;
            let current: (Option<String>, Option<String>) = tx.query_row(
                "SELECT result_json, error_json FROM workflow_runs WHERE run_id = ?1",
                [run_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if current.0.is_some() || current.1.is_some() {
                if current != (result, error) {
                    return Err(
                        checkpoint_conflict("The worker already saved a different output").into(),
                    );
                }
            } else {
                tx.execute(
                    "UPDATE workflow_runs SET result_json = ?2, error_json = ?3, updated_at_ms = ?4
                     WHERE run_id = ?1",
                    params![run_id.as_str(), result, error, now],
                )?;
            }
            Ok(WriteOutcome::new(()))
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/logs", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path)), request_body = LogRequest,
    responses((status = 204, description = "Workflow log recorded"))
)]
pub(super) async fn log(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    Json(request): Json<LogRequest>,
) -> Result<StatusCode> {
    let access = caller.workflow_access(&run_id)?;
    state
        .db
        .write::<_, NodeError, _>(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            access.require_active(tx, now)?;
            let notice = append_event(
                tx,
                now,
                EventKind::WorkflowLog,
                AggregateType::WorkflowRun,
                run_id.as_str(),
                Some(run_id.as_str()),
                json!({ "run_id": run_id, "level": request.level, "message": request.message }),
            )
            .map_err(|error| {
                if event_frame_too_large(&error) {
                    payload_too_large()
                } else {
                    error.into()
                }
            })?;
            Ok(WriteOutcome::with_events((), vec![notice]))
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get, path = "/v1/workflows/runs/{run_id}/operations/{operation_id}", tag = "Workflows",
    security(("bearer" = [])), params(("run_id" = RunId, Path), ("operation_id" = OperationId, Path),
        ("Idempotency-Key" = Option<String>, Header, description = "If supplied, the receipt must match this effect key")),
    responses((status = 200, description = "Authoritative operation outcome", body = OperationView),
        (status = 404, description = "No matching workflow operation", body = ProblemDetails, content_type = "application/problem+json"))
)]
pub(super) async fn operation(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, operation_id)): Path<(RunId, OperationId)>,
    headers: HeaderMap,
) -> Result<ResponseJson<OperationView>> {
    let key = idempotency_key(&headers, false)?.map(str::to_owned);
    let view = read_run(&state, &caller, run_id, move |conn, run_id| {
        let (state, result, error): (String, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT state, result_json, error_json FROM operations
                 WHERE operation_id = ?1 AND actor_id = ?2
                   AND (?3 IS NULL OR operation_key = ?3)
                   AND EXISTS (SELECT 1 FROM workflow_runs WHERE run_id = ?2)",
                params![operation_id.as_str(), run_id.as_str(), key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| {
                NodeError::new(ErrorCode::NotFound, "The workflow operation was not found")
            })?;
        match state.as_str() {
            "accepted" | "in_progress" => Ok(OperationView::Pending { operation_id }),
            "succeeded" => Ok(OperationView::Succeeded {
                operation_id,
                result: decode_required(result.as_deref())?,
            }),
            "failed" => Ok(OperationView::Failed {
                operation_id,
                problem: decode_required(error.as_deref())?,
            }),
            "unknown" => {
                let problem = match error {
                    Some(error) => decode(&error)?,
                    None => {
                        *NodeError::new(
                            ErrorCode::DeliveryUnknown,
                            "The operation may have taken effect",
                        )
                        .with_extension("operation_id", operation_id.as_str())
                        .0
                    }
                };
                Ok(OperationView::Unknown {
                    operation_id,
                    problem,
                })
            }
            _ => Err(NodeError::internal("Invalid stored operation state")),
        }
    })
    .await?;
    Ok(ResponseJson(view))
}

fn require_operator(caller: &Principal) -> Result<()> {
    if caller.kind() == PrincipalKind::Operator && caller.can_manage() {
        Ok(())
    } else {
        Err(forbidden())
    }
}

fn read_access(caller: &Principal, run_id: &RunId) -> Result<Option<WorkflowAccess>> {
    if caller.kind() == PrincipalKind::Operator && caller.can_read_all() {
        Ok(None)
    } else {
        caller.workflow_access(run_id).map(Some)
    }
}

async fn read_run<T: Send + 'static>(
    state: &NodeState,
    caller: &Principal,
    run_id: RunId,
    read: impl FnOnce(&Connection, RunId) -> Result<T> + Send + 'static,
) -> Result<T> {
    let access = read_access(caller, &run_id)?;
    state
        .reads
        .read(move |conn| {
            Ok((|| {
                let tx = conn.unchecked_transaction()?;
                if let Some(access) = access {
                    access.require_active(&tx, now_ms()?)?;
                }
                read(&tx, run_id)
            })())
        })
        .await?
}

fn run_not_found() -> NodeError {
    NodeError::new(ErrorCode::NotFound, "The workflow run was not found")
}

fn checkpoint_conflict(detail: &str) -> NodeError {
    NodeError::new(ErrorCode::OperationConflict, detail)
}

fn encode_result(value: &Value) -> Result<String> {
    let json = serde_json::to_string(value).map_err(NodeError::internal)?;
    if json.len() > MAX_RESULT_BYTES {
        return Err(payload_too_large().with_extension("limit_bytes", MAX_RESULT_BYTES));
    }
    Ok(json)
}

fn require_step_key(key: &str) -> Result<()> {
    cooplet_protocol::validate_step_key(key).map_err(|_| {
        invalid_request("Step keys must contain 1 to 128 ASCII letters, digits or ._:-")
    })
}

fn decode<T: DeserializeOwned>(json: &str) -> Result<T> {
    serde_json::from_str(json).map_err(NodeError::internal)
}

fn decode_required<T: DeserializeOwned>(json: Option<&str>) -> Result<T> {
    decode(json.ok_or_else(|| NodeError::internal("Missing stored operation outcome"))?)
}
