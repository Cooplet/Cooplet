//! Workflow-owned use of the Hub's existing Threads API.

mod journal;

use std::{collections::BTreeSet, time::Duration};

use axum::{
    Json as ResponseJson,
    extract::State,
    response::{IntoResponse, Response},
};
use cooplet_client::{BlobUploadSpec, ClientError, UploadVerification};
use cooplet_platform::AdmissionGuard;
use cooplet_protocol::{
    AttachmentRef, ErrorCode, MAX_THREAD_INITIAL_MEMBERS, MAX_THREAD_POST_ATTACHMENTS,
    NodeRpcOperation, NodeRpcResult, ProblemDetails, RunId, ThreadCreateRequest, ThreadId,
    ThreadMemberJoinRequest, ThreadPinSetRequest, ThreadPinView, ThreadPostReceipt,
    ThreadPostRequest, ThreadReadQuery, ThreadReadResponse, ThreadSummary, WorkflowThreadOwner,
    canonical_sha256,
};
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use crate::{
    auth::WorkflowAccess,
    error::{NodeError, Result},
    http::{Caller, Json, NodeState, Path, Query, blobs, required_key},
};

use super::{PendingOperation, pending_operation};
use journal::{Dispatch, JournalEntry, complete, confirm, reserve, rpc};

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowThreadCreateRequest {
    title: String,
    topic: Option<String>,
    #[serde(default)]
    members: Vec<String>,
    owner: Option<WorkflowThreadOwner>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowThreadPostRequest {
    body: String,
    #[serde(default)]
    mentions: Vec<String>,
    #[serde(default)]
    attachments: Vec<AttachmentRef>,
}

enum Mutation {
    Create {
        body: ThreadCreateRequest,
        owner: Option<WorkflowThreadOwner>,
    },
    Post {
        thread_id: ThreadId,
        body: ThreadPostRequest,
    },
    Pin {
        thread_id: ThreadId,
        pin_key: String,
        body: ThreadPinSetRequest,
    },
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/threads", tag = "Workflows",
    security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("Idempotency-Key" = String, Header)),
    request_body = WorkflowThreadCreateRequest,
    responses(
        (status = 200, description = "Thread created or replayed", body = ThreadSummary),
        (status = 202, description = "Thread creation is pending", body = PendingOperation),
        (status = 409, description = "Operation conflict", body = ProblemDetails, content_type = "application/problem+json")
    )
)]
pub(crate) async fn create(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    headers: HeaderMap,
    Json(input): Json<WorkflowThreadCreateRequest>,
) -> Result<Response> {
    let access = caller.workflow_access(&run_id)?;
    if input.members.len() > MAX_THREAD_INITIAL_MEMBERS {
        return Err(invalid("A thread can have at most 64 initial members"));
    }
    let body = ThreadCreateRequest {
        title: input.title,
        topic: input.topic,
        creator_handle: None,
        members: input
            .members
            .into_iter()
            .map(|member_key| ThreadMemberJoinRequest {
                member_key,
                handle: None,
                role: None,
                wake_policy: None,
                delivery_mode: None,
            })
            .collect(),
    };
    mutate(
        state,
        access,
        required_key(&headers)?,
        Mutation::Create {
            body,
            owner: input.owner,
        },
    )
    .await
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/threads/{id}/posts", tag = "Workflows",
    security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("id" = ThreadId, Path), ("Idempotency-Key" = String, Header)),
    request_body = WorkflowThreadPostRequest,
    responses(
        (status = 200, description = "Post created or replayed", body = ThreadPostReceipt),
        (status = 202, description = "Post is pending", body = PendingOperation),
        (status = 409, description = "Operation conflict", body = ProblemDetails, content_type = "application/problem+json")
    )
)]
pub(crate) async fn post(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, thread_id)): Path<(RunId, ThreadId)>,
    headers: HeaderMap,
    Json(input): Json<WorkflowThreadPostRequest>,
) -> Result<Response> {
    let access = caller.workflow_access(&run_id)?;
    if input.attachments.len() > MAX_THREAD_POST_ATTACHMENTS {
        return Err(invalid("A thread post can have at most 64 attachments"));
    }
    let mut seen = BTreeSet::new();
    for attachment in &input.attachments {
        attachment
            .validate()
            .map_err(|error| invalid(error.to_string()))?;
        if !seen.insert(&attachment.blob_id) {
            return Err(invalid("An attachment was specified more than once"));
        }
    }
    let body = ThreadPostRequest {
        body: input.body,
        mentions: input.mentions,
        attachments: input.attachments,
        question: None,
        answer: None,
        in_reply_to: None,
    };
    mutate(
        state,
        access,
        required_key(&headers)?,
        Mutation::Post { thread_id, body },
    )
    .await
}

#[utoipa::path(
    get, path = "/v1/workflows/runs/{run_id}/threads/{id}/posts", tag = "Workflows",
    security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("id" = ThreadId, Path), ThreadReadQuery),
    responses(
        (status = 200, description = "Thread posts", body = ThreadReadResponse),
        (status = 404, description = "Thread unavailable to this run", body = ProblemDetails, content_type = "application/problem+json"),
        (status = 410, description = "Thread history requires resynchronization", body = ProblemDetails, content_type = "application/problem+json")
    )
)]
pub(crate) async fn read(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, thread_id)): Path<(RunId, ThreadId)>,
    Query(query): Query<ThreadReadQuery>,
) -> Result<ResponseJson<ThreadReadResponse>> {
    let access = caller.workflow_access(&run_id)?;
    let admission = state.workflows.admission(&access).await?;
    match rpc(
        &state,
        &access,
        NodeRpcOperation::ThreadRead { thread_id, query },
        &admission,
    )
    .await??
    {
        NodeRpcResult::ThreadRead { body } => Ok(ResponseJson(body)),
        _ => Err(NodeError::new(
            ErrorCode::BridgeUnavailable,
            "The Hub returned an unexpected thread read response",
        )),
    }
}

#[utoipa::path(
    put, path = "/v1/workflows/runs/{run_id}/threads/{id}/pins/{pin_key}", tag = "Workflows",
    security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("id" = ThreadId, Path), ("pin_key" = String, Path), ("Idempotency-Key" = String, Header)),
    request_body = ThreadPinSetRequest,
    responses(
        (status = 200, description = "Pin written or replayed", body = ThreadPinView),
        (status = 202, description = "Pin write is pending", body = PendingOperation),
        (status = 409, description = "Pin version or operation conflict", body = ProblemDetails, content_type = "application/problem+json")
    )
)]
pub(crate) async fn pin(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, thread_id, pin_key)): Path<(RunId, ThreadId, String)>,
    headers: HeaderMap,
    Json(body): Json<ThreadPinSetRequest>,
) -> Result<Response> {
    let access = caller.workflow_access(&run_id)?;
    mutate(
        state,
        access,
        required_key(&headers)?,
        Mutation::Pin {
            thread_id,
            pin_key,
            body,
        },
    )
    .await
}

async fn mutate(
    state: NodeState,
    access: WorkflowAccess,
    key: String,
    effect: Mutation,
) -> Result<Response> {
    let admission = state.workflows.admission(&access).await?;
    let guard = match effect.guard(&state, &access, &key) {
        Ok(guard) => guard,
        Err(problem) if problem.code() == ErrorCode::OperationInProgress => {
            if let Some(id) = problem
                .0
                .extensions
                .get("operation_id")
                .and_then(Value::as_str)
                && let Ok(id) = cooplet_protocol::OperationId::parse(id)
            {
                return Ok(pending_operation(id));
            }
            return Err(problem);
        }
        Err(problem) => return Err(problem),
    };
    let entry = match reserve(&state, &access, guard).await? {
        JournalEntry::Settled(result) => {
            return result.map(|value| ResponseJson(value).into_response());
        }
        JournalEntry::Active(active) => active,
    };
    let operation_id = entry.guard.operation.id.clone();
    let tasks = state.tasks.clone();
    let mut work = tokio::spawn(async move {
        tasks
            .run(async move {
                let journal::Active { guard, dispatched } = entry;
                let operation = &guard.operation;
                let result = match dispatched.as_ref() {
                    Some(dispatch) => {
                        confirm(&state, &access, &admission, operation, dispatch).await
                    }
                    None => effect.apply(&state, &access, &admission, operation).await,
                };
                complete(&state, &access, operation, result, true).await
            })
            .await
    });
    tokio::select! {
        result = &mut work => result.map_err(NodeError::internal)?.map(|value| ResponseJson(value).into_response()),
        () = tokio::time::sleep(Duration::from_millis(850)) => Ok(pending_operation(operation_id)),
    }
}

impl Mutation {
    fn guard(
        &self,
        state: &NodeState,
        access: &WorkflowAccess,
        key: &str,
    ) -> Result<crate::operations::OperationGuard> {
        let actor = access.run_id.as_str();
        match self {
            Self::Create { body, owner } => {
                state
                    .operations
                    .guard(actor, key, "workflow.thread.create", &(body, owner))
            }
            Self::Post { thread_id, body } => {
                state
                    .operations
                    .guard(actor, key, "workflow.thread.post", &(thread_id, body))
            }
            Self::Pin {
                thread_id,
                pin_key,
                body,
            } => state.operations.guard(
                actor,
                key,
                "workflow.thread.pin",
                &(thread_id, pin_key, body),
            ),
        }
    }

    async fn apply(
        self,
        state: &NodeState,
        access: &WorkflowAccess,
        admission: &AdmissionGuard,
        operation: &crate::operations::Operation,
    ) -> journal::EffectResult {
        let operation_key = operation.key.clone();
        let prepared = match self {
            Self::Create { body, owner } => {
                let dispatch = Dispatch::for_thread("thread.create", None, &(&body, &owner))?;
                (
                    dispatch,
                    NodeRpcOperation::WorkflowThreadCreate {
                        operation_key,
                        body,
                        owner,
                    },
                )
            }
            Self::Post {
                thread_id,
                mut body,
            } => {
                let mut relayed = Vec::with_capacity(body.attachments.len());
                for (ordinal, attachment) in body.attachments.iter().enumerate() {
                    relayed.push(
                        relay_attachment(
                            state,
                            access,
                            admission,
                            &operation.key,
                            ordinal,
                            attachment,
                        )
                        .await?,
                    );
                }
                body.attachments = relayed;
                let dispatch = Dispatch::for_thread("thread.post", Some(&thread_id), &body)?;
                (
                    dispatch,
                    NodeRpcOperation::ThreadPost {
                        thread_id,
                        operation_key,
                        body,
                    },
                )
            }
            Self::Pin {
                thread_id,
                pin_key,
                body,
            } => {
                let dispatch =
                    Dispatch::for_thread("thread.pin.set", Some(&thread_id), &(&pin_key, &body))?;
                (
                    dispatch,
                    NodeRpcOperation::ThreadPinSet {
                        thread_id,
                        pin_key,
                        operation_key,
                        body,
                    },
                )
            }
        };
        let (dispatch, request) = prepared;
        journal::send_thread(state, access, admission, operation, dispatch, request).await
    }
}

async fn relay_attachment(
    state: &NodeState,
    access: &WorkflowAccess,
    admission: &AdmissionGuard,
    parent_key: &str,
    ordinal: usize,
    local: &AttachmentRef,
) -> std::result::Result<AttachmentRef, journal::EffectError> {
    let upload_key = upload_key(parent_key, ordinal, local)?;
    let guard = state.operations.guard(
        access.run_id.as_str(),
        &upload_key,
        "workflow.thread.blob",
        local,
    )?;
    let entry = match reserve(state, access, guard).await? {
        JournalEntry::Settled(result) => {
            if matches!(&result, Err(error) if error.code() == ErrorCode::DeliveryUnknown) {
                return Err(journal::EffectError::Unknown);
            }
            return decode_attachment(local, result?);
        }
        JournalEntry::Active(active) => active,
    };
    let operation = &entry.guard.operation;
    let result = if let Some(dispatch) = &entry.dispatched {
        confirm(state, access, admission, operation, dispatch).await
    } else {
        send_attachment(state, access, admission, local, operation).await
    };
    let result = result.and_then(|value| {
        decode_attachment(local, value.clone())?;
        Ok(value)
    });
    let uncertain = match &result {
        Err(journal::EffectError::Unconfirmed) => Some(journal::EffectError::Unconfirmed),
        Err(journal::EffectError::Unknown) => Some(journal::EffectError::Unknown),
        _ => None,
    };
    let result = complete(state, access, operation, result, false).await;
    match (result, uncertain) {
        (Ok(value), _) => decode_attachment(local, value),
        (Err(_), Some(error)) => Err(error),
        (Err(error), None) => Err(error.into()),
    }
}

async fn send_attachment(
    state: &NodeState,
    access: &WorkflowAccess,
    admission: &AdmissionGuard,
    local: &AttachmentRef,
    operation: &crate::operations::Operation,
) -> journal::EffectResult {
    let file = blobs::open_workflow_blob(state, access, local).await?;
    let _slot = state.tasks.try_acquire_upload_slot()?;
    let mut closing = state.workflows.attempt_closing(access).await?;
    let caller = match state.bridge.workflow_blob_caller(&access.run_id).await {
        Ok(caller) => caller,
        Err(error) if admission.is_expired() => return Err(journal::EffectError::Stale(error)),
        Err(error) => return Err(journal::hub_problem(error).into()),
    };
    let connection = state.bridge.connection().map_err(journal::hub_problem)?;
    let dispatch = Dispatch::for_blob(local)?;
    journal::begin_dispatch(state, access, operation, &dispatch).await?;
    if admission.is_expired() {
        journal::reset_dispatch(state, operation).await?;
        return Err(journal::EffectError::Stale(NodeError::new(
            ErrorCode::Unauthorized,
            "The workflow attempt ended before upload",
        )));
    }
    let spec = BlobUploadSpec {
        filename: local.name.clone(),
        mime_type: local.mime_type.clone(),
        verification: UploadVerification::LocalSha256,
        expected_sha256: Some(local.sha256.clone()),
        idempotency_key: Some(operation.key.clone()),
        content_length: Some(local.size_bytes),
        participant_id: None,
    };
    let mut shutdown = state.shutdown.subscribe();
    let upload = connection
        .client()
        .upload_workflow_blob(&caller, spec, file);
    let result = tokio::select! {
        biased;
        _ = closing.wait_for(|closed| *closed) => return Err(journal::EffectError::Unconfirmed),
        _ = shutdown.wait_for(|stopping| *stopping) => return Err(journal::EffectError::Unconfirmed),
        result = upload => result,
    };
    match result {
        Ok(body) if same_attachment(local, &body) => serde_json::to_value(body)
            .map_err(NodeError::internal)
            .map_err(Into::into),
        Err(ClientError::Problem(problem))
            if !matches!(
                problem.code,
                ErrorCode::DeliveryUnknown | ErrorCode::OperationInProgress
            ) =>
        {
            Err(journal::EffectError::Failed(journal::hub_problem(
                NodeError(problem),
            )))
        }
        _ => confirm(state, access, admission, operation, &dispatch).await,
    }
}

fn decode_attachment(
    local: &AttachmentRef,
    value: Value,
) -> std::result::Result<AttachmentRef, journal::EffectError> {
    let hub = serde_json::from_value(value).map_err(NodeError::internal)?;
    if same_attachment(local, &hub) {
        Ok(hub)
    } else {
        Err(journal::EffectError::Unknown)
    }
}

fn same_attachment(local: &AttachmentRef, hub: &AttachmentRef) -> bool {
    local.name == hub.name
        && local.mime_type == hub.mime_type
        && local.size_bytes == hub.size_bytes
        && local.sha256 == hub.sha256
}

fn upload_key(parent_key: &str, ordinal: usize, local: &AttachmentRef) -> Result<String> {
    canonical_sha256(&(
        "cooplet.workflow.thread-blob.v1",
        parent_key,
        ordinal,
        &local.blob_id,
        &local.sha256,
    ))
    .map_err(NodeError::internal)
}

fn invalid(detail: impl Into<String>) -> NodeError {
    NodeError::new(ErrorCode::InvalidRequest, detail)
}

#[cfg(test)]
mod tests {
    use cooplet_protocol::BlobId;

    use super::*;

    #[test]
    fn upload_keys_match_the_compact_cross_runtime_encoding()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let attachment = AttachmentRef {
            blob_id: BlobId::parse("blob_00000000000000000000000000")?,
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: 0,
            sha256: "0".repeat(64),
        };
        let parent = "a".repeat(64);
        let first = upload_key(&parent, 0, &attachment)?;
        assert_eq!(
            first,
            "021be933392e44b104876fd46228cdd8fde34386c8cc86019accaee30c6e03f4"
        );
        assert_ne!(first, upload_key(&parent, 1, &attachment)?);
        Ok(())
    }
}
