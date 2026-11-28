//! Run-scoped agent execution and receipts.

use std::{future::Future, sync::Arc, time::Duration};

use axum::{
    Json as ResponseJson,
    extract::State,
    response::{IntoResponse, Response},
};
use cooplet_platform::AdmissionGuard;
use cooplet_protocol::{
    AttachmentRef, DeliveryMode, ErrorCode, NodeId, OperationId, ParticipantId, ProblemDetails,
    RunId,
};
use http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;
use utoipa::ToSchema;

use crate::{
    auth::WorkflowAccess,
    clients::{
        AgentOverrides, AgentResponse, CreateAgentRequest, StopAgentResponse, WorkflowOpenRequest,
        WorkflowOpenResult,
    },
    delivery::{SendMessageRequest, SendMessageResponse},
    error::{NodeError, Result},
    http::{Caller, Json, NodeState, OptionalJson, Path, Tasks, idempotency_key},
    operations::{Operation, ReceiptLookup},
    workflows::{PendingOperation, lifecycle::WorkflowAttemptFence, pending_operation},
};

mod journal;
mod turns;

pub(crate) use journal::{
    AgentTurnResult, TurnCompletion, on_turn_completed, recover_run_once, verify_owned,
};
pub(crate) use journal::{TurnDispatch, TurnWork, settle_problem, unavailable};
pub(crate) use turns::{
    QueuedWorkflowTurn, check_schema, expire_workflow_message, find_workflow_queue,
    finish_queued_for_run, finish_queued_problem,
};

use turns::{execute_direct, run_existing_agent};

pub(crate) const SPAWN: &str = "workflow.agent.spawn";
pub(crate) const RUN: &str = "workflow.agent.run";
pub(crate) const RUN_ONCE: &str = "workflow.agent.run_once";
pub(crate) const STOP: &str = "workflow.agent.stop";
const SQL_QUEUE_JOIN: &str = "JOIN messages m ON m.operation_id = o.operation_id JOIN intake_queue q ON q.message_id = m.message_id";
const REPLY_WAIT: Duration = Duration::from_millis(150);

#[derive(Clone, Copy)]
pub(crate) enum WorkflowAgentCleanup {
    Interrupted,
    Terminal,
}

impl WorkflowAgentCleanup {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Interrupted => "workflow_interrupted",
            Self::Terminal => "workflow_finished",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentSpawnInput {
    template_id: Option<String>,
    client_kind: Option<String>,
    name: Option<String>,
    workspace_dir: Option<String>,
    node_id: Option<NodeId>,
    overrides: Option<AgentOverrides>,
    #[serde(default = "ephemeral_default")]
    ephemeral: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentRunOnceInput {
    template_id: Option<String>,
    client_kind: Option<String>,
    name: Option<String>,
    workspace_dir: Option<String>,
    node_id: Option<NodeId>,
    overrides: Option<AgentOverrides>,
    #[serde(default = "ephemeral_default")]
    ephemeral: bool,
    prompt: String,
    #[serde(default)]
    attachments: Vec<AttachmentRef>,
    output_schema: Option<Value>,
    timeout_ms: Option<u64>,
    #[serde(default = "direct_mode")]
    delivery_mode: DeliveryMode,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentTurnInput {
    pub(crate) prompt: String,
    #[serde(default)]
    pub(crate) attachments: Vec<AttachmentRef>,
    pub(crate) output_schema: Option<Value>,
    timeout_ms: Option<u64>,
    #[serde(default = "direct_mode")]
    delivery_mode: DeliveryMode,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentSendInput {
    prompt: String,
    #[serde(default)]
    attachments: Vec<AttachmentRef>,
    #[serde(default = "direct_mode")]
    delivery_mode: DeliveryMode,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentStopInput {}

const fn ephemeral_default() -> bool {
    true
}
const fn direct_mode() -> DeliveryMode {
    DeliveryMode::DirectNow
}

impl AgentSpawnInput {
    fn validate(&self, state: &NodeState) -> Result<()> {
        if self
            .node_id
            .as_ref()
            .is_some_and(|id| id != &state.info.node_id)
        {
            return Err(invalid(
                "remote_workflow_agent",
                "The workflow can only launch agents on its own Node",
            ));
        }
        Ok(())
    }

    fn into_request(
        self,
        structured_output: bool,
        fence: Option<WorkflowAttemptFence>,
    ) -> WorkflowOpenRequest {
        WorkflowOpenRequest {
            create: CreateAgentRequest {
                template_id: self.template_id,
                client_kind: self.client_kind,
                name: self.name,
                workspace_dir: self.workspace_dir,
                overrides: self.overrides,
            },
            ephemeral: self.ephemeral,
            structured_output,
            fence,
        }
    }
}

impl AgentRunOnceInput {
    fn into_parts(self) -> (AgentSpawnInput, AgentTurnInput) {
        (
            AgentSpawnInput {
                template_id: self.template_id,
                client_kind: self.client_kind,
                name: self.name,
                workspace_dir: self.workspace_dir,
                node_id: self.node_id,
                overrides: self.overrides,
                ephemeral: self.ephemeral,
            },
            AgentTurnInput {
                prompt: self.prompt,
                attachments: self.attachments,
                output_schema: self.output_schema,
                timeout_ms: self.timeout_ms,
                delivery_mode: self.delivery_mode,
            },
        )
    }
}

impl AgentTurnInput {
    fn validate(&mut self) -> Result<()> {
        if self
            .timeout_ms
            .is_some_and(|timeout| !(1..=3_600_000).contains(&timeout))
        {
            return Err(invalid(
                "invalid_timeout",
                "timeout_ms must be between 1 and 3600000",
            ));
        }
        crate::delivery::validate_prompt_attachments(&self.prompt, &self.attachments)?;
        self.timeout_ms = Some(
            self.duration()
                .as_millis()
                .try_into()
                .map_err(NodeError::internal)?,
        );
        Ok(())
    }

    pub(crate) fn duration(&self) -> Duration {
        Duration::from_millis(self.timeout_ms.unwrap_or(300_000))
    }
}

#[utoipa::path(
    post, path = "/v1/agents/run-once", security(("bearer" = [])),
    params(("Idempotency-Key" = String, Header)), request_body = AgentRunOnceInput,
    responses(
        (status = 200, body = AgentTurnResult),
        (status = 202, body = PendingOperation),
        (status = 409, body = ProblemDetails, content_type = "application/problem+json")
    )
)]
pub(crate) async fn run_once(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    headers: HeaderMap,
    Json(input): Json<AgentRunOnceInput>,
) -> Result<Response> {
    let access = caller.workflow_identity()?;
    let (spawn, mut turn) = input.into_parts();
    spawn.validate(&state)?;
    if !spawn.ephemeral {
        return Err(invalid(
            "run_once_requires_ephemeral",
            "Run-once agents are always ephemeral",
        ));
    }
    turn.validate()?;
    let op = prepare(&state, &access, &headers, RUN_ONCE, &(&spawn, &turn))?;
    let admission = state.workflows.admission(&access).await?;
    let task = state.tasks.clone();
    let (reserved, admitted) = oneshot::channel();
    respond_after_reservation(task, admitted, async move {
        run_once_effect(state, access, op, spawn, turn, admission, reserved).await
    })
    .await
}

async fn run_once_effect(
    state: NodeState,
    access: WorkflowAccess,
    op: Operation,
    spawn: AgentSpawnInput,
    turn: AgentTurnInput,
    admission: AdmissionGuard,
    reserved: oneshot::Sender<OperationId>,
) -> Result<Response> {
    let receipt = state.operations.lookup_state(&op).await?;
    if !matches!(receipt, ReceiptLookup::Missing) {
        return attached_receipt(&state, &access, &op, receipt).await;
    }
    state
        .delivery
        .check_workflow_attachments(&access, &turn.attachments)
        .await?;
    let fence = state.workflows.attempt_fence(&access).await;
    let opened = state
        .agents
        .open_workflow(
            &access,
            &op,
            spawn.into_request(turn.output_schema.is_some(), fence),
            &admission,
            Some(reserved),
        )
        .await;
    let participant = match opened {
        Ok(WorkflowOpenResult::Opened(agent)) => agent.participant_id,
        Ok(WorkflowOpenResult::Replay(receipt)) => {
            return attached_receipt(&state, &access, &op, receipt).await;
        }
        Err(error) if error.code() == ErrorCode::DeliveryUnknown => {
            turns::interrupt_unknown_open(&state, &access, &op).await?;
            return Err(error);
        }
        Err(error) => return Err(error),
    };
    if let Err(error) =
        execute_direct(&state, &access, &op, participant.clone(), turn, admission).await
        && let Err(settle_error) = journal::settle_problem(
            &state.operations,
            &state.workflows,
            &access,
            op.clone(),
            error,
        )
        .await
    {
        tracing::warn!(%settle_error, operation_id = %op.id, "Could not settle the run-once turn");
        return Ok(recover_run_once_cleanup(&state, &access, op.id).await);
    }
    match state
        .agents
        .cleanup_workflow_participant(
            &access.run_id,
            participant,
            WorkflowAgentCleanup::Terminal,
            true,
        )
        .await
    {
        Ok(true) => (),
        Ok(false) => return Ok(recover_run_once_cleanup(&state, &access, op.id).await),
        Err(error) => {
            tracing::warn!(%error, operation_id = %op.id, "Could not confirm run-once agent cleanup");
            return Ok(recover_run_once_cleanup(&state, &access, op.id).await);
        }
    }
    receipt_response(state.operations.lookup_state(&op).await?)
}

async fn recover_run_once_cleanup(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: OperationId,
) -> Response {
    // The saved candidate remains pending until cleanup is verified. The
    // lifecycle supervisor takes over even if the preceding writer failed.
    if let Err(error) = turns::interrupt_cleanup(state, access).await {
        tracing::warn!(%error, operation_id = %operation, "Could not persist run-once cleanup intent");
    }
    pending_operation(operation)
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/agents", security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("Idempotency-Key" = String, Header)),
    request_body = AgentSpawnInput,
    responses((status = 200, body = AgentResponse), (status = 202, body = PendingOperation),
        (status = 409, body = ProblemDetails, content_type = "application/problem+json"))
)]
pub(crate) async fn spawn(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    headers: HeaderMap,
    Json(input): Json<AgentSpawnInput>,
) -> Result<Response> {
    let access = caller.workflow_access(&run_id)?;
    input.validate(&state)?;
    let op = prepare(&state, &access, &headers, SPAWN, &input)?;
    let admission = state.workflows.admission(&access).await?;
    let tasks = state.tasks.clone();
    let (reserved, admitted) = oneshot::channel();
    respond_after_reservation(tasks, admitted, async move {
        let fence = state.workflows.attempt_fence(&access).await;
        match state
            .agents
            .open_workflow(
                &access,
                &op,
                input.into_request(false, fence),
                &admission,
                Some(reserved),
            )
            .await
        {
            Ok(WorkflowOpenResult::Opened(agent)) => Ok(ResponseJson(agent).into_response()),
            Ok(WorkflowOpenResult::Replay(receipt)) => {
                attached_receipt(&state, &access, &op, receipt).await
            }
            Err(error) if error.code() == ErrorCode::DeliveryUnknown => {
                turns::interrupt_unknown_open(&state, &access, &op).await?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    })
    .await
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/agents/{participant_id}/run", security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("participant_id" = ParticipantId, Path), ("Idempotency-Key" = String, Header)),
    request_body = AgentTurnInput,
    responses((status = 200, body = AgentTurnResult), (status = 202, body = PendingOperation),
        (status = 409, body = ProblemDetails, content_type = "application/problem+json"))
)]
pub(crate) async fn run(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, participant)): Path<(RunId, ParticipantId)>,
    headers: HeaderMap,
    Json(mut input): Json<AgentTurnInput>,
) -> Result<Response> {
    let access = caller.workflow_access(&run_id)?;
    input.validate()?;
    let op = prepare(&state, &access, &headers, RUN, &(&participant, &input))?;
    let admission = state.workflows.admission(&access).await?;
    let tasks = state.tasks.clone();
    let (reserved, admitted) = oneshot::channel();
    respond_after_reservation(tasks, admitted, async move {
        run_existing_agent(state, access, op, participant, input, admission, reserved).await
    })
    .await
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/agents/{participant_id}/send", security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("participant_id" = ParticipantId, Path), ("Idempotency-Key" = String, Header)),
    request_body = AgentSendInput,
    responses((status = 200, body = SendMessageResponse),
        (status = 409, body = ProblemDetails, content_type = "application/problem+json"))
)]
pub(crate) async fn send(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, participant)): Path<(RunId, ParticipantId)>,
    headers: HeaderMap,
    Json(input): Json<AgentSendInput>,
) -> Result<ResponseJson<SendMessageResponse>> {
    let access = caller.workflow_access(&run_id)?;
    let key = required_key(&headers)?;
    let admission = state.workflows.admission(&access).await?;
    let tasks = state.tasks.clone();
    tasks
        .run(async move {
            let request = SendMessageRequest {
                to: participant.to_string(),
                body: input.prompt,
                in_reply_to: None,
                question: None,
                answer: None,
                attachments: input.attachments,
                delivery_mode: input.delivery_mode,
                queue_ttl_ms: None,
            };
            match state
                .delivery
                .send_workflow(
                    access.clone(),
                    &key,
                    request,
                    &admission,
                    state.workflows.attempt_fence(&access).await,
                )
                .await
            {
                Ok(receipt) => Ok(ResponseJson(receipt)),
                Err(error) if error.code() == ErrorCode::DeliveryUnknown => {
                    turns::interrupt_cleanup(&state, &access).await?;
                    Err(error)
                }
                Err(error) => Err(error),
            }
        })
        .await
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/agents/{participant_id}/stop", security(("bearer" = [])),
    params(("run_id" = RunId, Path), ("participant_id" = ParticipantId, Path), ("Idempotency-Key" = String, Header)),
    request_body = Option<AgentStopInput>,
    responses((status = 200, body = StopAgentResponse),
        (status = 409, body = ProblemDetails, content_type = "application/problem+json"))
)]
pub(crate) async fn stop(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path((run_id, participant)): Path<(RunId, ParticipantId)>,
    headers: HeaderMap,
    OptionalJson(_): OptionalJson<AgentStopInput>,
) -> Result<ResponseJson<StopAgentResponse>> {
    let access = caller.workflow_access(&run_id)?;
    let key = required_key(&headers)?;
    let admission = state.workflows.admission(&access).await?;
    let tasks = state.tasks.clone();
    tasks
        .run(async move {
            match state
                .agents
                .stop_workflow(
                    access.clone(),
                    &key,
                    participant,
                    &admission,
                    state.workflows.attempt_fence(&access).await,
                )
                .await
            {
                Ok(response) => Ok(ResponseJson(response)),
                Err(error) if error.code() == ErrorCode::DeliveryUnknown => {
                    turns::interrupt_cleanup(&state, &access).await?;
                    Err(error)
                }
                Err(error) => Err(error),
            }
        })
        .await
}

fn prepare(
    state: &NodeState,
    access: &WorkflowAccess,
    headers: &HeaderMap,
    kind: &'static str,
    request: &(impl Serialize + ?Sized),
) -> Result<Operation> {
    state.operations.prepare(
        access.run_id.as_str(),
        &required_key(headers)?,
        kind,
        request,
    )
}

fn required_key(headers: &HeaderMap) -> Result<String> {
    idempotency_key(headers, true)?
        .map(str::to_owned)
        .ok_or_else(|| invalid("missing_key", "Idempotency-Key is required"))
}

async fn respond_after_reservation(
    tasks: Arc<Tasks>,
    admitted: oneshot::Receiver<OperationId>,
    effect: impl Future<Output = Result<Response>> + Send + 'static,
) -> Result<Response> {
    let executed = tasks.run(effect);
    tokio::pin!(executed);
    let operation_id = tokio::select! {
        result = &mut executed => return result,
        admitted = admitted => match admitted {
            Ok(operation_id) => operation_id,
            Err(_) => return executed.await,
        }
    };
    match tokio::time::timeout(REPLY_WAIT, &mut executed).await {
        Ok(result) => result,
        Err(_) => Ok(pending_operation(operation_id)),
    }
}

pub(super) async fn attached_receipt(
    state: &NodeState,
    access: &WorkflowAccess,
    operation: &Operation,
    receipt: ReceiptLookup,
) -> Result<Response> {
    if matches!(receipt, ReceiptLookup::Unknown { .. }) {
        turns::interrupt_unknown_open(state, access, operation).await?;
    }
    receipt_response(receipt)
}

fn receipt_response(receipt: ReceiptLookup) -> Result<Response> {
    match receipt {
        ReceiptLookup::Succeeded(value) => {
            Ok((StatusCode::OK, ResponseJson(value)).into_response())
        }
        ReceiptLookup::Pending { id, .. } => Ok(pending_operation(OperationId::parse(&id)?)),
        ReceiptLookup::Failed(problem)
        | ReceiptLookup::Unknown {
            problem: Some(problem),
            ..
        } => Err(problem),
        ReceiptLookup::Unknown {
            id, problem: None, ..
        } => Err(journal::unknown_turn("receipt_unconfirmed").with_extension("operation_id", id)),
        ReceiptLookup::Missing => Err(NodeError::internal("Workflow operation receipt is missing")),
    }
}

fn invalid(reason: &'static str, detail: &'static str) -> NodeError {
    NodeError::new(ErrorCode::InvalidRequest, detail).with_extension("reason", reason)
}

fn sql_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}
