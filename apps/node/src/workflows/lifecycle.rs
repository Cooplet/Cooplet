use std::{collections::HashMap, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use cooplet_platform::{AdmissionGuard, current_linux_boot_id};
use cooplet_protocol::{ErrorCode, RunId, WorkflowLaunchOrigin, WorkflowRunState};
use cooplet_storage::{ReadPool, WriteOutcome};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::{Mutex, watch};
use utoipa::ToSchema;

use crate::{
    auth::{Auth, WorkflowAccess, WorkflowCredential},
    clients::AgentService,
    error::{NodeError, Result},
    now_ms,
    operations::{
        DelegatedOperation, OperationBook, OperationGuard, ReceiptLookup, admission_expired,
    },
    workflows::{
        agents::WorkflowAgentCleanup,
        bundle,
        discovery::{self, WorkflowDefinition},
        launch::{self, Runtime},
    },
};

mod store;
mod worker;

#[cfg(test)]
#[path = "lifecycle/tests.rs"]
mod tests;

pub(crate) use store::{
    append_finished, cancellation_requested, finish_cancel_receipts, interrupt_in_tx,
    interrupted_error, retire_workflow_address, timeout_error, timeout_requested,
    worker_cleanup_confirmed,
};
pub(crate) use worker::sweep_tokens;

use store::{CANCEL_KIND, RUN_RETENTION_MS};
use worker::{LaunchOutcome, LaunchSpec, StopRequest, WorkerExit, WorkerSignal};

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    pub workflow_name: String,
    #[schema(value_type = String)]
    pub workspace_dir: PathBuf,
    #[serde(default = "empty_params")]
    #[schema(value_type = Object)]
    pub params: Value,
}

fn empty_params() -> Value {
    Value::Object(Map::new())
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct RunReceipt {
    pub run_id: RunId,
    pub state: WorkflowRunState,
}

pub(crate) struct WorkflowConfig {
    pub state_dir: PathBuf,
    pub workspace_dir: PathBuf,
    pub endpoint: SocketAddr,
}

pub struct WorkflowService {
    auth: Auth,
    reads: ReadPool,
    operations: OperationBook,
    agents: Arc<AgentService>,
    config: WorkflowConfig,
    shutting_down: watch::Sender<bool>,
    attempts: Mutex<HashMap<RunId, Arc<Attempt>>>,
}

struct Attempt {
    access: WorkflowAccess,
    admission: AdmissionGuard,
    stop: watch::Sender<Option<StopRequest>>,
    closing: watch::Sender<bool>,
    done: watch::Sender<bool>,
}

#[derive(Clone)]
pub(crate) struct WorkflowAttemptFence(Arc<Attempt>);

impl WorkflowAttemptFence {
    pub(crate) fn closing(&self) -> watch::Receiver<bool> {
        self.0.closing.subscribe()
    }

    fn matches(&self, access: &WorkflowAccess) -> bool {
        self.0.access.run_id == access.run_id && self.0.access.token_id == access.token_id
    }

    fn interrupt_before_commit(&self) {
        // An uncertain commit must still stop a fenced attempt. The
        // supervisor reads the durable intent before selecting a verdict.
        self.0.request_stop(StopRequest::Interrupt);
    }
}

impl Attempt {
    fn new(id: RunId, credential: &WorkflowCredential) -> Self {
        Self {
            access: WorkflowAccess {
                run_id: id,
                token_id: credential.id.clone(),
            },
            admission: AdmissionGuard::new(Duration::MAX),
            stop: watch::channel(None).0,
            closing: watch::channel(false).0,
            done: watch::channel(false).0,
        }
    }

    fn close(&self) {
        self.admission.expire();
        self.closing.send_replace(true);
    }

    fn effect_admission(&self) -> AdmissionGuard {
        // A transport can expire its own submission after disconnect.
        // Cancelling the parent still fences every effect in this attempt.
        self.admission.with_limit(Duration::MAX)
    }

    fn request_stop(&self, reason: StopRequest) {
        self.close();
        self.stop.send_if_modified(|prior| {
            if prior.is_none() || reason == StopRequest::Cancel {
                *prior = Some(reason);
                true
            } else {
                false
            }
        });
    }
}

impl WorkflowService {
    pub(crate) fn new(
        auth: Auth,
        reads: ReadPool,
        operations: OperationBook,
        agents: Arc<AgentService>,
        config: WorkflowConfig,
        shutting_down: watch::Sender<bool>,
    ) -> Self {
        Self {
            auth,
            reads,
            operations,
            agents,
            config,
            shutting_down,
            attempts: Mutex::default(),
        }
    }

    pub async fn start(
        self: &Arc<Self>,
        actor: &str,
        key: &str,
        req: RunRequest,
    ) -> Result<RunReceipt> {
        let req = self.normalize_request(req);
        let guard = self.operations.guard(actor, key, "workflow.start", &req)?;
        self.start_guarded(guard, req, None, None).await
    }

    pub(crate) async fn start_delegated(
        self: &Arc<Self>,
        delegated: &DelegatedOperation,
        req: RunRequest,
        origin: WorkflowLaunchOrigin,
    ) -> Result<RunReceipt> {
        if origin.op_id != delegated.id
            || origin.run_id != RunId::from_operation(&delegated.id)
            || origin.principal_id != delegated.actor_id
            || format!("{}/{}", origin.hub_id, origin.issued_node_id) != delegated.origin
        {
            return Err(NodeError::new(
                ErrorCode::InvalidRequest,
                "The workflow launch origin does not match the delegated command",
            ));
        }
        let req = self.normalize_request(req);
        let guard =
            self.operations
                .guard_delegated(delegated, "workflow.start", &(&req, &origin))?;
        self.start_guarded(guard, req, Some(origin), Some(delegated.admission.clone()))
            .await
    }

    fn normalize_request(&self, mut req: RunRequest) -> RunRequest {
        if req.workspace_dir.is_relative() {
            req.workspace_dir = self.config.workspace_dir.join(&req.workspace_dir);
        }
        req
    }

    async fn start_guarded(
        self: &Arc<Self>,
        guard: OperationGuard,
        request: RunRequest,
        origin: Option<WorkflowLaunchOrigin>,
        delegated_admission: Option<AdmissionGuard>,
    ) -> Result<RunReceipt> {
        if let Some(value) = self.operations.lookup(&guard.operation).await? {
            return decode_receipt(value);
        }
        check_admission(&self.shutting_down, delegated_admission.as_ref())?;
        let def = tokio::task::spawn_blocking(move || {
            let def = discovery::resolve(
                &request.workspace_dir,
                &request.workflow_name,
                &request.params,
            )?;
            Ok::<_, NodeError>((def, request))
        })
        .await
        .map_err(NodeError::internal)??;
        let (definition, request) = def;
        let spec = self.prepare(definition).await?;
        let run_id = match &origin {
            Some(origin) => origin.run_id.clone(),
            None => RunId::generate()?,
        };
        let origin_json = origin
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(NodeError::internal)?;
        let saved_params = serde_json::to_string(&request.params).map_err(NodeError::internal)?;
        let workspace = path_text(&spec.definition.workspace_dir)?;
        let entry = path_text(&spec.definition.entry_path)?;
        let credential = WorkflowCredential::new()?;
        let attempt = Arc::new(Attempt::new(run_id.clone(), &credential));
        let mut attempts = self.attempts.lock().await;
        check_admission(&self.shutting_down, delegated_admission.as_ref())?;

        let auth = self.auth.clone();
        let op = guard.operation.clone();
        let run = run_id.clone();
        let boot = current_linux_boot_id();
        let for_write = credential.clone();
        let admission = delegated_admission.clone();
        let shutdown = self.shutting_down.clone();
        let (receipt, reserved) = self.operations.finalize(move |tx| -> store::WriteResult<_> {
            if let Some(value) = op.lookup(tx)? {
                return Ok(WriteOutcome::new((decode_receipt(value)?, false)));
            }
            check_admission(&shutdown, admission.as_ref())?;
            let now = now_ms().map_err(NodeError::from)?;
            op.reserve(tx, now, Some(run.as_str()))?;
            let count = tx.execute(
                "INSERT INTO workflow_runs (run_id, workflow_name, entry_path, workspace_dir,
                    initiator_actor_id, origin_json, params_json, state, operation_id, attempt_boot_id,
                    started_at_ms, updated_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'running', ?8, ?9, ?10, ?10, ?11)
                 ON CONFLICT(run_id) DO NOTHING",
                params![
                    run.as_str(),
                    request.workflow_name,
                    entry,
                    workspace,
                    op.actor_id,
                    origin_json,
                    saved_params,
                    op.id.as_str(),
                    boot,
                    now,
                    now.saturating_add(RUN_RETENTION_MS),
                ],
            )?;
            if count != 1 {
                return Err(NodeError::new(ErrorCode::OperationConflict,
                    "The workflow run ID is already reserved").into());
            }
            store::reserve_workflow_address(tx, &run, now)?;
            auth.insert_workflow_credential(tx, &for_write, &run, now)?;
            let receipt = RunReceipt { run_id: run.clone(), state: WorkflowRunState::Running };
            op.succeed(tx, now, &receipt)?;
            let event = store::append_started(tx, now, &run, &request.workflow_name, &op.actor_id)?;
            Ok(op.confirm_reservation(WriteOutcome::with_events((receipt, true), vec![event])))
        }).await?;
        if !reserved {
            return Ok(receipt);
        }
        guard.mark_committed();
        self.spawn_attempt(
            &mut attempts,
            attempt,
            credential,
            spec,
            delegated_admission,
        );
        Ok(receipt)
    }

    pub async fn resume(self: &Arc<Self>, actor: &str, key: &str, id: RunId) -> Result<RunReceipt> {
        let guard = self.operations.guard(actor, key, "workflow.resume", &id)?;
        if let Some(value) = self.operations.lookup(&guard.operation).await? {
            return decode_receipt(value);
        }
        check_admission(&self.shutting_down, None)?;
        let for_read = id.clone();
        let (name, workspace_dir, entry_path) = self
            .reads
            .read(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT workflow_name, workspace_dir, entry_path, state, finished_at_ms
                     FROM workflow_runs WHERE run_id = ?1",
                        [for_read.as_str()],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                PathBuf::from(row.get::<_, String>(1)?),
                                PathBuf::from(row.get::<_, String>(2)?),
                                row.get::<_, String>(3)?,
                                row.get::<_, Option<i64>>(4)?,
                            ))
                        },
                    )
                    .optional()?)
            })
            .await?
            .map(|(name, dir, entry, state, finished)| {
                require_resumable(&state, finished)?;
                Ok::<_, NodeError>((name, dir, entry))
            })
            .ok_or_else(store::not_found)??;
        let (definition, name) = tokio::task::spawn_blocking(move || {
            let timeout = discovery::resume_timeout(&workspace_dir, &name)?;
            Ok::<_, NodeError>((
                WorkflowDefinition {
                    workspace_dir,
                    entry_path,
                    timeout,
                },
                name,
            ))
        })
        .await
        .map_err(NodeError::internal)??;
        let spec = self.prepare(definition).await?;
        let credential = WorkflowCredential::new()?;
        let attempt = Arc::new(Attempt::new(id.clone(), &credential));
        let mut attempts = self.attempts.lock().await;
        check_admission(&self.shutting_down, None)?;
        if attempts.contains_key(&id) {
            return Err(NodeError::new(
                ErrorCode::OperationConflict,
                "A workflow attempt is still active",
            ));
        }
        let auth = self.auth.clone();
        let op = guard.operation.clone();
        let boot = current_linux_boot_id();
        let for_write = credential.clone();
        let shutdown = self.shutting_down.clone();
        let (receipt, reserved) = self.operations.finalize(move |tx| -> store::WriteResult<_> {
            if let Some(value) = op.lookup(tx)? {
                return Ok(WriteOutcome::new((decode_receipt(value)?, false)));
            }
            check_admission(&shutdown, None)?;
            let now = now_ms().map_err(NodeError::from)?;
            let rows = tx.execute(
                "UPDATE workflow_runs SET state = 'running', result_json = NULL, error_json = NULL,
                     runner_pid = NULL, runner_pgid = NULL, runner_start_token = NULL,
                     attempt_boot_id = ?3, updated_at_ms = ?2, finished_at_ms = NULL, expires_at_ms = ?4
                 WHERE run_id = ?1 AND state = 'interrupted' AND finished_at_ms IS NOT NULL",
                params![id.as_str(), now, boot, now.saturating_add(RUN_RETENTION_MS)],
            )?;
            if rows != 1 {
                return Err(NodeError::new(ErrorCode::OperationConflict, "The workflow run is not resumable").into());
            }
            store::revoke(tx, &id, now)?;
            op.reserve(tx, now, Some(id.as_str()))?;
            auth.insert_workflow_credential(tx, &for_write, &id, now)?;
            let receipt = RunReceipt { run_id: id.clone(), state: WorkflowRunState::Running };
            op.succeed(tx, now, &receipt)?;
            let event = store::append_started(tx, now, &id, &name, &op.actor_id)?;
            Ok(op.confirm_reservation(WriteOutcome::with_events((receipt, true), vec![event])))
        }).await?;
        if !reserved {
            return Ok(receipt);
        }
        guard.mark_committed();
        self.spawn_attempt(&mut attempts, attempt, credential, spec, None);
        Ok(receipt)
    }

    pub async fn cancel(&self, actor: &str, key: &str, id: RunId) -> Result<RunReceipt> {
        let guard = self.operations.guard(actor, key, CANCEL_KIND, &id)?;
        self.cancel_guarded(guard, id, None, None).await
    }

    pub(crate) async fn cancel_delegated(
        &self,
        delegated: &DelegatedOperation,
        id: RunId,
    ) -> Result<RunReceipt> {
        let guard = self
            .operations
            .guard_delegated(delegated, CANCEL_KIND, &id)?;
        self.cancel_guarded(
            guard,
            id,
            Some(delegated.origin.clone()),
            Some(delegated.admission.clone()),
        )
        .await
    }

    async fn cancel_guarded(
        &self,
        guard: OperationGuard,
        id: RunId,
        expected_origin: Option<String>,
        admission: Option<AdmissionGuard>,
    ) -> Result<RunReceipt> {
        // Never abandon a durable pending cancellation on a request retry:
        // process cleanup or startup recovery still owns that intent.
        if let Some(value) = self.lookup_cancel(&guard).await? {
            return Ok(value);
        }
        let op = guard.operation.clone();
        let target = id.clone();
        let shutdown = self.shutting_down.clone();
        let attempts = self.attempts.lock().await;
        let attempt = attempts.get(&id).cloned();
        let fence = attempt.clone().map(WorkflowAttemptFence);
        let receipt = self
            .operations
            .finalize(move |tx| -> store::WriteResult<_> {
                check_admission(&shutdown, admission.as_ref())?;
                store::begin_cancel(
                    tx,
                    &op,
                    now_ms().map_err(NodeError::from)?,
                    &target,
                    expected_origin.as_deref(),
                    fence.as_ref(),
                )
            })
            .await?;
        guard.mark_committed();
        if let Some(receipt) = receipt {
            return Ok(receipt);
        }
        drop(attempts);
        if let Some(attempt) = attempt {
            attempt.request_stop(StopRequest::Cancel);
            let _ = attempt.done.subscribe().wait_for(|done| *done).await;
        }
        self.lookup_cancel(&guard)
            .await?
            .ok_or_else(store::cleanup_unverified)
    }

    async fn lookup_cancel(&self, guard: &OperationGuard) -> Result<Option<RunReceipt>> {
        match self.operations.lookup_state(&guard.operation).await? {
            ReceiptLookup::Missing => Ok(None),
            ReceiptLookup::Succeeded(value) => decode_receipt(value).map(Some),
            ReceiptLookup::Failed(problem) => Err(problem),
            ReceiptLookup::Pending { id, .. } | ReceiptLookup::Unknown { id, .. } => {
                Err(store::cleanup_unverified().with_extension("operation_id", id))
            }
        }
    }

    async fn prepare(&self, definition: WorkflowDefinition) -> Result<LaunchSpec> {
        let mut shutting_down = self.shutting_down.subscribe();
        let runtime = tokio::select! {
            biased;
            _ = shutting_down.wait_for(|closing| *closing) => return Err(node_shutting_down()),
            runtime = Runtime::detect() => runtime?,
        };
        let state_dir = self.config.state_dir.clone();
        let sdk_dir = tokio::task::spawn_blocking(move || bundle::extract(&state_dir))
            .await
            .map_err(NodeError::internal)??;
        Ok(LaunchSpec {
            runtime,
            sdk_dir,
            definition,
        })
    }

    fn spawn_attempt(
        self: &Arc<Self>,
        attempts: &mut HashMap<RunId, Arc<Attempt>>,
        attempt: Arc<Attempt>,
        credential: WorkflowCredential,
        spec: LaunchSpec,
        delegated: Option<AdmissionGuard>,
    ) {
        attempts.insert(attempt.access.run_id.clone(), attempt.clone());
        let service = Arc::clone(self);
        tokio::spawn(async move {
            service
                .supervise(&attempt, credential, spec, delegated)
                .await;
        });
    }

    async fn current(&self, access: &WorkflowAccess) -> Result<Arc<Attempt>> {
        self.attempt_fence(access)
            .await
            .map(|fence| fence.0)
            .ok_or_else(|| {
                NodeError::new(
                    ErrorCode::Unauthorized,
                    "The workflow attempt is no longer active",
                )
            })
    }

    pub(crate) async fn attempt_fence(
        &self,
        access: &WorkflowAccess,
    ) -> Option<WorkflowAttemptFence> {
        self.attempts
            .lock()
            .await
            .get(&access.run_id)
            .filter(|attempt| attempt.access.token_id == access.token_id)
            .cloned()
            .map(WorkflowAttemptFence)
    }

    pub(crate) async fn active_fence(
        &self,
        access: &WorkflowAccess,
    ) -> Result<WorkflowAttemptFence> {
        self.current(access).await.map(WorkflowAttemptFence)
    }

    pub(crate) async fn admission(&self, access: &WorkflowAccess) -> Result<AdmissionGuard> {
        let attempt = self.current(access).await?;
        if attempt.admission.is_expired() || *self.shutting_down.borrow() {
            Err(NodeError::new(
                ErrorCode::Unauthorized,
                "The workflow attempt is closing",
            ))
        } else {
            Ok(attempt.effect_admission())
        }
    }

    pub(crate) async fn attempt_closing(
        &self,
        access: &WorkflowAccess,
    ) -> Result<watch::Receiver<bool>> {
        Ok(self.current(access).await?.closing.subscribe())
    }

    pub(crate) async fn interrupt(&self, access: &WorkflowAccess) {
        if let Ok(attempt) = self.current(access).await {
            attempt.request_stop(StopRequest::Interrupt);
        }
    }

    pub(crate) async fn shutdown(&self) {
        let attempts: Vec<_> = self.attempts.lock().await.values().cloned().collect();
        for attempt in &attempts {
            attempt.request_stop(StopRequest::Shutdown);
        }
        futures_util::future::join_all(attempts.iter().map(|attempt| async move {
            let _ = attempt.done.subscribe().wait_for(|done| *done).await;
        }))
        .await;
    }

    async fn supervise(
        &self,
        attempt: &Attempt,
        credential: WorkflowCredential,
        spec: LaunchSpec,
        delegated: Option<AdmissionGuard>,
    ) {
        let timeout = spec.definition.timeout;
        let requested = *attempt.stop.borrow();
        let (exit, process, mut worker_gone) = if let Some(reason) = requested {
            (WorkerExit::Stop(reason), None, true)
        } else if check_admission(&self.shutting_down, delegated.as_ref()).is_err() {
            let exit = if *self.shutting_down.borrow() {
                WorkerExit::Stop(StopRequest::Shutdown)
            } else {
                WorkerExit::LaunchFailed
            };
            (exit, None, true)
        } else {
            match spec
                .spawn(
                    attempt.access.clone(),
                    credential,
                    self.config.state_dir.clone(),
                    self.config.endpoint,
                )
                .await
            {
                LaunchOutcome::Failed { worker_gone } => {
                    (WorkerExit::LaunchFailed, None, worker_gone)
                }
                LaunchOutcome::Spawned(mut process) => {
                    let launched = self.admit_worker(attempt, &mut process, delegated).await;
                    let exit = if let Err(error) = launched {
                        tracing::warn!(%error, run_id = %attempt.access.run_id, "Workflow worker admission failed");
                        match *attempt.stop.borrow() {
                            Some(reason) => WorkerExit::Stop(reason),
                            None if *self.shutting_down.borrow() => {
                                WorkerExit::Stop(StopRequest::Shutdown)
                            }
                            None => WorkerExit::LaunchFailed,
                        }
                    } else {
                        match worker::wait_for_worker(
                            &process,
                            &attempt.stop,
                            &self.shutting_down,
                            timeout,
                        )
                        .await
                        {
                            WorkerSignal::Stop(reason) => WorkerExit::Stop(reason),
                            WorkerSignal::Timeout => WorkerExit::TimedOut,
                            WorkerSignal::Exited => WorkerExit::Exited(None),
                        }
                    };
                    (exit, Some(process), false)
                }
            }
        };
        attempt.close();
        let timed_out = matches!(exit, WorkerExit::TimedOut);
        let run = attempt.access.run_id.clone();
        let reason = match exit {
            WorkerExit::Stop(StopRequest::Cancel)
            | WorkerExit::TimedOut
            | WorkerExit::LaunchFailed => WorkflowAgentCleanup::Terminal,
            // A natural exit may be a worker crash (the exit status is only
            // reaped after group cleanup). Reopen is still gated on run state.
            _ => WorkflowAgentCleanup::Interrupted,
        };
        let unlink = worker::unlink_token(self.config.state_dir.clone(), attempt.access.clone());
        // Journal the intent while stopping the processes. Writer backpressure must
        // never extend the runtime limit. Finalization waits for all cleanup evidence.
        let ((), terminated, agents_gone, token_removed) = tokio::join!(
            self.begin_worker_cleanup(attempt, timed_out),
            async {
                match process {
                    Some(process) => {
                        let terminated = worker::clean_worker(process).await;
                        worker_gone = terminated.is_some();
                        terminated
                    }
                    None => None,
                }
            },
            self.agents.cleanup_workflow_agents(&run, reason),
            unlink,
        );
        let exit = if matches!(exit, WorkerExit::Exited(_)) {
            WorkerExit::Exited(terminated.and_then(|terminated| terminated.leader_status))
        } else {
            exit
        };
        let proof = store::CleanupProof {
            worker_gone,
            agents_gone,
            token_removed,
        };
        let access = attempt.access.clone();
        let requested_stop = attempt.stop.clone();
        if let Err(error) = self
            .operations
            .record_proof(move |tx| {
                let requested = (*requested_stop.borrow()).map(WorkerExit::Stop);
                let exit = if matches!(exit, WorkerExit::TimedOut) {
                    &exit
                } else {
                    requested.as_ref().unwrap_or(&exit)
                };
                store::finalize_attempt(
                    tx,
                    now_ms().map_err(NodeError::from)?,
                    &access,
                    exit,
                    &proof,
                )
            })
            .await
        {
            tracing::warn!(%error, run_id = %run, "Could not finalize workflow state after worker cleanup");
        }
        self.attempts.lock().await.remove(&attempt.access.run_id);
        attempt.done.send_replace(true);
    }

    async fn admit_worker(
        &self,
        attempt: &Attempt,
        process: &mut cooplet_platform::ProcessHandle,
        delegated: Option<AdmissionGuard>,
    ) -> Result<()> {
        // Cancel and native admission share this gate. The byte write happens
        // only after SQLite commits the process identity and roster address.
        let _attempts = self.attempts.lock().await;
        check_admission(&self.shutting_down, delegated.as_ref())?;
        if attempt.admission.is_expired() {
            return Err(admission_expired());
        }
        let process_identity = process.identity().clone();
        let access = attempt.access.clone();
        let admission = attempt.admission.clone();
        let shutdown = self.shutting_down.clone();
        let delegated_write = delegated.clone();
        self.operations
            .finalize(move |tx| {
                check_admission(&shutdown, delegated_write.as_ref())?;
                if admission.is_expired() {
                    return Err(admission_expired().into());
                }
                store::publish_identity(
                    tx,
                    now_ms().map_err(NodeError::from)?,
                    &access,
                    &process_identity,
                )
            })
            .await?;
        check_admission(&self.shutting_down, delegated.as_ref())?;
        if attempt.admission.is_expired() {
            return Err(admission_expired());
        }
        launch::release(process)
    }

    async fn begin_worker_cleanup(&self, attempt: &Attempt, timed_out: bool) {
        let access = attempt.access.clone();
        if let Err(error) = self
            .operations
            .record_proof(move |tx| -> store::WriteResult<()> {
                store::begin_worker_cleanup(
                    tx,
                    &access,
                    now_ms().map_err(NodeError::from)?,
                    timed_out,
                )?;
                Ok(WriteOutcome::new(()))
            })
            .await
        {
            tracing::warn!(
                %error, run_id = %attempt.access.run_id, timed_out,
                "Could not persist the start of workflow cleanup"
            );
        }
    }
}

fn check_admission(
    shutdown: &watch::Sender<bool>,
    delegated: Option<&AdmissionGuard>,
) -> Result<()> {
    if *shutdown.borrow() {
        return Err(node_shutting_down());
    }
    if delegated.is_some_and(AdmissionGuard::is_expired) {
        return Err(admission_expired());
    }
    Ok(())
}

fn node_shutting_down() -> NodeError {
    NodeError::new(ErrorCode::Overloaded, "The Node is shutting down")
}

fn decode_receipt(value: Value) -> Result<RunReceipt> {
    serde_json::from_value(value).map_err(NodeError::internal)
}

fn path_text(path: &std::path::Path) -> Result<String> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        NodeError::new(
            ErrorCode::InvalidRequest,
            "Workflow paths must be valid UTF-8",
        )
    })
}

fn require_resumable(state: &str, finished: Option<i64>) -> Result<()> {
    if state == WorkflowRunState::Interrupted.as_str() {
        if finished.is_some() {
            return Ok(());
        }
        return Err(store::cleanup_unverified());
    }
    Err(NodeError::new(
        ErrorCode::OperationConflict,
        "The workflow run is not resumable",
    ))
}
