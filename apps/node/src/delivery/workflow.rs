use std::{
    collections::{HashSet, hash_map::Entry},
    sync::{Arc, Weak},
    time::Duration,
};

use cooplet_protocol::{
    AttachmentRef, AuthorKind, ErrorCode, MessageId, OperationId, ParticipantId,
};
use cooplet_storage::WriteOutcome;
use rusqlite::{OptionalExtension, params};

use crate::{
    auth::WorkflowAccess,
    clients::{InboundMessage, ResolvedAttachment, TurnInput, VerifiedAuthor},
    error::{NodeError, Result},
    operations::{Operation, ReceiptLookup},
    workflows::{
        agents::{
            AgentTurnInput, QueuedWorkflowTurn, RUN, RUN_ONCE, TurnDispatch, TurnWork,
            check_schema, find_workflow_queue, finish_queued_problem, settle_problem, unavailable,
            verify_owned,
        },
        lifecycle::WorkflowService,
    },
};

use super::{
    DeliveryService,
    envelope::VerifiedAttachments,
    model::MAX_MESSAGE_ATTACHMENTS,
    queue::{QueueItem, enqueue, queue_has_room},
};

const WORKFLOW_MESSAGE_TTL_MS: i64 = 14 * 24 * 60 * 60 * 1000;

pub(crate) fn validate_prompt_attachments(
    prompt: &str,
    attachments: &[AttachmentRef],
) -> Result<()> {
    let invalid = |detail| NodeError::new(ErrorCode::InvalidRequest, detail);
    if prompt.is_empty() && attachments.is_empty() {
        return Err(invalid("A turn needs a prompt or attachment"));
    }
    if attachments.len() > MAX_MESSAGE_ATTACHMENTS {
        return Err(invalid("A turn may include at most 64 attachments"));
    }
    let mut seen = HashSet::with_capacity(attachments.len());
    for attachment in attachments {
        attachment
            .validate()
            .map_err(|error| NodeError::new(ErrorCode::InvalidRequest, error.to_string()))?;
        if !seen.insert(attachment.blob_id.as_str()) {
            return Err(invalid("Duplicate attachment blob_id"));
        }
    }
    Ok(())
}

impl DeliveryService {
    pub(crate) async fn check_workflow_attachments(
        &self,
        access: &WorkflowAccess,
        attachments: &[AttachmentRef],
    ) -> Result<()> {
        let now = (self.clock)()?;
        if !self.attachments_available(attachments, now).await? {
            return Err(NodeError::new(
                ErrorCode::NotFound,
                "Attachment is unavailable",
            ));
        }
        let access = access.clone();
        let attachments = attachments.to_vec();
        self.reads
            .read(move |conn| {
                Ok(
                    VerifiedAttachments::load(conn, &attachments, access.run_id.as_str(), now)
                        .map(|_| ()),
                )
            })
            .await?
    }

    pub(crate) async fn prepare_workflow_turn(
        &self,
        access: &WorkflowAccess,
        participant: &ParticipantId,
        generation: u64,
        operation: &Operation,
        input: &AgentTurnInput,
        admission: &cooplet_platform::AdmissionGuard,
    ) -> Result<TurnInput> {
        self.check_workflow_attachments(access, &input.attachments)
            .await?;
        let access = access.clone();
        let participant = participant.clone();
        let operation = operation.clone();
        let admission = admission.clone();
        let attachments = input.attachments.clone();
        let prompt = input.prompt.clone();
        let message_id = MessageId::generate()?;
        let root = self.blob_root.clone();
        self.operations
            .record_proof(move |tx| {
                if admission.is_expired() {
                    return Err(
                        unavailable("turn_expired", "The turn expired before admission").into(),
                    );
                }
                let now = crate::now_ms().map_err(NodeError::from)?;
                access.require_active(tx, now)?;
                let row: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM participants
                 WHERE participant_id = ?1 AND generation = ?2 AND state = 'idle'
                   AND (?3 != ?4 OR ephemeral_for_run_id = ?5))",
                    params![
                        participant.as_str(),
                        generation,
                        operation.kind,
                        RUN_ONCE,
                        access.run_id.as_str()
                    ],
                    |row| row.get(0),
                )?;
                if !row {
                    return Err(unavailable(
                        "turn_unavailable",
                        "The agent changed before turn admission",
                    )
                    .into());
                }
                if operation.kind != RUN_ONCE {
                    verify_owned(tx, &access.run_id, &participant)?;
                }
                match operation.lookup_state(tx)? {
                    ReceiptLookup::Pending {
                        id,
                        resource_id: Some(owner),
                    } if id == operation.id.as_str() && owner == participant.as_str() => (),
                    _ => {
                        return Err(unavailable(
                            "turn_admission_closed",
                            "The turn is no longer pending",
                        )
                        .into());
                    }
                }
                let verified =
                    VerifiedAttachments::load(tx, &attachments, access.run_id.as_str(), now)?;
                VerifiedAttachments::attach(tx, &attachments, now)?;
                Ok(WriteOutcome::new(workflow_input(
                    &access,
                    message_id.clone(),
                    prompt.clone(),
                    verified.resolve(&attachments, &root),
                )))
            })
            .await
    }

    pub(crate) async fn reserve_workflow_queue(
        self: &Arc<Self>,
        workflows: &Arc<WorkflowService>,
        access: &WorkflowAccess,
        operation: &Operation,
        participant: &ParticipantId,
        input: &AgentTurnInput,
    ) -> Result<(ReceiptLookup, bool)> {
        self.ensure_accepting()?;
        let _ = self.workflows.set(Arc::downgrade(workflows));
        let _admission = self.activity.read().await;
        self.ensure_accepting()?;

        if matches!(
            self.operations.lookup_state(operation).await?,
            ReceiptLookup::Missing
        ) {
            self.check_workflow_attachments(access, &input.attachments)
                .await?;
        }
        let ttl = i64::try_from(input.duration().as_millis()).map_err(NodeError::internal)?;
        let attachments = input.attachments.clone();
        let prompt = input.prompt.clone();
        let schema = input.output_schema.clone();
        let access = access.clone();
        let operation = operation.clone();
        let participant = participant.clone();
        let message_id = MessageId::generate()?;
        let root = self.blob_root.clone();
        let receipt = self
            .operations
            .finalize(move |tx| {
                let now = crate::now_ms().map_err(NodeError::from)?;
                access.require_active(tx, now)?;
                let lookup = operation.lookup_state(tx)?;
                if let ReceiptLookup::Pending { id, .. } = &lookup {
                    let id = OperationId::parse(id).map_err(NodeError::from)?;
                    if let Some((queue_id, deadline, json)) = find_workflow_queue(tx, &id)? {
                        if deadline <= now {
                            let problem = unavailable(
                                "turn_expired",
                                "The queued turn expired before admission",
                            );
                            let notice = finish_queued_problem(
                                tx,
                                &id,
                                queue_id,
                                &access.run_id,
                                now,
                                "expired",
                                &problem,
                            )?;
                            return Ok(WriteOutcome::with_events(
                                (ReceiptLookup::Failed(problem), None),
                                vec![notice],
                            ));
                        }
                        let mut saved: QueuedWorkflowTurn =
                            serde_json::from_str(&json).map_err(NodeError::internal)?;
                        if saved.token_id != access.token_id {
                            saved.token_id = access.token_id.clone();
                            let json =
                                serde_json::to_string(&saved).map_err(NodeError::internal)?;
                            tx.execute(
                                "UPDATE intake_queue SET payload_envelope = ?2 WHERE queue_id = ?1",
                                params![queue_id, json],
                            )?;
                        }
                        return Ok(WriteOutcome::new((lookup, Some((id, deadline)))));
                    }
                    return Ok(WriteOutcome::new((lookup, None)));
                }
                if !matches!(lookup, ReceiptLookup::Missing) {
                    return Ok(WriteOutcome::new((lookup, None)));
                }
                verify_owned(tx, &access.run_id, &participant)?;
                if !queue_has_room(tx, &participant)? {
                    return Err(NodeError::new(
                        ErrorCode::RateLimited,
                        "The participant intake queue is full",
                    )
                    .into());
                }
                let verified =
                    VerifiedAttachments::load(tx, &attachments, access.run_id.as_str(), now)?;
                let attachments_json =
                    serde_json::to_string(&attachments).map_err(NodeError::internal)?;
                let envelope = QueuedWorkflowTurn {
                    run_id: access.run_id.clone(),
                    token_id: access.token_id.clone(),
                    operation_id: operation.id.clone(),
                    operation_key: operation.key.clone(),
                    request_sha256: operation.hash.clone(),
                    output_schema: schema.clone(),
                    input: workflow_input(
                        &access,
                        message_id.clone(),
                        prompt.clone(),
                        verified.resolve(&attachments, &root),
                    ),
                };
                let envelope = serde_json::to_string(&envelope).map_err(NodeError::internal)?;
                operation.reserve(tx, now, Some(participant.as_str()))?;
                tx.execute(
                    "INSERT INTO messages(message_id,sender_id,recipient_id,body,attachments_json,
                    delivery_mode,delivery_state,operation_id,created_at_ms,expires_at_ms)
                 VALUES(?1,?2,?3,?4,?5,'queue_until_idle','queued',?6,?7,?8)",
                    params![
                        message_id.as_str(),
                        access.run_id.as_str(),
                        participant.as_str(),
                        prompt,
                        attachments_json,
                        operation.id.as_str(),
                        now,
                        now.saturating_add(WORKFLOW_MESSAGE_TTL_MS)
                    ],
                )?;
                enqueue(
                    tx,
                    &participant,
                    &message_id,
                    &envelope,
                    &attachments_json,
                    now,
                    ttl,
                )?;
                VerifiedAttachments::attach(tx, &attachments, now)?;
                Ok(operation.confirm_reservation(WriteOutcome::new((
                    ReceiptLookup::Pending {
                        id: operation.id.to_string(),
                        resource_id: Some(participant.to_string()),
                    },
                    Some((operation.id.clone(), now.saturating_add(ttl))),
                ))))
            })
            .await?;
        let waiting_for_dispatch = receipt.1.is_some();
        if let Some((id, deadline)) = receipt.1 {
            self.arm_workflow_queue_deadline(id, deadline);
        }
        Ok((receipt.0, waiting_for_dispatch))
    }

    fn arm_workflow_queue_deadline(self: &Arc<Self>, operation: OperationId, deadline: i64) {
        let cancelled = {
            let mut timers = self
                .workflow_timers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Entry::Vacant(entry) = timers.entry(operation.clone()) else {
                return;
            };
            let (cancel, cancelled) = tokio::sync::oneshot::channel();
            entry.insert(cancel);
            cancelled
        };
        let weak = Arc::downgrade(self);
        let mut closing = self.closing.subscribe();
        tokio::spawn(async move {
            let delay_ms = u64::try_from(
                deadline
                    .saturating_sub(crate::now_ms().unwrap_or(deadline))
                    .max(0),
            )
            .unwrap_or(0);
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(delay_ms)) => (),
                _ = closing.wait_for(|closed| *closed) => return,
                _ = cancelled => return,
            }
            if let Some(service) = weak.upgrade() {
                service.expire_workflow_queue(operation.clone()).await;
                service.stop_workflow_queue_deadline(&operation);
            }
        });
    }

    fn stop_workflow_queue_deadline(&self, operation: &OperationId) {
        self.workflow_timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(operation);
    }

    async fn expire_workflow_queue(&self, operation: OperationId) {
        let result = self
            .operations
            .record_proof(move |tx| {
                let now = crate::now_ms().map_err(NodeError::from)?;
                let Some((queue_id, deadline, _)) = find_workflow_queue(tx, &operation)? else {
                    return Ok(WriteOutcome::new(()));
                };
                if now < deadline {
                    return Ok(WriteOutcome::new(()));
                }
                let actor: String = tx.query_row(
                    "SELECT actor_id FROM operations WHERE operation_id = ?1 AND kind = ?2",
                    params![operation.as_str(), RUN],
                    |row| row.get(0),
                )?;
                let notice = finish_queued_problem(
                    tx,
                    &operation,
                    queue_id,
                    &actor
                        .parse::<cooplet_protocol::RunId>()
                        .map_err(NodeError::from)?,
                    now,
                    "expired",
                    &unavailable("turn_expired", "The queued turn expired before admission"),
                )?;
                Ok(WriteOutcome::with_events((), vec![notice]))
            })
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "Could not expire a queued workflow turn");
        }
    }

    pub(super) async fn dispatch_workflow_queue(
        self: &Arc<Self>,
        participant: &ParticipantId,
        live: Arc<crate::clients::LiveSession>,
        item: QueueItem,
    ) -> Result<bool> {
        let Some(workflows) = self.workflows.get().and_then(Weak::upgrade) else {
            return Ok(false);
        };
        let Some(operation) = item.workflow_operation.clone() else {
            return Ok(false);
        };
        let Ok(envelope) = serde_json::from_str::<QueuedWorkflowTurn>(&item.envelope) else {
            self.fail_workflow_dispatch(
                operation,
                item.queue_id,
                "queued",
                "cancelled",
                unavailable(
                    "corrupt_turn_envelope",
                    "The queued workflow turn is invalid",
                ),
            )
            .await?;
            return Ok(true);
        };
        if envelope.operation_id != operation || !envelope.valid_message(&item.message_id) {
            self.fail_workflow_dispatch(
                operation,
                item.queue_id,
                "queued",
                "cancelled",
                unavailable(
                    "corrupt_turn_envelope",
                    "The queued workflow turn is invalid",
                ),
            )
            .await?;
            return Ok(true);
        }
        let now = (self.clock)()?;
        if now >= item.deadline {
            self.expire_workflow_queue(operation).await;
            return Ok(true);
        }
        let access = envelope.access();
        let Ok(parent) = workflows.admission(&access).await else {
            return Ok(false);
        };
        let admission = parent.with_limit(Duration::from_millis(
            u64::try_from(item.deadline.saturating_sub(now)).map_err(NodeError::internal)?,
        ));
        if let Err(problem) = check_schema(&live, envelope.output_schema.is_some()) {
            self.fail_workflow_dispatch(operation, item.queue_id, "queued", "cancelled", problem)
                .await?;
            return Ok(true);
        }
        if let Err(problem) = self
            .check_workflow_attachments(&access, &item.attachments)
            .await
        {
            self.fail_workflow_dispatch(operation, item.queue_id, "queued", "cancelled", problem)
                .await?;
            return Ok(true);
        }
        let Ok(slot) = live.try_workflow_submit(operation.as_str()) else {
            return Ok(false);
        };
        let participant = participant.clone();
        let generation = slot.generation();
        let op = envelope.operation();
        let queue_id = item.queue_id;
        let deadline = item.deadline;
        let claimed = self.operations.finalize({
            let op = op.clone();
            let access = access.clone();
            let participant = participant.clone();
            let admission = admission.clone();
            move |tx| {
                let now = crate::now_ms().map_err(NodeError::from)?;
                if admission.is_expired() || now >= item.deadline {
                    return Ok(WriteOutcome::new(false));
                }
                if let Err(error) = access.require_active(tx, now) {
                    if error.code() == ErrorCode::Unauthorized {
                        return Ok(WriteOutcome::new(false));
                    }
                    return Err(error.into());
                }
                verify_owned(tx, &access.run_id, &participant)?;
                if !op.owns_pending(tx, participant.as_str())? {
                    return Ok(WriteOutcome::new(false));
                }
                if !super::queue::still_live(tx, &item.attachments, now)? {
                    let notice = finish_queued_problem(tx, &op.id, item.queue_id, &access.run_id, now, "cancelled",
                        &unavailable("attachment_unavailable", "An attachment expired before turn admission"))?;
                    return Ok(WriteOutcome::with_events(false, vec![notice]));
                }
                let updated = tx.execute(
                    "UPDATE intake_queue SET state = 'dispatched', dispatched_at_ms = ?4
                     WHERE queue_id = ?1 AND payload_envelope = ?2 AND state = 'queued'
                       AND EXISTS(SELECT 1 FROM participants WHERE participant_id = ?3 AND generation = ?5 AND state = 'idle')",
                    params![item.queue_id, item.envelope, participant.as_str(), now, generation],
                )?;
                if updated == 0 {
                    return Ok(WriteOutcome::new(false));
                }
                Ok(WriteOutcome::new(true).with_commit_witness(
                    "SELECT 1 FROM intake_queue WHERE queue_id = ?1 AND message_id = ?2
                     AND state = 'dispatched' AND dispatched_at_ms = ?3",
                    [queue_id.into(), item.message_id.to_string().into(), now.into()],
                ))
            }
        }).await?;
        if !claimed {
            slot.release_without_wakeup();
            if admission.is_expired() {
                self.expire_workflow_queue(op.id.clone()).await;
            }
            return self.persisted_idle(&participant, generation).await;
        }
        self.stop_workflow_queue_deadline(&op.id);
        if admission.is_expired() {
            let (terminal, problem) = if parent.is_expired() {
                (
                    "cancelled",
                    unavailable(
                        "workflow_finished",
                        "The workflow stopped before turn admission",
                    ),
                )
            } else {
                (
                    "expired",
                    unavailable("turn_expired", "The queued turn expired before admission"),
                )
            };
            self.fail_workflow_dispatch(op.id, queue_id, "dispatched", terminal, problem)
                .await?;
            slot.release_without_wakeup();
            return Ok(true);
        }
        // The writer committed the dispatch fence. This task is the only
        // owner of native admission, regardless of HTTP cancellation.
        let service = self.clone();
        tokio::spawn(async move {
            let work = TurnWork {
                access: access.clone(),
                operation: op.clone(),
                participant: participant.clone(),
                input: envelope.input,
                output_schema: envelope.output_schema,
                admission,
                queued: true,
            };
            match work
                .execute(&workflows, &service.operations, live, slot)
                .await
            {
                Ok(TurnDispatch::Settled) => {}
                Ok(TurnDispatch::RetryWhenIdle) => {
                    if let Err(error) = service
                        .requeue_workflow_turn(&access, &op, queue_id, deadline)
                        .await
                    {
                        tracing::warn!(%error, operation_id = %op.id, "Could not restore the declined workflow turn");
                        workflows.interrupt(&access).await;
                    } else {
                        service.wake(participant);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, operation_id = %op.id, "Could not confirm dispatched workflow turn");
                    let unknown = NodeError::new(
                        ErrorCode::DeliveryUnknown,
                        "The workflow turn outcome is unknown",
                    );
                    if let Err(error) =
                        settle_problem(&service.operations, &workflows, &access, op, unknown).await
                    {
                        tracing::warn!(%error, "Could not persist the interrupted workflow turn");
                        workflows.interrupt(&access).await;
                    }
                }
            }
        });
        Ok(false)
    }

    async fn requeue_workflow_turn(
        self: &Arc<Self>,
        access: &WorkflowAccess,
        operation: &Operation,
        queue_id: i64,
        deadline: i64,
    ) -> Result<()> {
        let access = access.clone();
        let op = operation.clone();
        let queued = self.operations.record_proof(move |tx| {
            // A terminal event correlated before the negative ACK wins. A
            // replay cannot claim another slot while this intake row is fenced.
            let row: Option<String> = tx.query_row(
                "SELECT r.state FROM intake_queue q JOIN messages m ON m.message_id = q.message_id
                 JOIN operations o ON o.operation_id = m.operation_id JOIN workflow_runs r ON r.run_id = o.actor_id
                 WHERE q.queue_id = ?1 AND q.state = 'dispatched' AND o.operation_id = ?2
                   AND o.state = 'in_progress' AND o.result_json IS NULL AND o.error_json IS NULL",
                params![queue_id, op.id.as_str()],
                |row| row.get(0),
            ).optional()?;
            let Some(state) = row else {
                // A lost acknowledgement can leave the original queue item already rearmed.
                let queued = tx.query_row("SELECT EXISTS(SELECT 1 FROM intake_queue WHERE queue_id = ?1 AND state = 'queued')", [queue_id], |row| row.get(0))?;
                return Ok(WriteOutcome::new(queued));
            };
            let now = crate::now_ms().map_err(NodeError::from)?;
            if now >= deadline || !matches!(state.as_str(), "running" | "interrupted") {
                let (terminal, problem) = if now >= deadline {
                    ("expired", unavailable("turn_expired", "The queued turn expired before admission"))
                } else {
                    ("cancelled", unavailable("workflow_finished", "The workflow finished before the turn was admitted"))
                };
                let notice = finish_queued_problem(tx, &op.id, queue_id, &access.run_id, now, terminal, &problem)?;
                return Ok(WriteOutcome::with_events(false, vec![notice]));
            }
            tx.execute(
                "UPDATE intake_queue SET state = 'queued', dispatched_at_ms = NULL WHERE queue_id = ?1",
                [queue_id],
            )?;
            Ok(WriteOutcome::new(true))
        }).await?;
        if queued {
            self.arm_workflow_queue_deadline(operation.id.clone(), deadline);
        }
        Ok(())
    }

    async fn fail_workflow_dispatch(
        &self,
        operation: OperationId,
        queue_id: i64,
        expected: &'static str,
        queue_state: &'static str,
        problem: NodeError,
    ) -> Result<()> {
        self.operations.record_proof(move |tx| {
            let now = crate::now_ms().map_err(NodeError::from)?;
            let actor = tx.query_row(
                "SELECT o.actor_id FROM operations o JOIN messages m ON m.operation_id = o.operation_id
                 JOIN intake_queue q ON q.message_id = m.message_id
                 WHERE o.operation_id = ?1 AND o.kind = ?2 AND q.queue_id = ?3 AND q.state = ?4",
                params![operation.as_str(), RUN, queue_id, expected],
                |row| row.get::<_, String>(0),
            ).optional()?;
            let Some(actor) = actor else { return Ok(WriteOutcome::new(())) };
            let notice = finish_queued_problem(
                tx, &operation, queue_id, &actor.parse::<cooplet_protocol::RunId>().map_err(NodeError::from)?, now, queue_state, &problem,
            )?;
            Ok(WriteOutcome::with_events((), vec![notice]))
        }).await
    }
}

fn workflow_input(
    access: &WorkflowAccess,
    message_id: MessageId,
    body: String,
    attachments: Vec<ResolvedAttachment>,
) -> TurnInput {
    TurnInput::direct(InboundMessage {
        message_id,
        author: VerifiedAuthor {
            kind: AuthorKind::Service,
            actor_id: access.run_id.to_string(),
            name: "workflow".into(),
            source_node_id: None,
        },
        in_reply_to: None,
        body,
        attachments,
        question: None,
        answer: None,
        expect_mcp_reply: false,
    })
}
