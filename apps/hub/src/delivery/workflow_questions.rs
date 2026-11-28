use cooplet_protocol::{
    DeliveryMode, DeliveryState, DirectMessageReceipt, ErrorCode, MessageId, NodeId, NodeRpcResult,
    OperationId, ParticipantId, QuestionPayload, ServiceScope, WorkflowQuestionDecision,
    canonical_sha256, validate_idempotency_key,
};
use cooplet_storage::WriteOutcome;
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    AppState,
    auth::{AuthenticatedCaller, reverify_caller_tx},
    error::HubError,
    storage::{
        operations::{self, NewOperation},
        sql::{parse_col, parse_opt_json, read_verified_tx_with_clock},
    },
};

use super::{MessageRequest, message};

const KIND: &str = "workflow.ask";

fn mailbox(caller: &AuthenticatedCaller) -> Result<&ParticipantId, HubError> {
    caller.require_scope(ServiceScope::Collaborate)?;
    if !caller.is_workflow_run() {
        return Err(HubError::new(
            ErrorCode::Forbidden,
            "A workflow caller is required.",
        ));
    }
    caller
        .workflow_origin()
        .and_then(|origin| origin.mailbox_participant_id.as_ref())
        .ok_or_else(|| {
            HubError::new(
                ErrorCode::Forbidden,
                "The workflow initiator has no mailbox on this Hub.",
            )
            .with_extension("reason", "workflow_mailbox_missing")
        })
}

pub(super) async fn send(
    state: &AppState,
    caller: &AuthenticatedCaller,
    operation_key: String,
    question: QuestionPayload,
) -> Result<NodeRpcResult, HubError> {
    let recipient = mailbox(caller)?.clone();
    let sender = caller
        .participant_id()
        .cloned()
        .ok_or_else(|| HubError::internal("workflow caller has no system address"))?;
    validate_idempotency_key(&operation_key)
        .map_err(|error| HubError::invalid(error.to_string()))?;
    let hash = canonical_sha256(&question)?;
    let mut input = MessageRequest {
        target_node_id: None,
        target_participant_id: recipient,
        body: String::new(),
        delivery_mode: Some(DeliveryMode::DirectNow),
        queue_ttl_ms: None,
        attachments: Vec::new(),
        question: Some(question),
        in_reply_to: None,
        answer: None,
    };
    input.normalize()?;
    let caller = caller.clone();
    let hub = state.meta.hub_id.clone();
    let clock = state.wall_clock.clone();
    let receipt = state
        .db
        .write(move |tx| {
            let now = clock();
            reverify_caller_tx(tx, &caller, now)?;
            if let Some(saved) = operations::load(tx, caller.actor_id(), &operation_key)? {
                saved.check_match(KIND, &hash)?;
                let json = saved.result_json.as_deref().ok_or_else(|| {
                    HubError::internal("workflow question operation has no receipt")
                })?;
                let receipt = serde_json::from_str(json).map_err(HubError::from)?;
                return Ok::<_, cooplet_storage::WriteError<HubError>>(WriteOutcome::new(receipt));
            }

            let target = message::preflight(tx, &caller, &input, now)?;
            let operation_id = OperationId::generate().map_err(HubError::from)?;
            let message_id = MessageId::generate().map_err(HubError::from)?;
            let receipt = DirectMessageReceipt {
                operation_id,
                message_id,
                in_reply_to: None,
                delivery_state: DeliveryState::Delivered,
            };
            let result = serde_json::to_string(&receipt).map_err(HubError::from)?;
            operations::insert(
                tx,
                NewOperation {
                    operation_id: &receipt.operation_id,
                    actor_id: caller.actor_id(),
                    key: &operation_key,
                    kind: KIND,
                    request_sha256: &hash,
                    target_node_id: None,
                    state: "succeeded",
                    resource_id: Some(receipt.message_id.as_str()),
                    result_json: Some(&result),
                    now_ms: now,
                },
            )?;
            // Keep the caller/key association while the authoritative question is
            // available, including the period when an answer can arrive offline.
            tx.execute(
                "UPDATE operations SET expires_at_ms = MAX(expires_at_ms, ?2)
                 WHERE operation_id = ?1",
                params![receipt.operation_id.as_str(), target.message_expires_at_ms],
            )?;
            let events = message::insert(
                tx,
                &hub,
                &caller,
                &target,
                message::NewMessage {
                    id: &receipt.message_id,
                    operation_id: &receipt.operation_id,
                    sender: &sender,
                    body: &input,
                    state: DeliveryState::Delivered,
                },
                now,
            )?;
            Ok(WriteOutcome::with_events(receipt, events))
        })
        .await?;
    Ok(NodeRpcResult::WorkflowAsk { body: receipt })
}

pub(super) async fn status(
    state: &AppState,
    caller: &AuthenticatedCaller,
    operation_key: String,
    request_sha256: String,
    message_id: Option<MessageId>,
) -> Result<NodeRpcResult, HubError> {
    mailbox(caller)?;
    validate_idempotency_key(&operation_key)
        .map_err(|error| HubError::invalid(error.to_string()))?;
    let request = Lookup {
        key: operation_key,
        hash: request_sha256,
        message_id,
    };
    let read = request.clone();
    let decision = read_verified_tx_with_clock(
        &state.reads,
        caller,
        state.wall_clock.clone(),
        move |tx, caller, now| read.decision(tx, caller, now),
    )
    .await?;
    let decision = if matches!(decision, WorkflowQuestionDecision::Expired {}) {
        // A timely answer writer may have started before expiry and still be
        // committing. Queue a read behind it before concluding there was none.
        let caller = caller.clone();
        let clock = state.wall_clock.clone();
        state
            .db
            .write_wait(move |tx| {
                let now = clock();
                reverify_caller_tx(tx, &caller, now)?;
                Ok::<_, cooplet_storage::WriteError<HubError>>(WriteOutcome::new(
                    request.decision(tx, &caller, now)?,
                ))
            })
            .await?
    } else {
        decision
    };
    Ok(NodeRpcResult::WorkflowAskStatus { decision })
}

#[derive(Clone)]
struct Lookup {
    key: String,
    hash: String,
    message_id: Option<MessageId>,
}

impl Lookup {
    fn decision(
        &self,
        db: &Connection,
        caller: &AuthenticatedCaller,
        now: i64,
    ) -> Result<WorkflowQuestionDecision, HubError> {
        let Some(operation) = operations::load(db, caller.actor_id(), &self.key)? else {
            return Ok(WorkflowQuestionDecision::Missing {});
        };
        operation.check_match(KIND, &self.hash)?;
        let resource = operation
            .resource_id
            .as_deref()
            .ok_or_else(|| HubError::internal("workflow question has no message ID"))?;
        let message_id = MessageId::parse(resource).map_err(HubError::internal)?;
        if self.message_id.as_ref().is_some_and(|id| *id != message_id) {
            return Ok(WorkflowQuestionDecision::Missing {});
        }
        let mailbox = mailbox(caller)?;
        let source_node = caller
            .source_node_id()
            .ok_or_else(|| HubError::internal("workflow caller has no source node"))?;
        let sender = caller
            .participant_id()
            .ok_or_else(|| HubError::internal("workflow caller has no system address"))?;
        let question = db
            .query_row(
                "SELECT question_json, expires_at_ms FROM hub_messages
                 WHERE message_id = ?1 AND operation_id = ?2 AND sender_node_id = ?3
                   AND sender_actor_id = ?4 AND target_node_id IS NULL
                   AND target_participant_id = ?5 AND question_json IS NOT NULL",
                params![
                    message_id.as_str(),
                    operation.operation_id,
                    source_node.as_str(),
                    sender.as_str(),
                    mailbox.as_str(),
                ],
                |row| {
                    Ok((
                        parse_opt_json::<QuestionPayload>(row, 0)?,
                        row.get::<_, i64>(1)?,
                    ))
                },
            )
            .optional()?;
        let Some((Some(question), retain_until)) = question else {
            return Ok(WorkflowQuestionDecision::Missing {});
        };
        let deadline = question
            .expires_at_ms
            .map_or(retain_until, |expiry| expiry.min(retain_until));
        let answer = db
            .query_row(
                "SELECT answer_json FROM hub_messages
                 WHERE in_reply_to = ?1 AND answer_json IS NOT NULL AND sender_node_id IS NULL
                   AND sender_actor_id = ?2 AND target_node_id = ?3 AND target_participant_id = ?4
                   AND created_at_ms < ?5",
                params![
                    message_id.as_str(),
                    mailbox.as_str(),
                    source_node.as_str(),
                    sender.as_str(),
                    deadline,
                ],
                |row| parse_opt_json(row, 0),
            )
            .optional()?
            .flatten();
        if let Some(answer) = answer {
            return Ok(WorkflowQuestionDecision::Answered { answer });
        }
        if now >= retain_until {
            return Ok(WorkflowQuestionDecision::Missing {});
        }
        if now >= deadline {
            return Ok(WorkflowQuestionDecision::Expired {});
        }
        Ok(WorkflowQuestionDecision::Pending {
            message_id,
            wait_ms: u64::try_from(deadline.saturating_sub(now)).map_err(HubError::internal)?,
        })
    }
}

pub(super) fn is_workflow_question(
    db: &Connection,
    message_id: &MessageId,
) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_messages AS m
         JOIN operations AS o ON o.operation_id = m.operation_id
         WHERE m.message_id = ?1 AND o.kind = ?2 AND m.question_json IS NOT NULL)",
        params![message_id.as_str(), KIND],
        |row| row.get(0),
    )
}

pub(super) struct AnswerHint {
    pub(super) node_id: NodeId,
    pub(super) question_id: MessageId,
}

impl AnswerHint {
    pub(super) fn notify(self, state: &AppState) {
        if let Some(bridge) = state.bridge.live() {
            bridge.notify_workflow_answer(&self.node_id, self.question_id);
        }
    }
}

pub(super) async fn notify_recovered_answer(state: &AppState, question_id: MessageId) {
    let lookup = question_id.clone();
    let target = state
        .reads
        .read(move |db| {
            Ok(db
                .query_row(
                    "SELECT m.sender_node_id FROM hub_messages AS m
             JOIN operations AS o ON o.operation_id = m.operation_id
             WHERE m.message_id = ?1 AND o.kind = ?2 AND m.sender_node_id IS NOT NULL",
                    params![lookup.as_str(), KIND],
                    |row| parse_col(row, 0),
                )
                .optional()?)
        })
        .await;
    if let Ok(Some(node_id)) = target {
        AnswerHint {
            node_id,
            question_id,
        }
        .notify(state);
    }
}
