use cooplet_protocol::{
    AggregateType, AnswerPayload, DeliveryMode, DeliveryState, ErrorCode, EventKind, MessageId,
    OperationId, ParticipantId, QuestionPayload, RunId,
};
use cooplet_storage::EventNotice;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::json;

use super::model::{MessageView, SendMessageRequest, invalid, message_missing};
use super::queries::{CACHED_MESSAGE_TTL_MS, decode_optional, sql_error, store_message};
use crate::{
    bridge::require_local_authority,
    error::{NodeError, Result},
    operations::Operation,
    storage::append_event,
    workflows::{ask::ASK_KIND, publish_operation_finished},
};

pub(super) fn validate_reply(
    conn: &Connection,
    input: &SendMessageRequest,
    sender: &str,
    can_read_all: bool,
) -> Result<Option<QuestionPayload>> {
    let Some(id) = &input.in_reply_to else {
        return Ok(None);
    };
    let (from, to, question, hub_message_id) = conn
        .query_row(
            "SELECT sender_id, recipient_id, question_json, hub_message_id FROM messages
         WHERE message_id = ?1 AND (?2 OR sender_id = ?3 OR recipient_id = ?3)",
            params![id.as_str(), can_read_all, sender],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(message_missing)?;
    require_local_authority(hub_message_id.as_deref())?;
    let reversed = sender == to && input.to == from;
    if let Some(answer) = &input.answer {
        if !reversed {
            return Err(invalid(
                "Only the original recipient may answer a question to its author",
            ));
        }
        let question = decode_optional::<QuestionPayload>(question)?
            .ok_or_else(|| invalid("in_reply_to does not identify a question"))?;
        answer
            .validate_against(&question)
            .map_err(|error| invalid(error.to_string()))?;
        return Ok(Some(question));
    }
    if !reversed && (sender != from || input.to != to) {
        return Err(invalid(
            "A reply must remain between the original sender and recipient",
        ));
    }
    Ok(None)
}

pub(super) fn answer_denial(
    tx: &Transaction<'_>,
    question_id: &MessageId,
    question: &QuestionPayload,
    now: i64,
) -> rusqlite::Result<Option<NodeError>> {
    let expired = question.expires_at_ms.is_some_and(|expiry| expiry <= now)
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages AS m
             JOIN operations AS o ON o.operation_id = m.operation_id
             WHERE m.message_id = ?1 AND m.expires_at_ms <= ?2 AND o.kind = ?3)",
            params![question_id.as_str(), now, ASK_KIND],
            |row| row.get(0),
        )?;
    if expired {
        return Ok(Some(NodeError::new(
            ErrorCode::QuestionExpired,
            "The question has expired",
        )));
    }
    let answer = tx
        .query_row(
            "SELECT message_id FROM messages WHERE in_reply_to = ?1 AND answer_json IS NOT NULL",
            [question_id.as_str()],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    Ok(answer.map(|id| {
        NodeError::new(
            ErrorCode::QuestionAlreadyAnswered,
            "The question already has an answer",
        )
        .with_extension("existing_answer_id", id)
    }))
}

pub(crate) fn local_workflow_deadline(question: &QuestionPayload, created_at: i64) -> i64 {
    let retained_until = created_at.saturating_add(CACHED_MESSAGE_TTL_MS);
    question
        .expires_at_ms
        .map_or(retained_until, |expiry| expiry.min(retained_until))
}

pub(crate) fn reserve_workflow_question(
    tx: &Transaction<'_>,
    operation: &Operation,
    address: &ParticipantId,
    question: QuestionPayload,
    now: i64,
) -> Result<EventNotice> {
    let active_address: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM participants
         WHERE participant_id = ?1 AND kind = 'system' AND state = 'idle')",
        [address.as_str()],
        |row| row.get(0),
    )?;
    if !active_address {
        return Err(NodeError::internal("The workflow mailbox is not active"));
    }
    let operator = tx
        .query_row(
            "SELECT participant_id FROM participants
             WHERE kind = 'human' AND name = 'operator' AND state != 'stopped'",
            [],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            NodeError::new(
                ErrorCode::NotFound,
                "The local human operator was not found",
            )
        })?;
    let message_id = MessageId::generate()?;
    operation.reserve(tx, now, Some(message_id.as_str()))?;
    store_message(
        tx,
        &MessageView {
            message_id,
            sender_id: address.to_string(),
            recipient_id: operator,
            in_reply_to: None,
            body: String::new(),
            attachments: Vec::new(),
            question: Some(question),
            answer: None,
            delivery_mode: DeliveryMode::DirectNow,
            delivery_state: DeliveryState::Delivered,
            delivery_detail: None,
            operation_id: Some(operation.id.clone()),
            created_at_ms: now,
            delivered_at_ms: Some(now),
        },
        "[]",
        None,
    )
}

pub(super) fn is_workflow_question(
    tx: &Transaction<'_>,
    question_id: &MessageId,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages AS m
         JOIN operations AS o ON o.operation_id = m.operation_id
         WHERE m.message_id = ?1 AND m.hub_message_id IS NULL AND m.question_json IS NOT NULL
           AND o.kind = ?2 AND o.resource_id = m.message_id)",
        params![question_id.as_str(), ASK_KIND],
        |row| row.get(0),
    )
}

pub(super) fn finish_workflow_answer(
    tx: &Transaction<'_>,
    question_id: &MessageId,
    answer: &AnswerPayload,
    now: i64,
) -> rusqlite::Result<Option<EventNotice>> {
    let json = serde_json::to_string(answer).map_err(sql_error)?;
    let operation = tx
        .query_row(
            "UPDATE operations SET state = 'succeeded', result_json = ?3, updated_at_ms = ?4
             WHERE operation_id = (
                 SELECT operation_id FROM messages WHERE message_id = ?1 AND hub_message_id IS NULL
             ) AND kind = ?2 AND resource_id = ?1 AND state = 'in_progress'
             RETURNING operation_id, actor_id",
            params![question_id.as_str(), ASK_KIND, json, now],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    operation
        .map(|(op, actor)| {
            publish_operation_finished(
                tx,
                &RunId::parse(&actor).map_err(sql_error)?,
                &OperationId::parse(&op).map_err(sql_error)?,
                now,
            )
        })
        .transpose()
}

pub(super) fn answered_event(
    tx: &Transaction<'_>,
    now: i64,
    question_id: &MessageId,
    answer_id: &MessageId,
    sender: &str,
    answer: &AnswerPayload,
) -> rusqlite::Result<EventNotice> {
    append_event(
        tx,
        now,
        EventKind::QuestionAnswered,
        AggregateType::Message,
        question_id.as_str(),
        Some(sender),
        json!({
            "question_message_id": question_id,
            "answer_message_id": answer_id,
            "answered_by": sender,
            "answer": answer,
        }),
    )
}
