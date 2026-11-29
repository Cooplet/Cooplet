use cooplet_protocol::{
    AnswerPayload, AttachmentRef, EventEnvelope, EventKind, MessageId, NodeId, ParticipantKind,
    ParticipantState, QuestionPayload, ThreadId, ThreadPostWire,
};
use serde::{Deserialize, Serialize};

use crate::{
    Result,
    app::App,
    source::{Catalog, Target},
    store::{self, CardKey, Closure, Store},
    text::{self, MESSAGE_LIMIT},
};

#[derive(Clone, Deserialize, Serialize)]
pub enum Action {
    Publish {
        target: Target,
        parent: MessageId,
        label: String,
        general: bool,
        part: Part,
    },
    Close {
        question: MessageId,
        closure: Closure,
    },
    Refresh {
        question: MessageId,
    },
    Approval {
        target: Target,
    },
}

#[derive(Clone, Deserialize, Serialize)]
pub enum Part {
    Text(String),
    File(AttachmentRef),
    Question(QuestionPayload),
}

#[derive(Deserialize)]
struct DirectMessage {
    message_id: MessageId,
    sender_id: String,
    sender_node_id: Option<NodeId>,
    recipient_id: String,
    target_node_id: Option<NodeId>,
    in_reply_to: Option<MessageId>,
    body: String,
    attachments: Vec<AttachmentRef>,
    question: Option<QuestionPayload>,
    answer: Option<AnswerPayload>,
}

#[derive(Deserialize)]
struct Answered {
    question_message_id: MessageId,
    answer_message_id: MessageId,
    answer: AnswerPayload,
}

#[derive(Deserialize)]
struct ThreadPost {
    thread_id: ThreadId,
    #[serde(flatten)]
    post: ThreadPostWire,
}

#[derive(Deserialize)]
struct ApprovalEvent {
    node_id: Option<NodeId>,
}

impl App {
    pub async fn plan_event(
        &self,
        event: &EventEnvelope,
        catalog: &Catalog,
    ) -> Result<Vec<Action>> {
        match event.kind {
            EventKind::QuestionAnswered => {
                let data = Answered::deserialize(&event.payload)?;
                Ok(vec![Action::Close {
                    question: data.question_message_id,
                    closure: Closure::Answered {
                        id: data.answer_message_id,
                        answer: data.answer,
                    },
                }])
            }
            EventKind::MessageCreated => {
                let message = DirectMessage::deserialize(&event.payload)?;
                let own = message.sender_id == self.source.participant_id.as_str();
                let addressed = message.recipient_id == self.source.participant_id.as_str()
                    && (!self.source.is_hub() || message.target_node_id.is_none());
                if !addressed && !own {
                    return Ok(Vec::new());
                }
                let target = Target::Participant {
                    node: message.sender_node_id,
                    id: message.sender_id,
                };
                if let Target::Participant {
                    node: Some(node), ..
                } = &target
                    && catalog.node(node).is_none()
                {
                    return Ok(Vec::new());
                }
                let participant = catalog.participant(&target);
                let agent = participant.filter(|p| p.kind == ParticipantKind::Agent);
                let workflow = participant.is_some_and(|p| p.kind == ParticipantKind::System)
                    && message.question.is_some();
                let label = agent.map_or_else(
                    || {
                        if workflow {
                            "Workflow".to_owned()
                        } else {
                            "Question".to_owned()
                        }
                    },
                    |p| p.name.clone(),
                );
                let publish = addressed && !own && (agent.is_some() || message.question.is_some());
                Publication {
                    target,
                    label,
                    general: agent.is_none(),
                    publish,
                    id: message.message_id,
                    parent: message.in_reply_to,
                    body: message.body,
                    attachments: message.attachments,
                    question: message.question,
                    answer: message.answer,
                }
                .actions(&self.store)
                .await
            }
            EventKind::ThreadPostCreated if self.source.is_hub() => {
                let data = ThreadPost::deserialize(&event.payload)?;
                let target = Target::Thread { id: data.thread_id };
                let lookup = target.clone();
                let subscribed = self
                    .store
                    .tx(move |tx| Ok(store::binding(tx, &lookup)?.is_some()))
                    .await?;
                let Some(thread) = catalog.thread(&target).filter(|_| subscribed) else {
                    return Ok(Vec::new());
                };
                let post = data.post;
                let own = post.author_actor_id == self.source.actor_id;
                Publication {
                    target,
                    label: format!("#{}", thread.title),
                    general: false,
                    publish: !own,
                    id: post.post_id,
                    parent: post.in_reply_to_post_id,
                    body: post.body,
                    attachments: post.attachments,
                    question: post.question,
                    answer: post.answer,
                }
                .actions(&self.store)
                .await
            }
            EventKind::ParticipantStateChanged
            | EventKind::ParticipantAwaitingApproval
            | EventKind::ParticipantStopped => {
                let data = ApprovalEvent::deserialize(&event.payload)?;
                let target = Target::Participant {
                    node: data.node_id,
                    id: event.aggregate_id.clone(),
                };
                Ok(vec![Action::Approval { target }])
            }
            _ => Ok(Vec::new()),
        }
    }
}

pub fn snapshot(
    catalog: &Catalog,
    cards: Vec<store::Card>,
    mut approvals: Vec<Target>,
    stale: bool,
) -> Vec<Action> {
    for participant in &catalog.participants {
        if participant.state == ParticipantState::AwaitingApproval {
            let target = participant.target();
            if !approvals.contains(&target) {
                approvals.push(target);
            }
        }
    }
    let now = store::now_ms();
    let cards = cards.into_iter().filter_map(|card| {
        if card.closed.is_some() && !card.ui_dirty {
            return None;
        }
        let closure = card.closed.filter(|_| card.ui_dirty).or({
            if card.deadline_ms <= now {
                Some(Closure::Expired)
            } else if stale {
                Some(Closure::Stale)
            } else {
                None
            }
        })?;
        Some(Action::Close {
            question: card.question_id,
            closure,
        })
    });
    cards
        .chain(
            approvals
                .into_iter()
                .map(|target| Action::Approval { target }),
        )
        .collect()
}

struct Publication {
    target: Target,
    label: String,
    general: bool,
    publish: bool,
    id: MessageId,
    parent: Option<MessageId>,
    body: String,
    attachments: Vec<AttachmentRef>,
    question: Option<QuestionPayload>,
    answer: Option<AnswerPayload>,
}

impl Publication {
    async fn actions(self, store: &Store) -> Result<Vec<Action>> {
        let mut actions = Vec::new();
        let reserved = if self.general {
            0
        } else {
            text::conversation_prefix(&self.label)
                .encode_utf16()
                .count()
        };
        let mut body = self.body;
        if let (Some(parent), Some(answer)) = (self.parent, self.answer) {
            let key = parent.clone();
            let card = store
                .tx(move |tx| store::card(tx, CardKey::Question(key)))
                .await?;
            if let Some(card) = card {
                let summary = crate::questions::summary(&card, &answer);
                if body.trim() == summary.trim()
                    || answer
                        .text
                        .as_ref()
                        .is_some_and(|text| body.trim() == text.trim())
                {
                    body.clear();
                }
                actions.push(Action::Close {
                    question: parent,
                    closure: Closure::Answered {
                        id: self.id.clone(),
                        answer,
                    },
                });
            } else if body.trim().is_empty() {
                body = answer
                    .text
                    .unwrap_or_else(|| answer.selected_option_ids.join(", "));
            }
        }
        if !self.publish {
            return Ok(actions);
        }
        let question = self.question;
        if question
            .as_ref()
            .is_some_and(|q| body.trim() == q.prompt.trim())
        {
            body.clear();
        }
        let mut parts = Vec::new();
        if let Some(question) = question {
            parts.push(Part::Question(question));
        }
        if !body.trim().is_empty() {
            parts.extend(
                text::split(&body, MESSAGE_LIMIT - reserved)
                    .into_iter()
                    .map(|part| Part::Text(part.to_owned())),
            );
        }
        parts.extend(self.attachments.into_iter().map(Part::File));
        actions.extend(parts.into_iter().map(|part| Action::Publish {
            target: self.target.clone(),
            parent: self.id.clone(),
            label: self.label.clone(),
            general: self.general,
            part,
        }));
        Ok(actions)
    }
}
