use cooplet_protocol::{DeliveryState, ErrorCode, MessageId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Result,
    app::App,
    bot::{Document, Error, SendText},
    media,
    mutation::{Failure, Kind, Mutation, Receipt},
    source::{Target, problem},
    store::{self, BotState, CardKey, Closure, RunRoute, UNKNOWN_LIMIT, UnknownUpdate},
    text::chunks,
};

use super::commands;

#[derive(Clone, Deserialize, Serialize)]
pub struct PendingUpdate {
    pub(super) id: i64,
    epoch: i64,
    created_ms: i64,
    chat: i64,
    topic: i64,
    label: String,
    stage: Stage,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) enum CatalogView {
    Status { verbose: bool },
    TargetChoices { name: String },
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) enum NoticeBody {
    Local(String),
    Catalog {
        view: CatalogView,
        digest: Option<String>,
    },
}

impl From<String> for NoticeBody {
    fn from(message: String) -> Self {
        Self::Local(message)
    }
}

impl From<&str> for NoticeBody {
    fn from(message: &str) -> Self {
        Self::Local(message.to_owned())
    }
}

impl From<CatalogView> for NoticeBody {
    fn from(view: CatalogView) -> Self {
        Self::Catalog { view, digest: None }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) enum Stage {
    Upload {
        document: Document,
        target: Target,
        parent: Option<MessageId>,
        body: String,
    },
    Post {
        mutation: Mutation,
        attempts: u8,
    },
    Notice {
        text: NoticeBody,
        position: usize,
        in_flight: bool,
        accepted: bool,
        topic_target: Option<(Target, String)>,
    },
}

impl PendingUpdate {
    fn key(&self, bot: i64, step: &str) -> String {
        format!("tg:{bot}:{}:{}:{step}", self.epoch, self.id)
    }
}

impl App {
    pub(super) async fn resume(&self, mut pending: PendingUpdate) -> Result<bool> {
        match pending.stage.clone() {
            Stage::Upload {
                document,
                target,
                parent,
                body,
            } => {
                let key = pending.key(self.me.id, "blob");
                match media::upload(&self.bot, &self.source, &document, &key).await {
                    Ok(attachment) => {
                        let mutation = Mutation::message(
                            &self.source,
                            target,
                            parent,
                            &body,
                            Some(attachment),
                            None,
                        )?;
                        pending.stage = Stage::Post {
                            mutation,
                            attempts: 0,
                        };
                        self.save_pending(pending).await?;
                    }
                    Err(media::UploadError::Telegram(Error::RateLimited(delay))) => {
                        tokio::time::sleep(delay).await;
                        return Ok(true);
                    }
                    Err(media::UploadError::Telegram(error @ Error::Conflict)) => {
                        return Err(error.into());
                    }
                    Err(error @ (media::UploadError::TooLarge | media::UploadError::Invalid)) => {
                        self.set_notice(pending, error.to_string(), false, None)
                            .await?;
                    }
                    Err(_) => {
                        self.set_notice(pending, "The document could not be verified and was not sent. Upload it again through Telegram or Cooplet.".to_owned(), false, None).await?;
                    }
                }
                Ok(true)
            }
            Stage::Post { mutation, attempts } => {
                let tried = attempts > 0;
                if attempts >= 3
                    || (tried
                        && pending.created_ms.saturating_add(store::DAY_MS) <= store::now_ms())
                {
                    self.retain(pending, "Cooplet outcome unknown").await?;
                    return Ok(true);
                }
                if self.source.authorize().await.is_err() {
                    if tried {
                        self.retain(pending, "Cooplet outcome unknown").await?;
                        return Ok(true);
                    }
                    self.set_notice(
                        pending,
                        "Cooplet is unavailable. Try the command again later.".to_owned(),
                        false,
                        None,
                    )
                    .await?;
                    return Ok(true);
                }
                pending.stage = Stage::Post {
                    mutation: mutation.clone(),
                    attempts: attempts + 1,
                };
                self.save_pending(pending.clone()).await?;
                match mutation
                    .execute(&self.source, &pending.key(self.me.id, "post"))
                    .await
                {
                    Ok(Receipt::Message {
                        state: DeliveryState::Unknown,
                        ..
                    })
                    | Err(Failure::Unknown) => {
                        self.retain(pending, "Cooplet outcome unknown").await?;
                    }
                    Ok(receipt) => self.apply_receipt(pending, mutation.kind, receipt).await?,
                    Err(Failure::Retry) => return Ok(false),
                    Err(Failure::Rejected(error)) => {
                        if tried
                            && matches!(
                                problem(&error),
                                Some(
                                    ErrorCode::Unauthorized
                                        | ErrorCode::Forbidden
                                        | ErrorCode::NodeRevoked
                                )
                            )
                        {
                            self.retain(pending, "Cooplet outcome unknown").await?;
                        } else {
                            if let Kind::Message {
                                target,
                                answer: Some((question, _)),
                                ..
                            } = &mutation.kind
                            {
                                match problem(&error) {
                                    Some(ErrorCode::QuestionExpired) => {
                                        self.finish_question(question.clone(), Closure::Expired)
                                            .await?
                                    }
                                    Some(ErrorCode::QuestionAlreadyAnswered) => {
                                        self.reconcile_answer(target, question, &error).await?
                                    }
                                    _ => {}
                                }
                            }
                            let text = rejection(&mutation.kind, &error, self.source.is_hub());
                            self.set_notice(pending, text, false, None).await?;
                        }
                    }
                }
                Ok(true)
            }
            Stage::Notice {
                text,
                position,
                in_flight,
                accepted,
                topic_target,
            } => {
                if in_flight {
                    return self.unknown_notice(pending, accepted).await;
                }
                self.send_notice(pending, text, position, accepted, topic_target)
                    .await
            }
        }
    }

    async fn reconcile_answer(
        &self,
        target: &Target,
        question: &MessageId,
        error: &cooplet_client::ClientError,
    ) -> Result<()> {
        let existing = if let cooplet_client::ClientError::Problem(problem) = error {
            problem
                .extensions
                .get("existing_answer_id")
                .and_then(|id| id.as_str())
                .and_then(|id| MessageId::parse(id).ok())
        } else {
            None
        };
        let mut closure = Closure::AnsweredElsewhere {
            id: existing.clone(),
        };
        if let Some(id) = existing
            && let Ok(Ok(Some(answer))) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                self.source.existing_answer(target, question, &id),
            )
            .await
        {
            closure = Closure::Answered { id, answer };
        }
        self.finish_question(question.clone(), closure).await
    }

    async fn finish_question(&self, question: MessageId, closure: Closure) -> Result<()> {
        let _effects = self.effects.lock().await;
        self.store
            .tx(move |tx| {
                if let Some(mut card) = store::card(tx, CardKey::Question(question))?
                    && card.closed.is_none()
                {
                    let closure = if let Closure::Answered { id, answer } = &closure
                        && answer.validate_against(&card.question).is_err()
                    {
                        Closure::AnsweredElsewhere {
                            id: Some(id.clone()),
                        }
                    } else {
                        closure
                    };
                    card.closed = Some(closure);
                    card.ui_dirty = true;
                    store::save_card(tx, &card)?;
                }
                Ok(())
            })
            .await?;
        self.refresh_cards
            .store(true, std::sync::atomic::Ordering::Release);
        self.changed.notify_one();
        Ok(())
    }

    async fn apply_receipt(
        &self,
        mut pending: PendingUpdate,
        kind: Kind,
        receipt: Receipt,
    ) -> Result<()> {
        let topics = self.me.has_topics_enabled;
        let hub = self.source.is_hub();
        let _effects = self.effects.lock().await;
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                let mut topic_target = None;
                let (text, accepted) = match receipt {
                    Receipt::Message {
                        id,
                        state: delivery,
                    } => {
                        let accepted = matches!(
                            delivery,
                            DeliveryState::Accepted
                                | DeliveryState::Queued
                                | DeliveryState::Dispatched
                                | DeliveryState::Delivered
                        );
                        if let Kind::Message {
                            answer: Some((question, answer)),
                            ..
                        } = kind
                            && accepted
                            && let Some(id) = id
                            && let Some(mut card) = store::card(tx, CardKey::Question(question))?
                            && card.closed.is_none()
                        {
                            card.closed = Some(Closure::Answered { id, answer });
                            card.ui_dirty = true;
                            store::save_card(tx, &card)?;
                        }
                        if accepted
                            && matches!(
                                delivery,
                                DeliveryState::Delivered | DeliveryState::Accepted
                            )
                        {
                            advance(&mut state, pending.id);
                            return store::save_bot(tx, &state);
                        }
                        (
                            format!(
                                "Cooplet delivery — {}.",
                                delivery.as_str().replace('_', " ")
                            ),
                            accepted,
                        )
                    }
                    Receipt::Agent { id, name, node } => {
                        let target = Target::Participant {
                            node: hub.then_some(node),
                            id: id.to_string(),
                        };
                        let binding = if topics
                            && pending.topic > 0
                            && store::topic_target(tx, pending.chat, pending.topic)?.is_none()
                        {
                            Some(pending.topic)
                        } else {
                            None
                        };
                        if binding.is_none() && topics && pending.topic > 0 {
                            topic_target = Some((target.clone(), name.clone()));
                        }
                        commands::select(tx, &mut state, &target, pending.chat, binding)?;
                        (format!("Agent {name} started."), true)
                    }
                    Receipt::Stopped { state, outcome } => (
                        format!(
                            "Agent — {} ({}).",
                            state.as_str().replace('_', " "),
                            outcome.replace('_', " ")
                        ),
                        true,
                    ),
                    Receipt::Approved => ("Approval response accepted.".to_owned(), true),
                    Receipt::Run {
                        id,
                        state: run_state,
                    } => {
                        if let Kind::StartRun { node } = kind {
                            state.runs.insert(
                                id.clone(),
                                RunRoute {
                                    node,
                                    created_ms: store::now_ms(),
                                },
                            );
                        }
                        let text = match run_state {
                            Some(run_state) => {
                                format!("Workflow run — {}.\n{id}", run_state.as_str())
                            }
                            None => format!("Workflow command accepted.\n{id}"),
                        };
                        (text, true)
                    }
                };
                pending.stage = Stage::Notice {
                    text: NoticeBody::Local(text),
                    position: 0,
                    in_flight: false,
                    accepted,
                    topic_target,
                };
                state.active_update = Some(pending);
                store::save_bot(tx, &state)
            })
            .await?;
        self.refresh_cards
            .store(true, std::sync::atomic::Ordering::Release);
        self.changed.notify_one();
        Ok(())
    }

    async fn send_notice(
        &self,
        mut pending: PendingUpdate,
        mut text: NoticeBody,
        position: usize,
        accepted: bool,
        topic_target: Option<(Target, String)>,
    ) -> Result<bool> {
        let _effects = self.effects.lock().await;
        let rendered = match &mut text {
            NoticeBody::Local(message) => message.clone(),
            NoticeBody::Catalog { view, digest } => {
                let catalog = self.source.catalog().await.ok();
                let (current, changed) = match view {
                    CatalogView::Status { verbose } => {
                        let state = self.store.tx(|tx| store::bot(tx)).await?;
                        let target = self
                            .active_target(pending.chat, pending.topic, &state)
                            .await?;
                        let current = commands::status(
                            self,
                            &state,
                            catalog.as_ref(),
                            target.as_ref(),
                            *verbose,
                            pending.topic > 0,
                        )
                        .await?;
                        (current, "Status changed. Send /status again.")
                    }
                    CatalogView::TargetChoices { name } => {
                        let changed =
                            "Available targets changed. Repeat your command to choose a target.";
                        let current = match catalog {
                            None => {
                                "Cooplet is unavailable. Try the command again later.".to_owned()
                            }
                            Some(catalog) => match catalog.resolve(name) {
                                Err(choices) => choices,
                                Ok(_) => changed.to_owned(),
                            },
                        };
                        (current, changed)
                    }
                };
                let current_digest = format!("{:x}", Sha256::digest(current.as_bytes()));
                if position > 0 && digest.as_ref() != Some(&current_digest) {
                    self.set_notice(pending, changed.to_owned(), false, None)
                        .await?;
                    return Ok(true);
                }
                *digest = Some(current_digest);
                current
            }
        };
        let parts = chunks(&rendered, "");
        let Some(part) = parts.get(position) else {
            self.complete(pending.id).await?;
            return Ok(true);
        };
        if let Some((target, name)) = &topic_target {
            match self.topic(pending.chat, target.clone(), name).await? {
                Ok(topic) => pending.topic = topic,
                Err(Error::Unknown) => return self.unknown_notice(pending, accepted).await,
                Err(Error::Conflict) => return Err(Error::Conflict.into()),
                Err(Error::RateLimited(delay)) => {
                    drop(_effects);
                    tokio::time::sleep(delay).await;
                    return Ok(true);
                }
                Err(Error::Blocked) => {
                    self.block().await?;
                    self.complete(pending.id).await?;
                    return Ok(true);
                }
                Err(_) => {}
            }
        }
        pending.stage = Stage::Notice {
            text: text.clone(),
            position,
            in_flight: true,
            accepted,
            topic_target: None,
        };
        self.save_pending(pending.clone()).await?;
        let request = SendText::new(pending.chat, pending.topic, part);
        match self.bot.send_text(&request, pending.topic).await {
            Ok(_) if position + 1 == parts.len() => self.complete(pending.id).await?,
            Ok(_) => {
                pending.stage = Stage::Notice {
                    text: text.clone(),
                    position: position + 1,
                    in_flight: false,
                    accepted,
                    topic_target: None,
                };
                self.save_pending(pending).await?;
            }
            Err(Error::Unknown) => return self.unknown_notice(pending, accepted).await,
            Err(Error::RateLimited(delay)) => {
                pending.stage = Stage::Notice {
                    text: text.clone(),
                    position,
                    in_flight: false,
                    accepted,
                    topic_target: None,
                };
                self.save_pending(pending).await?;
                drop(_effects);
                tokio::time::sleep(delay).await;
            }
            Err(Error::TopicUnavailable) if pending.topic > 0 => {
                let chat = pending.chat;
                let topic = pending.topic;
                pending.topic = 0;
                pending.stage = Stage::Notice {
                    text: text.clone(),
                    position,
                    in_flight: false,
                    accepted,
                    topic_target: None,
                };
                self.store
                    .tx(move |tx| {
                        store::delete_topic(tx, chat, topic)?;
                        let mut state = store::bot(tx)?;
                        state.active_update = Some(pending);
                        store::save_bot(tx, &state)
                    })
                    .await?;
            }
            Err(Error::Blocked) => {
                self.block().await?;
                self.complete(pending.id).await?;
                self.changed.notify_one();
            }
            Err(Error::Conflict) => return Err(Error::Conflict.into()),
            Err(_) => self.complete(pending.id).await?,
        }
        Ok(true)
    }

    async fn unknown_notice(&self, pending: PendingUpdate, accepted: bool) -> Result<bool> {
        if accepted {
            self.retain(pending, "Cooplet accepted; Telegram receipt unknown")
                .await?;
        } else {
            self.complete(pending.id).await?;
        }
        Ok(true)
    }

    async fn retain(&self, pending: PendingUpdate, stage: &'static str) -> Result<()> {
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                let now = store::now_ms();
                prune_state(&mut state, now);
                if state.retained_unknowns.len() >= UNKNOWN_LIMIT {
                    return Err("Telegram reached the limit of retained updates".into());
                }
                state.retained_unknowns.push(UnknownUpdate {
                    id: pending.id,
                    label: pending.label,
                    stage: stage.to_owned(),
                    created_ms: now,
                });
                advance(&mut state, pending.id);
                store::save_bot(tx, &state)
            })
            .await
    }

    pub(super) fn saturated(&self, state: &BotState) -> bool {
        let now = store::now_ms();
        state
            .retained_unknowns
            .iter()
            .filter(|outcome| outcome.created_ms.saturating_add(store::RETENTION_MS) > now)
            .count()
            >= UNKNOWN_LIMIT
    }

    async fn set_notice(
        &self,
        mut pending: PendingUpdate,
        text: String,
        accepted: bool,
        topic_target: Option<(Target, String)>,
    ) -> Result<()> {
        pending.stage = Stage::Notice {
            text: NoticeBody::Local(text),
            position: 0,
            in_flight: false,
            accepted,
            topic_target,
        };
        self.save_pending(pending).await
    }

    async fn save_pending(&self, pending: PendingUpdate) -> Result<()> {
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                state.active_update = Some(pending);
                store::save_bot(tx, &state)
            })
            .await
    }

    pub(super) async fn notice(
        &self,
        id: i64,
        chat: i64,
        topic: i64,
        notice: impl Into<NoticeBody>,
    ) -> Result<()> {
        self.admit(
            id,
            chat,
            topic,
            "Status".to_owned(),
            Stage::Notice {
                text: notice.into(),
                position: 0,
                in_flight: false,
                accepted: false,
                topic_target: None,
            },
        )
        .await
    }

    pub(super) async fn admit(
        &self,
        id: i64,
        chat: i64,
        topic: i64,
        label: String,
        stage: Stage,
    ) -> Result<()> {
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                let now = store::now_ms();
                prune_state(&mut state, now);
                state.active_update = Some(PendingUpdate {
                    id,
                    epoch: state.offset_epoch,
                    created_ms: now,
                    chat,
                    topic,
                    label,
                    stage,
                });
                store::save_bot(tx, &state)
            })
            .await
    }

    pub(super) async fn complete(&self, id: i64) -> Result<()> {
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                advance(&mut state, id);
                store::save_bot(tx, &state)
            })
            .await
    }
}

pub(super) fn put_notice(state: &mut BotState, id: i64, chat: i64, topic: i64, text: String) {
    state.active_update = Some(PendingUpdate {
        id,
        epoch: state.offset_epoch,
        created_ms: store::now_ms(),
        chat,
        topic,
        label: "Status".to_owned(),
        stage: Stage::Notice {
            text: NoticeBody::Local(text),
            position: 0,
            in_flight: false,
            accepted: false,
            topic_target: None,
        },
    });
}

pub(super) fn advance(state: &mut BotState, id: i64) {
    state.active_update = None;
    state.offset = Some(id + 1);
    state.updated_ms = store::now_ms();
    prune_state(state, state.updated_ms);
}

fn prune_state(state: &mut BotState, now: i64) {
    state
        .retained_unknowns
        .retain(|update| update.created_ms.saturating_add(store::RETENTION_MS) > now);
    state
        .acknowledged_approvals
        .retain(|_, effect| effect.created_ms.saturating_add(store::RETENTION_MS) > now);
    state
        .runs
        .retain(|_, route| route.created_ms.saturating_add(store::RETENTION_MS) > now);
}

fn rejection(kind: &Kind, error: &cooplet_client::ClientError, hub: bool) -> String {
    let code = problem(error);
    if let Kind::Message {
        has_file: true,
        target: Target::Participant { node: None, id },
        parent: Some(parent),
        ..
    } = kind
        && !hub
        && code == Some(ErrorCode::NotFound)
    {
        return format!(
            "The document was not delivered. For a local agent, send a new document to the same agent without Reply. \
            If the original message belongs to the connected Hub, preserve the reply by uploading the file there through the Node:\n\
            cooplet --state-dir <node-state> blob put <file> --target hub\n\
            cooplet --state-dir <node-state> message send --to {id} --body '' --in-reply-to {parent} --attach '<JSON receipt>'"
        );
    }
    if matches!(kind, Kind::Message { has_file: true, .. }) && code == Some(ErrorCode::NotFound) {
        return "Cooplet did not accept the document. Its upload or target is no longer available. Send the document again.".to_owned();
    }
    match code {
        Some(ErrorCode::QuestionAlreadyAnswered) => {
            "This question has already been answered.".to_owned()
        }
        Some(ErrorCode::QuestionExpired) => "This question has expired.".to_owned(),
        Some(ErrorCode::Unauthorized | ErrorCode::Forbidden | ErrorCode::NodeRevoked) => {
            "The Cooplet credential does not allow this action.".to_owned()
        }
        Some(ErrorCode::BridgeUnavailable | ErrorCode::NotFound)
            if matches!(kind, Kind::StartRun { .. } | Kind::StopRun { .. }) =>
        {
            "The workflow or its Node is unavailable. Check the selected Node and workflow name."
                .to_owned()
        }
        _ => format!("Cooplet rejected the action — {error}."),
    }
}
