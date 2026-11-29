mod plan;

use std::{sync::atomic::Ordering, time::Duration};

use cooplet_client::{ClientError, EventStream, EventsQuery};
use cooplet_protocol::{EventKind, EventStreamFrame, MessageId, ParticipantState, QuestionMode};

use crate::{
    Result,
    app::{App, Backoff},
    bot::{Button, Error, ReplyMarkup, ReplyParameters, SendText},
    media, questions,
    source::{Catalog, Target},
    store::{
        self, Approval, ApprovalEffect, BotState, Card, CardKey, Closure, Cursor, Delivery,
        DeliveryKind, Mapped, Phase, Route,
    },
    text::{MESSAGE_LIMIT, conversation_prefix, truncate},
};

pub use plan::Action;
use plan::Part;

const STREAM_IDLE: Duration = Duration::from_secs(60);

const KINDS: &[EventKind] = &[
    EventKind::MessageCreated,
    EventKind::QuestionAnswered,
    EventKind::ThreadPostCreated,
    EventKind::ParticipantAwaitingApproval,
    EventKind::ParticipantStateChanged,
    EventKind::ParticipantStopped,
];

impl App {
    pub async fn head(&self) -> Result<u64> {
        match self
            .source
            .client
            .list_events(&EventsQuery {
                limit: Some(1),
                ..EventsQuery::default()
            })
            .await
        {
            Ok(page) => Ok(page.latest_seq),
            Err(ClientError::ResyncRequired { latest_seq, .. }) => Ok(latest_seq),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn egress(&self) -> Result<()> {
        let mut connection: Option<EventStream> = None;
        let mut backoff = Backoff::new();
        let mut idle = tokio::time::Instant::now() + STREAM_IDLE;
        let mut maintenance = tokio::time::Instant::now();
        loop {
            let (state, cursor) = self
                .store
                .tx(|tx| Ok((store::bot(tx)?, store::cursor(tx)?)))
                .await?;
            let Some(chat) = state.chat.filter(|_| !state.blocked) else {
                connection = None;
                self.changed.notified().await;
                continue;
            };
            if let Some(pending) = cursor.pending {
                if pending.phase == Phase::Unknown {
                    connection = None;
                    self.changed.notified().await;
                    continue;
                }
                match self.dispatch(chat, pending).await? {
                    Step::Ready => backoff.reset(),
                    Step::Delay(delay) => tokio::time::sleep(delay).await,
                    Step::Retry => backoff.wait().await,
                    Step::SourceUnavailable => {
                        connection = None;
                        backoff.wait().await;
                    }
                }
                continue;
            }

            if self.refresh_cards.swap(false, Ordering::AcqRel)
                || tokio::time::Instant::now() >= maintenance
            {
                maintenance = tokio::time::Instant::now() + Duration::from_secs(60);
                self.maintain().await?;
                continue;
            }
            if connection.is_none() {
                if self.source.authorize().await.is_err() {
                    backoff.wait().await;
                    continue;
                }
                match self
                    .source
                    .client
                    .stream_events(cursor.last_seq, KINDS)
                    .await
                {
                    Ok(stream) => {
                        connection = Some(stream);
                        idle = tokio::time::Instant::now() + STREAM_IDLE;
                    }
                    Err(ClientError::ResyncRequired { latest_seq, .. }) => {
                        self.resync(latest_seq).await?;
                        continue;
                    }
                    Err(_) => {
                        backoff.wait().await;
                        continue;
                    }
                }
            }
            let Some(stream) = &mut connection else {
                continue;
            };
            let frame = tokio::select! {
                biased;
                frame = stream.next_frame() => frame,
                () = tokio::time::sleep_until(idle) => None,
                () = self.changed.notified() => continue,
                () = tokio::time::sleep_until(maintenance) => continue,
            };
            if matches!(frame, Some(Ok(_))) {
                idle = tokio::time::Instant::now() + STREAM_IDLE;
            }
            match frame {
                Some(Ok(EventStreamFrame::Event { event })) if event.seq > cursor.last_seq => {
                    if event.source_id != self.source.id {
                        return Err("EventBus returned an event from a different source".into());
                    }
                    let catalog = match self.source.catalog().await {
                        Ok(catalog) => catalog,
                        Err(_) => {
                            connection = None;
                            backoff.wait().await;
                            continue;
                        }
                    };
                    let actions = self.plan_event(&event, &catalog).await?;
                    self.store
                        .tx(move |tx| {
                            let mut cursor = store::cursor(tx)?;
                            if actions.is_empty() {
                                cursor.last_seq = event.seq;
                            } else {
                                cursor.pending = Some(Delivery::new(DeliveryKind::Event {
                                    seq: event.seq,
                                    actions,
                                }));
                            }
                            store::save_cursor(tx, &cursor)
                        })
                        .await?;
                    backoff.reset();
                }
                Some(Ok(_)) => {}
                Some(Err(ClientError::ResyncRequired { latest_seq, .. })) => {
                    connection = None;
                    self.resync(latest_seq).await?;
                }
                _ => {
                    connection = None;
                    backoff.wait().await;
                }
            }
        }
    }

    async fn resync(&self, head: u64) -> Result<()> {
        self.store
            .tx(move |tx| {
                let mut cursor = store::cursor(tx)?;
                set_snapshot(&mut cursor, head, true, None);
                store::save_cursor(tx, &cursor)
            })
            .await
    }

    async fn maintain(&self) -> Result<()> {
        self.store
            .tx(move |tx| {
                let now = store::now_ms();
                store::prune(tx, now)?;
                let mut cursor = store::cursor(tx)?;
                let actions: Vec<_> = store::cards(tx)?
                    .into_iter()
                    .filter_map(|card| {
                        card.message?;
                        if card.closed.is_none() && card.ui_dirty && card.deadline_ms > now {
                            return Some(Action::Refresh {
                                question: card.question_id,
                            });
                        }
                        let closure =
                            card.closed.clone().filter(|_| card.ui_dirty).or_else(|| {
                                (card.closed.is_none() && card.deadline_ms <= now)
                                    .then_some(Closure::Expired)
                            })?;
                        Some(Action::Close {
                            question: card.question_id,
                            closure,
                        })
                    })
                    .collect();
                if !actions.is_empty() {
                    let head = cursor.last_seq;
                    set_snapshot(&mut cursor, head, false, Some(actions));
                    store::save_cursor(tx, &cursor)?;
                }
                Ok(())
            })
            .await
    }

    async fn dispatch(&self, chat: i64, work: Delivery) -> Result<Step> {
        let _effects = self.effects.lock().await;
        if self.store.tx(|tx| Ok(store::bot(tx)?.blocked)).await? {
            return Ok(Step::Ready);
        }
        // A ready item can wait behind an ingress effect. Read the current
        // grants after entering the effect section before publishing it.
        let Ok(catalog) = self.source.catalog().await else {
            return Ok(Step::SourceUnavailable);
        };
        let catalog = &catalog;
        let actions = match &work.kind {
            DeliveryKind::Event { actions, .. }
            | DeliveryKind::Snapshot {
                actions: Some(actions),
                ..
            } => actions,
            DeliveryKind::Snapshot {
                actions: None,
                stale,
                ..
            } => {
                let (cards, old_approvals) = self
                    .store
                    .tx(move |tx| {
                        let mut targets = store::approval_targets(tx, chat)?;
                        let state = store::bot(tx)?;
                        for effect in state.acknowledged_approvals.into_values() {
                            if !targets.contains(&effect.target) {
                                targets.push(effect.target);
                            }
                        }
                        Ok((store::cards(tx)?, targets))
                    })
                    .await?;
                let actions = plan::snapshot(catalog, cards, old_approvals, *stale);
                let visible: Vec<_> = catalog
                    .participants
                    .iter()
                    .map(|p| p.target())
                    .chain(catalog.threads.iter().map(|t| Target::Thread {
                        id: t.thread_id.clone(),
                    }))
                    .filter(|target| catalog.selectable(target))
                    .collect();
                let topics = self.me.has_topics_enabled;
                self.store
                    .tx(move |tx| {
                        let mut cursor = store::cursor(tx)?;
                        let Some(Delivery {
                            kind: DeliveryKind::Snapshot { actions: entry, .. },
                            ..
                        }) = &mut cursor.pending
                        else {
                            return Err("Telegram snapshot disappeared".into());
                        };
                        if actions.is_empty() {
                            finish(&mut cursor);
                        } else {
                            *entry = Some(actions);
                        }
                        store::reconcile_bindings(tx, &visible, topics)?;
                        store::save_cursor(tx, &cursor)
                    })
                    .await?;
                return Ok(Step::Ready);
            }
        };
        let action = actions
            .get(work.position)
            .ok_or("Invalid Telegram delivery position")?;
        match action.clone() {
            Action::Publish {
                target,
                parent,
                label,
                general,
                part,
            } => {
                let route = Route {
                    target,
                    parent: Some(parent),
                    approval: None,
                };
                self.publish(
                    chat,
                    Publication {
                        route,
                        label,
                        general,
                        part,
                    },
                    catalog,
                )
                .await
            }
            Action::Close { question, closure } => {
                self.close_card(question, closure, catalog).await
            }
            Action::Refresh { question } => self.refresh_card(question, catalog).await,
            Action::Approval { target } => {
                self.approval(chat, target, catalog, work.address()).await
            }
        }
    }

    async fn publish(
        &self,
        chat: i64,
        publication: Publication,
        catalog: &Catalog,
    ) -> Result<Step> {
        let Publication {
            route,
            label,
            general,
            part,
        } = publication;
        if !visible(catalog, &route.target, general) {
            return self.next().await;
        }
        let mut card = match &part {
            Part::Question(question) => {
                question.validate()?;
                let now = store::now_ms();
                if question.expires_at_ms.is_some_and(|expiry| expiry <= now) {
                    return self.next().await;
                }
                let id = route
                    .parent
                    .as_ref()
                    .ok_or("Missing question source ID")?
                    .clone();
                let existing = self
                    .store
                    .tx(move |tx| store::card(tx, CardKey::Question(id)))
                    .await?;
                if existing.as_ref().is_some_and(|card| {
                    card.message.is_some() || card.closed.is_some() || card.deadline_ms <= now
                }) {
                    return self.next().await;
                }
                existing
            }
            _ => None,
        };
        // Opening a protected download can reject the attachment. Resolve
        // it before creating a Telegram topic or sending any file metadata.
        let file = match &part {
            Part::File(attachment)
                if (1..=media::CLOUD_SEND_LIMIT).contains(&attachment.size_bytes) =>
            {
                match media::outgoing_part(&self.source, attachment).await {
                    Ok(file) => Some(file),
                    Err(error) => return self.attachment_read_failed(error).await,
                }
            }
            _ => None,
        };
        let topic = if general {
            0
        } else {
            match self.topic(chat, route.target.clone(), &label).await? {
                Ok(topic) => topic,
                Err(error) => return self.handle_send_failure(chat, 0, error).await,
            }
        };
        if let Part::Question(question) = &part {
            let now = store::now_ms();
            let deadline_ms = question
                .expires_at_ms
                .unwrap_or(i64::MAX)
                .min(now.saturating_add(store::RETENTION_MS));
            if deadline_ms <= now {
                return self.next().await;
            }
            if card.is_none() {
                let pending = Card {
                    id: 0,
                    question_id: route
                        .parent
                        .as_ref()
                        .ok_or("Missing question source ID")?
                        .clone(),
                    chat,
                    topic,
                    message: None,
                    target: route.target.clone(),
                    question: question.clone(),
                    heading: if general {
                        format!("{label} question").replace("Question question", "Question")
                    } else {
                        format!("[{label}] Question")
                    },
                    deadline_ms,
                    selected: Vec::new(),
                    comment: None,
                    closed: None,
                    ui_dirty: false,
                    ui_unknown: false,
                };
                card = Some(
                    self.store
                        .tx(move |tx| {
                            let mut pending = pending;
                            store::create_card(tx, &mut pending)?;
                            Ok(pending)
                        })
                        .await?,
                );
            }
        }

        let result = match part {
            Part::Question(_) => {
                let card = card
                    .as_ref()
                    .ok_or("Telegram question card was not prepared")?;
                let text = questions::prompt(card);
                let mut request = SendText::new(chat, topic, &text);
                request.reply_markup = Some(questions::mark_up(card));
                self.phase(Phase::InFlight).await?;
                self.bot.send_text(&request, topic).await
            }
            Part::Text(mut text) => {
                if topic == 0 && !general {
                    text.insert_str(0, &conversation_prefix(&label));
                }
                self.phase(Phase::InFlight).await?;
                self.bot
                    .send_text(&SendText::new(chat, topic, &text), topic)
                    .await
            }
            Part::File(attachment) => {
                let caption = if topic == 0 && !general {
                    conversation_prefix(&label)
                } else {
                    String::new()
                };
                self.phase(Phase::InFlight).await?;
                if let Some(file) = file {
                    file.send(&self.bot, chat, topic, caption.trim_end()).await
                } else {
                    let hint = media::download_hint(&self.source, &attachment);
                    let text = truncate(&format!("{caption}{hint}"), MESSAGE_LIMIT);
                    self.bot
                        .send_text(&SendText::new(chat, topic, &text), topic)
                        .await
                }
            }
        };
        match result {
            Ok(message) => self.record(chat, topic, message, route, card).await,
            Err(error) => self.handle_send_failure(chat, topic, error).await,
        }
    }

    async fn attachment_read_failed(&self, error: ClientError) -> Result<Step> {
        match &error {
            ClientError::HubIdentityMismatch { .. }
            | ClientError::UnexpectedStatus { status: 401 } => Ok(Step::SourceUnavailable),
            ClientError::Problem(problem) if problem.status == 401 => Ok(Step::SourceUnavailable),
            ClientError::Transport(_)
            | ClientError::Timeout(_)
            | ClientError::UnexpectedStatus {
                status: 429 | 500..=599,
            } => Ok(Step::Retry),
            ClientError::Problem(problem) if problem.retryable => Ok(Step::Retry),
            _ => {
                // A protected read can return a masked 404. Neither it nor
                // any other failed read authorizes a Telegram download hint.
                eprintln!("Cooplet attachment unavailable: {error}");
                self.next().await
            }
        }
    }

    async fn refresh_card(&self, question: MessageId, catalog: &Catalog) -> Result<Step> {
        let found = self
            .store
            .tx(move |tx| store::card(tx, CardKey::Question(question)))
            .await?;
        let Some(mut card) = found.filter(|card| card.closed.is_none() && card.ui_dirty) else {
            return self.next().await;
        };
        let Some(message) = card.message else {
            return self.next().await;
        };
        if !visible(catalog, &card.target, true) {
            return self
                .close_card(card.question_id, Closure::Stale, catalog)
                .await;
        }
        let result = self
            .bot
            .edit_text(
                card.chat,
                card.topic,
                message,
                &questions::prompt(&card),
                questions::mark_up(&card),
            )
            .await;
        match result {
            Ok(()) => self.card_done(card, false).await,
            Err(Error::MessageMissing) | Err(Error::TopicUnavailable) => {
                card.closed = Some(Closure::Stale);
                self.card_done(card, matches!(result, Err(Error::TopicUnavailable)))
                    .await
            }
            Err(Error::Unknown) => {
                // Reconcile the latest desired keyboard on the next maintenance
                // pass. Other events (including an answer) can progress first.
                card.ui_unknown = true;
                self.store
                    .tx(move |tx| {
                        store::save_card(tx, &card)?;
                        next(tx)
                    })
                    .await?;
                Ok(Step::Ready)
            }
            Err(error) => self.handle_send_failure(card.chat, 0, error).await,
        }
    }

    async fn close_card(
        &self,
        question: MessageId,
        closure: Closure,
        catalog: &Catalog,
    ) -> Result<Step> {
        let mut card = self
            .store
            .tx(move |tx| {
                let Some(mut card) = store::card(tx, CardKey::Question(question))? else {
                    return Ok(None);
                };
                if let (
                    Some(Closure::AnsweredElsewhere { id: expected }),
                    Closure::Answered { id, .. },
                ) = (&card.closed, &closure)
                    && expected.as_ref().is_none_or(|expected| expected == id)
                {
                    card.closed = Some(closure);
                    card.ui_dirty |= card.question.mode != QuestionMode::Text;
                    store::save_card(tx, &card)?;
                    return Ok(card.ui_dirty.then_some(card));
                }
                if card.closed.is_some() && !card.ui_dirty {
                    return Ok(None);
                }
                if card.closed.is_none() {
                    card.closed = Some(closure);
                    card.ui_dirty = true;
                    store::save_card(tx, &card)?;
                }
                Ok(Some(card))
            })
            .await?;
        let Some(card) = card.as_mut() else {
            return self.next().await;
        };
        let allowed = visible(catalog, &card.target, true);
        let (Some(message), Some(closure)) = (card.message, &card.closed) else {
            return self.card_done(card.clone(), false).await;
        };
        let replacement = Closure::Stale;
        let text = questions::closure_text(card, if allowed { closure } else { &replacement });
        let result = if card.question.mode == QuestionMode::Text {
            let mut request = SendText::new(card.chat, card.topic, &text);
            request.reply_parameters = Some(ReplyParameters {
                message_id: message,
                allow_sending_without_reply: false,
            });
            self.phase(Phase::InFlight).await?;
            self.bot.send_text(&request, card.topic).await.map(|_| ())
        } else {
            self.bot
                .edit_text(
                    card.chat,
                    card.topic,
                    message,
                    &text,
                    ReplyMarkup::inline(Vec::new()),
                )
                .await
        };
        match result {
            Ok(()) | Err(Error::MessageMissing) => self.card_done(card.clone(), false).await,
            Err(Error::TopicUnavailable) => self.card_done(card.clone(), true).await,
            Err(Error::Unknown) if card.question.mode != QuestionMode::Text => {
                card.ui_unknown = true;
                let card = card.clone();
                self.store.tx(move |tx| store::save_card(tx, &card)).await?;
                Ok(Step::Retry)
            }
            Err(error) => self.handle_send_failure(card.chat, 0, error).await,
        }
    }

    async fn card_done(&self, mut card: Card, topic_unavailable: bool) -> Result<Step> {
        // Retain a previously ambiguous edit for operator diagnostics. The
        // known terminal edit is the newest known state.
        card.ui_dirty = false;
        self.store
            .tx(move |tx| {
                store::save_card(tx, &card)?;
                if topic_unavailable {
                    store::delete_topic(tx, card.chat, card.topic)?;
                }
                next(tx)
            })
            .await?;
        Ok(Step::Ready)
    }

    async fn approval(
        &self,
        chat: i64,
        target: Target,
        catalog: &Catalog,
        address: String,
    ) -> Result<Step> {
        let lookup = target.clone();
        let (mapped, acknowledged) = self
            .store
            .tx(move |tx| {
                let state = store::bot(tx)?;
                let acknowledged = state.acknowledged_approvals.get(&lookup.key()).cloned();
                Ok((store::approvals(tx, chat, &lookup)?, acknowledged))
            })
            .await?;
        let participant = catalog.participant(&target).filter(|p| {
            catalog.selectable(&target) && p.state == ParticipantState::AwaitingApproval
        });
        let Some(participant) = participant else {
            if acknowledged.is_some() {
                self.forget_acknowledged(&target).await?;
            }
            if let Some(mapped) = mapped
                .into_iter()
                .next()
                .filter(|m| m.route.approval.is_some())
            {
                return self
                    .edit_approval(chat, mapped, "Approval is no longer pending.", None, false)
                    .await;
            }
            return self.next().await;
        };
        let label = &participant.name;
        let node_label = participant
            .node_id
            .as_ref()
            .and_then(|id| catalog.node(id))
            .map(|node| format!(" ({})", node.display_name))
            .unwrap_or_default();
        let full_id = participant.approval_id.clone();
        let remote =
            catalog.manage && participant.can_respond_remotely == Some(true) && full_id.is_some();
        let hint = if remote {
            None
        } else {
            participant.action_hint.as_deref()
        };
        let mut text = format!("{label}{node_label} — awaiting approval");
        for line in [participant.summary.as_deref(), hint].into_iter().flatten() {
            text.push('\n');
            text.push_str(line);
        }
        if !remote && hint.is_none() {
            text.push_str("\nOpen the agent on its Node to respond.");
        }
        let text = truncate(&text, MESSAGE_LIMIT);
        let short_id = address.replace("snapshot ", "s").replace('.', "_");
        let mut approval = Approval {
            short_id,
            full_id,
            text: text.clone(),
            remote,
        };
        if let Some(acknowledged) = acknowledged {
            if acknowledged.matches(&approval) {
                return self.next().await;
            }
            self.forget_acknowledged(&target).await?;
        }
        if let Some(old) = mapped.iter().find(|m| {
            m.route
                .approval
                .as_ref()
                .is_some_and(|old| old.full_id != approval.full_id)
        }) {
            return self
                .edit_approval(
                    chat,
                    old.clone(),
                    "Approval is no longer pending.",
                    None,
                    false,
                )
                .await;
        }
        if let Some(mut old) = mapped.into_iter().find(|m| {
            m.route
                .approval
                .as_ref()
                .is_some_and(|a| a.full_id == approval.full_id)
        }) && let Some(current) = old.route.approval.take()
        {
            approval.short_id = current.short_id;
            if current.text == text && current.remote == remote {
                return self.next().await;
            }
            return self
                .edit_approval(chat, old, &text, Some(approval), true)
                .await;
        }
        let topic = match self.topic(chat, target.clone(), label).await? {
            Ok(topic) => topic,
            Err(error) => return self.handle_send_failure(chat, 0, error).await,
        };
        let mut request = SendText::new(chat, topic, &text);
        request.reply_markup = Some(approval_markup(&approval));
        let effect = ApprovalEffect {
            target: target.clone(),
            approval: approval.clone(),
            created_ms: store::now_ms(),
        };
        self.store
            .tx(move |tx| {
                let mut cursor = store::cursor(tx)?;
                let work = cursor
                    .pending
                    .as_mut()
                    .ok_or("Telegram delivery disappeared")?;
                work.phase = Phase::InFlight;
                work.approval_in_flight = Some(effect);
                store::save_cursor(tx, &cursor)
            })
            .await?;
        match self.bot.send_text(&request, topic).await {
            Ok(message) => {
                self.record(
                    chat,
                    topic,
                    message,
                    Route {
                        target,
                        parent: None,
                        approval: Some(approval),
                    },
                    None,
                )
                .await
            }
            Err(error) => self.handle_send_failure(chat, topic, error).await,
        }
    }

    async fn forget_acknowledged(&self, target: &Target) -> Result<()> {
        let key = target.key();
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                state.acknowledged_approvals.remove(&key);
                store::save_bot(tx, &state)
            })
            .await
    }

    async fn edit_approval(
        &self,
        chat: i64,
        mut mapped: Mapped,
        text: &str,
        approval: Option<Approval>,
        advance: bool,
    ) -> Result<Step> {
        let markup = approval
            .as_ref()
            .map_or_else(|| ReplyMarkup::inline(Vec::new()), approval_markup);
        let exists = match self
            .bot
            .edit_text(chat, mapped.topic, mapped.message, text, markup)
            .await
        {
            Ok(()) => true,
            Err(Error::MessageMissing) => false,
            Err(Error::TopicUnavailable) => {
                let topic = mapped.topic;
                self.store
                    .tx(move |tx| store::delete_topic(tx, chat, topic))
                    .await?;
                false
            }
            Err(Error::Unknown) => return Ok(Step::Retry),
            Err(error) => return self.handle_send_failure(chat, 0, error).await,
        };
        let advance = advance && exists;
        mapped.route.approval = approval.filter(|_| exists);
        self.store
            .tx(move |tx| {
                store::update_mapping(tx, chat, &mapped)?;
                if advance {
                    next(tx)?;
                }
                Ok(())
            })
            .await?;
        Ok(Step::Ready)
    }

    async fn handle_send_failure(&self, chat: i64, topic: i64, error: Error) -> Result<Step> {
        match error {
            Error::Unknown => {
                self.phase(Phase::Unknown).await?;
                Ok(Step::Ready)
            }
            Error::Blocked => {
                self.phase(Phase::Ready).await?;
                self.block().await?;
                Ok(Step::Ready)
            }
            Error::RateLimited(delay) => {
                self.phase(Phase::Ready).await?;
                Ok(Step::Delay(delay))
            }
            Error::TopicUnavailable if topic > 0 => {
                self.store
                    .tx(move |tx| {
                        store::delete_topic(tx, chat, topic)?;
                        let mut cursor = store::cursor(tx)?;
                        if let Some(work) = &mut cursor.pending {
                            work.ready();
                        }
                        store::save_cursor(tx, &cursor)
                    })
                    .await?;
                Ok(Step::Retry)
            }
            Error::Conflict => Err(error.into()),
            _ => {
                // A conclusive refusal applies to this Telegram part only.
                eprintln!("Telegram delivery rejected: {error}");
                self.next().await
            }
        }
    }

    async fn phase(&self, phase: Phase) -> Result<()> {
        self.store
            .tx(move |tx| {
                let mut cursor = store::cursor(tx)?;
                if let Some(work) = &mut cursor.pending {
                    if phase == Phase::Ready {
                        work.ready();
                    } else {
                        work.phase = phase;
                    }
                }
                store::save_cursor(tx, &cursor)
            })
            .await
    }

    async fn next(&self) -> Result<Step> {
        self.store.tx(|tx| next(tx)).await?;
        Ok(Step::Ready)
    }

    async fn record(
        &self,
        chat: i64,
        topic: i64,
        message: i64,
        route: Route,
        card: Option<Card>,
    ) -> Result<Step> {
        self.store
            .tx(move |tx| {
                let mut cursor = store::cursor(tx)?;
                let work = cursor
                    .pending
                    .as_mut()
                    .ok_or("Telegram delivery disappeared")?;
                let event_seq = match &work.kind {
                    DeliveryKind::Event { seq, .. } => Some(*seq),
                    DeliveryKind::Snapshot { .. } => None,
                };
                if let Some(mut card) = card {
                    card.message = Some(message);
                    card.topic = topic;
                    store::save_card(tx, &card)?;
                }
                store::record_message(tx, chat, message, topic, event_seq, work.position, &route)?;
                advance_part(&mut cursor)?;
                store::save_cursor(tx, &cursor)
            })
            .await?;
        Ok(Step::Ready)
    }
}

enum Step {
    Ready,
    SourceUnavailable,
    Retry,
    Delay(Duration),
}

struct Publication {
    route: Route,
    label: String,
    general: bool,
    part: Part,
}

fn visible(catalog: &Catalog, target: &Target, general: bool) -> bool {
    match target {
        Target::Thread { .. } => catalog.thread(target).is_some(),
        Target::Participant { node, .. } => {
            node.as_ref().is_none_or(|id| catalog.node(id).is_some())
                && (general || catalog.selectable(target))
        }
    }
}

pub fn set_snapshot(cursor: &mut Cursor, head: u64, stale: bool, actions: Option<Vec<Action>>) {
    cursor.snapshot_id += 1;
    cursor.pending = Some(Delivery::new(DeliveryKind::Snapshot {
        id: cursor.snapshot_id,
        head,
        stale,
        actions,
    }));
}

pub fn acknowledge(
    conn: &rusqlite::Connection,
    state: &mut BotState,
    cursor: &mut Cursor,
    address: &str,
) -> Result<bool> {
    let Some(pending) = &mut cursor.pending else {
        return Ok(false);
    };
    if pending.phase != Phase::Unknown || pending.address() != address {
        return Ok(false);
    }
    if let Some(effect) = pending.approval_in_flight.take() {
        state
            .acknowledged_approvals
            .insert(effect.target.key(), effect);
    }
    let actions = match &pending.kind {
        DeliveryKind::Event { actions, .. }
        | DeliveryKind::Snapshot {
            actions: Some(actions),
            ..
        } => Some(actions),
        DeliveryKind::Snapshot { actions: None, .. } => None,
    };
    if let Some(Action::Close { question, .. }) =
        actions.and_then(|actions| actions.get(pending.position))
        && let Some(mut card) = store::card(conn, CardKey::Question(question.clone()))?
    {
        card.ui_dirty = false;
        card.ui_unknown = true;
        store::save_card(conn, &card)?;
    }
    match pending.kind {
        DeliveryKind::Event { .. } => finish(cursor),
        DeliveryKind::Snapshot { .. } => advance_part(cursor)?,
    }
    Ok(true)
}

fn finish(cursor: &mut Cursor) {
    if let Some(work) = cursor.pending.take() {
        cursor.last_seq = match work.kind {
            DeliveryKind::Event { seq, .. } => seq,
            DeliveryKind::Snapshot { head, .. } => head,
        };
    }
}

fn next(conn: &rusqlite::Connection) -> Result<()> {
    let mut cursor = store::cursor(conn)?;
    advance_part(&mut cursor)?;
    store::save_cursor(conn, &cursor)
}

fn advance_part(cursor: &mut Cursor) -> Result<()> {
    let work = cursor
        .pending
        .as_mut()
        .ok_or("Telegram delivery disappeared")?;
    let count = match &work.kind {
        DeliveryKind::Event { actions, .. }
        | DeliveryKind::Snapshot {
            actions: Some(actions),
            ..
        } => actions.len(),
        DeliveryKind::Snapshot { actions: None, .. } => {
            return Err("Telegram snapshot has no actions".into());
        }
    };
    work.position += 1;
    if work.position >= count {
        finish(cursor);
    } else {
        work.ready();
    }
    Ok(())
}

fn approval_markup(approval: &Approval) -> ReplyMarkup {
    let mut row = Vec::new();
    if approval.remote {
        row.extend(Button::new(
            "Approve",
            format!("ap:{}:y", approval.short_id),
        ));
        row.extend(Button::new("Deny", format!("ap:{}:n", approval.short_id)));
    }
    ReplyMarkup::inline(if row.is_empty() {
        Vec::new()
    } else {
        vec![row]
    })
}
