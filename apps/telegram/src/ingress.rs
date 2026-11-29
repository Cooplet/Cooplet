mod commands;
mod pending;

pub use pending::PendingUpdate;
use pending::{Stage, advance, put_notice};

use cooplet_client::api_path;
use cooplet_protocol::{AnswerPayload, ApprovalAction, ParticipantId, QuestionMode};
use serde_json::json;

use crate::{
    Result,
    app::{App, Backoff},
    bot::{Callback, Error, Message, MessageContext, Update},
    egress,
    mutation::{Kind, Mutation},
    source::Target,
    store::{self, BotState, Card, CardKey, Closure},
};

impl App {
    pub async fn ingress(&self) -> Result<()> {
        let mut retry = Backoff::new();
        loop {
            let (pending, offset) = self
                .store
                .tx(|tx| {
                    let mut state = store::bot(tx)?;
                    let now = store::now_ms();
                    if state.active_update.is_none()
                        && state.offset.is_some()
                        && state.updated_ms.saturating_add(store::DAY_MS) <= now
                    {
                        state.offset = None;
                        state.offset_epoch = now;
                        store::save_bot(tx, &state)?;
                    }
                    Ok((state.active_update, state.offset))
                })
                .await?;

            if let Some(pending) = pending {
                if self.resume(pending).await? {
                    retry.reset();
                } else {
                    retry.wait().await;
                }
                continue;
            }
            let mut updates = match self.bot.updates(offset).await {
                Ok(updates) => updates,
                Err(Error::RateLimited(delay)) => {
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(error @ (Error::Conflict | Error::Rejected(401 | 404))) => {
                    return Err(error.into());
                }
                Err(_) => {
                    retry.wait().await;
                    continue;
                }
            };
            retry.reset();
            updates.sort_by_key(|update| update.update_id);
            for update in updates {
                self.accept(update).await?;
                // Keep batch order while handling the effect and checkpoint.
                loop {
                    let pending = self
                        .store
                        .tx(|tx| Ok(store::bot(tx)?.active_update))
                        .await?;
                    let Some(pending) = pending else { break };
                    if self.resume(pending).await? {
                        retry.reset();
                    } else {
                        retry.wait().await;
                    }
                }
            }
        }
    }

    async fn accept(&self, update: Update) -> Result<()> {
        let id = update.update_id;
        let state = self.store.tx(|tx| store::bot(tx)).await?;
        if id <= 0 || id == i64::MAX {
            return Err("Telegram returned an invalid update ID".into());
        }
        if state.offset.is_some_and(|offset| id < offset) {
            return Ok(());
        }
        if let Some(callback) = update.callback_query {
            return self.callback(id, callback, state).await;
        }
        let Some(msg) = update.message else {
            return self.complete(id).await;
        };
        let chat = msg.context.chat.id;
        let topic = msg.context.topic();
        if !msg.context.matches(self.owner, topic)
            || topic < 0
            || state.chat.is_some_and(|chat_id| chat_id != chat)
            || msg
                .from
                .as_ref()
                .is_none_or(|user| user.is_bot || user.id != self.owner)
        {
            return self.complete(id).await;
        }

        if msg.external_reply.is_some() {
            if state.chat.is_none() || state.blocked {
                return self.complete(id).await;
            }
            return self
                .notice(
                    id,
                    chat,
                    topic,
                    "This reply refers to a different chat or topic.",
                )
                .await;
        }

        let text = msg
            .context
            .text
            .as_deref()
            .or(msg.caption.as_deref())
            .unwrap_or_default();
        if text.starts_with('/')
            && msg.forward_origin.is_none()
            && msg.document.is_none()
            && msg.reply_to_message.is_none()
        {
            let args = match commands::parse(text) {
                Ok(args) => args,
                Err(notice) if state.chat.is_some() => {
                    return self.notice(id, chat, topic, notice).await;
                }
                Err(_) => return self.complete(id).await,
            };
            if let Some((command, args)) = args.split_first() {
                let command = command.strip_prefix('/').unwrap_or_default();
                let command = if let Some((command, user)) = command.split_once('@') {
                    if self
                        .me
                        .username
                        .as_deref()
                        .is_none_or(|name| !name.eq_ignore_ascii_case(user))
                    {
                        return self.complete(id).await;
                    }
                    command
                } else {
                    command
                };
                if command == "start" && args.is_empty() {
                    return self.start(id, chat, topic, &state).await;
                }
                if state.chat.is_none() || (state.blocked && command != "status") {
                    return self.complete(id).await;
                }
                return self.command(id, chat, topic, command, args, &state).await;
            }
        }
        if state.chat.is_none() || state.blocked {
            return self.complete(id).await;
        }
        if self.saturated(&state) {
            return self.notice(id, chat, topic, SATURATED).await;
        }
        self.incoming_message(id, &msg, &state, text).await
    }

    async fn start(&self, id: i64, chat: i64, topic: i64, state: &BotState) -> Result<()> {
        let head = if state.chat.is_none() {
            match self.head().await {
                Ok(head) => Some(head),
                Err(_) => {
                    return self
                        .notice(
                            id,
                            chat,
                            topic,
                            "Cooplet is unavailable. Send /start again when it is online.",
                        )
                        .await;
                }
            }
        } else {
            None
        };
        let mode = if self.me.has_topics_enabled {
            "Private topics are enabled."
        } else {
            "Single-chat mode is active."
        };
        let notice = format!(
            "Connected. The bot shows new messages.\n{mode}\n\n{}",
            commands::HELP
        );
        let _effects = self.effects.lock().await;
        self.store
            .tx(move |tx| {
                let mut state = store::bot(tx)?;
                if let Some(head) = head {
                    let mut cursor = store::cursor(tx)?;
                    egress::set_snapshot(&mut cursor, head, false, None);
                    store::save_cursor(tx, &cursor)?;
                }
                state.chat = Some(chat);
                state.blocked = false;
                put_notice(&mut state, id, chat, topic, notice);
                store::save_bot(tx, &state)
            })
            .await?;
        self.changed.notify_one();
        Ok(())
    }

    async fn command(
        &self,
        id: i64,
        chat: i64,
        topic: i64,
        command: &str,
        args: &[String],
        state: &BotState,
    ) -> Result<()> {
        if command == "status" && args.first().is_some_and(|arg| arg == "ack") {
            let args = args[1..].to_vec();
            let _effects = self.effects.lock().await;
            self.store
                .tx(move |tx| {
                    let mut state = store::bot(tx)?;
                    let mut cursor = store::cursor(tx)?;
                    let mut acknowledged = false;
                    match args.as_slice() {
                        [kind, update] if kind == "update" => {
                            if let Ok(update) = update.parse::<i64>() {
                                let before = state.retained_unknowns.len();
                                state
                                    .retained_unknowns
                                    .retain(|pending| pending.id != update);
                                acknowledged = before != state.retained_unknowns.len();
                            }
                        }
                        [sequence] => {
                            acknowledged =
                                egress::acknowledge(tx, &mut state, &mut cursor, sequence)?
                        }
                        [kind, part] if kind == "snapshot" => {
                            acknowledged = egress::acknowledge(
                                tx,
                                &mut state,
                                &mut cursor,
                                &format!("snapshot {part}"),
                            )?
                        }
                        _ => {}
                    }
                    let message = if acknowledged {
                        "Acknowledged."
                    } else {
                        "No matching uncertain delivery."
                    };
                    put_notice(&mut state, id, chat, topic, message.to_owned());
                    store::save_cursor(tx, &cursor)?;
                    store::save_bot(tx, &state)
                })
                .await?;
            self.changed.notify_one();
            return Ok(());
        }

        if command == "status" {
            let verbose = args.first().is_some_and(|arg| arg == "--verbose");
            return self
                .admit(
                    id,
                    chat,
                    topic,
                    "Status".to_owned(),
                    Stage::Notice {
                        text: pending::NoticeBody::Status {
                            verbose,
                            digest: None,
                        },
                        position: 0,
                        in_flight: false,
                        accepted: false,
                        topic_target: None,
                    },
                )
                .await;
        }
        if !matches!(command, "use" | "bind" | "new" | "stop" | "workflow") {
            return self.notice(id, chat, topic, commands::HELP).await;
        }
        if self.saturated(state) {
            return self.notice(id, chat, topic, SATURATED).await;
        }
        let target = self.active_target(chat, topic, state).await?;
        let Ok(catalog) = self.source.catalog().await else {
            return self
                .notice(
                    id,
                    chat,
                    topic,
                    "Cooplet is unavailable. Try the command again later.",
                )
                .await;
        };
        if matches!(command, "use" | "bind") {
            if command == "bind" && (!self.me.has_topics_enabled || topic == 0) {
                return self
                    .notice(
                        id,
                        chat,
                        topic,
                        "Use /bind in a private topic or /use for new messages in General.",
                    )
                    .await;
            }
            let name = args.join(" ");
            if name.starts_with('#') && !self.source.is_hub() {
                return self
                    .notice(
                        id,
                        chat,
                        topic,
                        "Connect the adapter to a Hub to use threads.",
                    )
                    .await;
            }
            let target = match catalog.resolve(&name) {
                Ok(target) => target,
                Err(error) => return self.notice(id, chat, topic, &error).await,
            };
            let label = catalog.label(&target).unwrap_or(name);
            let bound = (command == "bind").then_some(topic);
            let _effects = self.effects.lock().await;
            return self
                .store
                .tx(move |tx| {
                    let mut state = store::bot(tx)?;
                    let result = commands::select(tx, &mut state, &target, chat, bound)?;
                    put_notice(&mut state, id, chat, topic, format!("{result} {label}"));
                    store::save_bot(tx, &state)
                })
                .await;
        }

        match commands::management(
            &self.source,
            &catalog,
            state,
            target.as_ref(),
            command,
            args,
        ) {
            Ok((label, mutation)) => {
                self.admit(
                    id,
                    chat,
                    topic,
                    label,
                    Stage::Post {
                        mutation,
                        attempts: 0,
                    },
                )
                .await
            }
            Err(notice) => self.notice(id, chat, topic, &notice).await,
        }
    }

    async fn active_target(
        &self,
        chat: i64,
        topic: i64,
        state: &BotState,
    ) -> Result<Option<Target>> {
        if self.me.has_topics_enabled && topic > 0 {
            return self
                .store
                .tx(move |tx| store::topic_target(tx, chat, topic))
                .await;
        }
        Ok(state.active_target.clone())
    }

    async fn incoming_message(
        &self,
        id: i64,
        message: &Message,
        state: &BotState,
        body: &str,
    ) -> Result<()> {
        let chat = message.context.chat.id;
        let topic = message.context.topic();
        let mut reply_route = None;
        if let Some(reply) = &message.reply_to_message {
            if !reply.matches(chat, topic) {
                return self
                    .notice(id, chat, topic, "That reply belongs to another topic.")
                    .await;
            }
            let parent = reply.message_id;
            let _effects = self.effects.lock().await;
            let (card, mapped) = self
                .store
                .tx(move |tx| {
                    Ok((
                        store::card(tx, CardKey::Message(chat, parent))?,
                        store::mapped(tx, chat, parent, store::now_ms())?,
                    ))
                })
                .await?;
            if let Some(card) = card {
                if message.document.is_some() {
                    return self
                        .notice(
                            id,
                            chat,
                            topic,
                            "Answer this question with text or its buttons.",
                        )
                        .await;
                }
                if let Some(notice) = closed_notice(&card) {
                    return self.notice(id, chat, topic, notice).await;
                }
                if body.trim().is_empty() {
                    return self
                        .notice(id, chat, topic, "Reply with your answer as text.")
                        .await;
                }
                if card.question.mode == QuestionMode::Multi && card.question.allow_free_text {
                    let mut card = card;
                    if body.len() > 8000 {
                        return self
                            .notice(id, chat, topic, "That comment is too long.")
                            .await;
                    }
                    card.comment = Some(body.to_owned());
                    return self.draft(id, card).await;
                }
                let answer = AnswerPayload {
                    selected_option_ids: Vec::new(),
                    text: Some(body.to_owned()),
                };
                return self.answer(id, card, answer).await;
            }
            let Some(mapped) =
                mapped.filter(|mapped| mapped.topic == topic && mapped.route.parent.is_some())
            else {
                return self
                    .notice(
                        id,
                        chat,
                        topic,
                        "This reply has no known route. Use /use or reply to a Cooplet message.",
                    )
                    .await;
            };
            reply_route = Some(mapped.route);
        }

        if body.trim().is_empty() && message.document.is_none() {
            return self
                .notice(id, chat, topic, "Send text or a single document.")
                .await;
        }
        let (target, parent) = match reply_route {
            Some(route) => (Some(route.target), route.parent),
            None => (self.active_target(chat, topic, state).await?, None),
        };
        let Some(target) = target else {
            let hint = if self.me.has_topics_enabled && topic > 0 {
                "This topic is unbound. Use /bind <name> first."
            } else {
                "Use /use <name> to select a target. See /status."
            };
            return self.notice(id, chat, topic, hint).await;
        };
        let Some(catalog) = self.source.catalog().await.ok() else {
            return self
                .notice(
                    id,
                    chat,
                    topic,
                    "Cooplet is unavailable. Send your message again when it is online.",
                )
                .await;
        };
        if !catalog.selectable(&target) {
            return self
                .notice(
                    id,
                    chat,
                    topic,
                    "That target is no longer available. Use /status.",
                )
                .await;
        }

        let label = format!(
            "Message to {}",
            catalog.label(&target).unwrap_or_else(|| target.key())
        );
        let stage = if let Some(document) = &message.document {
            Stage::Upload {
                document: document.clone(),
                target,
                parent,
                body: body.to_owned(),
            }
        } else {
            let mutation = Mutation::message(&self.source, target, parent, body, None, None)?;
            Stage::Post {
                mutation,
                attempts: 0,
            }
        };
        self.admit(id, chat, topic, label, stage).await
    }

    async fn callback(&self, id: i64, callback: Callback, state: BotState) -> Result<()> {
        let owner = callback.from.id == self.owner && !callback.from.is_bot;
        let notice = (owner && callback.message.is_none() && callback.inline_message_id.is_some())
            .then_some("Set the bot callback query mode to default.");
        if let Err(error @ Error::Conflict) = self.bot.answer_callback(&callback.id, notice).await {
            return Err(error.into());
        }
        let message = callback
            .message
            .filter(|message| message.date.is_some_and(|date| date > 0));
        let Some((message, data)) = message.zip(callback.data) else {
            return self.complete(id).await;
        };
        let topic = message.topic();
        if !owner
            || state.chat != Some(message.chat.id)
            || !message.matches(self.owner, topic)
            || topic < 0
            || message.message_id <= 0
            || state.blocked
            || !(1..=64).contains(&data.len())
        {
            return self.complete(id).await;
        }
        let chat = message.chat.id;
        if self.saturated(&state) {
            return self.notice(id, chat, topic, SATURATED).await;
        }

        let mut pieces = data.split(':');
        match (pieces.next(), pieces.next(), pieces.next(), pieces.next()) {
            (Some("q"), Some(card), Some(action), None) => {
                if let Ok(card) = card.parse::<i64>() {
                    return self.question_button(id, &message, card, action).await;
                }
            }
            (Some("ap"), Some(short), Some(action @ ("y" | "n")), None) => {
                return self.approval_button(id, &message, short, action).await;
            }
            _ => {}
        }
        self.complete(id).await
    }

    async fn question_button(
        &self,
        update: i64,
        message: &MessageContext,
        id: i64,
        action: &str,
    ) -> Result<()> {
        let _effects = self.effects.lock().await;
        let card = self
            .store
            .tx(move |tx| store::card(tx, CardKey::Id(id)))
            .await?;
        let Some(mut card) = card.filter(|card| {
            card.chat == message.chat.id
                && card.topic == message.topic()
                && card.message == Some(message.message_id)
        }) else {
            return self.complete(update).await;
        };
        if let Some(notice) = closed_notice(&card) {
            let (chat, topic) = (card.chat, card.topic);
            if card.closed.is_some() && card.ui_unknown && card.question.mode != QuestionMode::Text
            {
                card.ui_dirty = true;
                self.store.tx(move |tx| store::save_card(tx, &card)).await?;
                self.refresh_cards
                    .store(true, std::sync::atomic::Ordering::Release);
                self.changed.notify_one();
            }
            return self.notice(update, chat, topic, notice).await;
        }
        let index = action
            .parse::<usize>()
            .ok()
            .filter(|index| *index < card.question.options.len());
        match (card.question.mode, action, index) {
            (QuestionMode::Single, _, Some(index)) => {
                let choice = card.question.options[index].id.clone();
                self.answer(
                    update,
                    card,
                    AnswerPayload {
                        selected_option_ids: vec![choice],
                        text: None,
                    },
                )
                .await
            }
            (QuestionMode::Multi, "submit", _) => {
                let answer = AnswerPayload {
                    selected_option_ids: card
                        .selected
                        .iter()
                        .map(|index| card.question.options[*index].id.clone())
                        .collect(),
                    text: card.comment.clone(),
                };
                self.answer(update, card, answer).await
            }
            (QuestionMode::Multi, "cancel", _) => {
                card.selected.clear();
                card.comment = None;
                self.draft(update, card).await
            }
            (QuestionMode::Multi, _, Some(index)) => {
                if card.selected.contains(&index) {
                    card.selected.retain(|choice| *choice != index);
                } else {
                    card.selected.push(index);
                    card.selected.sort_unstable();
                }
                self.draft(update, card).await
            }
            _ => self.complete(update).await,
        }
    }

    async fn draft(&self, id: i64, mut card: Card) -> Result<()> {
        card.ui_dirty = true;
        self.store
            .tx(move |tx| {
                store::save_card(tx, &card)?;
                let mut state = store::bot(tx)?;
                advance(&mut state, id);
                store::save_bot(tx, &state)
            })
            .await?;
        self.refresh_cards
            .store(true, std::sync::atomic::Ordering::Release);
        self.changed.notify_one();
        Ok(())
    }

    async fn answer(&self, id: i64, card: Card, answer: AnswerPayload) -> Result<()> {
        if answer.validate_against(&card.question).is_err() {
            return self
                .notice(
                    id,
                    card.chat,
                    card.topic,
                    "This answer does not match the question. Check its options.",
                )
                .await;
        }
        let Some(catalog) = self.source.catalog().await.ok() else {
            return self
                .notice(
                    id,
                    card.chat,
                    card.topic,
                    "Cooplet is unavailable. Try answering again later.",
                )
                .await;
        };
        let allowed = match &card.target {
            Target::Thread { .. } => catalog.selectable(&card.target),
            Target::Participant { node, .. } => node
                .as_ref()
                .is_none_or(|node| catalog.node(node).is_some()),
        };
        if !allowed {
            return self
                .notice(
                    id,
                    card.chat,
                    card.topic,
                    "This question is no longer available.",
                )
                .await;
        }
        let mutation = Mutation::message(
            &self.source,
            card.target,
            Some(card.question_id),
            "",
            None,
            Some(answer),
        )?;
        self.admit(
            id,
            card.chat,
            card.topic,
            "Answer question".to_owned(),
            Stage::Post {
                mutation,
                attempts: 0,
            },
        )
        .await
    }

    async fn approval_button(
        &self,
        id: i64,
        message: &MessageContext,
        short: &str,
        action: &str,
    ) -> Result<()> {
        let chat = message.chat.id;
        let topic = message.topic();
        let key = message.message_id;
        let mapped = self
            .store
            .tx(move |tx| store::mapped(tx, chat, key, store::now_ms()))
            .await?;
        let Some(mapped) = mapped.filter(|mapped| mapped.topic == topic) else {
            return self.complete(id).await;
        };
        let Some(approval) = mapped
            .route
            .approval
            .filter(|a| a.short_id == short && a.remote)
        else {
            return self.complete(id).await;
        };
        let Some(full) = approval.full_id else {
            return self.complete(id).await;
        };
        let Some(catalog) = self.source.catalog().await.ok() else {
            return self
                .notice(id, chat, topic, "Cooplet is unavailable. Try again later.")
                .await;
        };
        let target = mapped.route.target;
        let fresh = catalog.manage
            && catalog.selectable(&target)
            && catalog.participant(&target).is_some_and(|p| {
                p.state == cooplet_protocol::ParticipantState::AwaitingApproval
                    && p.can_respond_remotely == Some(true)
                    && p.approval_id.as_ref() == Some(&full)
            });
        let Target::Participant {
            node,
            id: participant,
        } = target
        else {
            return self.complete(id).await;
        };
        if !fresh {
            return self
                .notice(id, chat, topic, "This approval is no longer available.")
                .await;
        }
        let participant: ParticipantId = participant.parse()?;
        let action = if action == "y" {
            ApprovalAction::Approve
        } else {
            ApprovalAction::Deny
        };
        let mut payload = json!({ "approval_id": full, "action": action });
        commands::route_node(&self.source, &mut payload, node.as_ref());
        let mutation = Mutation {
            path: api_path(&["participants", participant.as_str(), "approval"])?,
            payload,
            kind: Kind::Approval { id: participant },
        };
        self.admit(
            id,
            chat,
            topic,
            "Respond to approval".to_owned(),
            Stage::Post {
                mutation,
                attempts: 0,
            },
        )
        .await
    }
}

const SATURATED: &str =
    "Check and acknowledge uncertain updates with /status before sending new actions.";

fn closed_notice(card: &Card) -> Option<&'static str> {
    match card.closed {
        Some(Closure::Answered { .. } | Closure::AnsweredElsewhere { .. }) => {
            Some("This question has already been answered.")
        }
        Some(Closure::Stale) => {
            Some("This question is stale. Check Cooplet for the current state.")
        }
        Some(Closure::Expired) => Some("This question has expired."),
        None if card.deadline_ms <= store::now_ms() => Some("This question has expired."),
        None => None,
    }
}
