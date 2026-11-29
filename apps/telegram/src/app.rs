use std::{sync::atomic::AtomicBool, time::Duration};

use tokio::sync::{Mutex, Notify};

use crate::{
    Result,
    bot::{Bot, BotInfo, Error},
    source::{Source, Target},
    store::{self, BindingStatus, Store},
};

pub struct App {
    pub bot: Bot,
    pub me: BotInfo,
    pub source: Source,
    pub store: Store,
    pub owner: i64,
    pub changed: Notify,
    pub refresh_cards: AtomicBool,
    // Serialize writes to shared Telegram objects across ingress and egress.
    // Retry delays are outside this lock.
    pub effects: Mutex<()>,
}

impl App {
    pub async fn run(&self) -> Result<()> {
        let topics_mode = self.me.has_topics_enabled;
        self.store
            .tx(move |tx| {
                store::recover_topics(tx)?;
                let mut state = store::bot(tx)?;
                if state.topics_mode != Some(topics_mode) {
                    state.topics_mode = Some(topics_mode);
                    store::forget_topic_ids(tx)?;
                    store::save_bot(tx, &state)?;
                }
                let mut cursor = store::cursor(tx)?;
                if let Some(pending) = &mut cursor.pending
                    && pending.phase == store::Phase::InFlight
                {
                    pending.phase = store::Phase::Unknown;
                    store::save_cursor(tx, &cursor)?;
                }
                store::prune(tx, store::now_ms())
            })
            .await?;
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let result = tokio::select! {
            result = async { tokio::try_join!(self.ingress(), self.egress()).map(|_| ()) } => result,
            _ = terminate.recv() => Ok(()),
            result = tokio::signal::ctrl_c() => result.map_err(Into::into),
        };
        self.store.drain().await;
        result
    }

    /// Called under effects so creation and explicit binding share one owner.
    pub async fn topic(
        &self,
        chat: i64,
        target: Target,
        name: &str,
    ) -> Result<std::result::Result<i64, Error>> {
        if !self.me.has_topics_enabled {
            return Ok(Ok(0));
        }
        let key = target.clone();
        let binding = self.store.tx(move |tx| store::binding(tx, &key)).await?;
        if let Some(binding) = binding {
            match binding.status {
                BindingStatus::Active if binding.topic.is_some() => {
                    return Ok(Ok(binding.topic.unwrap_or_default()));
                }
                BindingStatus::Unknown | BindingStatus::Creating => return Ok(Err(Error::Unknown)),
                BindingStatus::Active | BindingStatus::TopicDeleted => {}
            }
        }
        let key = target.clone();
        self.store
            .tx(move |tx| store::set_binding(tx, &key, chat, None, BindingStatus::Creating))
            .await?;
        let result = self.bot.create_topic(chat, name).await;
        let (topic, status) = match result {
            Ok(id) => (Some(id), BindingStatus::Active),
            Err(Error::Unknown) => (None, BindingStatus::Unknown),
            Err(_) => (None, BindingStatus::TopicDeleted),
        };
        self.store
            .tx(move |tx| store::set_binding(tx, &target, chat, topic, status))
            .await?;
        Ok(result)
    }

    pub async fn block(&self) -> Result<()> {
        self.store
            .tx(|tx| {
                let mut state = store::bot(tx)?;
                state.blocked = true;
                store::save_bot(tx, &state)
            })
            .await
    }
}

pub struct Backoff(Duration);

impl Backoff {
    pub fn new() -> Self {
        Self(Duration::from_secs(1))
    }

    pub async fn wait(&mut self) {
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(Duration::from_secs(30));
    }

    pub fn reset(&mut self) {
        self.0 = Duration::from_secs(1);
    }
}
