mod stream;

use std::{future::Future, path::PathBuf, time::Duration};

use cooplet_client::{BearerToken, ClientError, CoopletClient, EventsQuery};
use cooplet_protocol::{
    EventEnvelope, EventsPage, InfoResponse, PrincipalKind, ServiceScope, SourceId,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::{self, JoinSet},
    time::{Instant, sleep, timeout},
};

use crate::{
    Error, Result,
    config::{Config, Source},
    store::{Batch, MAX_BATCH_EVENTS, PendingEvent, Writer},
};

const NODE_PROTOCOL_VERSION: u8 = 1;
const EMPTY_POLL: Duration = Duration::from_secs(5);
const INITIAL_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);
const REQUEST_LIMIT: Duration = Duration::from_secs(30);

#[derive(thiserror::Error, Debug)]
enum FeedError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Archive(#[from] Error),
}

type FeedResult<T> = std::result::Result<T, FeedError>;

#[derive(Clone, Copy)]
enum Progress {
    Complete,
    Stopped,
}

struct Feed {
    source: Source,
    token: BearerToken,
    writer: Writer,
    stop: watch::Receiver<bool>,
    cursor: u64,
}

pub async fn run(path: PathBuf, once: bool) -> Result<()> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let (stop, stopped) = watch::channel(false);
    let mut signals = JoinSet::new();
    let shutdown = stop.clone();
    signals.spawn(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
        shutdown.send_replace(true);
    });

    let (config, tokens) = task::spawn_blocking(move || {
        let config = Config::load(&path)?;
        let tokens = config.read_tokens()?;
        Ok::<_, Error>((config, tokens))
    })
    .await??;
    if *stopped.borrow() {
        return stopped_run(once);
    }
    let (writer, finished) = Writer::start(config.db, config.max_page_count).await?;
    let mut feeds = JoinSet::new();
    for (source, token) in config.sources.into_iter().zip(tokens) {
        let mut feed = Feed {
            source,
            token,
            writer: writer.clone(),
            stop: stopped.clone(),
            cursor: 0,
        };
        feeds.spawn(async move {
            let result = if once {
                feed.catch_up().await
            } else {
                feed.follow().await
            };
            result.map_err(|error| format!("source {}: {error}", feed.source.id))
        });
    }
    drop(writer);

    let mut error: Option<Error> = None;
    let mut all_complete = true;
    while let Some(result) = feeds.join_next().await {
        match result {
            Ok(Ok(Progress::Complete)) => {}
            Ok(Ok(Progress::Stopped)) => all_complete = false,
            Ok(Err(reason)) => {
                error.get_or_insert_with(|| reason.into());
                stop.send_replace(true);
            }
            Err(reason) => {
                error.get_or_insert_with(|| reason.into());
                stop.send_replace(true);
            }
        }
    }
    // Wait for the write connection to close before returning or releasing the process lock.
    finished.await??;
    if let Some(error) = error {
        return Err(error);
    }
    if all_complete {
        Ok(())
    } else {
        stopped_run(once)
    }
}

fn stopped_run(once: bool) -> Result<()> {
    if once {
        Err("catch-up interrupted before every source reached its snapshot".into())
    } else {
        Ok(())
    }
}

impl Feed {
    async fn connect(&mut self) -> FeedResult<Option<CoopletClient>> {
        let source = &self.source;
        let client = CoopletClient::new(source.client_config(self.token.clone()))?;
        let verify = async {
            let want = match &source.id {
                SourceId::Node(id) => {
                    if !matches!(client.info().await?,
                        InfoResponse::Node(info) if &info.node_id == id
                            && info.protocol_version == NODE_PROTOCOL_VERSION)
                    {
                        return Err(invalid("Node identity or protocol version mismatch"));
                    }
                    PrincipalKind::Adapter
                }
                SourceId::Hub(_) => {
                    client.verify_hub_identity().await?;
                    PrincipalKind::Service
                }
            };
            let who = client.whoami().await?;
            let identity_matches = match &source.id {
                SourceId::Node(id) => who.node_id.as_ref() == Some(id),
                SourceId::Hub(_) => true,
            };
            if !identity_matches || who.principal_kind != want || who.scopes != [ServiceScope::Read]
            {
                return Err(invalid(
                    "source requires a read-only History credential for this identity",
                ));
            }
            Ok::<_, FeedError>(())
        };
        if cancellable(&mut self.stop, verify)
            .await
            .transpose()?
            .is_none()
        {
            return Ok(None);
        }
        if *self.stop.borrow() {
            return Ok(None);
        }
        self.cursor = self.writer.register(source).await?;
        Ok(Some(client))
    }

    async fn page(&mut self, client: &CoopletClient) -> FeedResult<Option<Page>> {
        let query = EventsQuery {
            after: self.cursor,
            limit: Some(MAX_BATCH_EVENTS),
            kinds: Vec::new(),
        };
        let response = cancellable(&mut self.stop, client.list_events(&query)).await;
        match response {
            None => Ok(None),
            Some(Ok(page)) => Ok(Some(Page::Events(page))),
            Some(Err(ClientError::ResyncRequired {
                oldest_available_seq,
                latest_seq,
                ..
            })) => Ok(Some(Page::Pruned {
                oldest: oldest_available_seq,
                latest: latest_seq,
            })),
            Some(Err(error)) => Err(error.into()),
        }
    }

    async fn catch_up(&mut self) -> FeedResult<Progress> {
        let Some(client) = self.connect().await? else {
            return Ok(Progress::Stopped);
        };
        let mut target = None;
        let mut stalled_resync = None;
        while let Some(page) = self.page(&client).await? {
            let through = *target.get_or_insert(page.latest());
            let before = self.cursor;
            let resync = matches!(page, Page::Pruned { .. });
            self.save_page(page, through).await?;
            if self.cursor == through {
                return Ok(Progress::Complete);
            }
            check_resync_progress(&mut stalled_resync, resync, before, self.cursor)?;
        }
        Ok(Progress::Stopped)
    }

    async fn follow(&mut self) -> FeedResult<Progress> {
        let mut delay = INITIAL_RETRY;
        let mut stalled_resync = None;
        loop {
            let before = self.cursor;
            let mut connected_at = None;
            let attempt = self.follow_attempt(&mut connected_at).await;
            let wait = match attempt {
                Ok(Follow::Stopped) => return Ok(Progress::Stopped),
                Ok(Follow::Empty) => {
                    delay = INITIAL_RETRY;
                    stalled_resync = None;
                    EMPTY_POLL
                }
                Ok(Follow::Resync { opened_at }) => {
                    check_resync_progress(&mut stalled_resync, true, opened_at, self.cursor)?;
                    delay = INITIAL_RETRY;
                    continue;
                }
                Err(FeedError::Client(error)) if retryable(&error) => {
                    if self.cursor > before
                        || connected_at.is_some_and(|at| at.elapsed() >= MAX_RETRY)
                    {
                        delay = INITIAL_RETRY;
                    }
                    eprintln!(
                        "source {}: {error}; retrying in {}s",
                        self.source.id,
                        delay.as_secs()
                    );
                    let wait = delay;
                    delay = (delay * 2).min(MAX_RETRY);
                    wait
                }
                Err(error) => return Err(error),
            };
            if cancellable(&mut self.stop, sleep(wait)).await.is_none() {
                return Ok(Progress::Stopped);
            }
        }
    }

    async fn follow_attempt(&mut self, connected_at: &mut Option<Instant>) -> FeedResult<Follow> {
        let Some(client) = self.connect().await? else {
            return Ok(Follow::Stopped);
        };
        if self.cursor == 0 {
            let Some(page) = self.page(&client).await? else {
                return Ok(Follow::Stopped);
            };
            let latest = page.latest();
            let resync = matches!(page, Page::Pruned { .. });
            self.save_page(page, latest).await?;
            if self.cursor == 0 {
                return Ok(if resync {
                    Follow::Resync { opened_at: 0 }
                } else {
                    Follow::Empty
                });
            }
        }

        let opened_at = self.cursor;
        let open = timeout(REQUEST_LIMIT, client.stream_events(opened_at, &[]));
        let Some(result) = cancellable(&mut self.stop, open).await else {
            return Ok(Follow::Stopped);
        };
        let outcome = match result.map_err(|_| ClientError::Timeout("EventBus connection"))? {
            Ok(mut stream) => {
                *connected_at = Some(Instant::now());
                self.consume(&mut stream, stream::FlushPolicy::default())
                    .await
            }
            Err(error) => Err(error.into()),
        };
        match outcome {
            Ok(()) => Ok(Follow::Stopped),
            Err(FeedError::Client(ClientError::ResyncRequired {
                oldest_available_seq,
                latest_seq,
                ..
            })) => {
                self.save_page(
                    Page::Pruned {
                        oldest: oldest_available_seq,
                        latest: latest_seq,
                    },
                    latest_seq,
                )
                .await?;
                Ok(Follow::Resync { opened_at })
            }
            Err(error) => Err(error),
        }
    }

    async fn save_page(&mut self, page: Page, target: u64) -> FeedResult<()> {
        let floor = check_window(self.cursor, target, page.oldest(), page.latest())?;
        let mut batch = Batch {
            after: self.cursor,
            through: self.cursor,
            gap_end: None,
            events: Vec::new(),
        };
        if floor > self.cursor {
            batch.gap_end = Some(floor.min(target));
        }
        match page {
            Page::Pruned { .. } => batch.through = batch.gap_end.unwrap_or(self.cursor),
            Page::Events(page) => {
                let start = self.cursor.max(floor);
                if (self.cursor > 0 && floor > self.cursor)
                    || page.items.len() > usize::from(MAX_BATCH_EVENTS)
                    || !(start..=page.latest_seq).contains(&page.next_seq)
                    || (page.has_more
                        && !(start < page.next_seq && page.next_seq < page.latest_seq))
                    || (!page.has_more && page.next_seq != page.latest_seq)
                {
                    return Err(invalid("invalid EventBus page cursor"));
                }
                batch.through = page.next_seq.min(target);
                let mut previous = start;
                for event in page.items {
                    check_event(&self.source.id, &event)?;
                    if event.seq <= previous || event.seq > page.next_seq {
                        return Err(invalid("EventBus page is out of sequence"));
                    }
                    previous = event.seq;
                    if event.seq <= target {
                        batch.events.push(PendingEvent::new(event)?);
                    }
                }
            }
        }
        if batch.through > self.cursor {
            self.cursor = self.writer.commit(&self.source.id, batch).await?;
        }
        Ok(())
    }
}

enum Page {
    Events(EventsPage),
    Pruned { oldest: u64, latest: u64 },
}

impl Page {
    fn latest(&self) -> u64 {
        match self {
            Self::Events(page) => page.latest_seq,
            Self::Pruned { latest, .. } => *latest,
        }
    }

    fn oldest(&self) -> u64 {
        match self {
            Self::Events(page) => page.oldest_available_seq,
            Self::Pruned { oldest, .. } => *oldest,
        }
    }
}

enum Follow {
    Empty,
    Resync { opened_at: u64 },
    Stopped,
}

fn check_resync_progress(
    stalled: &mut Option<u64>,
    resync: bool,
    before: u64,
    after: u64,
) -> FeedResult<()> {
    if resync && after == before {
        if stalled.replace(after) == Some(after) {
            return Err(invalid("repeated EventBus resync without cursor progress"));
        }
    } else {
        *stalled = None;
    }
    Ok(())
}

fn check_window(cursor: u64, target: u64, oldest: u64, latest: u64) -> FeedResult<u64> {
    let floor = oldest
        .checked_sub(1)
        .ok_or_else(|| invalid("invalid EventBus watermarks"))?;
    if floor > latest || i64::try_from(latest).is_err() {
        return Err(invalid("invalid EventBus watermarks"));
    }
    if latest < cursor.max(target) {
        return Err(invalid(
            "EventBus head moved behind the archive cursor or snapshot",
        ));
    }
    Ok(floor)
}

fn check_event(source: &SourceId, event: &EventEnvelope) -> FeedResult<()> {
    if &event.source_id != source || event.source_kind != source.kind() {
        return Err(invalid("event belongs to a different source"));
    }
    if event.seq == 0 || i64::try_from(event.seq).is_err() {
        return Err(invalid("invalid EventBus event sequence"));
    }
    Ok(())
}

fn retryable(error: &ClientError) -> bool {
    match error {
        ClientError::Transport(_) | ClientError::Io(_) | ClientError::Timeout(_) => true,
        ClientError::UnexpectedStatus { status } => *status == 429 || (500..600).contains(status),
        ClientError::Problem(problem) => {
            problem.status == 429 || (500..600).contains(&problem.status)
        }
        _ => false,
    }
}

fn invalid(reason: &'static str) -> FeedError {
    FeedError::Client(ClientError::Protocol(reason.into()))
}

async fn cancellable<T>(
    stop: &mut watch::Receiver<bool>,
    future: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        () = wait_for_stop(stop) => None,
        result = future => Some(result),
    }
}

async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}
