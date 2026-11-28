use axum::{
    Router,
    body::{Body, Bytes},
    http::header,
    routing::get,
};
use cooplet_client::{BearerToken, CoopletClient, NDJSON_MEDIA_TYPE};
use futures_util::{StreamExt, stream};
use rusqlite::{Connection, OpenFlags};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::timeout,
};

use super::{Duration, EventStreamFrame, Feed, FlushPolicy};
use crate::{
    Result,
    store::{Batch, PendingEvent, Writer},
    test_support::{Archive, short_event},
};

#[tokio::test]
async fn shutdown_commits_an_accepted_short_batch_before_the_timer() -> Result<()> {
    let root = Archive::new()?;
    let mut source = root.config.sources[0].clone();
    let path = root.config.db.clone();
    let (writer, worker) = Writer::start(path.clone(), 256).await?;
    assert_eq!(writer.register(&source).await?, 0);
    writer
        .commit(
            &source.id,
            Batch {
                after: 0,
                through: 1,
                gap_end: None,
                events: vec![PendingEvent::new(short_event(&source.id, 1)?)?],
            },
        )
        .await?;

    let event = short_event(&source.id, 2)?;
    let line = format!(
        "{}\n",
        serde_json::to_string(&EventStreamFrame::Event {
            event: event.clone()
        })?
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    source.endpoint = format!("http://{}", listener.local_addr()?).parse()?;
    let service = Router::new().route(
        "/v1/events/stream",
        get(move || {
            let line = line.clone();
            async move {
                let body = stream::once(async move { Ok::<_, std::io::Error>(Bytes::from(line)) })
                    .chain(stream::pending());
                (
                    [(header::CONTENT_TYPE, NDJSON_MEDIA_TYPE)],
                    Body::from_stream(body),
                )
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, service).await });
    let token = BearerToken::new("fixture")?;
    let client = CoopletClient::new(source.client_config(token.clone()))?;
    let mut frames = client.stream_events(1, &[]).await?;
    let (stop, stopped) = watch::channel(false);
    let mut feed = Feed {
        source,
        token,
        writer,
        stop: stopped,
        cursor: 1,
    };
    let (send, mut buffered) = mpsc::unbounded_channel();
    let consumer = tokio::spawn(async move {
        feed.consume(
            &mut frames,
            FlushPolicy {
                after: Duration::from_secs(120),
                buffered: Some(send),
            },
        )
        .await
    });
    let limit = Duration::from_secs(5);
    assert_eq!(timeout(limit, buffered.recv()).await?, Some(2));
    assert_eq!(durable_tail(path.clone()).await?, (1, 1));
    stop.send_replace(true);
    timeout(limit, consumer).await???;
    timeout(limit, worker).await???;
    assert_eq!(durable_tail(path).await?, (2, 2));
    server.abort();
    Ok(())
}

async fn durable_tail(path: std::path::PathBuf) -> Result<(u64, u64)> {
    tokio::task::spawn_blocking(move || {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tail = conn.query_row(
            "SELECT last_seq, (SELECT count(*) FROM archive_events) FROM archive_sources",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(tail)
    })
    .await?
}
