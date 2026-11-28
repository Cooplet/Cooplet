use std::{future::pending, io, time::Duration};

use cooplet_client::{ClientError, EventStream};
use cooplet_protocol::EventStreamFrame;
use tokio::time::{Instant, sleep_until};

use super::{Feed, FeedError, FeedResult, check_event, invalid, wait_for_stop};
use crate::store::{Batch, MAX_BATCH_BYTES, MAX_BATCH_EVENTS, PendingEvent};

const STREAM_IDLE: Duration = Duration::from_secs(60);

pub(super) struct FlushPolicy {
    pub after: Duration,
    #[cfg(test)]
    pub buffered: Option<tokio::sync::mpsc::UnboundedSender<u64>>,
}

impl Default for FlushPolicy {
    fn default() -> Self {
        Self {
            after: Duration::from_secs(1),
            #[cfg(test)]
            buffered: None,
        }
    }
}

impl Feed {
    pub(super) async fn consume(
        &mut self,
        stream: &mut EventStream,
        policy: FlushPolicy,
    ) -> FeedResult<()> {
        let mut events = Vec::new();
        let mut bytes = 0;
        let mut flush_at = None;
        let mut idle_at = Instant::now() + STREAM_IDLE;
        let result = loop {
            tokio::select! {
                biased;
                () = wait_for_stop(&mut self.stop) => break Ok(()),
                () = wait_until(flush_at) => {
                    self.flush(&mut events).await?;
                    flush_at = None;
                    bytes = 0;
                }
                () = sleep_until(idle_at) => break Err(ClientError::Timeout("EventBus frame").into()),
                frame = stream.next_frame() => {
                    let event = match frame {
                        Some(Ok(EventStreamFrame::Event { event })) => event,
                        Some(Ok(EventStreamFrame::Ping {})) => {
                            idle_at = Instant::now() + STREAM_IDLE;
                            continue;
                        }
                        Some(Ok(EventStreamFrame::ResyncRequired { .. })) => {
                            break Err(invalid("unexpected unnormalized EventBus resync"));
                        }
                        // EventStream reports a body that ends mid-line as this protocol error.
                        Some(Err(ClientError::Protocol(message))) if message == "truncated NDJSON frame" => {
                            break Err(stream_eof("EventBus stream ended inside an NDJSON frame"));
                        }
                        Some(Err(error)) => break Err(error.into()),
                        None => break Err(stream_eof("EventBus stream closed")),
                    };
                    if let Err(error) = check_event(&self.source.id, &event) {
                        break Err(error);
                    }
                    let event = match PendingEvent::new(event) {
                        Ok(event) => event,
                        Err(error) => break Err(error.into()),
                    };
                    let received = Instant::now();
                    if !events.is_empty() && bytes + event.bytes() > MAX_BATCH_BYTES {
                        self.flush(&mut events).await?;
                        flush_at = None;
                        bytes = 0;
                    }
                    flush_at.get_or_insert(received + policy.after);
                    bytes += event.bytes();
                    #[cfg(test)]
                    let seq = event.seq();
                    events.push(event);
                    #[cfg(test)]
                    if let Some(buffered) = &policy.buffered {
                        let _ = buffered.send(seq);
                    }
                    if events.len() >= usize::from(MAX_BATCH_EVENTS) || bytes >= MAX_BATCH_BYTES {
                        self.flush(&mut events).await?;
                        flush_at = None;
                        bytes = 0;
                    }
                    idle_at = Instant::now() + STREAM_IDLE;
                }
            }
        };
        self.flush(&mut events).await?;
        result
    }

    async fn flush(&mut self, events: &mut Vec<PendingEvent>) -> FeedResult<()> {
        if events.is_empty() {
            return Ok(());
        }
        let through = events
            .iter()
            .map(PendingEvent::seq)
            .max()
            .unwrap_or(self.cursor)
            .max(self.cursor);
        let batch = Batch {
            after: self.cursor,
            through,
            gap_end: None,
            events: std::mem::take(events),
        };
        self.cursor = self.writer.commit(&self.source.id, batch).await?;
        Ok(())
    }
}

fn stream_eof(reason: &'static str) -> FeedError {
    ClientError::from(io::Error::new(io::ErrorKind::UnexpectedEof, reason)).into()
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}

#[cfg(test)]
mod tests;
