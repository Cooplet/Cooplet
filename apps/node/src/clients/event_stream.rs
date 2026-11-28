//! Bounded adapter events. A deadline or process exit can wait for terminal
//! evidence already accepted from this session, even while its journal is busy.

use std::sync::{Arc, Mutex};

use cooplet_platform::AdmissionGuard;
use tokio::sync::{mpsc, watch};

use super::{AdapterEvent, AdapterEventKind};

#[derive(Default)]
struct Intake {
    workflow: Option<AdmissionGuard>,
    terminal_seq: u64,
}

#[derive(Clone)]
pub struct AdapterEventSender {
    queue: mpsc::Sender<(AdapterEvent, bool)>,
    intake: Arc<Mutex<Intake>>,
}

pub struct AdapterEvents {
    queue: mpsc::Receiver<(AdapterEvent, bool)>,
    intake: Arc<Mutex<Intake>>,
    handled: watch::Sender<u64>,
}

pub fn adapter_event_channel(capacity: usize) -> (AdapterEventSender, AdapterEvents) {
    let (sender, receiver) = mpsc::channel(capacity);
    let intake = Arc::new(Mutex::new(Intake::default()));
    (
        AdapterEventSender {
            queue: sender,
            intake: intake.clone(),
        },
        AdapterEvents {
            queue: receiver,
            intake,
            handled: watch::channel(0).0,
        },
    )
}

impl AdapterEventSender {
    fn publish(&self, permit: mpsc::Permit<'_, (AdapterEvent, bool)>, event: AdapterEvent) {
        let timely = if matches!(event.kind, AdapterEventKind::TurnCompleted { .. }) {
            let mut intake = self
                .intake
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let timely = intake
                .workflow
                .as_ref()
                .is_some_and(|guard| !guard.is_expired());
            if timely {
                intake.terminal_seq = intake.terminal_seq.max(event.event_seq);
            }
            timely
        } else {
            false
        };
        permit.send((event, timely));
    }

    pub async fn send(&self, event: AdapterEvent) -> Result<(), mpsc::error::SendError<()>> {
        let permit = self.queue.reserve().await?;
        self.publish(permit, event);
        Ok(())
    }

    pub fn try_send(&self, event: AdapterEvent) -> Result<(), mpsc::error::TrySendError<()>> {
        let permit = self.queue.try_reserve()?;
        self.publish(permit, event);
        Ok(())
    }

    pub async fn closed(&self) {
        self.queue.closed().await;
    }
}

#[derive(Clone)]
pub(crate) struct TerminalProgress {
    intake: Arc<Mutex<Intake>>,
    handled: watch::Receiver<u64>,
}

impl TerminalProgress {
    pub(super) fn set_workflow(&self, admission: Option<AdmissionGuard>) {
        self.intake
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .workflow = admission;
    }

    pub(crate) async fn drain(&self) {
        let target = self
            .intake
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .terminal_seq;
        let mut progress = self.handled.clone();
        let _ = progress.wait_for(|seq| *seq >= target).await;
    }
}

impl AdapterEvents {
    pub(super) fn progress(&self) -> TerminalProgress {
        TerminalProgress {
            intake: self.intake.clone(),
            handled: self.handled.subscribe(),
        }
    }

    pub(super) async fn recv_for_runtime(&mut self) -> Option<(AdapterEvent, bool)> {
        self.queue.recv().await
    }

    pub(super) fn handled_terminal(&self, seq: u64) {
        self.handled.send_if_modified(|current| {
            if *current >= seq {
                return false;
            }
            *current = seq;
            true
        });
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.queue.len()
    }

    pub async fn recv(&mut self) -> Option<AdapterEvent> {
        self.queue.recv().await.map(|(event, _)| event)
    }

    pub fn try_recv(&mut self) -> Result<AdapterEvent, mpsc::error::TryRecvError> {
        self.queue.try_recv().map(|(event, _)| event)
    }
}
