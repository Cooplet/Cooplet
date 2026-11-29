//! Adapter state projections and the owning workflow turn have different lifetimes.
//! Hand terminal output directly to its turn before applying queue backpressure.

use std::sync::{Arc, Mutex, Weak};

use cooplet_platform::AdmissionGuard;
use serde_json::Value;
use tokio::sync::{Notify, mpsc};

use super::{AdapterEvent, AdapterEventKind, SubmitOutcome, TurnFinishStatus};

// Before the submit ACK a native turn ID may still belong to another caller.
// The adapters already bound their early native frames. Keep only distinct IDs.
const MAX_EARLY_TERMINALS: usize = 64;

#[derive(Clone, Default)]
pub(crate) struct TerminalRouter(Arc<Mutex<Route>>);

#[derive(Default)]
struct Route {
    last_seq: u64,
    turn: Weak<TurnIntake>,
    disconnected: bool,
}

struct TurnIntake {
    operation_key: String,
    admission: AdmissionGuard,
    state: Mutex<Capture>,
    ready: Notify,
}

#[derive(Default)]
struct Capture {
    correlation: Correlation,
    result: Option<TurnOutput>,
}

enum Correlation {
    BeforeAck(Vec<Candidate>),
    Accepted(Option<String>),
    Closed,
}

impl Default for Correlation {
    fn default() -> Self {
        Self::BeforeAck(Vec::new())
    }
}

struct Candidate {
    native_id: Option<String>,
    explicit_key: bool,
    output: TurnOutput,
}

pub(crate) struct TurnOutput {
    pub status: TurnFinishStatus,
    pub text: String,
    pub structured: Option<Value>,
}

pub(crate) struct WorkflowTerminal(Arc<TurnIntake>);

impl TerminalRouter {
    pub(crate) fn begin(
        &self,
        operation_key: String,
        admission: AdmissionGuard,
    ) -> WorkflowTerminal {
        let turn = Arc::new(TurnIntake {
            operation_key,
            admission,
            state: Mutex::default(),
            ready: Notify::new(),
        });
        self.0.lock().unwrap_or_else(|err| err.into_inner()).turn = Arc::downgrade(&turn);
        WorkflowTerminal(turn)
    }

    pub(crate) fn disconnect(&self) {
        self.0
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .disconnected = true;
    }

    fn capture(&self, event: &mut AdapterEvent) {
        let mut route = self.0.lock().unwrap_or_else(|err| err.into_inner());
        if route.disconnected || event.event_seq <= route.last_seq {
            return;
        }
        route.last_seq = event.event_seq;
        let AdapterEventKind::TurnCompleted {
            native_turn_id,
            operation_key,
            status,
            text,
            structured,
        } = &mut event.kind
        else {
            return;
        };
        let Some(turn) = route.turn.upgrade() else {
            return;
        };
        let explicit_key = operation_key.is_some();
        if operation_key
            .as_ref()
            .is_some_and(|key| key != &turn.operation_key)
            || (!explicit_key && native_turn_id.is_none())
        {
            return;
        }
        let mut state = turn.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.result.is_some() || turn.admission.is_expired() {
            return;
        }
        let mut output = || TurnOutput {
            status: *status,
            text: std::mem::take(text),
            structured: structured.take(),
        };
        match &mut state.correlation {
            Correlation::Accepted(accepted_id)
                if matches_turn(
                    accepted_id.as_deref(),
                    native_turn_id.as_deref(),
                    explicit_key,
                ) =>
            {
                state.result = Some(output());
                turn.ready.notify_one();
            }
            Correlation::BeforeAck(early) => {
                if early.iter().any(|item| {
                    item.native_id == *native_turn_id && item.explicit_key == explicit_key
                }) {
                    return;
                }
                // A proven operation key must still get through a burst of foreign IDs.
                if early.len() >= MAX_EARLY_TERMINALS {
                    if explicit_key
                        && let Some(index) = early.iter().position(|item| !item.explicit_key)
                    {
                        early.swap_remove(index);
                    } else {
                        return;
                    }
                }
                early.push(Candidate {
                    native_id: native_turn_id.clone(),
                    explicit_key,
                    output: output(),
                });
            }
            _ => (),
        }
    }
}

fn matches_turn(accepted_id: Option<&str>, event_id: Option<&str>, explicit_key: bool) -> bool {
    match (accepted_id, event_id) {
        (Some(expected), Some(actual)) => expected == actual,
        _ => explicit_key,
    }
}

impl WorkflowTerminal {
    pub(crate) fn acknowledge(&self, outcome: &SubmitOutcome) {
        let mut state = self.0.state.lock().unwrap_or_else(|err| err.into_inner());
        let Correlation::BeforeAck(early) =
            std::mem::replace(&mut state.correlation, Correlation::Closed)
        else {
            return;
        };
        match outcome {
            SubmitOutcome::Accepted { native_turn_id } => {
                state.result = early
                    .into_iter()
                    .find(|event| {
                        matches_turn(
                            native_turn_id.as_deref(),
                            event.native_id.as_deref(),
                            event.explicit_key,
                        )
                    })
                    .map(|event| event.output);
                state.correlation = Correlation::Accepted(native_turn_id.clone());
            }
            _ => {
                // An explicit operation key proves the completed turn even if its
                // submit ACK was lost or contradicted by an intake rejection.
                state.result = early
                    .into_iter()
                    .find(|event| event.explicit_key)
                    .map(|event| event.output);
            }
        }
        if state.result.is_some() {
            self.0.ready.notify_one();
        }
    }

    pub(crate) async fn ready(&self) {
        self.0.ready.notified().await;
    }

    /// Close and take under the same lock used at intake. A simultaneous
    /// timeout/disconnect cannot overtake a result already accepted here.
    pub(crate) fn finish(&self) -> Option<TurnOutput> {
        let mut state = self.0.state.lock().unwrap_or_else(|err| err.into_inner());
        state.correlation = Correlation::Closed;
        state.result.take()
    }
}

#[derive(Clone)]
pub struct AdapterEventSender {
    queue: mpsc::Sender<AdapterEvent>,
    router: TerminalRouter,
}

pub struct AdapterEvents {
    queue: mpsc::Receiver<AdapterEvent>,
    pub(crate) terminals: TerminalRouter,
}

pub fn adapter_event_channel(capacity: usize) -> (AdapterEventSender, AdapterEvents) {
    let (sender, receiver) = mpsc::channel(capacity);
    let router = TerminalRouter::default();
    (
        AdapterEventSender {
            queue: sender,
            router: router.clone(),
        },
        AdapterEvents {
            queue: receiver,
            terminals: router,
        },
    )
}

impl AdapterEventSender {
    pub async fn send(&self, mut event: AdapterEvent) -> Result<(), mpsc::error::SendError<()>> {
        self.router.capture(&mut event);
        self.queue
            .send(event)
            .await
            .map_err(|_| mpsc::error::SendError(()))
    }

    pub fn try_send(&self, mut event: AdapterEvent) -> Result<(), mpsc::error::TrySendError<()>> {
        self.router.capture(&mut event);
        let permit = self.queue.try_reserve()?;
        permit.send(event);
        Ok(())
    }

    pub async fn closed(&self) {
        self.queue.closed().await;
    }
}

impl AdapterEvents {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.queue.len()
    }

    pub async fn recv(&mut self) -> Option<AdapterEvent> {
        self.queue.recv().await
    }

    pub fn try_recv(&mut self) -> Result<AdapterEvent, mpsc::error::TryRecvError> {
        self.queue.try_recv()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn completed(seq: u64, native: Option<&str>, key: Option<&str>, text: &str) -> AdapterEvent {
        AdapterEvent {
            event_seq: seq,
            kind: AdapterEventKind::TurnCompleted {
                native_turn_id: native.map(str::to_owned),
                operation_key: key.map(str::to_owned),
                status: TurnFinishStatus::Completed,
                text: text.into(),
                structured: None,
            },
        }
    }

    #[tokio::test]
    async fn backpressured_terminal_survives_receiver_loss_and_late_ack() {
        let (sender, events) = adapter_event_channel(2);
        let admission = AdmissionGuard::new(Duration::from_secs(5));
        let turn = events.terminals.begin("op".into(), admission.clone());
        assert!(
            sender
                .try_send(completed(1, Some("foreign"), None, "wrong"))
                .is_ok()
        );
        assert!(
            sender
                .try_send(completed(2, Some("ours"), Some("other"), "wrong"))
                .is_ok()
        );
        let send = sender.send(completed(3, Some("ours"), None, "accepted"));
        tokio::pin!(send);
        assert!(futures_util::FutureExt::now_or_never(send.as_mut()).is_none());
        events.terminals.disconnect();
        drop(events);
        admission.expire();
        assert!(send.await.is_err());
        turn.acknowledge(&SubmitOutcome::Accepted {
            native_turn_id: Some("ours".into()),
        });
        assert_eq!(
            turn.finish().map(|value| value.text).as_deref(),
            Some("accepted")
        );
    }

    #[test]
    fn late_or_unmatched_frames_cannot_become_a_workflow_result() {
        let (sender, events) = adapter_event_channel(8);
        let admission = AdmissionGuard::new(Duration::from_secs(10));
        assert!(
            sender
                .try_send(completed(5, Some("reused"), None, "previous"))
                .is_ok()
        );
        let turn = events.terminals.begin("op".into(), admission.clone());
        assert!(
            sender
                .try_send(completed(5, Some("reused"), Some("op"), "duplicate"))
                .is_ok()
        );
        assert!(
            sender
                .try_send(completed(6, Some("foreign"), Some("op"), "wrong native ID"))
                .is_ok()
        );
        assert!(
            sender
                .try_send(completed(7, None, None, "anonymous"))
                .is_ok()
        );
        turn.acknowledge(&SubmitOutcome::Accepted {
            native_turn_id: Some("reused".into()),
        });
        admission.expire();
        assert!(
            sender
                .try_send(completed(8, Some("reused"), Some("op"), "too late"))
                .is_ok()
        );
        assert!(turn.finish().is_none());

        let turn = events
            .terminals
            .begin("new-op".into(), AdmissionGuard::new(Duration::from_secs(5)));
        turn.acknowledge(&SubmitOutcome::Accepted {
            native_turn_id: None,
        });
        events.terminals.disconnect();
        assert!(
            sender
                .try_send(completed(9, None, Some("new-op"), "after disconnect"))
                .is_ok()
        );
        assert!(turn.finish().is_none());
    }

    #[test]
    fn only_an_explicit_early_result_survives_a_negative_ack_or_loss()
    -> Result<(), std::num::TryFromIntError> {
        for outcome in [SubmitOutcome::Busy, SubmitOutcome::Unknown("lost".into())] {
            let (sender, events) = adapter_event_channel(1);
            let turn = events
                .terminals
                .begin("op".into(), AdmissionGuard::new(Duration::from_secs(5)));
            for seq in 1..=u64::try_from(MAX_EARLY_TERMINALS)? {
                let _ = sender.try_send(completed(seq, Some(&seq.to_string()), None, "foreign"));
            }
            assert!(
                sender
                    .try_send(completed(100, None, Some("op"), "proven"))
                    .is_err()
            );
            turn.acknowledge(&outcome);
            assert_eq!(
                turn.finish().map(|value| value.text).as_deref(),
                Some("proven")
            );

            let turn = events.terminals.begin(
                "another".into(),
                AdmissionGuard::new(Duration::from_secs(5)),
            );
            let _ = sender.try_send(completed(101, Some("native"), None, "no matching ACK"));
            turn.acknowledge(&outcome);
            assert!(turn.finish().is_none());
        }
        Ok(())
    }
}
