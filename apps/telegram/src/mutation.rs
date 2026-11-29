use cooplet_client::{ClientError, api_path};
use cooplet_protocol::{
    AnswerPayload, AttachmentRef, DeliveryState, ErrorCode, MessageId, NodeId, ParticipantId,
    ParticipantState, RunId, WorkflowRunState,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Result,
    source::{Source, Target, problem},
};

#[derive(Clone, Deserialize, Serialize)]
pub struct Mutation {
    pub path: String,
    pub payload: Value,
    pub kind: Kind,
}

#[derive(Clone, Deserialize, Serialize)]
pub enum Kind {
    Message {
        target: Target,
        parent: Option<MessageId>,
        answer: Option<(MessageId, AnswerPayload)>,
        has_file: bool,
    },
    NewAgent {
        node: NodeId,
    },
    StopAgent {
        id: ParticipantId,
    },
    Approval {
        id: ParticipantId,
    },
    StartRun {
        node: NodeId,
    },
    StopRun {
        id: RunId,
    },
}

pub enum Receipt {
    Message {
        id: Option<MessageId>,
        state: DeliveryState,
    },
    Agent {
        id: ParticipantId,
        name: String,
        node: NodeId,
    },
    Stopped {
        state: ParticipantState,
        outcome: String,
    },
    Approved,
    Run {
        id: RunId,
        state: Option<WorkflowRunState>,
    },
}

impl Mutation {
    pub fn message(
        source: &Source,
        target: Target,
        parent: Option<MessageId>,
        body: &str,
        attachment: Option<AttachmentRef>,
        answer: Option<AnswerPayload>,
    ) -> Result<Self> {
        let (path, mut payload) = match &target {
            Target::Thread { id } => (
                api_path(&["threads", id.as_str(), "posts"])?,
                json!({ "body": body }),
            ),
            Target::Participant { node, id } if source.is_hub() => (
                "/v1/messages".to_owned(),
                json!({ "body": body, "target_node_id": node, "target_participant_id": id }),
            ),
            Target::Participant { id, .. } => {
                ("/v1/messages".to_owned(), json!({ "body": body, "to": id }))
            }
        };
        if let Some(parent) = &parent {
            payload["in_reply_to"] = json!(parent);
        }
        let has_file = attachment.is_some();
        if let Some(attachment) = attachment {
            payload["attachments"] = json!([attachment]);
        }
        if let Some(answer) = &answer {
            payload["answer"] = json!(answer);
        }
        Ok(Self {
            path,
            payload,
            kind: Kind::Message {
                target,
                answer: parent.clone().zip(answer),
                parent,
                has_file,
            },
        })
    }

    pub async fn execute(
        &self,
        source: &Source,
        key: &str,
    ) -> std::result::Result<Receipt, Failure> {
        let reply: Value = source
            .client
            .post_json(&self.path, &self.payload, Some(key))
            .await
            .map_err(Failure::from)?;
        self.receipt(source.is_hub(), reply).ok_or(Failure::Unknown)
    }

    fn receipt(&self, hub: bool, reply: Value) -> Option<Receipt> {
        match &self.kind {
            Kind::Message {
                target: Target::Thread { .. },
                ..
            } => {
                let id = reply.get("post_id")?.as_str()?.parse().ok()?;
                Some(Receipt::Message {
                    id: Some(id),
                    state: DeliveryState::Delivered,
                })
            }
            Kind::Message { .. } => {
                #[derive(Deserialize)]
                struct Message {
                    message_id: Option<MessageId>,
                    delivery_state: DeliveryState,
                }
                let reply: Message = serde_json::from_value(reply).ok()?;
                Some(Receipt::Message {
                    id: reply.message_id,
                    state: reply.delivery_state,
                })
            }
            kind => {
                #[derive(Deserialize)]
                struct CommandReceipt {
                    resource_id: Option<String>,
                    result: Option<Value>,
                }
                let (resource, result) = if hub {
                    let command: CommandReceipt = serde_json::from_value(reply).ok()?;
                    (command.resource_id, command.result)
                } else {
                    (None, Some(reply))
                };
                match kind {
                    Kind::NewAgent { node } => {
                        #[derive(Deserialize)]
                        struct Agent {
                            participant_id: ParticipantId,
                            name: String,
                            node_id: Option<NodeId>,
                        }
                        let agent: Agent = serde_json::from_value(result?).ok()?;
                        let valid = if hub {
                            // The bridge omits the Node ID. The command receipt
                            // proves the agent on the selected Node.
                            resource.as_deref() == Some(agent.participant_id.as_str())
                                && agent.node_id.as_ref().is_none_or(|id| id == node)
                        } else {
                            agent.node_id.as_ref() == Some(node)
                        };
                        valid.then(|| Receipt::Agent {
                            id: agent.participant_id,
                            name: agent.name,
                            node: node.clone(),
                        })
                    }
                    Kind::StopAgent { id } => {
                        #[derive(Deserialize)]
                        struct Stop {
                            participant_id: ParticipantId,
                            state: ParticipantState,
                            stop_outcome: String,
                        }
                        let stop: Stop = serde_json::from_value(result?).ok()?;
                        if stop.participant_id != *id
                            || resource
                                .as_deref()
                                .is_some_and(|resource| resource != id.as_str())
                        {
                            return None;
                        }
                        Some(Receipt::Stopped {
                            state: stop.state,
                            outcome: stop.stop_outcome,
                        })
                    }
                    Kind::Approval { id } => {
                        let result = result?;
                        let expected = self.payload.get("approval_id")?;
                        let expected_action = self.payload.get("action")?;
                        if result.get("participant_id")?.as_str()? != id.as_str()
                            || result.get("approval_id")? != expected
                            || result.get("action")? != expected_action
                            || resource
                                .as_deref()
                                .is_some_and(|resource| resource != id.as_str())
                        {
                            return None;
                        }
                        Some(Receipt::Approved)
                    }
                    Kind::StartRun { .. } | Kind::StopRun { .. } => {
                        #[derive(Deserialize)]
                        struct Run {
                            run_id: RunId,
                            state: Option<WorkflowRunState>,
                        }
                        let run = match result {
                            Some(result) => Some(serde_json::from_value::<Run>(result).ok()?),
                            None => None,
                        };
                        let id = match resource {
                            Some(id) => id.parse().ok()?,
                            None if !hub => run.as_ref()?.run_id.clone(),
                            None => return None,
                        };
                        if run.as_ref().is_some_and(|run| run.run_id != id)
                            || matches!(kind, Kind::StopRun { id: requested } if *requested != id)
                        {
                            return None;
                        }
                        let state = run.and_then(|run| run.state);
                        if !hub && state.is_none() {
                            return None;
                        }
                        Some(Receipt::Run { id, state })
                    }
                    Kind::Message { .. } => None,
                }
            }
        }
    }
}

pub enum Failure {
    Retry,
    Unknown,
    Rejected(ClientError),
}

impl From<ClientError> for Failure {
    fn from(error: ClientError) -> Self {
        match problem(&error) {
            Some(ErrorCode::DeliveryUnknown) => Self::Unknown,
            Some(
                ErrorCode::OperationInProgress | ErrorCode::Overloaded | ErrorCode::RateLimited,
            ) => Self::Retry,
            Some(ErrorCode::InternalError) => Self::Retry,
            Some(_) => Self::Rejected(error),
            None if matches!(
                error,
                ClientError::UnexpectedStatus {
                    status: 404 | 405 | 501
                }
            ) =>
            {
                Self::Rejected(error)
            }
            None => Self::Retry,
        }
    }
}
