use std::{collections::BTreeMap, net::SocketAddrV4, time::Duration};

use cooplet_client::{
    BearerToken, ClientConfig, ClientError, CoopletClient, Destination, api_path,
};
use cooplet_platform::PrivateFs;
use cooplet_protocol::{
    AnswerPayload, InfoResponse, MessageId, NodeId, ParticipantId, ParticipantKind,
    ParticipantState, PrincipalKind, ServiceScope, SourceId, ThreadId, ThreadReadResponse,
    ThreadStatus, ThreadSummary, WhoamiResponse,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use url::Url;

use crate::{Connect, Result};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Target {
    Participant { node: Option<NodeId>, id: String },
    Thread { id: ThreadId },
}

impl Target {
    pub fn key(&self) -> String {
        match self {
            Self::Participant {
                node: Some(node),
                id,
            } => format!("{node}/{id}"),
            Self::Participant { node: None, id } => id.clone(),
            Self::Thread { id } => id.to_string(),
        }
    }
}

#[derive(Deserialize)]
struct OperatorCredential {
    node_id: NodeId,
    participant_id: ParticipantId,
    endpoint: String,
    token: String,
}

pub struct Source {
    pub id: SourceId,
    pub actor_id: String,
    pub participant_id: ParticipantId,
    pub client: CoopletClient,
    pub endpoint: Url,
    local_name: Option<String>,
    workspaces: BTreeMap<NodeId, String>,
}

impl Source {
    pub async fn connect(connect: Connect) -> Result<Self> {
        let mut workspaces = BTreeMap::new();
        let (client, endpoint, id, expected_participant, local_name) = match connect {
            Connect::Node {
                operator_credential,
                workspace_dir,
            } => {
                let bytes = PrivateFs::read_private_file(&operator_credential, 4096)?;
                let creds: OperatorCredential = serde_json::from_slice(&bytes)
                    .map_err(|_| "Invalid Node operator credential")?;
                let address = creds
                    .endpoint
                    .strip_prefix("http://")
                    .and_then(|address| address.parse::<SocketAddrV4>().ok())
                    .filter(|address| address.ip().is_loopback() && address.port() > 0)
                    .ok_or("Node operator endpoint must be literal IPv4 loopback")?;
                if creds.endpoint != format!("http://{address}") {
                    return Err("Invalid Node operator endpoint".into());
                }
                let endpoint = Url::parse(&creds.endpoint)?;
                let client = client(&endpoint, Destination::LocalNode, &creds.token)?;
                let InfoResponse::Node(info) = client.info().await? else {
                    return Err("Node operator endpoint did not identify a Node".into());
                };
                if creds.node_id != info.node_id || info.protocol_version != 1 {
                    return Err("Node operator endpoint identity mismatch".into());
                }
                if let Some(dir) = workspace_dir {
                    workspaces.insert(creds.node_id.clone(), dir);
                }
                (
                    client,
                    endpoint,
                    creds.node_id.into(),
                    Some(creds.participant_id),
                    Some(info.display_name),
                )
            }
            Connect::Hub {
                endpoint,
                hub_id,
                bearer_file,
                workspace,
            } => {
                for spec in workspace {
                    let (id, dir) = spec
                        .split_once('=')
                        .filter(|(_, dir)| !dir.is_empty())
                        .ok_or("Expected --workspace NODE_ID=PATH")?;
                    if workspaces.insert(id.parse()?, dir.to_owned()).is_some() {
                        return Err("Multiple workspace defaults for one Node".into());
                    }
                }
                let bytes = PrivateFs::read_private_file(&bearer_file, 4096)?;
                let token = std::str::from_utf8(&bytes).map_err(|_| "Invalid Hub bearer file")?;
                let destination = Destination::Hub {
                    expected_hub_id: hub_id.clone(),
                };
                let client = client(&endpoint, destination, token.trim_end_matches(['\r', '\n']))?;
                client.verify_hub_identity().await?;
                (client, endpoint, hub_id.into(), None, None)
            }
        };
        let identity = client.whoami().await?;
        let participant_id = verify_identity(&id, &identity)?;
        if expected_participant
            .as_ref()
            .is_some_and(|expected| expected != &participant_id)
        {
            return Err("Node operator participant identity mismatch".into());
        }
        Ok(Self {
            id,
            actor_id: identity.actor_id,
            participant_id,
            client,
            endpoint,
            local_name,
            workspaces,
        })
    }

    pub fn is_hub(&self) -> bool {
        matches!(self.id, SourceId::Hub(_))
    }

    pub fn workspace(&self, node: &NodeId) -> Option<&str> {
        self.workspaces.get(node).map(String::as_str)
    }

    /// Revalidate before delivering a new projection or using a cached route.
    pub async fn authorize(&self) -> Result<bool> {
        if let SourceId::Node(id) = &self.id {
            let info = self.client.info().await?;
            if !matches!(info, InfoResponse::Node(info) if info.node_id == *id && info.protocol_version == 1)
            {
                return Err("Node no longer identifies the expected source".into());
            }
        }
        let identity = self.client.whoami().await?;
        let participant = verify_identity(&self.id, &identity)?;
        if self.actor_id != identity.actor_id || self.participant_id != participant {
            return Err("Cooplet principal identity changed".into());
        }
        Ok(!self.is_hub() || identity.scopes.contains(&ServiceScope::Manage))
    }

    pub async fn catalog(&self) -> Result<Catalog> {
        let manage = self.authorize().await?;
        let participants = self.pages("/v1/participants").await?;
        let (nodes, threads) = match &self.id {
            SourceId::Node(id) => (
                vec![Node {
                    node_id: id.clone(),
                    display_name: self.local_name.clone().unwrap_or_else(|| id.to_string()),
                    status: "online".to_owned(),
                }],
                Vec::new(),
            ),
            SourceId::Hub(_) => (
                self.pages("/v1/nodes").await?,
                self.pages("/v1/threads").await?,
            ),
        };
        Ok(Catalog {
            participants,
            nodes,
            threads,
            manage,
        })
    }

    pub async fn existing_answer(
        &self,
        target: &Target,
        question: &MessageId,
        answer: &MessageId,
    ) -> Result<Option<AnswerPayload>> {
        if let Target::Thread { id } = target {
            let path = api_path(&["threads", id.as_str()])?;
            let thread: ThreadSummary = self.client.get_json(&path, &[]).await?;
            let path = api_path(&["threads", id.as_str(), "posts"])?;
            // The answer normally sits at the head when a second responder
            // loses the race. The EventBus also supplies the exact answer.
            let query = [
                (
                    "since_seq",
                    thread
                        .head_seq
                        .saturating_sub(100)
                        .max(thread.floor_seq)
                        .to_string(),
                ),
                ("limit", "100".to_owned()),
            ];
            let page: ThreadReadResponse = self.client.get_json(&path, &query).await?;
            return Ok(page
                .posts
                .into_iter()
                .find(|post| {
                    post.post_id == *answer && post.in_reply_to_post_id.as_ref() == Some(question)
                })
                .and_then(|post| post.answer));
        }

        #[derive(Deserialize)]
        struct AnswerMessage {
            message_id: MessageId,
            in_reply_to: Option<MessageId>,
            answer: Option<AnswerPayload>,
        }
        let path = api_path(&["messages", answer.as_str()])?;
        let message: AnswerMessage = self.client.get_json(&path, &[]).await?;
        Ok(message.answer.filter(|_| {
            message.message_id == *answer && message.in_reply_to.as_ref() == Some(question)
        }))
    }

    async fn pages<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>> {
        let mut items = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut query = vec![("limit", "100".to_owned())];
            if let Some(cursor) = &after {
                query.push(("after", cursor.clone()));
            }
            let page: Page<T> = self.client.get_json(path, &query).await?;
            items.extend(page.items);
            let Some(next) = page.next_after else {
                return Ok(items);
            };
            if after.as_ref().is_some_and(|after| next <= *after) {
                return Err("Cooplet catalog did not advance its page cursor".into());
            }
            after = Some(next);
        }
    }
}

fn client(endpoint: &Url, destination: Destination, token: &str) -> Result<CoopletClient> {
    let mut config = ClientConfig::new(
        endpoint.clone(),
        destination,
        Some(BearerToken::new(token)?),
    );
    // Hub bridge commands can legitimately take longer than an ordinary read.
    config.request_timeout = Duration::from_secs(80);
    Ok(CoopletClient::new(config)?)
}

fn verify_identity(id: &SourceId, identity: &WhoamiResponse) -> Result<ParticipantId> {
    let valid = match id {
        SourceId::Node(id) => {
            identity.principal_kind == PrincipalKind::Operator
                && identity.node_id.as_ref() == Some(id)
        }
        SourceId::Hub(_) => {
            identity.principal_kind == PrincipalKind::HumanMember
                && identity.node_id.is_none()
                && identity
                    .scopes
                    .iter()
                    .any(|scope| matches!(scope, ServiceScope::Collaborate | ServiceScope::Manage))
        }
    };
    if !valid || identity.actor_id.is_empty() {
        return Err("Expected a local operator or a non-admin human Hub bearer with collaborate or manage scope".into());
    }
    identity
        .participant_id
        .clone()
        .ok_or_else(|| "Cooplet identity lacks a participant".into())
}

#[derive(Deserialize)]
struct Page<T> {
    items: Vec<T>,
    next_after: Option<String>,
}

#[derive(Deserialize)]
pub struct Node {
    pub node_id: NodeId,
    pub display_name: String,
    pub status: String,
}

#[derive(Deserialize)]
pub struct Participant {
    pub node_id: Option<NodeId>,
    pub participant_id: ParticipantId,
    pub kind: ParticipantKind,
    pub name: String,
    pub state: ParticipantState,
    pub workspace_dir: Option<String>,
    pub approval_id: Option<String>,
    pub can_respond_remotely: Option<bool>,
    pub action_hint: Option<String>,
    pub summary: Option<String>,
}

impl Participant {
    pub fn target(&self) -> Target {
        Target::Participant {
            node: self.node_id.clone(),
            id: self.participant_id.to_string(),
        }
    }
}

#[derive(Deserialize)]
pub struct Thread {
    pub thread_id: ThreadId,
    pub title: String,
    pub status: ThreadStatus,
}

pub struct Catalog {
    pub participants: Vec<Participant>,
    pub nodes: Vec<Node>,
    pub threads: Vec<Thread>,
    pub manage: bool,
}

impl Catalog {
    pub fn participant(&self, target: &Target) -> Option<&Participant> {
        let Target::Participant { node, id } = target else {
            return None;
        };
        self.participants
            .iter()
            .find(|p| p.node_id == *node && p.participant_id.as_str() == id)
    }

    pub fn thread(&self, target: &Target) -> Option<&Thread> {
        let Target::Thread { id } = target else {
            return None;
        };
        self.threads.iter().find(|thread| thread.thread_id == *id)
    }

    pub fn label(&self, target: &Target) -> Option<String> {
        if let Some(thread) = self.thread(target) {
            return Some(format!("#{}", thread.title));
        }
        self.participant(target).map(|p| p.name.clone())
    }

    pub fn node(&self, id: &NodeId) -> Option<&Node> {
        self.nodes
            .iter()
            .find(|node| node.node_id == *id && node.status != "revoked")
    }

    pub fn selectable(&self, target: &Target) -> bool {
        match target {
            Target::Thread { .. } => self
                .thread(target)
                .is_some_and(|t| t.status == ThreadStatus::Open),
            Target::Participant { node, .. } => {
                self.participant(target)
                    .is_some_and(|p| p.kind == ParticipantKind::Agent)
                    && node.as_ref().is_none_or(|id| self.node(id).is_some())
            }
        }
    }

    pub fn qualified(&self, p: &Participant) -> String {
        if let Some(id) = &p.node_id {
            return format!("{id}/{}", p.name);
        }
        p.name.clone()
    }

    pub fn resolve(&self, name: &str) -> std::result::Result<Target, String> {
        let mut matches = Vec::new();
        let mut choices = Vec::new();
        for participant in &self.participants {
            let target = participant.target();
            if !self.selectable(&target) {
                continue;
            }
            let qualified = self.qualified(participant);
            let named_node = participant
                .node_id
                .as_ref()
                .and_then(|id| self.node(id))
                .map(|node| format!("{}/{}", node.display_name, participant.name));
            if name == participant.name
                || name == qualified
                || name == target.key()
                || named_node.as_deref() == Some(name)
                || (participant.node_id.is_some() && name == participant.participant_id.as_str())
            {
                choices.push(format!("{qualified} ({})", target.key()));
                matches.push(target);
            }
        }
        for thread in &self.threads {
            let label = format!("#{}", thread.title);
            if thread.status == ThreadStatus::Open
                && (name == thread.thread_id.as_str() || name == label || name == thread.title)
            {
                matches.push(Target::Thread {
                    id: thread.thread_id.clone(),
                });
                choices.push(format!("{label} ({})", thread.thread_id));
            }
        }
        match matches.len() {
            0 => Err(
                "No visible agent or open thread matches that name. Use /status to list targets."
                    .to_owned(),
            ),
            1 => matches
                .pop()
                .ok_or_else(|| "Target is no longer available.".to_owned()),
            _ => Err(format!(
                "That name is ambiguous. Choose one of: {}",
                choices.join(", ")
            )),
        }
    }
}

pub fn problem(error: &ClientError) -> Option<cooplet_protocol::ErrorCode> {
    match error {
        ClientError::Problem(detail) => Some(detail.code),
        _ => None,
    }
}
