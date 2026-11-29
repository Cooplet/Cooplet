use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub struct BotInfo {
    pub id: i64,
    pub is_bot: bool,
    pub username: Option<String>,
    #[serde(default)]
    pub has_topics_enabled: bool,
}

#[derive(Deserialize)]
pub struct Update {
    pub update_id: i64,
    pub message: Option<Message>,
    pub callback_query: Option<Callback>,
}

#[derive(Deserialize)]
pub struct User {
    pub id: i64,
    #[serde(default)]
    pub is_bot: bool,
}

#[derive(Deserialize)]
pub struct Chat {
    pub id: i64,
    #[serde(rename = "type")]
    pub kind: String,
}

#[derive(Deserialize)]
pub struct Message {
    #[serde(flatten)]
    pub context: MessageContext,
    pub from: Option<User>,
    pub caption: Option<String>,
    pub document: Option<Document>,
    pub reply_to_message: Option<MessageContext>,
    pub external_reply: Option<serde_json::Value>,
    pub forward_origin: Option<serde_json::Value>,
}

#[derive(Deserialize)]
pub struct MessageContext {
    pub message_id: i64,
    pub chat: Chat,
    pub message_thread_id: Option<i64>,
    pub date: Option<i64>,
    pub text: Option<String>,
}

impl MessageContext {
    pub fn topic(&self) -> i64 {
        self.message_thread_id.unwrap_or(0)
    }

    pub fn matches(&self, chat: i64, topic: i64) -> bool {
        self.chat.id == chat && self.chat.kind == "private" && self.topic() == topic
    }
}

#[derive(Deserialize)]
pub struct Callback {
    pub id: String,
    pub from: User,
    pub message: Option<MessageContext>,
    pub inline_message_id: Option<String>,
    pub data: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Document {
    pub file_id: String,
    pub file_name: Option<String>,
    pub mime_type: Option<String>,
    pub file_size: Option<u64>,
}

#[derive(Deserialize)]
pub struct RemoteFile {
    pub file_path: Option<String>,
    pub file_size: Option<u64>,
}

#[derive(Serialize)]
pub struct Button {
    pub text: String,
    callback_data: String,
}

impl Button {
    pub fn new(text: impl Into<String>, callback_data: String) -> Option<Self> {
        (1..=64).contains(&callback_data.len()).then(|| Self {
            text: text.into(),
            callback_data,
        })
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum ReplyMarkup {
    Inline { inline_keyboard: Vec<Vec<Button>> },
    ForceReply { force_reply: bool },
}

impl ReplyMarkup {
    pub fn inline(rows: Vec<Vec<Button>>) -> Self {
        Self::Inline {
            inline_keyboard: rows,
        }
    }

    pub fn force_reply() -> Self {
        Self::ForceReply { force_reply: true }
    }
}

#[derive(Serialize)]
pub struct ReplyParameters {
    pub message_id: i64,
    pub allow_sending_without_reply: bool,
}

#[derive(Serialize)]
pub struct SendText<'a> {
    pub chat_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_thread_id: Option<i64>,
    pub text: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_markup: Option<ReplyMarkup>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_parameters: Option<ReplyParameters>,
}

impl<'a> SendText<'a> {
    pub fn new(chat_id: i64, topic: i64, text: &'a str) -> Self {
        Self {
            chat_id,
            message_thread_id: (topic > 0).then_some(topic),
            text,
            reply_markup: None,
            reply_parameters: None,
        }
    }
}

#[derive(Deserialize)]
pub struct Topic {
    pub message_thread_id: i64,
}

#[derive(Deserialize)]
pub struct Envelope<T> {
    pub ok: bool,
    pub result: Option<T>,
    pub error_code: Option<u16>,
    pub description: Option<String>,
    pub parameters: Option<ResponseParameters>,
}

#[derive(Deserialize)]
pub struct ResponseParameters {
    pub retry_after: Option<u64>,
}
