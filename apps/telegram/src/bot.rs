mod wire;

use std::{net::SocketAddrV4, path::Path, time::Duration};

use cooplet_platform::{PrivateFs, random_bytes};
use reqwest::{Client, RequestBuilder, Response, multipart};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use url::Url;

use crate::text::{TOPIC_LIMIT, truncate};

pub use wire::{
    BotInfo, Button, Callback, Document, Message, MessageContext, ReplyMarkup, ReplyParameters,
    SendText, Update,
};
use wire::{Envelope, RemoteFile, Topic};

const ORIGIN: &str = "https://api.telegram.org";
const MAX_JSON: usize = 8 * 1024 * 1024;

struct BotToken(String);

impl BotToken {
    fn read(path: &Path) -> crate::Result<Self> {
        let bytes = PrivateFs::read_private_file(path, 512)?;
        let raw = std::str::from_utf8(&bytes).map_err(|_| "Invalid Telegram token")?;
        let raw = raw.trim_end_matches(['\r', '\n']);
        let (id, secret) = raw.split_once(':').ok_or("Invalid Telegram token")?;
        if id.parse::<i64>().is_ok_and(|id| id > 0)
            && id.bytes().all(|byte| byte.is_ascii_digit())
            && !secret.is_empty()
            && secret
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return Ok(Self(raw.to_owned()));
        }
        Err("Invalid Telegram token".into())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Telegram delivery outcome is unknown")]
    Unknown,
    #[error("Telegram rejected the request ({0})")]
    Rejected(u16),
    #[error("Telegram message is not modified")]
    NotModified,
    #[error("Telegram topic is unavailable")]
    TopicUnavailable,
    #[error("Telegram original message is unavailable")]
    MessageMissing,
    #[error("The owner blocked the bot or deactivated the chat")]
    Blocked,
    #[error("Telegram bot already has a poller or webhook")]
    Conflict,
    #[error("Telegram rate limit")]
    RateLimited(Duration),
}

pub struct Bot {
    http: Client,
    token: BotToken,
    origin: Url,
}

impl Bot {
    pub fn new(raw_origin: &str, path: &Path) -> crate::Result<Self> {
        if raw_origin != ORIGIN
            && !raw_origin
                .strip_prefix("http://")
                .and_then(|raw| raw.parse::<SocketAddrV4>().ok())
                .is_some_and(|address| address.ip().is_loopback() && address.port() > 0)
        {
            return Err(
                "Telegram Bot API origin must be the cloud API or an explicit loopback address"
                    .into(),
            );
        }
        let origin = Url::parse(raw_origin).map_err(|_| "Invalid Telegram Bot API origin")?;
        let http = Client::builder()
            .use_rustls_tls()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(40))
            .timeout(Duration::from_secs(180))
            .build()
            .map_err(|_| "Could not initialize the Telegram HTTP client")?;
        Ok(Self {
            http,
            token: BotToken::read(path)?,
            origin,
        })
    }

    fn request(&self, method: &str) -> RequestBuilder {
        let mut url = self.origin.clone();
        url.set_path(&format!("/bot{}/{method}", self.token.0));
        self.http.post(url)
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        payload: &impl Serialize,
    ) -> Result<T, Error> {
        response(self.request(method).json(payload)).await
    }

    pub async fn get_me(&self) -> Result<BotInfo, Error> {
        let me: BotInfo = self.call("getMe", &json!({})).await?;
        if !me.is_bot || me.id <= 0 {
            return Err(Error::Unknown);
        }
        Ok(me)
    }

    pub async fn set_commands(&self) -> Result<(), Error> {
        let commands = [
            ("start", "Connect this private chat"),
            ("status", "Show targets and delivery status"),
            ("new", "Start an agent"),
            ("bind", "Bind this topic to an agent or thread"),
            ("use", "Select a target for new messages"),
            ("stop", "Stop an agent or cancel a workflow run"),
            ("workflow", "Run a workflow"),
        ]
        .map(|(command, description)| json!({ "command": command, "description": description }));
        loop {
            match self
                .call::<bool>("setMyCommands", &json!({ "commands": commands }))
                .await
            {
                Ok(true) => return Ok(()),
                Ok(false) => return Err(Error::Unknown),
                Err(Error::RateLimited(delay)) => tokio::time::sleep(delay).await,
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn updates(&self, offset: Option<i64>) -> Result<Vec<Update>, Error> {
        #[derive(Serialize)]
        struct Poll {
            #[serde(skip_serializing_if = "Option::is_none")]
            offset: Option<i64>,
            timeout: u8,
            allowed_updates: [&'static str; 2],
        }
        self.call(
            "getUpdates",
            &Poll {
                offset,
                timeout: 25,
                allowed_updates: ["message", "callback_query"],
            },
        )
        .await
    }

    pub async fn answer_callback(&self, id: &str, notice: Option<&str>) -> Result<(), Error> {
        let mut request = json!({ "callback_query_id": id });
        if let Some(notice) = notice {
            request["text"] = json!(notice);
        }
        self.call::<bool>("answerCallbackQuery", &request)
            .await
            .map(|_| ())
    }

    pub async fn create_topic(&self, chat: i64, name: &str) -> Result<i64, Error> {
        let topic: Topic = self
            .call(
                "createForumTopic",
                &json!({ "chat_id": chat, "name": truncate(name, TOPIC_LIMIT) }),
            )
            .await?;
        if topic.message_thread_id <= 0 {
            return Err(Error::Unknown);
        }
        Ok(topic.message_thread_id)
    }

    pub async fn send_text(&self, request: &SendText<'_>, topic: i64) -> Result<i64, Error> {
        let sent = self.call("sendMessage", request).await?;
        message_receipt(sent, request.chat_id, topic)
    }

    pub async fn edit_text(
        &self,
        chat: i64,
        topic: i64,
        message: i64,
        text: &str,
        markup: ReplyMarkup,
    ) -> Result<(), Error> {
        let result = self
            .call::<MessageContext>(
                "editMessageText",
                &json!({
                    "chat_id": chat, "message_id": message, "text": text, "reply_markup": markup
                }),
            )
            .await;
        match result {
            Ok(result)
                if result.matches(chat, topic)
                    && result.message_id == message
                    && result
                        .text
                        .as_deref()
                        .is_some_and(|returned| normalize(returned) == normalize(text)) =>
            {
                Ok(())
            }
            Err(Error::NotModified) => Ok(()),
            Ok(_) => Err(Error::Unknown),
            Err(error) => Err(error),
        }
    }

    pub async fn get_file(&self, file_id: &str) -> Result<(Response, Option<u64>), Error> {
        let remote: RemoteFile = self.call("getFile", &json!({ "file_id": file_id })).await?;
        let path = remote.file_path.ok_or(Error::Unknown)?;
        let mut url = self.origin.clone();
        {
            let mut segments = url.path_segments_mut().map_err(|_| Error::Unknown)?;
            segments
                .clear()
                .push("file")
                .push(&format!("bot{}", self.token.0));
            for segment in path.split('/') {
                if segment.is_empty() || segment == "." || segment == ".." {
                    return Err(Error::Unknown);
                }
                segments.push(segment);
            }
        }
        let response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|_| Error::Unknown)?;
        if !response.status().is_success() {
            return Err(Error::Rejected(response.status().as_u16()));
        }
        Ok((response, remote.file_size))
    }

    pub async fn send_document(
        &self,
        chat: i64,
        topic: i64,
        caption: &str,
        document: multipart::Part,
    ) -> Result<i64, Error> {
        let mut form = multipart::Form::new()
            .text("chat_id", chat.to_string())
            .part("document", document);
        if !caption.is_empty() {
            form = form.text("caption", caption.to_owned());
        }
        if topic > 0 {
            form = form.text("message_thread_id", topic.to_string());
        }
        let sent = response(self.request("sendDocument").multipart(form)).await?;
        message_receipt(sent, chat, topic)
    }
}

fn message_receipt(message: MessageContext, chat: i64, topic: i64) -> Result<i64, Error> {
    if message.message_id <= 0 || !message.matches(chat, topic) {
        return Err(Error::Unknown);
    }
    Ok(message.message_id)
}

fn normalize(text: &str) -> String {
    text.replace("\r\n", "\n").trim().to_owned()
}

async fn response<T: DeserializeOwned>(request: RequestBuilder) -> Result<T, Error> {
    // The token is part of method and file URLs. Never retain a reqwest error
    // or include a peer-controlled description in a diagnostic.
    let mut response = request.send().await.map_err(|_| Error::Unknown)?;
    let status = response.status();
    if status.is_server_error() {
        return Err(Error::Unknown);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Unknown)? {
        if chunk.len() > MAX_JSON - body.len() {
            return Err(Error::Unknown);
        }
        body.extend_from_slice(&chunk);
    }
    let envelope: Envelope<T> = serde_json::from_slice(&body).map_err(|_| Error::Unknown)?;
    if envelope.ok && status.is_success() {
        return envelope.result.ok_or(Error::Unknown);
    }
    if envelope.ok {
        return Err(Error::Unknown);
    }
    let code = envelope.error_code.unwrap_or(status.as_u16());
    Err(classify(
        code,
        envelope.description.as_deref().unwrap_or_default(),
        envelope.parameters.and_then(|params| params.retry_after),
    ))
}

fn classify(code: u16, description: &str, retry_after: Option<u64>) -> Error {
    let description = description.to_ascii_lowercase();
    match code {
        400 if description.contains("message is not modified") => Error::NotModified,
        400 if [
            "message thread not found",
            "topic_deleted",
            "topic_closed",
            "topic was deleted",
            "topic is closed",
        ]
        .into_iter()
        .any(|part| description.contains(part)) =>
        {
            Error::TopicUnavailable
        }
        400 if [
            "message to edit not found",
            "message to be replied not found",
            "message to be replied to not found",
            "reply message not found",
        ]
        .into_iter()
        .any(|part| description.contains(part)) =>
        {
            Error::MessageMissing
        }
        403 if [
            "bot was blocked",
            "user is deactivated",
            "user was deactivated",
            "bot can't initiate conversation",
        ]
        .into_iter()
        .any(|part| description.contains(part)) =>
        {
            Error::Blocked
        }
        409 => Error::Conflict,
        429 => {
            let mut jitter = [0u8; 1];
            let _ = random_bytes(&mut jitter);
            Error::RateLimited(
                Duration::from_secs(retry_after.unwrap_or(5).clamp(1, 300))
                    + Duration::from_millis(u64::from(jitter[0])),
            )
        }
        400..=499 => Error::Rejected(code),
        _ => Error::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_keeps_descriptions_out_of_diagnostics() {
        let planted = "Fixture:123_private_token";
        for (code, description, expected) in [
            (
                400,
                "Bad Request: message is not modified",
                "Telegram message is not modified",
            ),
            (
                400,
                "Bad Request: TOPIC_DELETED",
                "Telegram topic is unavailable",
            ),
            (
                400,
                "Bad Request: message to be replied to not found",
                "Telegram original message is unavailable",
            ),
            (
                403,
                "Forbidden: bot was blocked by the user",
                "The owner blocked the bot or deactivated the chat",
            ),
            (
                409,
                "Conflict: other getUpdates request",
                "Telegram bot already has a poller or webhook",
            ),
            (502, "Bad gateway", "Telegram delivery outcome is unknown"),
        ] {
            let error = classify(code, &format!("{description}: {planted}"), None);
            assert_eq!(error.to_string(), expected);
            assert!(!format!("{error:?}").contains(planted));
        }
    }

    #[test]
    fn throttling_has_a_bounded_delay_with_a_default() -> crate::Result<()> {
        for (retry, seconds) in [(None, 5), (Some(0), 1), (Some(90), 90), (Some(301), 300)] {
            let Error::RateLimited(delay) = classify(429, "Too Many Requests", retry) else {
                return Err("expected a rate limit".into());
            };
            assert!(
                (Duration::from_secs(seconds)..Duration::from_secs(seconds + 1)).contains(&delay)
            );
        }
        Ok(())
    }

    #[test]
    fn general_and_question_shapes_are_exclusive() -> crate::Result<()> {
        let mut send = SendText::new(1, 0, "Question");
        send.reply_markup = Some(ReplyMarkup::force_reply());
        send.reply_parameters = Some(ReplyParameters {
            message_id: 2,
            allow_sending_without_reply: false,
        });
        assert_eq!(
            serde_json::to_value(send)?,
            json!({
                "chat_id": 1, "text": "Question", "reply_markup": {"force_reply": true},
                "reply_parameters": {"message_id": 2, "allow_sending_without_reply": false}
            })
        );
        assert_eq!(
            serde_json::to_value(ReplyMarkup::inline(Vec::new()))?,
            json!({"inline_keyboard": []})
        );
        assert!(Button::new("Too long", "📬".repeat(17)).is_none());
        assert_eq!(
            serde_json::to_value(Button::new("Submit", "q:999999999:submit".to_owned()))?["callback_data"],
            "q:999999999:submit"
        );
        assert_eq!(normalize("  one\r\ntwo  "), "one\ntwo");
        Ok(())
    }
}
