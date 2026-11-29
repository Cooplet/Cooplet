use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use bytes::{Buf, Bytes};
use cooplet_client::{
    BlobDownload, BlobUploadOutcome, BlobUploadSpec, ClientError, UploadVerification,
};
use cooplet_protocol::{AttachmentRef, SourceId, validate_attachment_name, validate_media_type};
use futures_util::{Stream, stream};
use reqwest::{Body, multipart};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

use crate::{
    bot::{Bot, Document, Error},
    source::Source,
};

pub const CLOUD_DOWNLOAD_LIMIT: u64 = 20 * 1024 * 1024;
pub const CLOUD_SEND_LIMIT: u64 = 50 * 1024 * 1024;
const BLOCK: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    #[error(
        "Telegram can download files up to 20 MiB. Upload the file with cooplet blob put and send it through Cooplet."
    )]
    TooLarge,
    #[error("The file download was incomplete or invalid. Send the document again.")]
    Invalid,
    #[error(transparent)]
    Telegram(#[from] Error),
    #[error(transparent)]
    Cooplet(#[from] ClientError),
}

pub async fn upload(
    bot: &Bot,
    source: &Source,
    doc: &Document,
    key: &str,
) -> Result<AttachmentRef, UploadError> {
    if doc
        .file_size
        .is_some_and(|size| size > CLOUD_DOWNLOAD_LIMIT)
    {
        return Err(UploadError::TooLarge);
    }
    let (response, reported) = bot.get_file(&doc.file_id).await?;
    let mut length = doc.file_size;
    for candidate in [reported, response.content_length()].into_iter().flatten() {
        if candidate > CLOUD_DOWNLOAD_LIMIT {
            return Err(UploadError::TooLarge);
        }
        if length.is_some_and(|length| length != candidate) {
            return Err(UploadError::Invalid);
        }
        length = Some(candidate);
    }
    let filename = doc
        .file_name
        .as_deref()
        .filter(|name| validate_attachment_name(name).is_ok())
        .unwrap_or("document.bin")
        .to_owned();
    let mime_type = doc
        .mime_type
        .as_deref()
        .filter(|mime| validate_media_type(mime).is_ok())
        .unwrap_or("application/octet-stream")
        .to_owned();
    let reader = CloudFile {
        stream: Box::pin(response.bytes_stream()),
        pending: Bytes::new(),
        size: 0,
    };
    let spec = BlobUploadSpec {
        filename,
        mime_type,
        verification: UploadVerification::LocalSha256,
        expected_sha256: None,
        idempotency_key: Some(key.to_owned()),
        content_length: length,
        participant_id: None,
    };
    match source.client.upload_blob(spec, reader).await? {
        BlobUploadOutcome::VerifiedLocal(attachment) => Ok(attachment),
        _ => Err(UploadError::Invalid),
    }
}

type Chunks = Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>;

struct CloudFile {
    stream: Chunks,
    pending: Bytes,
    size: u64,
}

impl AsyncRead for CloudFile {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        while self.pending.is_empty() {
            match std::task::ready!(self.stream.as_mut().poll_next(cx)) {
                Some(Ok(chunk)) => {
                    self.size = self.size.saturating_add(chunk.len() as u64);
                    if self.size > CLOUD_DOWNLOAD_LIMIT {
                        return Poll::Ready(Err(io::Error::other("Telegram file exceeds 20 MiB")));
                    }
                    self.pending = chunk;
                }
                Some(Err(_)) => {
                    return Poll::Ready(Err(io::Error::other("Telegram file download failed")));
                }
                None => return Poll::Ready(Ok(())),
            }
        }
        let count = out.remaining().min(self.pending.len());
        out.put_slice(&self.pending[..count]);
        self.pending.advance(count);
        Poll::Ready(Ok(()))
    }
}

pub async fn outgoing_part(
    source: &Source,
    attachment: &AttachmentRef,
) -> Result<OutgoingFile, ClientError> {
    attachment
        .validate()
        .map_err(|_| ClientError::InvalidInput("invalid attachment reference".into()))?;
    let download = source
        .client
        .open_blob_download(
            &attachment.blob_id,
            Some(&attachment.sha256),
            attachment.size_bytes,
        )
        .await?;
    if let Some(actual) = download.content_length
        && actual != attachment.size_bytes
    {
        return Err(ClientError::BlobLengthMismatch {
            expected: attachment.size_bytes,
            actual,
        });
    }

    let verified = Arc::new(AtomicBool::new(false));
    let reader = VerifiedDownload {
        remaining: attachment.size_bytes,
        download,
        sha256: Sha256::new(),
        verified: verified.clone(),
    };
    let chunks = stream::try_unfold(reader, VerifiedDownload::part);
    let part =
        multipart::Part::stream_with_length(Body::wrap_stream(chunks), attachment.size_bytes)
            .file_name(attachment.name.clone())
            .mime_str(&attachment.mime_type)
            .map_err(|_| ClientError::InvalidInput("invalid attachment MIME type".into()))?;
    Ok(OutgoingFile { part, verified })
}

pub struct OutgoingFile {
    part: multipart::Part,
    verified: Arc<AtomicBool>,
}

impl OutgoingFile {
    pub async fn send(self, bot: &Bot, chat: i64, topic: i64, caption: &str) -> Result<i64, Error> {
        let receipt = bot.send_document(chat, topic, caption, self.part).await?;
        if !self.verified.load(Ordering::Acquire) {
            return Err(Error::Unknown);
        }
        Ok(receipt)
    }
}

struct VerifiedDownload {
    remaining: u64,
    download: BlobDownload,
    sha256: Sha256,
    verified: Arc<AtomicBool>,
}

impl VerifiedDownload {
    async fn part(mut self) -> io::Result<Option<(Bytes, Self)>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let size = self.remaining.min(BLOCK as u64) as usize;
        let mut bytes = vec![0; size];
        self.download.read_exact(&mut bytes).await?;
        self.sha256.update(&bytes);
        self.remaining -= size as u64;
        if self.remaining == 0 {
            // Withhold the final block until the authoritative length and digest
            // have been checked. A short or corrupt file cannot complete the form.
            if self.download.read(&mut [0u8]).await? != 0
                || format!("{:x}", self.sha256.clone().finalize()) != self.download.expected_sha256
            {
                return Err(io::Error::other("Cooplet attachment verification failed"));
            }
            self.verified.store(true, Ordering::Release);
        }
        Ok(Some((Bytes::from(bytes), self)))
    }
}

pub fn download_hint(source: &Source, attachment: &AttachmentRef) -> String {
    let id = &attachment.blob_id;
    let get = match &source.id {
        SourceId::Node(_) => {
            format!("cooplet --state-dir <node-state> blob get {id} --output <file>")
        }
        SourceId::Hub(hub) => format!(
            "curl --fail -H \"Authorization: Bearer $COOPLET_HUB_TOKEN\" -H 'X-Cooplet-Hub: {hub}' '{}/v1/blobs/{id}' -o <file>",
            source.endpoint.as_str().trim_end_matches('/'),
        ),
    };
    format!(
        "Attachment {} ({} bytes)\nDownload from Cooplet with your authorized credential:\n{get}",
        attachment.name, attachment.size_bytes
    )
}
