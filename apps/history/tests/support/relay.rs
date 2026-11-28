use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::get,
};
use cooplet_protocol::EventsPage;
use futures_util::{StreamExt, stream};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

use super::{Server, TestResult, WAIT};

pub struct Relay {
    server: Server,
    observed: mpsc::UnboundedReceiver<Observation>,
}

pub struct Observation {
    pub uri: Uri,
    pub status: StatusCode,
    pub page: Option<EventsPage>,
    release: oneshot::Sender<()>,
}

impl Observation {
    pub fn release(self) -> TestResult {
        self.release
            .send(())
            .map_err(|_| "relay response was dropped".into())
    }
}

#[derive(Clone)]
struct Upstream {
    origin: String,
    client: reqwest::Client,
    observed: mpsc::UnboundedSender<Observation>,
}

impl Relay {
    pub async fn start(origin: &str) -> TestResult<Self> {
        let (send, observed) = mpsc::unbounded_channel();
        let upstream = Upstream {
            origin: origin.to_owned(),
            client: reqwest::Client::builder().no_proxy().build()?,
            observed: send,
        };
        let server =
            Server::start(Router::new().fallback(get(forward)).with_state(upstream)).await?;
        Ok(Self { server, observed })
    }

    pub fn origin(&self) -> &str {
        &self.server.origin
    }

    pub async fn next(&mut self) -> TestResult<Observation> {
        timeout(WAIT, self.observed.recv())
            .await?
            .ok_or_else(|| "relay observation channel closed".into())
    }
}

async fn forward(State(up): State<Upstream>, uri: Uri, headers: HeaderMap) -> Response {
    match forward_response(up, uri, headers).await {
        Ok(response) => response,
        Err(error) => {
            eprintln!("test relay failed: {error}");
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}

async fn forward_response(up: Upstream, uri: Uri, headers: HeaderMap) -> TestResult<Response> {
    let mut request = up.client.get(format!("{}{}", up.origin, uri));
    for name in [
        header::AUTHORIZATION,
        header::ACCEPT,
        cooplet_client::X_COOPLET_HUB,
    ] {
        if let Some(value) = headers.get(&name) {
            request = request.header(name, value);
        }
    }
    let upstream = request.send().await?;
    let status = upstream.status();
    let mut response = Response::builder().status(status);
    if let Some(content_type) = upstream.headers().get(header::CONTENT_TYPE) {
        response = response.header(header::CONTENT_TYPE, content_type);
    }
    let path = uri.path();
    let body = match path {
        "/v1/events" => {
            let bytes = upstream.bytes().await?;
            let page = status
                .is_success()
                .then(|| serde_json::from_slice(&bytes))
                .transpose()?;
            let (release, gate) = oneshot::channel();
            up.observed
                .send(Observation {
                    uri,
                    status,
                    page,
                    release,
                })
                .map_err(|_| "relay closed")?;
            gate.await?;
            Body::from(bytes)
        }
        "/v1/events/stream" => {
            let (release, gate) = oneshot::channel();
            up.observed
                .send(Observation {
                    uri,
                    status,
                    page: None,
                    release,
                })
                .map_err(|_| "relay closed")?;
            Body::from_stream(
                stream::once(async move {
                    let _ = gate.await;
                    Ok::<_, reqwest::Error>(Bytes::new())
                })
                .chain(upstream.bytes_stream()),
            )
        }
        _ => Body::from_stream(upstream.bytes_stream()),
    };
    Ok(response.body(body)?)
}
