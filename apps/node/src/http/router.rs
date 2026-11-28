use axum::{
    Extension, Router,
    body::{Body, HttpBody},
    extract::{DefaultBodyLimit, Request, State},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use cooplet_protocol::ErrorCode;
use http::{
    HeaderValue, Method, StatusCode,
    header::{CACHE_CONTROL, CONTENT_LENGTH, TRANSFER_ENCODING, X_CONTENT_TYPE_OPTIONS},
};

use crate::{
    error::{NodeError, Result},
    workflows::{RESULT_BODY_LIMIT, agents, ask, threads as workflow_threads},
};

use super::{
    NodeState, blobs, bridge, events,
    extract::{BodyLimit, buffer},
    problem::{invalid_request, payload_too_large},
    routes::*,
    threads, workflows,
};

const CONTROL_BODY_LIMIT: usize = 64 * 1024;
const ENROLL_BODY_LIMIT: usize = 128 * 1024;
const MESSAGE_BODY_LIMIT: usize = 2 * 1024 * 1024;
const THREAD_BODY_LIMIT: usize = 64 * 1024;

pub fn router(state: NodeState) -> Router {
    let messages = Router::new()
        .route("/v1/messages", post(send_message))
        .layer(DefaultBodyLimit::max(MESSAGE_BODY_LIMIT))
        .layer(Extension(BodyLimit(MESSAGE_BODY_LIMIT)));
    let enrollment = Router::new()
        .route("/v1/bridge/enroll", post(bridge::enroll))
        .layer(DefaultBodyLimit::max(ENROLL_BODY_LIMIT))
        .layer(Extension(BodyLimit(ENROLL_BODY_LIMIT)));
    let workflow_results = Router::new()
        .route(
            "/v1/workflows/runs/{run_id}/steps",
            get(workflows::steps::read_steps).post(workflows::steps::write_step),
        )
        .route(
            "/v1/workflows/runs/{run_id}/finish",
            post(workflows::finish),
        )
        .layer(middleware::from_fn_with_state(state.clone(), bound_get))
        .layer(DefaultBodyLimit::max(RESULT_BODY_LIMIT))
        .layer(Extension(BodyLimit(RESULT_BODY_LIMIT)));
    let workflow_agents = Router::new()
        .route("/v1/agents/run-once", post(agents::run_once))
        .route("/v1/workflows/runs/{run_id}/agents", post(agents::spawn))
        .route(
            "/v1/workflows/runs/{run_id}/agents/{participant_id}/run",
            post(agents::run),
        )
        .route(
            "/v1/workflows/runs/{run_id}/agents/{participant_id}/send",
            post(agents::send),
        )
        .route(
            "/v1/workflows/runs/{run_id}/agents/{participant_id}/stop",
            post(agents::stop),
        )
        .layer(DefaultBodyLimit::max(MESSAGE_BODY_LIMIT))
        .layer(Extension(BodyLimit(MESSAGE_BODY_LIMIT)));
    let threads = Router::new()
        .route("/v1/threads", get(threads::list).post(threads::create))
        .route("/v1/threads/{id}", get(threads::get))
        .route("/v1/threads/{id}/close", post(threads::close))
        .route(
            "/v1/threads/{id}/posts",
            get(threads::read).post(threads::post),
        )
        .route(
            "/v1/threads/{id}/pins/{pin_key}",
            axum::routing::put(threads::pin_set).delete(threads::pin_delete),
        )
        .route("/v1/threads/{id}/wait", post(threads::wait))
        .route("/v1/threads/{id}/members", get(threads::members))
        .route("/v1/threads/{id}/members/join", post(threads::join))
        .route("/v1/threads/{id}/members/leave", post(threads::leave))
        .route("/v1/threads/{id}/members/resume", post(threads::resume))
        .layer(middleware::from_fn_with_state(state.clone(), bound_get))
        .layer(DefaultBodyLimit::max(THREAD_BODY_LIMIT))
        .layer(Extension(BodyLimit(THREAD_BODY_LIMIT)));
    let control = Router::new()
        .route("/v1/info", get(info))
        .route("/v1/openapi.json", get(openapi))
        .route("/v1/health", get(health))
        .route("/v1/whoami", get(whoami))
        .route("/v1/participants", get(participants))
        .route("/v1/participants/{id}", get(participant))
        .route("/v1/agents", post(create_agent))
        .route("/v1/agents/{id}/resume", post(resume_agent))
        .route("/v1/agents/{id}/stop", post(stop_agent))
        .route("/v1/participants/{id}/approval", post(approval))
        .route("/v1/participants/{id}/attach-plan", get(attach_plan))
        .route("/v1/messages", get(messages_list))
        .route("/v1/messages/{id}", get(message_get))
        .route("/v1/events", get(events::list))
        .route("/v1/events/stream", get(events::stream))
        .route("/v1/blobs/{id}", get(blobs::get))
        .route("/v1/node/stop", post(stop_node))
        .route("/v1/workflows/runs", post(workflows::start))
        .route("/v1/workflows/runs/{run_id}", get(workflows::get))
        .route(
            "/v1/workflows/runs/{run_id}/cancel",
            post(workflows::cancel),
        )
        .route(
            "/v1/workflows/runs/{run_id}/resume",
            post(workflows::resume),
        )
        .route("/v1/workflows/runs/{run_id}/logs", post(workflows::log))
        .route(
            "/v1/workflows/runs/{run_id}/events/stream",
            get(events::workflow_stream),
        )
        .route(
            "/v1/workflows/runs/{run_id}/operations/{operation_id}",
            get(workflows::operation),
        )
        .route("/v1/workflows/runs/{run_id}/ask", post(ask::post))
        .route(
            "/v1/workflows/runs/{run_id}/threads",
            post(workflow_threads::create),
        )
        .route(
            "/v1/workflows/runs/{run_id}/threads/{id}/posts",
            get(workflow_threads::read).post(workflow_threads::post),
        )
        .route(
            "/v1/workflows/runs/{run_id}/threads/{id}/pins/{pin_key}",
            axum::routing::put(workflow_threads::pin),
        )
        .layer(middleware::from_fn_with_state(state.clone(), bound_get))
        .layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT))
        .layer(Extension(BodyLimit(CONTROL_BODY_LIMIT)))
        .merge(messages);
    let blobs = Router::new()
        .route("/v1/blobs", post(blobs::put))
        .route("/v1/bridge/blobs", post(blobs::relay))
        .layer(DefaultBodyLimit::disable());
    control
        .merge(enrollment)
        .merge(threads)
        .merge(blobs)
        .merge(workflow_results)
        .merge(workflow_agents)
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(middleware::from_fn(no_store))
        .with_state(state)
}

async fn bound_get(
    State(state): State<NodeState>,
    request: Request,
    next: Next,
) -> Result<Response> {
    if !matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::DELETE
    ) {
        return Ok(next.run(request).await);
    }
    let limit = request
        .extensions()
        .get::<BodyLimit>()
        .map_or(CONTROL_BODY_LIMIT, |limit| limit.0) as u64;
    if request.body().size_hint().lower() > limit {
        return Err(payload_too_large());
    }
    let mut lengths = request.headers().get_all(CONTENT_LENGTH).iter();
    let non_empty_length = match (lengths.next(), lengths.next()) {
        (None, _) => false,
        (Some(_), Some(_)) => true,
        (Some(value), None) => value.as_bytes() != b"0",
    };
    if request.headers().contains_key(TRANSFER_ENCODING) || non_empty_length {
        return Err(invalid_request(
            "GET, HEAD, and DELETE requests must not include a body",
        ));
    }
    let (parts, body) = request.into_parts();
    let bounded = Request::from_parts(parts.clone(), body);
    let bytes = buffer(bounded, &state).await?;
    if !bytes.is_empty() {
        return Err(invalid_request(
            "GET, HEAD, and DELETE requests must not include a body",
        ));
    }
    Ok(next.run(Request::from_parts(parts, Body::empty())).await)
}

async fn no_store(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    response
}

async fn not_found() -> NodeError {
    NodeError::new(ErrorCode::NotFound, "The Node route does not exist")
}

async fn method_not_allowed() -> NodeError {
    let mut error = invalid_request("The route does not support this HTTP method");
    error.0.status = StatusCode::METHOD_NOT_ALLOWED.as_u16();
    error
}
