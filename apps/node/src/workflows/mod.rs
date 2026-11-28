//! Run trusted project workflows in external JavaScript runtimes.

use axum::{
    Json,
    response::{IntoResponse, Response},
};
use cooplet_protocol::{AggregateType, ErrorCode, EventKind, OperationId, RunId};
use cooplet_storage::EventNotice;
use http::StatusCode;
use rusqlite::Transaction;
use serde::Serialize;
use serde_json::json;
use utoipa::ToSchema;

use crate::{error::NodeError, storage::append_event};

pub(crate) mod agents;
pub(crate) mod ask;
pub mod bundle;
pub mod discovery;
pub mod init;
pub mod launch;
pub mod lifecycle;
pub(crate) mod threads;

pub(crate) const MAX_RESULT_BYTES: usize = 3 * 1024 * 1024;
pub(crate) const RESULT_BODY_LIMIT: usize = 4 * 1024 * 1024;

#[derive(Serialize, ToSchema)]
pub(crate) struct PendingOperation {
    operation_id: OperationId,
}

pub(crate) fn pending_operation(operation_id: OperationId) -> Response {
    (
        StatusCode::ACCEPTED,
        Json(PendingOperation { operation_id }),
    )
        .into_response()
}

pub(crate) fn publish_operation_finished(
    tx: &Transaction<'_>,
    run_id: &RunId,
    operation_id: &OperationId,
    now: i64,
) -> rusqlite::Result<EventNotice> {
    append_event(
        tx,
        now,
        EventKind::WorkflowOperationFinished,
        AggregateType::WorkflowRun,
        run_id.as_str(),
        Some(run_id.as_str()),
        json!({ "operation_id": operation_id }),
    )
}

/// HTTP 401 on a scoped Node route signals rejection of the local run token.
/// Hub authorization is independent and cannot invalidate that token.
pub(crate) fn hub_problem(error: NodeError) -> NodeError {
    if error.0.status == ErrorCode::Unauthorized.status() {
        NodeError::new(
            ErrorCode::Forbidden,
            "The Hub rejected the workflow authorization",
        )
        .with_extension("reason", "hub_authorization_rejected")
    } else {
        error
    }
}
