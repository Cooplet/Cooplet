use axum::{Json as ResponseJson, extract::State};
use cooplet_protocol::{AggregateType, EventKind, RunId, WorkflowStepStatus};
use cooplet_storage::WriteOutcome;
use http::StatusCode;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::{IntoParams, ToSchema};

use super::{
    Caller, Json, NodeState, Path, RESULT_BODY_LIMIT, Result, append_event, checkpoint_conflict,
    decode, encode_result, json_encoded_len, now_ms, read_run, require_step_key, run_not_found,
};
use crate::{error::NodeError, http::Query};

const MAX_PAGE_ITEMS: usize = 500;
// A page adds an array, one cursor of at most 128 ASCII bytes, and JSON field names.
const MAX_PAGE_OVERHEAD: usize = 192;

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct StepQuery {
    /// Exclusive step key from the previous page.
    after: Option<String>,
    /// Read one checkpoint by its exact key. Mutually exclusive with after.
    key: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct StepView {
    step_key: String,
    status: WorkflowStepStatus,
    result_json: Value,
    created_at_ms: i64,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct StepPage {
    items: Vec<StepView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_after: Option<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum StepWrite {
    Started {
        step_key: String,
    },
    Completed {
        step_key: String,
        result_json: Value,
    },
    Failed {
        step_key: String,
        result_json: Value,
    },
}

#[utoipa::path(
    get, path = "/v1/workflows/runs/{run_id}/steps", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path), StepQuery),
    responses((status = 200, description = "A size-bounded page of saved checkpoints", body = StepPage))
)]
pub(crate) async fn read_steps(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    Query(query): Query<StepQuery>,
) -> Result<ResponseJson<StepPage>> {
    if query.key.is_some() && query.after.is_some() {
        return Err(super::invalid_request("Choose either key or after"));
    }
    if let Some(key) = query.key.as_ref().or(query.after.as_ref()) {
        require_step_key(key)?;
    }

    let page = read_run(&state, &caller, run_id, move |conn, run_id| {
        let exists: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM workflow_runs WHERE run_id = ?1)",
            [run_id.as_str()],
            |row| row.get(0),
        )?;
        if !exists {
            return Err(run_not_found());
        }
        let sql = if query.key.is_some() {
            "SELECT step_key, status, result_json, created_at_ms FROM workflow_steps
             WHERE run_id = ?1 AND step_key = ?2 LIMIT ?3"
        } else {
            "SELECT step_key, status, result_json, created_at_ms FROM workflow_steps
             WHERE run_id = ?1 AND step_key > ?2 ORDER BY step_key LIMIT ?3"
        };
        let mut stmt = conn.prepare_cached(sql)?;
        let mut rows = stmt.query(params![
            run_id.as_str(),
            query.key.or(query.after).as_deref().unwrap_or_default(),
            (MAX_PAGE_ITEMS + 1) as u32,
        ])?;
        let mut page = StepPage {
            items: Vec::new(),
            next_after: None,
        };
        let mut bytes = MAX_PAGE_OVERHEAD;

        while let Some(row) = rows.next()? {
            if page.items.len() == MAX_PAGE_ITEMS {
                page.next_after = page.items.last().map(|item| item.step_key.clone());
                break;
            }
            let item = StepView {
                step_key: row.get(0)?,
                status: row
                    .get::<_, String>(1)?
                    .parse()
                    .map_err(NodeError::internal)?,
                result_json: decode(&row.get::<_, String>(2)?)?,
                created_at_ms: row.get(3)?,
            };
            bytes += usize::from(!page.items.is_empty())
                + json_encoded_len(&item).map_err(NodeError::internal)?;
            if bytes > RESULT_BODY_LIMIT {
                page.next_after = Some(
                    page.items
                        .last()
                        .ok_or_else(|| NodeError::internal("A checkpoint exceeds the page budget"))?
                        .step_key
                        .clone(),
                );
                break;
            }
            page.items.push(item);
        }
        Ok(page)
    })
    .await?;
    Ok(ResponseJson(page))
}

#[utoipa::path(
    post, path = "/v1/workflows/runs/{run_id}/steps", tag = "Workflows", security(("bearer" = [])),
    params(("run_id" = RunId, Path)), request_body = StepWrite,
    responses((status = 204, description = "Step start or durable checkpoint recorded"))
)]
pub(crate) async fn write_step(
    State(state): State<NodeState>,
    Caller(caller): Caller,
    Path(run_id): Path<RunId>,
    Json(request): Json<StepWrite>,
) -> Result<StatusCode> {
    let access = caller.workflow_access(&run_id)?;
    let (step_key, outcome) = match request {
        StepWrite::Started { step_key } => (step_key, None),
        StepWrite::Completed {
            step_key,
            result_json,
        } => (step_key, Some((WorkflowStepStatus::Completed, result_json))),
        StepWrite::Failed {
            step_key,
            result_json,
        } => (step_key, Some((WorkflowStepStatus::Failed, result_json))),
    };
    require_step_key(&step_key)?;
    let outcome = outcome
        .map(|(status, value)| Ok::<_, NodeError>((status, encode_result(&value)?)))
        .transpose()?;
    state.db
        .write::<_, NodeError, _>(move |tx| {
            let now = now_ms().map_err(NodeError::from)?;
            access.require_active(tx, now)?;
            let stored: Option<(String, String)> = tx.query_row(
                "SELECT status, result_json FROM workflow_steps WHERE run_id = ?1 AND step_key = ?2",
                params![run_id.as_str(), step_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;

            let (kind, payload) = match (stored, outcome) {
                (Some(_), None) => return Ok(WriteOutcome::new(())),
                (Some((saved_status, saved_value)), Some((status, result))) => {
                    if saved_status == status.as_str() && saved_value == result {
                        return Ok(WriteOutcome::new(()));
                    }
                    return Err(checkpoint_conflict("This step already has a different checkpoint").into());
                }
                (None, None) => (
                    EventKind::WorkflowStepStarted,
                    json!({ "run_id": run_id, "step_key": step_key }),
                ),
                (None, Some((status, result))) => {
                    tx.execute(
                        "INSERT INTO workflow_steps (run_id, step_key, status, result_json, created_at_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![run_id.as_str(), step_key, status.as_str(), result, now],
                    )?;
                    (
                        EventKind::WorkflowStepCompleted,
                        json!({ "run_id": run_id, "step_key": step_key, "status": status }),
                    )
                }
            };

            let notice = append_event(
                tx, now, kind, AggregateType::WorkflowRun, run_id.as_str(), Some(run_id.as_str()),
                payload,
            )?;
            Ok(WriteOutcome::with_events((), vec![notice]))
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
