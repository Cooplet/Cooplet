use std::path::{Path, PathBuf};

use clap::Subcommand;
use cooplet_client::api_path;
use cooplet_node::workflows::{init::initialize, lifecycle::RunRequest};
use cooplet_protocol::RunId;
use serde_json::{Value, json};

use super::{CliResult, delegated_operation_key, json_arg, operator, print_json};

#[derive(Subcommand)]
pub(super) enum WorkflowCommand {
    /// Configure TypeScript imports for the bundled workflow SDK
    Init {
        #[arg(long)]
        workspace_dir: Option<PathBuf>,
    },
    /// Start a workflow from .cooplet/workflows/<name>/
    Run {
        name: String,
        #[arg(long)]
        workspace_dir: Option<PathBuf>,
        #[arg(long, value_parser = json_arg::<Value>)]
        params: Option<Value>,
        #[arg(long)]
        operation_key: Option<String>,
    },
    /// Show saved workflow state and output
    Status { run_id: RunId },
    /// Stop a workflow and its ephemeral agents
    Cancel {
        run_id: RunId,
        #[arg(long)]
        operation_key: Option<String>,
    },
    /// Resume an interrupted, cleaned-up run from its checkpoints
    Resume {
        run_id: RunId,
        #[arg(long)]
        operation_key: Option<String>,
    },
}

pub(super) async fn run(state_dir: &Path, command: WorkflowCommand) -> CliResult {
    let output: Value = match command {
        WorkflowCommand::Init { workspace_dir } => {
            let workspace_dir = workspace_or_current(workspace_dir)?;
            let result = initialize(&workspace_dir, state_dir)?;
            json!({ "tsconfig": result.tsconfig, "package": result.package })
        }
        WorkflowCommand::Run {
            name,
            workspace_dir,
            params,
            operation_key: key,
        } => {
            let input = RunRequest {
                workflow_name: name,
                workspace_dir: workspace_or_current(workspace_dir)?,
                params: params.unwrap_or_else(|| json!({})),
            };
            let key = delegated_operation_key(key)?;
            operator(state_dir)
                .await?
                .post_json("/v1/workflows/runs", &input, Some(&key))
                .await?
        }
        WorkflowCommand::Status { run_id } => {
            let path = api_path(&["workflows", "runs", run_id.as_str()])?;
            operator(state_dir).await?.get_json(&path, &[]).await?
        }
        WorkflowCommand::Cancel {
            run_id,
            operation_key,
        } => change_run(state_dir, run_id, "cancel", operation_key).await?,
        WorkflowCommand::Resume {
            run_id,
            operation_key,
        } => change_run(state_dir, run_id, "resume", operation_key).await?,
    };
    print_json(&output)
}

fn workspace_or_current(workspace_dir: Option<PathBuf>) -> std::io::Result<PathBuf> {
    // Resolve relative arguments on the CLI side. The daemon may have a different cwd.
    match workspace_dir {
        Some(path) if path.is_absolute() => Ok(path),
        Some(path) => Ok(std::env::current_dir()?.join(path)),
        None => std::env::current_dir(),
    }
}

async fn change_run(
    state_dir: &Path,
    run_id: RunId,
    action: &str,
    key: Option<String>,
) -> CliResult<Value> {
    let key = delegated_operation_key(key)?;
    let path = api_path(&["workflows", "runs", run_id.as_str(), action])?;
    Ok(operator(state_dir)
        .await?
        .post_json(&path, &json!({}), Some(&key))
        .await?)
}
