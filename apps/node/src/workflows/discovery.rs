use std::{
    fs, io,
    io::Read as _,
    path::{Component, Path, PathBuf},
    time::Duration,
};

use cooplet_platform::PrivateFs;
use cooplet_protocol::{ErrorCode, MAX_ROSTER_WORKFLOWS, WorkflowSummary, validate_display_name};
use serde::Deserialize;
use serde_json::Value;

use crate::error::{NodeError, Result};

const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
const MANIFEST: &str = "workflow.json";

#[derive(Debug)]
pub struct WorkflowDefinition {
    pub workspace_dir: PathBuf,
    pub entry_path: PathBuf,
    pub timeout: Option<Duration>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    title: Option<String>,
    description: Option<String>,
    entry: Option<String>,
    #[serde(default, deserialize_with = "present_schema")]
    input_schema: Option<Value>,
    timeout_sec: Option<u32>,
}

fn present_schema<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

struct DiscoveredWorkflow {
    summary: WorkflowSummary,
    entry: PathBuf,
    timeout: Option<Duration>,
    input_schema: Option<Value>,
}

pub fn resolve(
    workspace_dir: &Path,
    workflow_name: &str,
    params: &Value,
) -> Result<WorkflowDefinition> {
    validate_name(workflow_name)?;
    if !params.is_object() {
        return Err(NodeError::new(
            ErrorCode::InvalidRequest,
            "Workflow params must be a JSON object",
        ));
    }
    let workspace = workspace_root(workspace_dir)?;
    let root = workflows_root(&workspace)?.ok_or_else(missing_workflow)?;
    let workflow = load(&root, workflow_name)?.ok_or_else(missing_workflow)?;
    if workflow.input_schema.is_some() {
        return Err(NodeError::new(
            ErrorCode::InvalidRequest,
            "Validation of workflow.json input_schema is not supported",
        )
        .with_extension("reason", "unsupported_workflow_input_schema"));
    }
    Ok(WorkflowDefinition {
        workspace_dir: workspace,
        entry_path: workflow.entry,
        timeout: workflow.timeout,
    })
}

pub fn resume_timeout(workspace_dir: &Path, workflow_name: &str) -> Result<Option<Duration>> {
    validate_name(workflow_name)?;
    let workspace = workspace_root(workspace_dir)?;
    let Some(root) = workflows_root(&workspace)? else {
        return Ok(None);
    };
    let Some(directory) = existing_under(&root, &root.join(workflow_name))? else {
        return Ok(None);
    };
    timeout(&read_manifest(&require_directory(directory)?)?)
}

pub fn catalog(workspace_dir: &Path) -> Result<Vec<WorkflowSummary>> {
    let workspace = workspace_root(workspace_dir)?;
    let Some(root) = workflows_root(&workspace)? else {
        return Ok(Vec::new());
    };
    let mut names = Vec::new();
    for entry in fs::read_dir(&root).map_err(manifest_io)? {
        let entry = entry.map_err(manifest_io)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if validate_name(&name).is_ok() && !entry.file_type().map_err(manifest_io)?.is_file() {
            names.push(name);
        }
    }
    names.sort_unstable();
    let mut summaries = Vec::new();
    for name in names {
        match load(&root, &name) {
            Ok(Some(workflow)) => summaries.push(workflow.summary),
            Ok(None) => {}
            Err(error) => tracing::warn!(workflow = name, %error, "Skipping an invalid workflow"),
        }
        if summaries.len() == MAX_ROSTER_WORKFLOWS {
            break;
        }
    }
    Ok(summaries)
}

fn load(root: &Path, name: &str) -> Result<Option<DiscoveredWorkflow>> {
    let Some(directory) = existing_under(root, &root.join(name))? else {
        return Ok(None);
    };
    let directory = require_directory(directory)?;
    let manifest = read_manifest(&directory)?;
    let entry = resolve_entry(&directory, manifest.entry.as_deref())?;
    let timeout = timeout(&manifest)?;
    let summary = WorkflowSummary {
        workflow_name: name.into(),
        title: manifest.title,
        description: manifest.description,
    };
    if let Some(title) = &summary.title {
        validate_display_name(title).map_err(|_| invalid_manifest("Invalid workflow title"))?;
    }
    summary
        .validate()
        .map_err(|_| invalid_manifest("Workflow metadata exceeds the catalog limit"))?;
    Ok(Some(DiscoveredWorkflow {
        summary,
        entry,
        timeout,
        input_schema: manifest.input_schema,
    }))
}

pub(super) fn workspace_root(workspace: &Path) -> Result<PathBuf> {
    let workspace = fs::canonicalize(workspace).map_err(|error| {
        tracing::warn!(%error, "Could not resolve workflow workspace");
        NodeError::new(
            ErrorCode::InvalidRequest,
            "Could not resolve workflow workspace",
        )
    })?;
    if !workspace.is_dir() || workspace.to_str().is_none() {
        return Err(NodeError::new(
            ErrorCode::InvalidRequest,
            "Workflow workspace must be a directory with a UTF-8 path",
        ));
    }
    Ok(workspace)
}

fn workflows_root(workspace: &Path) -> Result<Option<PathBuf>> {
    let Some(config) = existing_under(workspace, &workspace.join(".cooplet"))? else {
        return Ok(None);
    };
    let config = require_directory(config)?;
    existing_under(&config, &config.join("workflows"))?
        .map(require_directory)
        .transpose()
}

fn validate_name(name: &str) -> Result<()> {
    if name.len() > 128
        || name.is_empty()
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(
            NodeError::new(ErrorCode::InvalidRequest, "Invalid workflow name")
                .with_extension("reason", "invalid_workflow_name"),
        );
    }
    Ok(())
}

fn read_manifest(directory: &Path) -> Result<Manifest> {
    let Some(path) = existing_under(directory, &directory.join(MANIFEST))? else {
        return Ok(Manifest::default());
    };
    let relative = path.strip_prefix(directory).map_err(manifest_io)?;
    let file =
        PrivateFs::open_confined_regular_file(directory, relative, None).map_err(manifest_io)?;
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(manifest_io)?;
    if bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err(invalid_manifest("workflow.json exceeds 64 KiB"));
    }
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(invalid_manifest("workflow.json must contain a JSON object"));
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| invalid_manifest(format!("Invalid workflow.json ({error})")))
}

fn timeout(manifest: &Manifest) -> Result<Option<Duration>> {
    if manifest.timeout_sec == Some(0) {
        return Err(invalid_manifest(
            "workflow.json timeout_sec must be greater than zero",
        ));
    }
    Ok(manifest
        .timeout_sec
        .map(|seconds| Duration::from_secs(u64::from(seconds))))
}

fn resolve_entry(directory: &Path, entry: Option<&str>) -> Result<PathBuf> {
    let relative = Path::new(entry.unwrap_or("main.ts"));
    if relative.as_os_str().is_empty()
        || !relative
            .components()
            .all(|component| matches!(component, Component::Normal(_) | Component::CurDir))
    {
        return Err(invalid_manifest(
            "Workflow entry must be relative to its workflow directory",
        ));
    }
    let mut candidate = existing_under(directory, &directory.join(relative))?;
    if candidate.is_none() && entry.is_none() {
        candidate = existing_under(directory, &directory.join("main.js"))?;
    }
    let path = candidate.ok_or_else(|| invalid_manifest("Workflow entry was not found"))?;
    if !path.is_file() || path.to_str().is_none() {
        return Err(invalid_manifest(
            "Workflow entry must be a regular file with a UTF-8 path",
        ));
    }
    if !matches!(
        path.extension().and_then(|value| value.to_str()),
        Some("ts" | "js" | "mts" | "mjs")
    ) {
        return Err(invalid_manifest(
            "Workflow entry must use .ts, .js, .mts, or .mjs",
        ));
    }
    Ok(path)
}

fn existing_under(root: &Path, path: &Path) -> Result<Option<PathBuf>> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(manifest_io(error)),
    }
    let canonical = fs::canonicalize(path).map_err(manifest_io)?;
    if canonical == root || !canonical.starts_with(root) {
        return Err(invalid_manifest(
            "Workflow path resolves outside its directory",
        ));
    }
    Ok(Some(canonical))
}

fn require_directory(path: PathBuf) -> Result<PathBuf> {
    if !path.is_dir() {
        return Err(invalid_manifest("Expected a workflow directory"));
    }
    Ok(path)
}

fn missing_workflow() -> NodeError {
    NodeError::new(ErrorCode::NotFound, "Workflow was not found")
        .with_extension("reason", "workflow_not_found")
}

fn invalid_manifest(reason: impl Into<String>) -> NodeError {
    NodeError::new(ErrorCode::InvalidRequest, reason)
        .with_extension("reason", "invalid_workflow_manifest")
}

fn manifest_io(error: impl std::fmt::Display) -> NodeError {
    tracing::warn!(%error, "Could not read workflow definition");
    invalid_manifest("Could not read workflow definition")
}
