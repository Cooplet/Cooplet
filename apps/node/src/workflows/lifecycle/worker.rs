use std::{
    collections::HashSet,
    fs, io,
    net::SocketAddr,
    os::unix::fs::MetadataExt as _,
    path::{Path, PathBuf},
    process::ExitStatus,
    time::Duration,
};

use cooplet_platform::{
    PlatformError, PrivateFs, ProcessHandle, SpawnError, TerminateOutcome, Termination,
};
use cooplet_protocol::{RunId, TokenId, WorkflowRunState};
use serde_json::json;
use tokio::sync::watch;

use crate::{
    auth::{WorkflowAccess, WorkflowCredential},
    workflows::{discovery::WorkflowDefinition, launch::Runtime},
};

const TERMINATE_GRACE: Duration = Duration::from_millis(4_750);
const EXIT_RECHECK: Duration = Duration::from_millis(50);
const EXIT_TEMPFAIL: i32 = 75;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum StopRequest {
    Cancel,
    Interrupt,
    Shutdown,
}

pub(super) enum WorkerExit {
    Exited(Option<ExitStatus>),
    Stop(StopRequest),
    TimedOut,
    LaunchFailed,
}

impl WorkerExit {
    pub(super) fn outcome(
        &self,
        result: Option<String>,
        error: Option<String>,
    ) -> (WorkflowRunState, Option<String>, Option<String>) {
        match self {
            Self::Exited(Some(status))
                if status.success() && result.is_some() && error.is_none() =>
            {
                (WorkflowRunState::Completed, result, None)
            }
            // A terminating signal or the SDK's unresolved-transport exit code
            // leaves the run resumable, even if the worker posted a candidate result.
            Self::Exited(status)
                if status
                    .as_ref()
                    .and_then(ExitStatus::code)
                    .is_none_or(|code| code == EXIT_TEMPFAIL) =>
            {
                (WorkflowRunState::Interrupted, None, None)
            }
            Self::Exited(_) => (
                WorkflowRunState::Failed,
                None,
                error.or_else(|| {
                    Some(
                        json!({
                            "code": "worker_exit",
                            "detail": "The workflow worker exited without a completed result",
                        })
                        .to_string(),
                    )
                }),
            ),
            Self::Stop(StopRequest::Cancel) => (WorkflowRunState::Cancelled, None, None),
            Self::Stop(_) => (WorkflowRunState::Interrupted, None, None),
            Self::TimedOut => (
                WorkflowRunState::Failed,
                None,
                Some(super::store::timeout_error()),
            ),
            Self::LaunchFailed => (
                WorkflowRunState::Failed,
                None,
                Some(
                    json!({
                        "code": "worker_launch_failed",
                        "detail": "The Node could not launch the workflow worker",
                    })
                    .to_string(),
                ),
            ),
        }
    }
}

pub(super) struct LaunchSpec {
    pub runtime: Runtime,
    pub sdk_dir: PathBuf,
    pub definition: WorkflowDefinition,
}

pub(super) enum LaunchOutcome {
    Spawned(ProcessHandle),
    Failed { worker_gone: bool },
}

impl LaunchSpec {
    pub(super) async fn spawn(
        self,
        access: WorkflowAccess,
        credential: WorkflowCredential,
        state_dir: PathBuf,
        endpoint: SocketAddr,
    ) -> LaunchOutcome {
        let launched = tokio::task::spawn_blocking(move || {
            let path = match write_token(&state_dir, &access.run_id, &credential) {
                Ok(path) => path,
                Err(error) => {
                    tracing::warn!(%error, run_id = %access.run_id, "Could not publish the workflow token");
                    return LaunchOutcome::Failed { worker_gone: true };
                }
            };
            let command = self.runtime.command(
                &self.sdk_dir,
                &self.definition.entry_path,
                &self.definition.workspace_dir,
                &access.run_id,
                endpoint,
                &path,
            );
            let mut command = match command {
                Ok(command) => command,
                Err(error) => {
                    tracing::warn!(%error, run_id = %access.run_id, "Could not build the workflow command");
                    return LaunchOutcome::Failed { worker_gone: true };
                }
            };
            match ProcessHandle::spawn_isolated_group(&mut command) {
                Ok(process) => LaunchOutcome::Spawned(process),
                Err(SpawnError::CleanupPending { source, mut cleanup }) => {
                    tracing::warn!(%source, run_id = %access.run_id, "Retrying uncertain workflow spawn cleanup");
                    LaunchOutcome::Failed {
                        worker_gone: cleanup
                            .terminate_and_reap(Duration::ZERO)
                            .is_ok_and(|proof| proof.outcome != TerminateOutcome::CleanupUnverified),
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, run_id = %access.run_id, "Could not spawn the workflow worker");
                    LaunchOutcome::Failed { worker_gone: true }
                }
            }
        })
        .await;
        launched.unwrap_or_else(|error| {
            tracing::warn!(%error, "Workflow launch task failed");
            LaunchOutcome::Failed { worker_gone: false }
        })
    }
}

pub(super) async fn clean_worker(mut process: ProcessHandle) -> Option<Termination> {
    match tokio::task::spawn_blocking(move || process.terminate_and_reap(TERMINATE_GRACE)).await {
        Ok(Ok(proof)) if proof.outcome != TerminateOutcome::CleanupUnverified => Some(proof),
        Ok(Ok(_)) => None,
        Ok(Err(error)) => {
            tracing::warn!(%error, "Could not verify workflow worker cleanup");
            None
        }
        Err(error) => {
            tracing::warn!(%error, "Workflow worker cleanup task failed");
            None
        }
    }
}

pub(super) enum WorkerSignal {
    Stop(StopRequest),
    Timeout,
    Exited,
}

pub(super) async fn wait_for_worker(
    process: &ProcessHandle,
    stop: &watch::Sender<Option<StopRequest>>,
    shutdown: &watch::Sender<bool>,
    timeout: Option<Duration>,
) -> WorkerSignal {
    let mut stopping = stop.subscribe();
    let mut shutting_down = shutdown.subscribe();
    let expiry = async {
        match timeout {
            Some(limit) => tokio::time::sleep(limit).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        reason = stopping.wait_for(Option::is_some) => {
            WorkerSignal::Stop(reason.ok().and_then(|value| *value).unwrap_or(StopRequest::Interrupt))
        }
        _ = shutting_down.wait_for(|value| *value) => WorkerSignal::Stop(StopRequest::Shutdown),
        () = expiry => WorkerSignal::Timeout,
        () = wait_for_exit(process) => WorkerSignal::Exited,
    }
}

async fn wait_for_exit(process: &ProcessHandle) {
    #[cfg(target_os = "linux")]
    if let Ok(pidfd) = process.try_open_pidfd()
        && let Ok((reader, writer)) = io::pipe()
    {
        let wait =
            tokio::task::spawn_blocking(move || cooplet_platform::poll_pidfds(&[&pidfd], &reader));
        // Dropping the async waiter closes the wake pipe, unblocking poll.
        // Keep the writer until poll returns on the normal exit path.
        let result = wait.await;
        drop(writer);
        if result.is_ok_and(|result| result.is_ok_and(|ready| !ready.exited.is_empty())) {
            return;
        }
    }
    // poll only when pidfds are unavailable (for example an older kernel).
    while process.observe_exit().is_ok_and(|exited| !exited) {
        tokio::time::sleep(EXIT_RECHECK).await;
    }
}

fn token_root(state_dir: &Path) -> PathBuf {
    state_dir.join("workflows").join("tokens")
}

fn token_file_name(token_id: &TokenId) -> String {
    format!("{token_id}.token")
}

fn write_token(
    state_dir: &Path,
    run_id: &RunId,
    credential: &WorkflowCredential,
) -> Result<PathBuf, cooplet_platform::PlatformError> {
    let base = PrivateFs::ensure_private_dir(&state_dir.join("workflows"))?;
    let root = PrivateFs::ensure_private_dir(&base.join("tokens"))?;
    let directory = PrivateFs::ensure_private_dir(&root.join(run_id.as_str()))?;
    let name = token_file_name(&credential.id);
    PrivateFs::write_private_file_atomic(&directory, &name, credential.bytes())?;
    Ok(directory.join(name))
}

pub(super) async fn unlink_token(state_dir: PathBuf, access: WorkflowAccess) -> bool {
    let cleanup = tokio::task::spawn_blocking(move || {
        let root = PrivateFs::open_dir_nofollow(&token_root(&state_dir))?;
        let run_dir = PrivateFs::open_dir_at(&root, access.run_id.as_str())?;
        let name = token_file_name(&access.token_id);
        if PrivateFs::unlink_file_at(&run_dir, &name)? {
            run_dir.sync_all()?;
        }
        // The directory can also contain another attempt's credential.
        if let Err(error) = PrivateFs::remove_dir_at(&root, access.run_id.as_str())
            && let cooplet_platform::PlatformError::Io(error) = error
            && !matches!(error.kind(), io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotFound)
        {
            tracing::warn!(%error, run_id = %access.run_id, "Could not remove empty workflow credential directory");
        }
        Ok(())
    }).await;
    match cleanup {
        Ok(Err(cooplet_platform::PlatformError::Io(error)))
            if error.kind() == io::ErrorKind::NotFound =>
        {
            true
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, "Could not remove workflow credential");
            false
        }
        Err(error) => {
            tracing::warn!(%error, "Workflow credential cleanup task failed");
            false
        }
        Ok(Ok(())) => true,
    }
}

/// Sweep revoked credentials. A root failure leaves all runs unverified,
/// while a failure inside one owned run directory holds only that run.
pub(crate) fn sweep_tokens(state_dir: &Path) -> Result<HashSet<RunId>, PlatformError> {
    let state = PrivateFs::open_dir_nofollow(state_dir)?;
    let root = match PrivateFs::open_dir_at(&state, "workflows")
        .and_then(|workflows| PrivateFs::open_dir_at(&workflows, "tokens"))
    {
        Ok(root) => root,
        Err(PlatformError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(HashSet::new());
        }
        Err(error) => return Err(error),
    };
    let path = token_root(state_dir);
    let root_identity = root.metadata()?;
    verify_sweep_directory(&path, &root_identity)?;
    let mut unverified = HashSet::new();
    for run in fs::read_dir(&path)? {
        let run = run?;
        let Ok(name) = run.file_name().into_string() else {
            continue;
        };
        let Ok(run_id) = RunId::parse(&name) else {
            continue;
        };
        if let Err(error) = sweep_run_tokens(&root, &run.path(), &run_id) {
            tracing::warn!(%error, %run_id, "Could not verify workflow credential cleanup on startup");
            unverified.insert(run_id);
        }
    }
    verify_sweep_directory(&path, &root_identity)?;
    Ok(unverified)
}

fn sweep_run_tokens(root: &fs::File, path: &Path, run_id: &RunId) -> Result<(), PlatformError> {
    let directory = PrivateFs::open_dir_at(root, run_id.as_str())?;
    let identity = directory.metadata()?;
    verify_sweep_directory(path, &identity)?;
    let mut removed = false;
    for file in fs::read_dir(path)? {
        let file = file?;
        let Ok(name) = file.file_name().into_string() else {
            continue;
        };
        if is_token_artifact(&name) {
            if !file.file_type()?.is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "A workflow credential artifact is not a regular file",
                )
                .into());
            }
            removed |= PrivateFs::unlink_file_at(&directory, &name)?;
        }
    }
    if removed {
        directory.sync_all()?;
    }
    verify_sweep_directory(path, &identity)?;
    let _ = PrivateFs::remove_dir_at(root, run_id.as_str());
    Ok(())
}

fn verify_sweep_directory(path: &Path, opened: &fs::Metadata) -> Result<(), PlatformError> {
    let actual = fs::symlink_metadata(path)?;
    if !actual.is_dir() || (actual.dev(), actual.ino()) != (opened.dev(), opened.ino()) {
        return Err(PlatformError::PathReplaced);
    }
    Ok(())
}

fn is_token_artifact(name: &str) -> bool {
    let target = if let Some(rest) = name.strip_prefix(".tmp.") {
        let Some((target, suffix)) = rest.rsplit_once('.') else {
            return false;
        };
        if suffix.len() != 32
            || !suffix
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return false;
        }
        target
    } else {
        name
    };
    target
        .strip_suffix(".token")
        .is_some_and(|stem| TokenId::parse(stem).is_ok())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn old_attempt_unlink_preserves_a_new_attempts_secret()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let run_id = RunId::generate()?;
        let scratch = Scratch(PrivateFs::ensure_private_dir(
            &std::env::temp_dir().join(run_id.as_str()),
        )?);
        let old = WorkflowCredential::new()?;
        let new = WorkflowCredential::new()?;
        let first_path = write_token(&scratch.0, &run_id, &old)?;
        let second_path = write_token(&scratch.0, &run_id, &new)?;
        assert_ne!(first_path, second_path);
        assert!(
            unlink_token(
                scratch.0.clone(),
                WorkflowAccess {
                    run_id,
                    token_id: old.id,
                },
            )
            .await
        );
        assert!(!first_path.try_exists()?);
        assert_eq!(fs::read(&second_path)?, new.bytes());
        assert_eq!(
            fs::metadata(&second_path)?.permissions().mode() & 0o777,
            0o600
        );
        assert!(sweep_tokens(&scratch.0)?.is_empty());
        assert!(!second_path.try_exists()?);
        Ok(())
    }

    #[test]
    fn sweep_preserves_unowned_files_and_rejects_untrusted_roots()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let run_id = RunId::generate()?;
        let scratch = Scratch(PrivateFs::ensure_private_dir(
            &std::env::temp_dir().join(run_id.as_str()),
        )?);
        assert!(sweep_tokens(&scratch.0)?.is_empty());
        let credential = WorkflowCredential::new()?;
        let token = write_token(&scratch.0, &run_id, &credential)?;
        let directory = token
            .parent()
            .ok_or("Expected a workflow credential directory")?;
        let unowned = directory.join("unrelated.txt");
        fs::write(&unowned, "unrelated")?;
        let root = token_root(&scratch.0);
        fs::set_permissions(&root, fs::Permissions::from_mode(0o500))?;
        let rejected = sweep_tokens(&scratch.0);
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        assert!(rejected.is_err());
        assert!(token.try_exists()?);
        assert!(sweep_tokens(&scratch.0)?.is_empty());
        assert!(!token.try_exists()?);
        assert_eq!(fs::read_to_string(unowned)?, "unrelated");
        Ok(())
    }
}
