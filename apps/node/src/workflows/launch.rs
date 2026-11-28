use std::{
    env,
    io::Write as _,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

use cooplet_platform::{ProcessHandle, can_execute};
use cooplet_protocol::{ErrorCode, RunId};

use crate::error::{NodeError, Result};

pub enum Runtime {
    Node { binary: PathBuf, strip_types: bool },
    Bun { binary: PathBuf },
}

impl Runtime {
    pub async fn detect() -> Result<Self> {
        let paths = env::var_os("PATH");
        let dirs = paths
            .as_ref()
            .map_or_else(Vec::new, |paths| env::split_paths(paths).collect());
        Self::detect_in(&dirs).await
    }

    async fn detect_in(dirs: &[PathBuf]) -> Result<Self> {
        for dir in dirs {
            if let Some(binary) = executable(&dir.join("node"))
                && let Some((major, minor)) = version(&binary).await
                && (major > 22 || (major == 22 && minor >= 6))
            {
                return Ok(Self::Node {
                    binary,
                    strip_types: major < 24,
                });
            }
        }
        for dir in dirs {
            if let Some(binary) = executable(&dir.join("bun"))
                && version(&binary).await.is_some()
            {
                return Ok(Self::Bun { binary });
            }
        }
        Err(NodeError::new(
            ErrorCode::Overloaded,
            "Workflow runs require Node.js 22.6 or later, or Bun, on the Node's PATH",
        )
        .with_extension("reason", "workflow_runtime_unavailable"))
    }

    pub fn command(
        &self,
        sdk_dir: &Path,
        entry: &Path,
        workspace: &Path,
        run_id: &RunId,
        listener: SocketAddr,
        token_file: &Path,
    ) -> Result<Command> {
        let SocketAddr::V4(listener) = listener else {
            return Err(NodeError::internal(
                "Workflow listener must use IPv4 loopback",
            ));
        };
        if listener.ip() != &Ipv4Addr::LOCALHOST || listener.port() == 0 {
            return Err(NodeError::internal(
                "Workflow listener must use IPv4 loopback",
            ));
        }
        let mut command = match self {
            Self::Node {
                binary,
                strip_types,
            } => {
                let preload = url::Url::from_file_path(sdk_dir.join("node-resolver.mjs"))
                    .map_err(|()| NodeError::internal("Could not encode the SDK preload path"))?;
                let mut command = Command::new(binary);
                if *strip_types {
                    command.arg("--experimental-strip-types");
                }
                command.args(["--import", preload.as_str()]);
                command
            }
            Self::Bun { binary } => {
                let mut command = Command::new(binary);
                let mut config = std::ffi::OsString::from("--config=");
                config.push(sdk_dir.join("bunfig.toml"));
                let mut preload = std::ffi::OsString::from("--preload=");
                preload.push(sdk_dir.join("bun-preload.mjs"));
                command
                    .args(["run", "--no-install", "--no-env-file"])
                    .args([config, preload]);
                command
            }
        };
        command
            .arg(entry)
            .current_dir(workspace)
            .env_clear()
            .env("COOPLET_RUN_ID", run_id.as_str())
            .env("COOPLET_ENDPOINT", format!("http://{listener}"))
            .env("COOPLET_RUN_TOKEN_FILE", token_file)
            .env("COOPLET_CWD", workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::null());
        Ok(command)
    }
}

/// Call only after the launch's process identity and admission are durable.
pub fn release(handle: &mut ProcessHandle) -> Result<()> {
    let mut gate = handle
        .take_stdin()
        .ok_or_else(|| NodeError::internal("Workflow process has no registration pipe"))?;
    gate.write_all(b"1")?;
    Ok(())
}

fn executable(path: &Path) -> Option<PathBuf> {
    let path = std::path::absolute(path).ok()?;
    let metadata = path.metadata().ok()?;
    (metadata.is_file() && can_execute(&path).ok() == Some(true)).then_some(path)
}

async fn version(binary: &Path) -> Option<(u32, u32)> {
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::process::Command::new(binary)
            .arg("--version")
            .env_clear()
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let version = std::str::from_utf8(&output.stdout).ok()?.trim();
    let mut parts = version.trim_start_matches('v').split('.');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
