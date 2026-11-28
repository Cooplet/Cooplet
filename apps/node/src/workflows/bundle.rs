use std::{
    fs, io,
    os::unix::fs::DirBuilderExt as _,
    path::{Path, PathBuf},
};

use cooplet_platform::{PrivateFs, random_bytes};
use cooplet_protocol::ErrorCode;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::error::{NodeError, Result};

macro_rules! bundled_files {
    ($($name:literal),+ $(,)?) => {
        &[$(($name, include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"), "/../../packages/workflow-sdk/bundle/", $name
        )))),+]
    };
}

const FILES: &[(&str, &[u8])] = bundled_files![
    "index.mjs",
    "index.d.ts",
    "worker-barrier.mjs",
    "node-resolver.mjs",
    "node-resolve-hook.mjs",
    "bun-preload.mjs",
    "bunfig.toml",
];
const SDK_MANIFEST: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../packages/workflow-sdk/package.json"
));

#[derive(Deserialize)]
struct SdkManifest<'a> {
    version: &'a str,
}

/// Publish one immutable bundle directory. Readers never see an incomplete copy.
pub fn extract(state_dir: &Path) -> Result<PathBuf> {
    let state_dir = std::path::absolute(state_dir)?;
    if let Some(parent) = state_dir.parent() {
        fs::create_dir_all(parent)?;
    }
    let state = PrivateFs::ensure_private_dir(&state_dir).map_err(NodeError::internal)?;
    let runtime =
        PrivateFs::ensure_private_dir(&state.join("runtime")).map_err(NodeError::internal)?;
    let root = PrivateFs::ensure_private_dir(&runtime.join("workflow-sdk"))
        .map_err(NodeError::internal)?;
    let destination = root.join(bundle_identity()?);
    if !exists(&destination)? {
        publish(&root, &destination)?;
    }
    verify(&destination)?;
    // Also complete the directory sync if a concurrent publisher just renamed the bundle.
    PrivateFs::open_dir_nofollow(&root)
        .map_err(NodeError::internal)?
        .sync_all()?;
    Ok(destination)
}

fn bundle_identity() -> Result<String> {
    let SdkManifest { version } =
        serde_json::from_str(SDK_MANIFEST).map_err(NodeError::internal)?;
    if !version.as_bytes().first().is_some_and(u8::is_ascii_digit)
        || !version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'+'))
    {
        return Err(NodeError::internal("Invalid bundled workflow SDK version"));
    }
    let mut hash = Sha256::new();
    for (name, content) in FILES {
        hash.update(name.as_bytes());
        hash.update([0]);
        hash.update((content.len() as u64).to_be_bytes());
        hash.update(content);
    }
    Ok(format!("{version}-{:x}", hash.finalize()))
}

fn publish(root: &Path, destination: &Path) -> Result<()> {
    let mut nonce = [0; 16];
    random_bytes(&mut nonce).map_err(NodeError::internal)?;
    let staging = root.join(format!(".staging-{:032x}", u128::from_be_bytes(nonce)));
    fs::DirBuilder::new().mode(0o700).create(&staging)?;
    let outcome = (|| {
        for (name, bytes) in FILES {
            PrivateFs::write_private_file_atomic(&staging, name, bytes)
                .map_err(NodeError::internal)?;
        }
        match fs::rename(&staging, destination) {
            Ok(()) => Ok(()),
            Err(_) if exists(destination)? => Ok(()),
            Err(error) => Err(error.into()),
        }
    })();
    if let Err(error) = fs::remove_dir_all(&staging)
        && error.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!(%error, "Could not remove a workflow SDK staging directory");
    }
    outcome
}

fn verify(dir: &Path) -> Result<()> {
    PrivateFs::validate_private_dir(dir).map_err(|error| invalid_bundle(dir, error))?;
    if fs::read_dir(dir)?.count() != FILES.len() {
        return Err(invalid_bundle(
            dir,
            "the bundle contains unexpected entries",
        ));
    }
    for (name, expected) in FILES {
        let actual = PrivateFs::read_private_file(&dir.join(name), expected.len() as u64)
            .map_err(|error| invalid_bundle(dir, error))?;
        if actual != *expected {
            return Err(invalid_bundle(
                dir,
                format_args!("{name} has unexpected bytes"),
            ));
        }
    }
    Ok(())
}

fn exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn invalid_bundle(dir: &Path, error: impl std::fmt::Display) -> NodeError {
    tracing::warn!(path = %dir.display(), %error, "Invalid extracted workflow SDK");
    NodeError::new(
        ErrorCode::InternalError,
        "The extracted workflow SDK is incomplete or damaged",
    )
    .with_extension("reason", "invalid_workflow_sdk")
}
