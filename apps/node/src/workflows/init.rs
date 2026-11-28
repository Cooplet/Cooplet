use std::{
    fs, io,
    io::{Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
};

use cooplet_platform::{PrivateFs, random_bytes};
use cooplet_protocol::ErrorCode;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use super::{bundle, discovery};
use crate::error::{NodeError, Result};

const PACKAGE: &str = "{\n  \"type\": \"module\"\n}\n";
const TS_CONFIG: &str = "tsconfig.json";
const MAX_CONFIG_BYTES: u64 = 64 * 1024;

enum TsconfigTemplate {
    NodeEsm,
    Bundler,
}

pub struct InitResult {
    pub tsconfig: PathBuf,
    pub package: PathBuf,
}

pub fn initialize(workspace_dir: &Path, state_dir: &Path) -> Result<InitResult> {
    let workspace = discovery::workspace_root(workspace_dir)?;
    let config = workspace.join(".cooplet");
    ensure_config_dir(&config)?;
    let package = config.join("package.json");
    let tsconfig = config.join(TS_CONFIG);
    let current_package = read_optional(&package)?;
    check_package(current_package.as_deref())?;

    let declarations = bundle::extract(state_dir)?.join("index.d.ts");
    let declarations = declarations.to_str().ok_or_else(|| {
        NodeError::new(
            ErrorCode::InvalidRequest,
            "The workflow SDK path must be UTF-8",
        )
    })?;
    let wanted = generated_tsconfig(declarations, TsconfigTemplate::NodeEsm)?;
    let current_config = read_optional(&tsconfig)?;
    let write_config = check_tsconfig(current_config.as_deref(), declarations, &wanted)?;
    if current_package.is_none() {
        publish(&package, PACKAGE, None)?;
    }
    if write_config {
        publish(&tsconfig, &wanted, current_config.as_deref())?;
    }
    Ok(InitResult { tsconfig, package })
}

fn ensure_config_dir(dir: &Path) -> Result<()> {
    match fs::create_dir(dir) {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    if !fs::symlink_metadata(dir)?.is_dir() {
        return Err(config_error(".cooplet must be a directory"));
    }
    Ok(())
}

fn read_optional(path: &Path) -> Result<Option<String>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_file() => {
            return Err(config_error(format!(
                "{} must be a regular file",
                path.display()
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let directory = path
        .parent()
        .ok_or_else(|| NodeError::internal("Workflow configuration has no parent directory"))?;
    let name = path
        .file_name()
        .ok_or_else(|| NodeError::internal("Workflow configuration has no name"))?;
    let file = PrivateFs::open_confined_regular_file(directory, Path::new(name), None)
        .map_err(|error| config_error(format!("Could not open {}: {error}", path.display())))?;
    let mut contents = String::new();
    file.take(MAX_CONFIG_BYTES + 1)
        .read_to_string(&mut contents)
        .map_err(|error| config_error(format!("Could not read {}: {error}", path.display())))?;
    if contents.len() as u64 > MAX_CONFIG_BYTES {
        return Err(config_error(format!("{} exceeds 64 KiB", path.display())));
    }
    Ok(Some(contents))
}

fn check_package(current: Option<&str>) -> Result<()> {
    if let Some(current) = current {
        let value = serde_json::from_str::<Value>(current)
            .map_err(|error| config_error(format!("Invalid .cooplet/package.json ({error})")))?;
        if value.get("type") != Some(&json!("module")) {
            let current = value
                .get("type")
                .map_or_else(|| "<missing>".into(), Value::to_string);
            return Err(config_error(format!(
                ".cooplet/package.json has type {current}. Workflows require \"module\""
            )));
        }
    }
    Ok(())
}

fn check_tsconfig(current: Option<&str>, declarations: &str, expected: &str) -> Result<bool> {
    let Some(current) = current else {
        return Ok(true);
    };
    if current == expected {
        return Ok(false);
    }
    let parsed = parse_jsonc(current);
    let old_paths = parsed
        .as_ref()
        .and_then(|value| value.pointer("/compilerOptions/paths/@cooplet~1workflow"));
    if let Some(old) = old_paths
        .and_then(Value::as_array)
        .filter(|paths| paths.len() == 1)
        .and_then(|paths| paths.first())
        .and_then(Value::as_str)
        && (generated_tsconfig(old, TsconfigTemplate::NodeEsm)? == current
            || generated_tsconfig(old, TsconfigTemplate::Bundler)? == current)
    {
        return Ok(true);
    }
    if parsed
        .as_ref()
        .is_some_and(|value| compatible_config(value, declarations))
    {
        return Ok(false);
    }
    let current_paths = old_paths.map_or_else(|| "<missing or invalid>".into(), Value::to_string);
    let wanted_paths = json!([declarations]);
    Err(config_error(format!(
        ".cooplet/tsconfig.json has custom settings. Set compilerOptions.paths[\"@cooplet/workflow\"] from {current_paths} to {wanted_paths}. Use NodeNext for module and moduleResolution, enable verbatimModuleSyntax, strict, erasableSyntaxOnly, noEmit and allowImportingTsExtensions, and include workflows/**/*.ts"
    )))
}

fn compatible_config(value: &Value, declarations: &str) -> bool {
    let options = &value["compilerOptions"];
    [
        "strict",
        "erasableSyntaxOnly",
        "noEmit",
        "allowImportingTsExtensions",
        "verbatimModuleSyntax",
    ]
    .iter()
    .all(|key| options.get(*key).and_then(Value::as_bool) == Some(true))
        && ["module", "moduleResolution"].iter().all(|key| {
            options[*key]
                .as_str()
                .is_some_and(|value| value.eq_ignore_ascii_case("NodeNext"))
        })
        && options["paths"]["@cooplet/workflow"] == json!([declarations])
        && value["include"].as_array().is_some_and(|paths| {
            paths
                .iter()
                .any(|path| path == "workflows/**/*.ts" || path == "./workflows/**/*.ts")
        })
}

fn generated_tsconfig(declarations: &str, template: TsconfigTemplate) -> Result<String> {
    let (module, resolution) = match template {
        TsconfigTemplate::NodeEsm => ("NodeNext", "NodeNext"),
        TsconfigTemplate::Bundler => ("ESNext", "Bundler"),
    };
    let mut config = json!({
        "compilerOptions": {
            "target": "ES2023",
            "lib": ["ES2023", "DOM"],
            "module": module,
            "moduleResolution": resolution,
            "strict": true,
            "erasableSyntaxOnly": true,
            "noEmit": true,
            "allowImportingTsExtensions": true,
            "types": [],
            "paths": { "@cooplet/workflow": [declarations] }
        },
        "include": ["workflows/**/*.ts"]
    });
    if matches!(template, TsconfigTemplate::NodeEsm) {
        config["compilerOptions"]["verbatimModuleSyntax"] = json!(true);
    }
    config.sort_all_objects();
    let body = format!(
        "{}\n",
        serde_json::to_string_pretty(&config).map_err(NodeError::internal)?
    );
    let digest = Sha256::digest(body.as_bytes());
    Ok(format!(
        "// Generated by cooplet workflow init (sha256:{digest:x})\n{body}"
    ))
}

fn parse_jsonc(text: &str) -> Option<Value> {
    // Strip comments and trailing commas outside quoted JSON strings.
    let mut bytes = text.trim_start_matches('\u{feff}').as_bytes().to_vec();
    let mut index = 0;
    let mut quoted = false;
    let mut commas = Vec::new();
    while let Some(byte) = bytes.get(index) {
        match byte {
            b'\\' if quoted => index += 1,
            b'"' => quoted = !quoted,
            b',' if !quoted => commas.push(index),
            b'/' if !quoted && bytes.get(index + 1) == Some(&b'/') => {
                let end = bytes[index..]
                    .iter()
                    .position(|&b| b == b'\r' || b == b'\n')
                    .map_or(bytes.len(), |end| index + end);
                bytes[index..end].fill(b' ');
                index = end;
                continue;
            }
            b'/' if !quoted && bytes.get(index + 1) == Some(&b'*') => {
                let end = index
                    + 4
                    + bytes[index + 2..]
                        .windows(2)
                        .position(|pair| pair == b"*/")?;
                bytes[index..end].fill(b' ');
                index = end;
                continue;
            }
            _ => {}
        }
        index += 1;
    }
    for comma in commas {
        let before = bytes[..comma]
            .iter()
            .rev()
            .find(|byte| !byte.is_ascii_whitespace());
        let after = bytes[comma + 1..]
            .iter()
            .find(|byte| !byte.is_ascii_whitespace());
        if !matches!(before, None | Some(b'[' | b'{' | b',')) && matches!(after, Some(b']' | b'}'))
        {
            bytes[comma] = b' ';
        }
    }
    serde_json::from_slice(&bytes).ok()
}

fn publish(path: &Path, contents: &str, previous: Option<&str>) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| NodeError::internal("Workflow configuration has no parent directory"))?;
    let mut nonce = [0; 16];
    random_bytes(&mut nonce).map_err(NodeError::internal)?;
    let staging = parent.join(format!(
        ".workflow-init-{:032x}",
        u128::from_be_bytes(nonce)
    ));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o644)
        .open(&staging)?;
    let result = (|| {
        file.write_all(contents.as_bytes())?;
        if previous.is_some() {
            let permissions = fs::symlink_metadata(path)?.permissions().mode() & 0o777;
            file.set_permissions(fs::Permissions::from_mode(permissions))?;
        }
        file.sync_all()?;
        let current = read_optional(path)?;
        if current.as_deref() == Some(contents) {
            return Ok(());
        }
        if current.as_deref() != previous {
            return Err(config_error(format!(
                "{} changed during workflow init",
                path.display()
            )));
        }
        if previous.is_some() {
            fs::rename(&staging, path)?;
        } else {
            match fs::hard_link(&staging, path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    if read_optional(path)?.as_deref() != Some(contents) {
                        return Err(config_error(format!(
                            "{} changed during workflow init",
                            path.display()
                        )));
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    })();
    if let Err(error) = fs::remove_file(&staging)
        && error.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!(%error, "Could not remove a workflow init staging file");
    }
    result?;
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn config_error(detail: impl Into<String>) -> NodeError {
    NodeError::new(ErrorCode::InvalidRequest, detail)
        .with_extension("reason", "workflow_config_conflict")
}
