use std::{
    env, error::Error, fs, io::Read as _, os::unix::fs::symlink, path::PathBuf, process::Stdio,
    thread, time::Duration,
};

use cooplet_platform::ProcessHandle;
use cooplet_protocol::{ErrorCode, RequestId, RunId};
use serde_json::json;

use crate::workflows::{bundle, discovery, init};

use super::{Runtime, release};

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> TestResult<Self> {
        let path =
            env::temp_dir().join(format!("cooplet workflow smoke {}", RequestId::generate()?));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn extraction_publishes_one_complete_bundle_and_rejects_corruption() -> TestResult {
    let scratch = Scratch::new()?;
    let state = scratch.0.join("state");
    let paths = thread::scope(|scope| -> TestResult<Vec<PathBuf>> {
        let threads: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| bundle::extract(&state)))
            .collect();
        threads
            .into_iter()
            .map(|thread| Ok(thread.join().map_err(|_| "extract thread panicked")??))
            .collect()
    })?;
    let path = paths.first().ok_or("no bundle was extracted")?;
    assert!(paths.iter().all(|candidate| candidate == path));
    assert_eq!(fs::read_dir(state.join("runtime/workflow-sdk"))?.count(), 1);
    fs::write(path.join("index.mjs"), "corrupt")?;
    let error = bundle::extract(&state)
        .err()
        .ok_or("corruption must fail closed")?;
    assert_eq!(error.0.extensions["reason"], "invalid_workflow_sdk");
    Ok(())
}

#[test]
fn init_updates_owned_config_but_preserves_manual_jsonc() -> TestResult {
    let scratch = Scratch::new()?;
    let workspace = scratch.0.join("workspace");
    fs::create_dir(&workspace)?;
    fs::write(workspace.join("package.json"), r#"{"type":"commonjs"}"#)?;
    let a = scratch.0.join("state A");
    let b = scratch.0.join("state B");
    let c = scratch.0.join("state C");

    let first = init::initialize(&workspace, &a)?;
    let config_a = fs::read_to_string(&first.tsconfig)?;
    assert!(config_a.contains("state A"));
    assert_eq!(
        &fs::read_to_string(&first.package)?,
        "{\n  \"type\": \"module\"\n}\n"
    );
    assert_eq!(
        fs::read_to_string(init::initialize(&workspace, &a)?.tsconfig)?,
        config_a
    );
    fs::remove_dir_all(&a)?;

    let upgraded = init::initialize(&workspace, &b)?;
    let config_b = fs::read_to_string(&upgraded.tsconfig)?;
    assert!(config_b.contains("state B"));
    assert!(!config_b.contains("state A"));
    let handwritten = config_b.replace(
        "\"strict\": true,",
        "/* retain this comment */ \"strict\": true,",
    );
    fs::write(&upgraded.tsconfig, &handwritten)?;
    assert_eq!(
        fs::read_to_string(init::initialize(&workspace, &b)?.tsconfig)?,
        handwritten
    );

    let error = init::initialize(&workspace, &c)
        .err()
        .ok_or("custom config must be preserved")?;
    assert!(error.0.detail.contains("state B"));
    assert!(error.0.detail.contains("state C"));
    assert_eq!(fs::read_to_string(&upgraded.tsconfig)?, handwritten);

    fs::write(&first.package, r#"{"type":"commonjs"}"#)?;
    let error = init::initialize(&workspace, &b)
        .err()
        .ok_or("CommonJS package must be rejected")?;
    assert!(error.0.detail.contains("has type \"commonjs\""));
    assert_eq!(fs::read_to_string(first.package)?, r#"{"type":"commonjs"}"#);
    Ok(())
}

#[test]
fn workflow_discovery_confines_entries_and_shares_metadata() -> TestResult {
    let scratch = Scratch::new()?;
    let root = scratch.0.join(".cooplet/workflows");
    let report = root.join("report");
    let old = root.join("older");
    let outside = root.join("outside");
    let schema = root.join("schema");
    for dir in [&report, &old, &outside, &schema] {
        fs::create_dir_all(dir)?;
    }
    fs::create_dir(report.join("src"))?;
    fs::write(report.join("src/report.ts"), "export {};")?;
    fs::write(
        report.join("workflow.json"),
        r#"{"entry":"src/report.ts","title":"Report","description":"Create a report","timeout_sec":9}"#,
    )?;
    fs::write(old.join("main.js"), "export {};")?;
    fs::write(scratch.0.join("external.ts"), "export {};")?;
    symlink(scratch.0.join("external.ts"), outside.join("main.ts"))?;
    fs::write(schema.join("main.ts"), "export {};")?;
    fs::write(
        schema.join("workflow.json"),
        r#"{"input_schema":{"type":"object"}}"#,
    )?;

    let params = json!({});
    let suites = discovery::catalog(&scratch.0)?;
    assert_eq!(
        suites
            .iter()
            .map(|item| item.workflow_name.as_str())
            .collect::<Vec<_>>(),
        ["older", "report", "schema"]
    );
    assert_eq!(suites[1].title.as_deref(), Some("Report"));
    let report_definition = discovery::resolve(&scratch.0, "report", &params)?;
    assert_eq!(
        report_definition.entry_path,
        report.join("src/report.ts").canonicalize()?
    );
    assert_eq!(report_definition.timeout, Some(Duration::from_secs(9)));
    assert_eq!(
        discovery::resolve(&scratch.0, "older", &params)?.entry_path,
        old.join("main.js").canonicalize()?
    );
    let outside = discovery::resolve(&scratch.0, "outside", &params)
        .err()
        .ok_or("external entry")?;
    assert_eq!(outside.code(), ErrorCode::InvalidRequest);
    let name = discovery::resolve(&scratch.0, "../older", &params)
        .err()
        .ok_or("invalid name")?;
    assert_eq!(name.0.extensions["reason"], "invalid_workflow_name");
    let schema = discovery::resolve(&scratch.0, "schema", &params)
        .err()
        .ok_or("schema must be enforced")?;
    assert_eq!(
        schema.0.extensions["reason"],
        "unsupported_workflow_input_schema"
    );
    fs::write(
        report.join("workflow.json"),
        r#"{"entry":"missing.ts","timeout_sec":12}"#,
    )?;
    assert_eq!(
        discovery::resume_timeout(&scratch.0, "report")?,
        Some(Duration::from_secs(12))
    );
    Ok(())
}

#[tokio::test]
async fn runtime_detection_reports_a_missing_runtime() -> TestResult {
    let error = Runtime::detect_in(&[])
        .await
        .err()
        .ok_or("empty runtime search path must fail")?;
    assert_eq!(error.code(), ErrorCode::Overloaded);
    assert_eq!(error.0.extensions["reason"], "workflow_runtime_unavailable");
    Ok(())
}

#[tokio::test]
#[ignore = "requires COOPLET_TEST_WORKFLOW_RUNTIME pointing to a real Node.js or Bun executable"]
async fn real_runtime_loads_bare_sdk_after_registration() -> TestResult {
    let runtime_path = PathBuf::from(
        env::var_os("COOPLET_TEST_WORKFLOW_RUNTIME").ok_or("set COOPLET_TEST_WORKFLOW_RUNTIME")?,
    );
    let scratch = Scratch::new()?;
    let bin = scratch.0.join("bin");
    fs::create_dir(&bin)?;
    let launcher = if runtime_path.file_name().is_some_and(|name| name == "bun") {
        "bun"
    } else {
        "node"
    };
    symlink(runtime_path.canonicalize()?, bin.join(launcher))?;
    let runtime = Runtime::detect_in(&[bin]).await?;
    let workspace = scratch.0.join("commonjs # project");
    let state = scratch.0.join("state # directory");
    let project = workspace.join(".cooplet/workflows/probe");
    fs::create_dir_all(&project)?;
    fs::write(workspace.join("package.json"), r#"{"type":"commonjs"}"#)?;
    fs::write(
        workspace.join("bunfig.toml"),
        "preload = [\"./user-preload.ts\"]\n",
    )?;
    fs::write(
        workspace.join("user-preload.ts"),
        "console.log('unwanted project preload');\n",
    )?;
    fs::write(
        project.join("helper.ts"),
        "export const answer: number = 42;\n",
    )?;
    fs::write(
        project.join("main.ts"),
        "import { defineWorkflow, type JsonValue } from '@cooplet/workflow';\nimport { answer } from './helper.ts';\ntype Expected = JsonValue;\nconst result: Expected = typeof defineWorkflow === 'function' ? answer : null;\nconsole.log(result);\n",
    )?;
    let initialized = init::initialize(&workspace, &state)?;
    if let Some(tsc) = env::var_os("COOPLET_TEST_WORKFLOW_TSC") {
        let output = std::process::Command::new(tsc)
            .arg("-p")
            .arg(&initialized.tsconfig)
            .output()?;
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let sdk = bundle::extract(&state)?;
    assert!(!workspace.join("node_modules").exists());
    let definition = discovery::resolve(&workspace, "probe", &json!({}))?;
    let run = RunId::generate()?;
    let listener = "127.0.0.1:8754".parse()?;
    let launch = || {
        runtime.command(
            &sdk,
            &definition.entry_path,
            &definition.workspace_dir,
            &run,
            listener,
            &state.join("no-token-needed"),
        )
    };

    for released in [false, true] {
        let mut command = launch()?;
        assert_eq!(command.get_envs().count(), 4);
        let mut worker = ProcessHandle::spawn_isolated_group(command.stdout(Stdio::piped()))?;
        let mut stdout = worker.take_stdout().ok_or("worker has no stdout")?;
        if released {
            release(&mut worker)?;
        } else {
            drop(worker.take_stdin());
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while !worker.observe_exit()? {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, cooplet_platform::PlatformError>(())
        })
        .await??;
        let exit = worker
            .terminate_and_reap(Duration::ZERO)?
            .leader_status
            .ok_or("exit status missing")?;
        let mut output = String::new();
        stdout.read_to_string(&mut output)?;
        assert_eq!(exit.success(), released);
        assert_eq!(output, if released { "42\n" } else { "" });
    }
    Ok(())
}
