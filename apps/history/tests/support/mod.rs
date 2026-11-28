pub mod peers;
pub mod relay;

use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Output, Stdio},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::Router;
use cooplet_platform::PrivateFs;
use cooplet_protocol::{EventEnvelope, NodeId, SourceId};
use rusqlite::{Connection, OpenFlags};
use serde::Deserialize;
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};

pub type TestResultError = Box<dyn std::error::Error + Send + Sync>;
pub type TestResult<T = ()> = Result<T, TestResultError>;
pub const WAIT: Duration = Duration::from_secs(20);

pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new() -> TestResult<Self> {
        let path =
            std::env::temp_dir().join(format!("cooplet-history-test-{}", NodeId::generate()?));
        Ok(Self(PrivateFs::ensure_private_dir(&path)?))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub struct Process(pub Child);

impl Process {
    pub fn signal(&self, name: &str) -> TestResult {
        let status = Command::new("sh")
            .args([
                "-c",
                r#"kill -s "$1" "$2""#,
                "history-test",
                name,
                &self.0.id().to_string(),
            ])
            .status()?;
        assert!(status.success(), "sending SIG{name} failed");
        Ok(())
    }

    pub async fn wait(&mut self) -> TestResult<ExitStatus> {
        Ok(timeout(WAIT, async {
            loop {
                if let Some(status) = self.0.try_wait()? {
                    return Ok::<_, io::Error>(status);
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await??)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

pub struct Server {
    pub origin: String,
    task: Option<JoinHandle<io::Result<()>>>,
}

impl Server {
    pub async fn start(app: Router) -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}", listener.local_addr()?);
        let task = Some(tokio::spawn(
            async move { axum::serve(listener, app).await },
        ));
        Ok(Self { origin, task })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub fn command(program: impl AsRef<Path>) -> Command {
    let mut command = Command::new(program.as_ref());
    command.env("TOKIO_WORKER_THREADS", "2");
    command
}

pub fn history() -> Command {
    command(env!("CARGO_BIN_EXE_cooplet-history"))
}

pub fn start_archive(config: &Path, once: bool) -> TestResult<Process> {
    let mut command = history();
    command
        .args(["run", "--config"])
        .arg(config)
        .stdout(Stdio::null());
    if once {
        command.arg("--once");
    }
    Ok(Process(command.spawn()?))
}

pub fn require_success(output: Output) -> TestResult<Vec<u8>> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output.stdout)
}

pub fn run_once(config: &Path) -> TestResult {
    require_success(
        history()
            .args(["run", "--once", "--config"])
            .arg(config)
            .output()?,
    )?;
    Ok(())
}

pub fn config(path: &Path, db: &Path, sources: &[(&SourceId, &str, &Path)]) -> TestResult {
    let mut toml = format!("db = {}\n", serde_json::to_string(db)?);
    for (id, endpoint, file) in sources {
        use std::fmt::Write;
        write!(
            toml,
            "\n[[sources]]\nid = {id:?}\nendpoint = {endpoint:?}\ntoken_file = {}\n",
            serde_json::to_string(file)?,
            id = id.as_str(),
        )?;
    }
    fs::write(path, toml)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o644))?;
    Ok(())
}

#[derive(Debug, Deserialize)]
pub struct Status {
    pub sources: Vec<SourceStatus>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct SourceStatus {
    pub source_id: SourceId,
    pub last_seq: u64,
    pub gap_count: u64,
    pub event_count: u64,
}

pub fn status(config: &Path) -> TestResult<Status> {
    let output = history()
        .args(["status", "--config"])
        .arg(config)
        .output()?;
    Ok(serde_json::from_slice(&require_success(output)?)?)
}

pub async fn wait_status(
    config: &Path,
    source: &SourceId,
    through: u64,
) -> TestResult<SourceStatus> {
    timeout(WAIT, async {
        loop {
            let output = history()
                .args(["status", "--config"])
                .arg(config)
                .output()?;
            if output.status.success() {
                let result: Status = serde_json::from_slice(&output.stdout)?;
                if let Some(entry) = result
                    .sources
                    .into_iter()
                    .find(|entry| entry.source_id == *source)
                    && entry.last_seq >= through
                {
                    return Ok(entry);
                }
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await?
}

pub fn export(db: &Path) -> TestResult<Vec<EventEnvelope>> {
    let output = history()
        .args(["export", "--format", "jsonl", "--db"])
        .arg(db)
        .output()?;
    envelopes(&require_success(output)?)
}

pub fn envelopes(bytes: &[u8]) -> TestResult<Vec<EventEnvelope>> {
    let lines = std::str::from_utf8(bytes)?.lines();
    Ok(lines.map(serde_json::from_str).collect::<Result<_, _>>()?)
}

type Gap = (u64, u64, String);

pub fn gaps(db: &Path) -> TestResult<Vec<Gap>> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut query =
        conn.prepare("SELECT from_seq, to_seq, reason FROM archive_gaps ORDER BY id")?;
    Ok(query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect::<Result<_, _>>()?)
}

pub fn now() -> TestResult<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}
