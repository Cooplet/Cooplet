use std::{
    fs,
    io::{self, BufRead, BufReader},
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use cooplet_client::{BearerToken, ClientConfig, CoopletClient, Destination};
use cooplet_protocol::{HubId, InfoResponse, NodeId};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader as AsyncBufReader, copy, copy_bidirectional},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinSet,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(15);
const FENCE_ACK: u8 = 1;
const ACK_CLAIMED: u8 = 2;
const ACK_DROPPED: u8 = 3;
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub struct BridgeHub {
    process: Process,
    pub root: Scratch,
    pub id: HubId,
    pub origin: String,
    pub admin: CoopletClient,
}

#[derive(Deserialize)]
pub struct Enrollment {
    pub node_id: NodeId,
    pub token: String,
}

impl BridgeHub {
    pub async fn start() -> TestResult<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let program = tokio::task::spawn_blocking(hub_binary).await??;
        let root = Scratch::new()?;
        let init = Command::new(program)
            .arg("init")
            .arg("--state-dir")
            .arg(&root.0)
            .output()?;
        assert!(
            init.status.success(),
            "Hub init failed: {}",
            String::from_utf8_lossy(&init.stderr)
        );
        let mut process = Process(
            Command::new(program)
                .arg("run")
                .arg("--state-dir")
                .arg(&root.0)
                .args([
                    "--listen",
                    "127.0.0.1:0",
                    "--public-origin",
                    "http://127.0.0.1:0",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()?,
        );
        let stderr = process.0.stderr.take().ok_or("Hub stderr was not piped")?;
        let (ready, listening) = oneshot::channel();
        std::thread::spawn(move || {
            let mut ready = Some(ready);
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if let Some(address) = line.strip_prefix("Hub listening on ")
                    && let Some(ready) = ready.take()
                {
                    let _ = ready.send(address.parse::<SocketAddr>());
                } else {
                    eprintln!("{line}");
                }
            }
        });
        let address = timeout(WAIT, listening).await???;
        let origin = format!("http://{address}");
        let url = origin.parse()?;
        let InfoResponse::Hub(info) = CoopletClient::discover_info(&url).await? else {
            return Err("the subprocess did not identify itself as a Hub".into());
        };
        let token = fs::read_to_string(root.0.join("admin.token"))?;
        let admin = CoopletClient::new(ClientConfig::new(
            url,
            Destination::Hub {
                expected_hub_id: info.hub_id.clone(),
            },
            Some(BearerToken::new(token.trim())?),
        ))?;
        Ok(Self {
            process,
            root,
            id: info.hub_id,
            origin,
            admin,
        })
    }

    pub async fn issue(&self, name: &str) -> TestResult<Enrollment> {
        let key = format!("enroll-{name}");
        Ok(self
            .admin
            .post_json("/v1/enrollment-tokens", &json!({"name":name}), Some(&key))
            .await?)
    }

    pub fn client(&self, token: &str) -> TestResult<CoopletClient> {
        Ok(CoopletClient::new(ClientConfig::new(
            self.origin.parse()?,
            Destination::Hub {
                expected_hub_id: self.id.clone(),
            },
            Some(BearerToken::new(token)?),
        ))?)
    }

    pub fn binding(&self, enrollment: &Enrollment) -> Value {
        json!({"hub_url":self.origin,"hub_id":self.id,"token":enrollment.token})
    }

    /// Count blob requests at the real Hub's HTTP boundary, including cache misses.
    pub async fn observe_blob_requests(&mut self) -> TestResult<BlobRequests> {
        self.proxy_blob_requests(false, None).await
    }

    pub async fn lose_first_blob_upload_ack(&mut self) -> TestResult<BlobRequests> {
        self.proxy_blob_requests(true, None).await
    }

    pub async fn pause_first_blob_upload(&mut self) -> TestResult<(BlobRequests, PausedUpload)> {
        let (arrived, paused) = oneshot::channel();
        let (resume, released) = oneshot::channel();
        let requests = self
            .proxy_blob_requests(false, Some(UploadBarrier { arrived, released }))
            .await?;
        Ok((requests, PausedUpload { paused, resume }))
    }

    async fn proxy_blob_requests(
        &mut self,
        drop_ack: bool,
        barrier: Option<UploadBarrier>,
    ) -> TestResult<BlobRequests> {
        let upstream: SocketAddr = self.origin.trim_start_matches("http://").parse()?;
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        self.origin = format!("http://{}", listener.local_addr()?);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = requests.clone();
        let ack = Arc::new(AtomicU8::new(if drop_ack { FENCE_ACK } else { 0 }));
        let proxy_ack = ack.clone();
        let barrier = Arc::new(Mutex::new(barrier));
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((peer, _)) = accepted else { break };
                        connections.spawn(observe_connection(
                            peer, upstream, observed.clone(), proxy_ack.clone(), barrier.clone(),
                        ));
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(BlobRequests {
            requests,
            ack,
            _tasks: tasks,
        })
    }

    pub async fn stop(&mut self) -> TestResult {
        let status = Command::new("sh")
            .args([
                "-c",
                r#"kill -TERM "$1""#,
                "bridge-hub",
                &self.process.0.id().to_string(),
            ])
            .status()?;
        assert!(status.success());
        timeout(WAIT, async {
            loop {
                if let Some(status) = self.process.0.try_wait()? {
                    assert!(status.success(), "Hub did not drain cleanly: {status}");
                    return Ok::<_, io::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        Ok(())
    }
}

struct UploadBarrier {
    arrived: oneshot::Sender<()>,
    released: oneshot::Receiver<()>,
}

pub struct PausedUpload {
    paused: oneshot::Receiver<()>,
    resume: oneshot::Sender<()>,
}

impl PausedUpload {
    pub async fn wait(&mut self) -> TestResult {
        timeout(WAIT, &mut self.paused).await??;
        Ok(())
    }

    pub fn release(self) -> TestResult {
        self.resume
            .send(())
            .map_err(|_| "Blob upload stopped before release".into())
    }
}

pub struct BlobRequests {
    requests: Arc<Mutex<Vec<String>>>,
    ack: Arc<AtomicU8>,
    _tasks: JoinSet<()>,
}

impl BlobRequests {
    pub fn snapshot(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn first_upload_ack_dropped(&self) -> bool {
        self.ack.load(Ordering::Acquire) == ACK_DROPPED
    }
}

async fn observe_connection(
    peer: TcpStream,
    upstream: SocketAddr,
    observed: Arc<Mutex<Vec<String>>>,
    ack: Arc<AtomicU8>,
    barrier: Arc<Mutex<Option<UploadBarrier>>>,
) -> io::Result<()> {
    peer.set_nodelay(true)?;
    let mut peer = AsyncBufReader::new(peer);
    let mut line = String::new();
    if peer.read_line(&mut line).await? == 0 {
        return Ok(());
    }
    let mut fields = line.split_ascii_whitespace();
    let method = fields.next().unwrap_or_default();
    let path = fields.next().unwrap_or_default();
    if path == "/v1/blobs" || path.starts_with("/v1/blobs/") {
        observed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(format!("{method} {path}"));
    }
    let websocket = path == "/v1/bridge/connect";
    let upload = method == "POST" && path == "/v1/blobs";
    let drop_ack = upload
        && ack
            .compare_exchange(FENCE_ACK, ACK_CLAIMED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
    let pause = upload
        .then(|| {
            barrier
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        })
        .flatten();
    let mut hub = TcpStream::connect(upstream).await?;
    hub.set_nodelay(true)?;
    hub.write_all(line.as_bytes()).await?;
    loop {
        line.clear();
        if peer.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        if line == "\r\n" {
            break;
        }
        if websocket
            || !line
                .split_once(':')
                .is_some_and(|(name, _)| name.eq_ignore_ascii_case("connection"))
        {
            hub.write_all(line.as_bytes()).await?;
        }
    }
    // Keep each HTTP request observable without parsing streamed bodies. The
    // upgraded connection continues to carry every frame of the same bridge.
    if !websocket {
        hub.write_all(b"Connection: close\r\n").await?;
    }
    hub.write_all(b"\r\n").await?;
    if let Some(pause) = pause {
        let _ = pause.arrived.send(());
        pause.released.await.map_err(io::Error::other)?;
    }
    if drop_ack {
        // The first final status is emitted only after the Hub finishes processing the
        // upload. Close the client side before forwarding any part of that response.
        let (read, mut write) = hub.split();
        let mut response = AsyncBufReader::new(read);
        let mut status = String::new();
        let committed = async {
            response.read_line(&mut status).await?;
            if !status.starts_with("HTTP/1.1 201 ") {
                return Err(io::Error::other(format!(
                    "Expected committed upload: {status}"
                )));
            }
            ack.store(ACK_DROPPED, Ordering::Release);
            Ok(())
        };
        return tokio::select! {
            result = committed => result,
            copied = copy(&mut peer, &mut write) => copied.map(|_| ()),
        };
    }
    copy_bidirectional(&mut peer, &mut hub).await?;
    Ok(())
}

pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!(
            "cooplet-bridge-{}",
            HubId::generate().map_err(io::Error::other)?
        ));
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub struct Process(pub Child);

impl Drop for Process {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

pub fn write_private(path: &Path, body: &[u8]) -> io::Result<()> {
    use std::io::Write;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(body)
}

fn hub_binary() -> io::Result<&'static Path> {
    static BINARY: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    match BINARY.get_or_init(|| build_hub_binary().map_err(|error| error.to_string())) {
        Ok(path) => Ok(path),
        Err(error) => Err(io::Error::other(error.clone())),
    }
}

fn build_hub_binary() -> io::Result<PathBuf> {
    let path = if let Some(override_path) = std::env::var_os("COOPLET_HUB_BIN") {
        PathBuf::from(override_path)
    } else {
        let executable = std::env::current_exe()?;
        let profile_dir = executable.parent().and_then(Path::parent).ok_or_else(|| {
            io::Error::other("the bridge test executable is missing its Cargo profile directory")
        })?;
        let target_dir = profile_dir.parent().ok_or_else(|| {
            io::Error::other("the bridge test executable is missing its Cargo target directory")
        })?;
        let mut cargo = Command::new(env!("CARGO"));
        cargo.args([
            "build",
            "-p",
            "cooplet-hub",
            "--bin",
            "cooplet-hub",
            "--offline",
            "--locked",
        ]);
        if profile_dir.ends_with("release") {
            cargo.arg("--release");
        }
        let status = cargo.env("CARGO_TARGET_DIR", target_dir).status()?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "nested Cargo build of cooplet-hub failed: {status}"
            )));
        }
        profile_dir.join("cooplet-hub")
    };
    fs::canonicalize(path)
}
