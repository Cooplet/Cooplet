use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs::{self, File, Metadata, OpenOptions, Permissions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use cooplet_client::{BearerToken, ClientConfig, Destination, validate_hub_origin};
use cooplet_platform::{PrivateFs, current_euid};
use cooplet_protocol::SourceId;
use serde::Deserialize;
use url::{Host, Url};

use crate::Result;

const DEFAULT_MAX_PAGE_COUNT: u32 = 1_048_576;
const MAX_PAGE_COUNT: u32 = u32::MAX - 1;
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

pub const SQLITE_SIDECARS: [&str; 4] = ["-wal", "-shm", "-journal", ".lock"];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    db: PathBuf,
    max_page_count: Option<u32>,
    sources: Vec<FileSource>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSource {
    id: SourceId,
    endpoint: String,
    token_file: PathBuf,
}

pub struct Config {
    pub db: PathBuf,
    pub max_page_count: u32,
    pub sources: Vec<Source>,
    config_file: File,
}

#[derive(Clone)]
pub struct Source {
    pub id: SourceId,
    pub endpoint: Url,
    token_file: PathBuf,
}

impl Source {
    pub fn client_config(&self, token: BearerToken) -> ClientConfig {
        let destination = match &self.id {
            SourceId::Node(_) => Destination::LocalNode,
            SourceId::Hub(id) => Destination::Hub {
                expected_hub_id: id.clone(),
            },
        };
        ClientConfig::new(self.endpoint.clone(), destination, Some(token))
    }

    fn read_token(&self) -> Result<BearerToken> {
        let bytes = PrivateFs::read_private_file(&self.token_file, 4096)?;
        let text = std::str::from_utf8(&bytes).map_err(|_| "bearer file must be UTF-8")?;
        let token = text
            .strip_suffix("\r\n")
            .or_else(|| text.strip_suffix('\n'))
            .unwrap_or(text);
        Ok(BearerToken::new(token)?)
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        validate_filename(path)?;
        let parent = fs::canonicalize(parent(path))?;
        let config_file = PrivateFs::open_confined_regular_file(
            &parent,
            Path::new(path.file_name().ok_or("missing config file name")?),
            None,
        )?;
        let metadata = config_file.metadata()?;
        if metadata.uid() != current_euid() || metadata.nlink() != 1 {
            return Err("config must be a single-link file owned by the current user".into());
        }
        if metadata.mode() & 0o022 != 0 {
            return Err("config must not be writable by group or others".into());
        }
        let mut bytes = Vec::new();
        (&config_file)
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_CONFIG_BYTES {
            return Err("config exceeds 1 MiB".into());
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| "config must be UTF-8")?;
        let raw: FileConfig = toml::from_str(text).map_err(|error| {
            let offset = error.span().map_or(0, |span| span.start);
            format!("invalid History TOML near byte {offset}")
        })?;
        let max_page_count = raw.max_page_count.unwrap_or(DEFAULT_MAX_PAGE_COUNT);
        if !(1..=MAX_PAGE_COUNT).contains(&max_page_count) {
            return Err("max_page_count must be between 1 and 4294967294".into());
        }
        if raw.sources.is_empty() {
            return Err("config must contain at least one [[sources]] entry".into());
        }
        let db = relative_to(&parent, &raw.db)?;
        let mut ids = BTreeSet::new();
        let mut sources = Vec::new();
        for raw in raw.sources {
            if !ids.insert(raw.id.clone()) {
                return Err(format!("source {} is configured more than once", raw.id).into());
            }
            let endpoint = Url::parse(&raw.endpoint)
                .map_err(|_| format!("source {} has an invalid origin", raw.id))?;
            let loopback = validate_hub_origin(&endpoint)
                .map_err(|_| format!("source {} has an invalid origin", raw.id))?;
            if matches!(raw.id, SourceId::Node(_)) && !loopback {
                return Err(format!("Node {} requires a literal loopback origin", raw.id).into());
            }
            // URL parsing can normalize legacy IPv4 spellings into loopback. Require an
            // IP literal in the supplied Node origin, including when HTTP is used.
            if matches!(raw.id, SourceId::Node(_)) && !literal_loopback(&raw.endpoint, &endpoint) {
                return Err(format!("Node {} requires a literal loopback origin", raw.id).into());
            }
            sources.push(Source {
                id: raw.id,
                endpoint,
                token_file: relative_to(&parent, &raw.token_file)?,
            });
        }
        Ok(Self {
            db,
            max_page_count,
            sources,
            config_file,
        })
    }

    pub fn read_tokens(&self) -> Result<Vec<BearerToken>> {
        let db = match fs::symlink_metadata(&self.db) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(db) = &db
            && same_file(db, &self.config_file.metadata()?)
        {
            return Err("archive database and config refer to the same file".into());
        }
        self.sources
            .iter()
            .map(|source| {
                if let Some(db) = &db
                    && same_file(db, &fs::symlink_metadata(&source.token_file)?)
                {
                    return Err(
                        format!("source {} token aliases the archive database", source.id).into(),
                    );
                }
                source
                    .read_token()
                    .map_err(|error| format!("source {} token: {error}", source.id).into())
            })
            .collect()
    }
}

fn literal_loopback(raw: &str, url: &Url) -> bool {
    let Some((_, authority)) = raw.split_once("://") else {
        return false;
    };
    let authority = authority.trim_end_matches('/');
    match url.host() {
        Some(Host::Ipv4(ip)) => authority.split(':').next() == Some(ip.to_string().as_str()),
        Some(Host::Ipv6(ip)) => {
            authority
                .strip_prefix('[')
                .and_then(|rest| rest.split_once(']'))
                .and_then(|(literal, _)| literal.parse::<std::net::Ipv6Addr>().ok())
                == Some(ip)
        }
        _ => false,
    }
}

fn relative_to(base: &Path, path: &Path) -> Result<PathBuf> {
    validate_filename(path)?;
    Ok(base.join(path))
}

pub fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

pub fn validate_filename(path: &Path) -> Result<()> {
    let name = path.file_name().ok_or("expected a file path")?;
    let bytes = name.as_encoded_bytes();
    if SQLITE_SIDECARS.iter().any(|suffix| {
        bytes
            .get(bytes.len().saturating_sub(suffix.len())..)
            .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix.as_bytes()))
    }) {
        return Err(format!("reserved SQLite sidecar name: {}", path.display()).into());
    }
    Ok(())
}

pub fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    PathBuf::from(name)
}

pub fn create_private_file(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    if let Err(error) = file.set_permissions(Permissions::from_mode(0o600)) {
        remove_created_file(path, &file);
        return Err(error);
    }
    Ok(file)
}

pub fn remove_created_file(path: &Path, file: &File) {
    if let (Ok(created), Ok(current)) = (file.metadata(), fs::symlink_metadata(path))
        && same_file(&created, &current)
    {
        let _ = fs::remove_file(path);
    }
}

fn same_file(left: &Metadata, right: &Metadata) -> bool {
    (left.dev(), left.ino()) == (right.dev(), right.ino())
}
