use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};

use cooplet_platform::PrivateFs;
use cooplet_protocol::{AggregateType, EventEnvelope, EventId, EventKind, NodeId, SourceId};
use serde_json::{Value, json};

use crate::{Result, config::Config};

pub struct Archive {
    pub dir: PathBuf,
    pub config: Config,
}

impl Archive {
    pub fn new() -> Result<Self> {
        let id = NodeId::generate()?;
        let dir = PrivateFs::ensure_private_dir(&std::env::temp_dir().join(id.as_str()))?;
        let config_file = dir.join("history.toml");
        fs::write(
            &config_file,
            format!(
                "db = \"archive.sqlite3\"\n
             [[sources]]\n
             id = \"{id}\"\n
             endpoint = \"http://127.0.0.1:1\"\n
             token_file = \"node.token\"\n"
            ),
        )?;
        fs::set_permissions(&config_file, fs::Permissions::from_mode(0o644))?;
        let config = Config::load(&config_file)?;
        Ok(Self { dir, config })
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub fn event(id: &SourceId, seq: u64, payload: Value) -> Result<EventEnvelope> {
    Ok(EventEnvelope {
        source_id: id.clone(),
        source_kind: id.kind(),
        seq,
        event_id: EventId::generate()?,
        kind: EventKind::WorkflowLog,
        aggregate_type: AggregateType::WorkflowRun,
        aggregate_id: "fixture-run".to_owned(),
        actor_id: Some("fixture-actor".to_owned()),
        created_at_ms: 1,
        payload,
    })
}

pub fn short_event(id: &SourceId, seq: u64) -> Result<EventEnvelope> {
    event(id, seq, json!({"message":"short batch"}))
}
