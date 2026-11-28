mod read;
mod writer;

use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use cooplet_platform::{PrivateFs, current_euid};
use rusqlite::{Connection, OpenFlags};

use crate::{
    Result,
    config::{SQLITE_SIDECARS, parent, sidecar, validate_filename},
};

pub use read::{Filters, OutputOrder, read_events, status};
pub use writer::{Batch, PendingEvent, Writer};

const SCHEMA: &str = include_str!("store/schema.sql");
const SCHEMA_VERSION: u32 = 1;
pub const MAX_BATCH_EVENTS: u16 = 100;
pub const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

fn database_path(path: &Path, create_parent: bool) -> Result<PathBuf> {
    validate_filename(path)?;
    let directory = if create_parent {
        PrivateFs::ensure_private_dir(parent(path))?
    } else {
        PrivateFs::validate_private_dir(parent(path))?
    };
    Ok(directory.join(path.file_name().ok_or("missing database file name")?))
}

fn private_file_len(path: &Path) -> Result<Option<u64>> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.is_file()
                && metadata.uid() == current_euid()
                && metadata.nlink() == 1
                && metadata.mode() & 0o7777 == 0o600 =>
        {
            Ok(Some(metadata.len()))
        }
        Ok(_) => Err(format!(
            "expected a private regular single-link file: {}",
            path.display()
        )
        .into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn validate_sidecars(path: &Path) -> Result<()> {
    for suffix in SQLITE_SIDECARS {
        private_file_len(&sidecar(path, suffix))?;
    }
    Ok(())
}

fn open(path: &Path, flags: OpenFlags) -> Result<Connection> {
    Ok(Connection::open_with_flags(
        path,
        flags | OpenFlags::SQLITE_OPEN_NOFOLLOW | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?)
}

fn pragma<T: rusqlite::types::FromSql>(conn: &Connection, key: &str) -> rusqlite::Result<T> {
    conn.pragma_query_value(None, key, |row| row.get(0))
}

fn validate_schema(conn: &Connection) -> Result<()> {
    if pragma::<u32>(conn, "user_version")? != SCHEMA_VERSION
        || pragma::<u32>(conn, "auto_vacuum")? != 2
    {
        return Err("unsupported History database version or vacuum mode".into());
    }
    let mut statement =
        conn.prepare("SELECT sql FROM sqlite_schema WHERE substr(name, 1, 7) <> 'sqlite_'")?;
    let mut actual = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    actual.sort_unstable();
    let mut expected = SCHEMA
        .split(';')
        .map(str::trim)
        .filter(|sql| !sql.is_empty())
        .collect::<Vec<_>>();
    expected.sort_unstable();
    if !actual.iter().map(String::as_str).eq(expected) {
        return Err("database schema does not match History version 1".into());
    }
    Ok(())
}
