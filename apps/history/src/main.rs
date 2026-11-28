mod config;
mod ingest;
mod store;

use std::{
    fs,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::{Args, Parser, Subcommand, ValueEnum};
use cooplet_protocol::{EventKind, SourceId};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::task;

use crate::{
    config::{Config, create_private_file, parent, remove_created_file, validate_filename},
    store::{Filters, OutputOrder},
};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Parser)]
#[command(version, about = "Archive Cooplet EventBus journals")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Archive events from the configured Node and Hub journals.
    Run {
        #[arg(long)]
        config: PathBuf,
        /// Stop after catching up to a fixed snapshot of each source.
        #[arg(long)]
        once: bool,
    },
    /// Show durable archive cursors, gap counts, and event totals.
    Status {
        #[arg(long)]
        config: PathBuf,
    },
    /// Print the most recent matching event envelopes as JSON Lines.
    Query {
        #[command(flatten)]
        selection: Selection,
        #[arg(long)]
        kind: Option<EventKind>,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        contains: Option<String>,
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
    /// Export matching event envelopes in journal order.
    Export {
        #[command(flatten)]
        selection: Selection,
        #[arg(long, value_enum)]
        format: ExportFormat,
        /// Output file to create. Use '-' for stdout.
        #[arg(long, default_value = "-")]
        out: PathBuf,
    },
}

#[derive(Args)]
struct Selection {
    #[arg(long)]
    db: PathBuf,
    #[arg(long)]
    source: Option<SourceId>,
    #[arg(long)]
    aggregate: Option<String>,
    /// Earliest timestamp to include, in RFC 3339 format.
    #[arg(long, value_parser = parse_since)]
    since: Option<i64>,
}

impl Selection {
    fn filters(self) -> (PathBuf, Filters) {
        (
            self.db,
            Filters {
                source: self.source,
                aggregate: self.aggregate,
                since_ms: self.since,
                ..Filters::default()
            },
        )
    }
}

#[derive(Clone, ValueEnum)]
enum ExportFormat {
    Jsonl,
}

#[tokio::main]
async fn main() -> ExitCode {
    if rustls::crypto::ring::default_provider()
        .install_default()
        .is_err()
    {
        eprintln!("Failed to install the Rustls ring crypto provider");
        return ExitCode::FAILURE;
    }
    match execute(Cli::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cooplet-history: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn execute(command: Command) -> Result<()> {
    match command {
        Command::Run { config, once } => ingest::run(config, once).await,
        other => task::spawn_blocking(move || offline(other)).await?,
    }
}

fn offline(command: Command) -> Result<()> {
    match command {
        Command::Status { config } => {
            let config = Config::load(&config)?;
            let status = store::status(
                &config.db,
                config.sources.into_iter().map(|source| source.id),
            )?;
            let mut output = io::stdout().lock();
            serde_json::to_writer(&mut output, &status)?;
            writeln!(output)?;
            output.flush()?;
            Ok(())
        }
        Command::Query {
            selection,
            kind,
            actor,
            contains,
            limit,
        } => {
            let (db, mut filters) = selection.filters();
            filters.kind = kind;
            filters.actor = actor;
            filters.contains = contains;
            store::read_events(
                &db,
                filters,
                OutputOrder::Recent(limit),
                BufWriter::new(io::stdout().lock()),
            )
        }
        Command::Export {
            selection,
            format: ExportFormat::Jsonl,
            out,
        } => {
            let (db, filters) = selection.filters();
            export(&db, filters, &out)
        }
        Command::Run { .. } => Err("run requires the async EventBus subscriber".into()),
    }
}

fn export(db: &Path, filters: Filters, output: &Path) -> Result<()> {
    if output == Path::new("-") {
        return store::read_events(
            db,
            filters,
            OutputOrder::Journal,
            BufWriter::new(io::stdout().lock()),
        );
    }
    validate_filename(db)?;
    validate_filename(output)?;
    let db_path =
        fs::canonicalize(parent(db))?.join(db.file_name().ok_or("missing database name")?);
    let output = fs::canonicalize(parent(output))?
        .join(output.file_name().ok_or("missing output file name")?);
    if db_path == output {
        return Err("output path is the archive database".into());
    }
    // A file-size limit delivers SIGXFSZ before write returns EFBIG. Keep
    // the process alive to report the write error and unlink its output.
    let _file_size_signal =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(libc::SIGXFSZ))?;
    let file = create_private_file(&output)?;
    if let Err(error) = store::read_events(db, filters, OutputOrder::Journal, BufWriter::new(&file))
    {
        remove_created_file(&output, &file);
        return Err(error);
    }
    Ok(())
}

fn parse_since(input: &str) -> std::result::Result<i64, &'static str> {
    const INVALID: &str = "expected an RFC 3339 date and time with a UTC offset";
    let bytes = input.as_bytes();
    if !matches!(bytes.get(10), Some(b'T' | b't')) {
        return Err(INVALID);
    }
    let time = OffsetDateTime::parse(input, &Rfc3339).map_err(|_| INVALID)?;
    let nanos = time.unix_timestamp_nanos();
    let sub_millisecond = bytes
        .get(19..)
        .and_then(|tail| tail.strip_prefix(b"."))
        .is_some_and(|fraction| {
            fraction
                .iter()
                .take_while(|digit| digit.is_ascii_digit())
                .skip(3)
                .any(|&digit| digit != b'0')
        });
    let rounded = nanos.div_euclid(1_000_000)
        + i128::from(nanos.rem_euclid(1_000_000) != 0 || sub_millisecond);
    i64::try_from(rounded).map_err(|_| INVALID)
}

#[cfg(test)]
mod test_support;

#[cfg(test)]
mod tests {
    use super::parse_since;

    #[test]
    fn inclusive_since_rounds_toward_the_next_millisecond() {
        assert_eq!(parse_since("1970-01-01T01:00:00.00000000001+01:00"), Ok(1));
        assert_eq!(parse_since("1969-12-31T23:59:59.999999999Z"), Ok(0));
        assert_eq!(parse_since("1969-12-31T23:59:59.999000Z"), Ok(-1));
        assert_eq!(
            parse_since("2026-05-02T08:00:00-04:00"),
            parse_since("2026-05-02T12:00:00Z")
        );
        for input in [
            "2026-05-02",
            "2026-05-02T12:00:00",
            "2026-02-31T12:00:00Z",
            "2026-05-02_12:00:00Z",
        ] {
            assert!(parse_since(input).is_err(), "{input}");
        }
    }
}
