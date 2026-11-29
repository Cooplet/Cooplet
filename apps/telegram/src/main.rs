mod app;
mod bot;
mod egress;
mod ingress;
mod media;
mod mutation;
mod questions;
mod source;
mod store;
mod text;

use std::{env, path::PathBuf, process::ExitCode};

use bot::Bot;
use clap::{Parser, Subcommand};
use cooplet_platform::{FileLock, PrivateFs, current_euid};
use cooplet_protocol::HubId;
use url::Url;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Parser)]
#[command(version, about = "Connect a private Telegram bot to Cooplet")]
struct Args {
    #[arg(long, value_name = "DIRECTORY")]
    state_dir: PathBuf,
    #[arg(long, value_name = "FILE")]
    bot_token_file: PathBuf,
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    owner_telegram_user_id: i64,
    #[arg(long, default_value = "https://api.telegram.org", hide = true)]
    telegram_api_origin: String,
    #[command(subcommand)]
    source: Connect,
}

#[derive(Subcommand)]
enum Connect {
    /// Connect as the operator of a local Node.
    Node {
        #[arg(long, value_name = "FILE")]
        operator_credential: PathBuf,
        #[arg(long)]
        workspace_dir: Option<String>,
    },
    /// Connect using a scoped, non-admin human bearer.
    Hub {
        #[arg(long)]
        endpoint: Url,
        #[arg(long)]
        hub_id: HubId,
        #[arg(long, value_name = "FILE")]
        bearer_file: PathBuf,
        /// Default remote workspace for this Node, as NODE_ID=/path.
        #[arg(long, value_name = "NODE_ID=PATH")]
        workspace: Vec<String>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    if rustls::crypto::ring::default_provider()
        .install_default()
        .is_err()
    {
        eprintln!("Failed to install the Rustls ring crypto provider");
        return ExitCode::FAILURE;
    }
    if let Err(error) = run(args).await {
        eprintln!("Telegram adapter: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run(args: Args) -> Result<()> {
    let bot = Bot::new(&args.telegram_api_origin, &args.bot_token_file)?;
    let me = bot.get_me().await?;
    let runtime = env::var_os("XDG_RUNTIME_DIR")
        .filter(|value| !value.is_empty())
        .map_or_else(env::temp_dir, PathBuf::from);
    if !runtime.is_absolute() {
        return Err("XDG_RUNTIME_DIR must be absolute".into());
    }
    let lease_dir = PrivateFs::ensure_private_dir(
        &runtime.join(format!("cooplet-telegram-{}", current_euid())),
    )?;
    let _bot_lease = FileLock::acquire_exclusive(&lease_dir.join(format!("{}.lock", me.id)))?;
    let source = source::Source::connect(args.source).await?;
    let state_dir = PrivateFs::ensure_private_dir(&args.state_dir)?;
    let _state_lease = FileLock::acquire_exclusive(&state_dir.join("telegram.sqlite3.lock"))?;
    let pin = store::Pin {
        bot_id: me.id,
        owner_id: args.owner_telegram_user_id,
        source_id: source.id.clone(),
        actor_id: source.actor_id.clone(),
        participant_id: source.participant_id.clone(),
    };
    let store = store::Store::open(state_dir, pin).await?;
    bot.set_commands().await?;
    let app = app::App {
        bot,
        me,
        source,
        store,
        owner: args.owner_telegram_user_id,
        changed: tokio::sync::Notify::new(),
        refresh_cards: std::sync::atomic::AtomicBool::new(false),
        effects: tokio::sync::Mutex::new(()),
    };
    app.run().await
}
