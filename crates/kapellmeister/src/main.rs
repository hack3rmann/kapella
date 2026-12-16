pub mod archive;
pub mod config;
pub mod dataset;
pub mod ipc;
mod job_files;
pub mod manifest;
pub mod music;
pub mod store;

use crate::{
    config::{default_store_path, get_default_config_path},
    store::{DemuxClient, ItemResult, StoreCmd},
};
use clap::Parser;
use display_error_chain::ErrorChainExt as _;
use kapella_store::{Store, StoreError};
use std::{path::PathBuf, process::ExitCode};
use thiserror::Error;
use tokio::{io, select, signal::unix::SignalKind, task::JoinSet, try_join};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[derive(Debug, Error)]
enum DaemonError {
    #[error("cannot read SSH host key {}", path.display())]
    ReadKey {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("cannot decode SSH host key")]
    DecodeKey(#[source] russh::keys::Error),
    #[error("cannot open store {}", path.display())]
    OpenStore {
        path: PathBuf,
        #[source]
        source: StoreError,
    },
    #[error("cannot resume leased items")]
    Resume(#[source] StoreError),
    #[error("daemon task failed")]
    Join(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Distributed computation orchestrator
#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(long)]
    host_key: PathBuf,
    #[arg(long, default_value = "/etc/kapella/workers")]
    workers_dir: PathBuf,
    #[arg(long, default_value_os_t = get_default_config_path())]
    pub config: PathBuf,

    #[arg(long, default_value_os_t = default_store_path())]
    pub store: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    match start(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!(error = %error.chain(), "kapellmeister failed");
            ExitCode::FAILURE
        }
    }
}

async fn start(args: Args) -> Result<(), DaemonError> {
    let key = tokio::fs::read_to_string(&args.host_key)
        .await
        .map_err(|source| DaemonError::ReadKey {
            path: args.host_key,
            source,
        })?;
    let key = russh::keys::decode_secret_key(&key, None).map_err(DaemonError::DecodeKey)?;
    let mut store = Store::open(&args.store)
        .await
        .map_err(|source| DaemonError::OpenStore {
            path: args.store,
            source,
        })?;
    let resumed = store.resume_leased().await.map_err(DaemonError::Resume)?;
    if resumed > 0 {
        info!(resumed, "requeued leased items after restart");
    }

    let (cmd_tx, cmd_rx) = flume::bounded(32);
    let (reply_tx, reply_rx) = flume::bounded(32);
    let (result_tx, result_rx) = flume::bounded(32);
    // A command can produce a reply as soon as its waiter is registered.
    let (register_tx, register_rx) = flume::bounded(0);

    let cancel = CancellationToken::new();
    let demux = DemuxClient::new(register_tx);

    let mut tasks = JoinSet::new();
    let actor_token = cancel.child_token();
    tasks.spawn(async move {
        store::run_actor(store, cmd_rx, reply_tx, result_rx, actor_token).await;
        Ok(())
    });
    let demux_token = cancel.child_token();
    tasks.spawn(async move {
        store::run_demux(reply_rx, register_rx, demux_token).await;
        Ok(())
    });
    tasks.spawn(listen(
        key,
        args.workers_dir,
        cancel.child_token(),
        cmd_tx,
        demux,
        result_tx,
    ));

    let mut outcome = select! {
        Some(result) = tasks.join_next() => result.map_err(DaemonError::from).and_then(|r| r.map_err(Into::into)),
        signal = signals() => signal.map(|signal| info!(?signal, "shutting down")).map_err(Into::into),
    };
    cancel.cancel();
    while let Some(result) = tasks.join_next().await {
        outcome = outcome.and(
            result
                .map_err(DaemonError::from)
                .and_then(|r| r.map_err(Into::into)),
        );
    }
    outcome
}

async fn listen(
    key: russh::keys::PrivateKey,
    workers_dir: PathBuf,
    cancel: CancellationToken,
    cmd_tx: flume::Sender<StoreCmd>,
    demux: DemuxClient,
    result_tx: flume::Sender<ItemResult>,
) -> io::Result<()> {
    try_join!(
        music::listen(key, workers_dir, cancel.child_token(), result_tx),
        ipc::listen(cancel.child_token(), cmd_tx, demux),
    )
    .map(|_| ())
}

async fn signals() -> io::Result<SignalKind> {
    use tokio::signal::unix::signal;

    let mut int = signal(SignalKind::interrupt())?;
    let mut quit = signal(SignalKind::quit())?;
    let mut hup = signal(SignalKind::hangup())?;
    let mut term = signal(SignalKind::terminate())?;

    Ok(select! {
        _ = int.recv() => SignalKind::interrupt(),
        _ = quit.recv() => SignalKind::quit(),
        _ = hup.recv() => SignalKind::hangup(),
        _ = term.recv() => SignalKind::terminate(),
    })
}
