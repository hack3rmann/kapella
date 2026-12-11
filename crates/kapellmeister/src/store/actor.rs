#![allow(clippy::result_large_err)]

use crate::{
    dataset::{Dataset, DatasetError},
    manifest::{LoadedManifest, ManifestError},
};
use display_error_chain::ErrorChainExt as _;
use flume::{Receiver, Sender};
use kapella_store::{ItemRecord, ItemStatus, JobRecord, NewJob, StatusCounts, Store, StoreError};
use std::{future::Future, io, path::PathBuf};
use thiserror::Error;
use tokio::select;
use tokio_util::sync::CancellationToken;
use tracing::error;

#[derive(Debug, Error)]
pub enum JobError {
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Dataset(#[from] DatasetError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("an active job already exists; finish it or wait")]
    ActiveJobExists,
    #[error("no active job with id '{id}'")]
    NoActiveJob { id: String },
    #[error("cancelled")]
    Cancelled,
}

fn map_dataset(result: Result<Dataset, DatasetError>) -> Result<Dataset, JobError> {
    match result {
        Ok(dataset) => Ok(dataset),
        Err(DatasetError::Cancelled) => Err(JobError::Cancelled),
        Err(error) => Err(JobError::Dataset(error)),
    }
}

async fn until_cancel<T, E>(
    cancel: CancellationToken,
    fut: impl Future<Output = Result<T, E>>,
) -> Result<T, JobError>
where
    JobError: From<E>,
{
    select! {
        _ = cancel.cancelled() => Err(JobError::Cancelled),
        result = fut => Ok(result?),
    }
}

#[derive(Debug)]
pub enum StoreCmd {
    Control {
        corr: u64,
        name: String,
        duration: Option<std::time::Duration>,
    },
    RebuildEnv {
        corr: u64,
        id: String,
    },
    StartJob {
        corr: u64,
        job_dir: PathBuf,
    },
    AddPatterns {
        corr: u64,
        id: String,
        patterns: Vec<String>,
    },
    Status {
        corr: u64,
    },
}

#[derive(Debug)]
pub enum StoreReply {
    WorkerRequested {
        corr: u64,
        name: String,
        decision: kapella_job_info::WorkerDecision,
    },
    Message {
        corr: u64,
        result: Result<String, JobError>,
    },
    Status {
        corr: u64,
        result: Result<StatusCounts, StoreError>,
    },
}

impl StoreReply {
    pub fn corr(&self) -> u64 {
        match self {
            Self::WorkerRequested { corr, .. }
            | Self::Message { corr, .. }
            | Self::Status { corr, .. } => *corr,
        }
    }
}

#[derive(Clone, Debug)]
pub struct LeasedWork {
    pub job: JobRecord,
    pub item: ItemRecord,
}

#[derive(Debug)]
pub enum ItemResult {
    Sync {
        session: i64,
        fingerprint: [u8; 32],
        name: String,
        ip: String,
        applied: kapella_job_info::WorkerDecision,
        reply: Sender<kapella_job_info::WorkerDecision>,
    },
    Next {
        name: String,
        binding: Option<(i64, [u8; 32])>,
        session: i64,
        reply: Sender<Option<LeasedWork>>,
    },
    Connected {
        session: i64,
        name: String,
        ip: String,
    },
    Disconnected {
        session: i64,
    },
    Complete {
        session: i64,
        item_id: i64,
        status: ItemStatus,
        exit_code: i32,
        stderr: String,
        result_dir: Option<PathBuf>,
    },
}

pub async fn run(
    mut store: Store,
    cmd_rx: Receiver<StoreCmd>,
    reply_tx: Sender<StoreReply>,
    result_rx: Receiver<ItemResult>,
    cancel: CancellationToken,
) {
    let mut controls = std::collections::HashMap::new();
    let mut leases = std::collections::HashMap::new();
    loop {
        select! {
            _ = cancel.cancelled() => break,
            cmd = cmd_rx.recv_async() => {
                let Ok(cmd) = cmd else { break };
                handle_cmd(&mut store, &reply_tx, cmd, cancel.child_token()).await;
            }
            result = result_rx.recv_async() => {
                let Ok(result) = result else { break };
                if let Err(error) = handle_result(&mut store,&mut leases,&mut controls, result).await {
                    error!(error = %error.chain(), "failed to apply item result");
                }
            }
        }
    }
}

async fn handle_cmd(
    store: &mut Store,
    reply_tx: &Sender<StoreReply>,
    cmd: StoreCmd,
    cancel: CancellationToken,
) {
    match cmd {
        StoreCmd::Control {
            corr,
            name,
            duration,
        } => {
            let reply = match store.control(&name, duration).await {
                Ok(decision) => StoreReply::WorkerRequested {
                    corr,
                    name,
                    decision,
                },
                Err(error) => StoreReply::Message {
                    corr,
                    result: Err(error.into()),
                },
            };
            _ = reply_tx.send_async(reply).await;
        }
        StoreCmd::StartJob { corr, job_dir } => {
            let result = start_job(store, job_dir, cancel.child_token()).await;
            _ = reply_tx
                .send_async(StoreReply::Message { corr, result })
                .await;
        }
        StoreCmd::AddPatterns { corr, id, patterns } => {
            let result = add_patterns(store, id, patterns, cancel.child_token()).await;
            _ = reply_tx
                .send_async(StoreReply::Message { corr, result })
                .await;
        }
        StoreCmd::RebuildEnv { corr, id } => {
            let result = store
                .request_env_rebuild(&id)
                .await
                .map(|()| {
                    format!("scheduled rebuild of environment '{id}' for the next job using it")
                })
                .map_err(JobError::from);
            _ = reply_tx
                .send_async(StoreReply::Message { corr, result })
                .await;
        }
        StoreCmd::Status { corr } => {
            let result = store.status().await;
            _ = reply_tx
                .send_async(StoreReply::Status { corr, result })
                .await;
        }
    }
}

async fn handle_result(
    store: &mut Store,
    leases: &mut std::collections::HashMap<i64, i64>,
    controls: &mut std::collections::HashMap<String, (i64, [u8; 32], std::time::Instant)>,
    result: ItemResult,
) -> Result<(), StoreError> {
    match result {
        ItemResult::Sync {
            session,
            fingerprint,
            name,
            ip,
            applied,
            reply,
        } => {
            if controls
                .get(&name)
                .is_some_and(|(current, _, _)| *current > session)
            {
                return Ok(());
            }
            controls.insert(
                name.clone(),
                (session, fingerprint, std::time::Instant::now()),
            );
            let decision = store.sync_worker(&name, &ip, applied).await?;
            let _ = reply.try_send(decision);
            Ok(())
        }
        ItemResult::Next {
            session,
            name,
            binding,
            reply,
        } => {
            let valid = match (controls.get(&name), binding) {
                (Some((control, key, seen)), Some((claim, cert))) => {
                    *control == claim
                        && *key == cert
                        && seen.elapsed() < std::time::Duration::from_secs(8)
                }
                (None, None) => true, // Existing transport during rolling upgrades.
                _ => false,
            };
            if !valid {
                return Ok(());
            } // Closing reply ends the obsolete data connection.
            let work = if store.available(session).await? {
                store.lease_next().await?
            } else {
                None
            };
            if let Some((job, item)) = work {
                leases.insert(session, item.id);
                store.worker_assignment(session, Some(item.id)).await?;
                let id = item.id;
                if reply.try_send(Some(LeasedWork { job, item })).is_err() {
                    store.requeue_item(id).await?;
                    leases.remove(&session);
                }
            } else {
                let _ = reply.try_send(None);
            }
            Ok(())
        }
        ItemResult::Connected { session, name, ip } => {
            store.worker_connected(session, &name, &ip).await
        }
        ItemResult::Disconnected { session } => {
            if let Some(id) = leases.remove(&session) {
                store.requeue_item(id).await?;
            }
            store.worker_disconnected(session).await
        }
        ItemResult::Complete {
            session,
            item_id,
            status,
            exit_code,
            stderr,
            result_dir,
        } => {
            if leases.get(&session) != Some(&item_id) {
                return Ok(());
            }
            store.worker_assignment(session, None).await?;
            leases.remove(&session);
            store
                .complete_item(item_id, status, exit_code, &stderr, result_dir.as_deref())
                .await
        }
    }
}

async fn start_job(
    store: &mut Store,
    job_dir: PathBuf,
    cancel: CancellationToken,
) -> Result<String, JobError> {
    let loaded = until_cancel(cancel.child_token(), LoadedManifest::load(&job_dir)).await?;

    if until_cancel(cancel.child_token(), store.active_job())
        .await?
        .is_some()
    {
        return Err(JobError::ActiveJobExists);
    }

    let dataset = map_dataset(
        Dataset::from_patterns(
            &loaded.toml_dir,
            &loaded.manifest.job.dataset,
            true,
            cancel.child_token(),
        )
        .await,
    )?;
    let items = dataset.into_items();
    let item_count = items.len();

    let job_id = until_cancel(
        cancel.child_token(),
        store.create_job(
            &NewJob {
                logical_id: loaded.manifest.id.clone(),
                command: loaded.manifest.job.command.clone(),
                env_id: loaded.manifest.env.id.clone(),
                env_setup_name: loaded.setup_name.clone(),
                env_setup: loaded.setup_script.clone(),
                env_fingerprint: loaded.env_fingerprint.clone(),
                rerun_if: loaded.manifest.env.rerun_if.clone(),
                env_vars: loaded.manifest.env.variables.clone(),
                outputs: loaded.manifest.job.outputs.clone(),
                toml_dir: loaded.toml_dir.clone(),
                results_root: loaded.results_root.clone(),
            },
            items.into_iter().map(|item| (item.path, item.rel_path)),
        ),
    )
    .await?;

    Ok(format!(
        "started job '{}' (id={job_id}) with {item_count} items",
        loaded.manifest.id
    ))
}

async fn add_patterns(
    store: &mut Store,
    id: String,
    patterns: Vec<String>,
    cancel: CancellationToken,
) -> Result<String, JobError> {
    let job = until_cancel(cancel.child_token(), store.active_job_by_logical_id(&id))
        .await?
        .ok_or_else(|| JobError::NoActiveJob { id: id.clone() })?;

    let dataset = map_dataset(
        Dataset::from_patterns(
            &job.toml_dir,
            &patterns,
            job.relative_results,
            cancel.child_token(),
        )
        .await,
    )?;
    let items = dataset.into_items();
    let inserted = until_cancel(
        cancel.child_token(),
        store.insert_items(
            job.id,
            items.into_iter().map(|item| (item.path, item.rel_path)),
        ),
    )
    .await?;

    Ok(format!("added {inserted} new items to job '{id}'"))
}
