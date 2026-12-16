use crate::{
    archive::{pack_file_to_tar_gz, unpack_tar_gz},
    config::DEFAULT_MUSIC_PORT,
    store::{ItemResult, LeasedWork},
};
use cbor2::async_io::tokio::{read_value, write_value};
use display_error_chain::ErrorChainExt as _;
use flume::Sender;
use kapella_env::{KapellaEnv, KapellaEnvId};
use kapella_job_info::{
    BashCommand, KapellaJob, KapellaJobId, KapellaJobResult, stream_file_to, stream_to_file,
};
use kapella_runtime_dir::staging_dir;
use kapella_store::ItemStatus;
use russh::{
    Channel, ChannelId,
    server::{self, Msg, Session},
};
use sha2::{Digest, Sha256};
use std::time::Duration;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
};
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
};
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::{
    fs,
    net::TcpListener,
    select,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

#[derive(Debug, Error)]
enum MusicError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    CborEncode(#[from] cbor2::ser::Error),
    #[error(transparent)]
    CborDecode(#[from] cbor2::de::Error),
    #[error(transparent)]
    Ssh(#[from] russh::Error),
    #[error(transparent)]
    Join(#[from] JoinError),
    #[error(transparent)]
    SendResult(Box<flume::SendError<ItemResult>>),
}

impl From<flume::SendError<ItemResult>> for MusicError {
    fn from(error: flume::SendError<ItemResult>) -> Self {
        Self::SendResult(Box::new(error))
    }
}

pub async fn listen(
    key: russh::keys::PrivateKey,
    workers: PathBuf,
    cancel: CancellationToken,
    result_tx: Sender<ItemResult>,
) -> io::Result<()> {
    let addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DEFAULT_MUSIC_PORT);
    let listener = TcpListener::bind(addr).await?;
    let config = Arc::new(server::Config {
        keys: vec![key],
        methods: [russh::MethodKind::PublicKey].as_slice().into(),
        inactivity_timeout: Some(Duration::from_secs(30)),
        ..Default::default()
    });
    let ids = Arc::new(AtomicI64::new(1));
    let mut sessions = JoinSet::new();
    info!(%addr, "listening for SSH workers");
    loop {
        select! {
            _ = cancel.cancelled() => break,
            Some(result) = sessions.join_next() => {
                if let Err(e) = result { warn!(error=%e.chain(), "SSH session task failed"); }
            }
            result = listener.accept() => {
                let (stream, peer) = result?;
                let stop = cancel.child_token();
                let handler = WorkerConnection {
                    peer, workers: workers.clone(), identity: None,
                    pending: HashMap::new(), control_started: false,
                    data_active: Arc::default(), ids: ids.clone(), connection: ids.fetch_add(1, Ordering::Relaxed),
                    result_tx: result_tx.clone(), stop: stop.child_token(),
                };
                let config = config.clone();
                sessions.spawn(async move {
                    let session = async {
                        let (_, run) = tokio::time::timeout(Duration::from_secs(8), server::start_stream(config,stream,handler)).await.map_err(io::Error::other)??;
                        run.await
                    };
                    select! { _ = stop.cancelled()=>{}, result=session=>if let Err(e)=result {warn!(%peer,error=%e.chain(),"SSH connection ended");} }
                });
            }
        }
    }
    while sessions.join_next().await.is_some() {}
    Ok(())
}

struct WorkerConnection {
    peer: SocketAddr,
    workers: PathBuf,
    identity: Option<(String, [u8; 32])>,
    pending: HashMap<ChannelId, Channel<Msg>>,
    control_started: bool,
    data_active: Arc<AtomicBool>,
    ids: Arc<AtomicI64>,
    connection: i64,
    result_tx: Sender<ItemResult>,
    stop: CancellationToken,
}

impl Drop for WorkerConnection {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl server::Handler for WorkerConnection {
    type Error = MusicError;
    async fn auth_publickey(
        &mut self,
        user: &str,
        key: server::VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, MusicError> {
        if user == "musikant" && key.public_key.algorithm() == russh::keys::Algorithm::Ed25519 {
            let mut entries = fs::read_dir(&self.workers).await?;
            while let Some(entry) = entries.next_entry().await? {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("pub") {
                    continue;
                }
                let public =
                    russh::keys::PublicKey::from_openssh(&fs::read_to_string(&path).await?)
                        .map_err(io::Error::other)?;
                if public.key_data() == key.public_key.key_data() {
                    let name = path
                        .file_stem()
                        .and_then(|n| n.to_str())
                        .ok_or_else(|| io::Error::other("invalid worker name"))?;
                    self.identity = Some((
                        name.to_owned(),
                        Sha256::digest(public.to_bytes().map_err(io::Error::other)?).into(),
                    ));
                    return Ok(server::Auth::Accept);
                }
            }
        }
        Ok(server::Auth::reject())
    }
    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<(), MusicError> {
        if self.identity.is_some() && self.pending.len() < 2 {
            self.pending.insert(channel.id(), channel);
            reply.accept().await;
        }
        Ok(())
    }
    async fn channel_close(&mut self, id: ChannelId, _: &mut Session) -> Result<(), MusicError> {
        self.pending.remove(&id);
        Ok(())
    }
    async fn shell_request(&mut self, id: ChannelId, ssh: &mut Session) -> Result<(), MusicError> {
        ssh.channel_failure(id)?;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        id: ChannelId,
        _: &[u8],
        ssh: &mut Session,
    ) -> Result<(), MusicError> {
        ssh.channel_failure(id)?;
        Ok(())
    }

    async fn subsystem_request(
        &mut self,
        id: ChannelId,
        subsystem: &str,
        ssh: &mut Session,
    ) -> Result<(), MusicError> {
        let Some(channel) = self.pending.remove(&id) else {
            ssh.channel_failure(id)?;
            return Ok(());
        };
        let (name, fingerprint) = self
            .identity
            .clone()
            .ok_or_else(|| io::Error::other("unauthenticated channel"))?;
        let tx = self.result_tx.clone();
        let control = self.connection;
        let peer = self.peer;
        let stop = self.stop.child_token();
        match subsystem {
            "kapella-control" if !self.control_started => {
                self.control_started = true;
                ssh.channel_success(id)?;
                tokio::spawn(async move {
                    if let Err(e) = control_loop(
                        channel.into_stream(),
                        control,
                        fingerprint,
                        name,
                        peer,
                        stop,
                        tx,
                    )
                    .await
                    {
                        warn!(error=%e.chain(),"worker control closed");
                    }
                });
            }
            "kapella-data-v2"
                if self.control_started && !self.data_active.swap(true, Ordering::AcqRel) =>
            {
                ssh.channel_success(id)?;
                let active = self.data_active.clone();
                let session = self.ids.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let result = async {
                        tx.send_async(ItemResult::Connected {
                            session,
                            name: name.clone(),
                            ip: peer.ip().to_string(),
                        })
                        .await?;
                        serve_worker(
                            session,
                            &name,
                            (control, fingerprint),
                            &mut channel.into_stream(),
                            stop,
                            &tx,
                        )
                        .await
                    }
                    .await;
                    if let Err(e) = result {
                        warn!(error=%e.chain(),"worker data closed");
                    }
                    let _ = tx.send_async(ItemResult::Disconnected { session }).await;
                    active.store(false, Ordering::Release);
                });
            }
            _ => {
                ssh.channel_failure(id)?;
                ssh.close(id)?;
            }
        }
        Ok(())
    }
}

async fn control_loop(
    mut stream: russh::ChannelStream<Msg>,
    session: i64,
    fingerprint: [u8; 32],
    name: String,
    peer: SocketAddr,
    cancel: CancellationToken,
    result_tx: Sender<ItemResult>,
) -> Result<(), MusicError> {
    loop {
        let applied = select! {
            _=cancel.cancelled()=>return Ok(()),
            report=tokio::time::timeout(Duration::from_secs(8),read_value(&mut stream))=>report.map_err(io::Error::other)??,
        };
        let (reply, rx) = flume::bounded(1);
        result_tx
            .send_async(ItemResult::Sync {
                name: name.clone(),
                ip: peer.ip().to_string(),
                applied,
                session,
                fingerprint,
                reply,
            })
            .await?;
        let desired = rx.recv_async().await.map_err(io::Error::other)?;
        write_value(&mut stream, &desired).await?;
    }
}

async fn serve_worker(
    session: i64,
    name: &str,
    binding: (i64, [u8; 32]),
    mut stream: &mut russh::ChannelStream<Msg>,
    cancel: CancellationToken,
    result_tx: &Sender<ItemResult>,
) -> Result<(), MusicError> {
    let protocol = select! {
        _ = cancel.cancelled() => return Ok(()),
        result = tokio::time::timeout(Duration::from_secs(8),read_value::<u16,_>(&mut stream)) =>
            result.map_err(io::Error::other)??,
    };
    if protocol != kapella_job_info::RUNNER_PROTOCOL {
        return Err(io::Error::other("incompatible runner protocol").into());
    }
    loop {
        let mut unexpected = [0u8; 1];
        let (reply, rx) = flume::bounded(1);
        result_tx
            .send_async(ItemResult::Next {
                session,
                name: name.to_owned(),
                binding,
                reply,
            })
            .await?;
        let Some(LeasedWork {
            job,
            item,
            snapshot,
            active_tokens,
        }) = rx.recv_async().await.map_err(io::Error::other)?
        else {
            select! {
                _=cancel.cancelled()=>return Ok(()),
                _=stream.read(&mut unexpected)=>return Ok(()),
                _=tokio::time::sleep(Duration::from_millis(200))=>continue,
            }
        };
        fs::create_dir_all(staging_dir()).await?;

        let attempt = std::sync::Arc::new(tempfile::tempdir_in(staging_dir())?);
        let input_archive = attempt.path().join("input.tar.gz");
        let output_archive = attempt.path().join("output.tar.gz");

        let pack_task = tokio::task::spawn_blocking({
            let root = job.toml_dir.clone();
            let source = item.path.clone();
            let archive = input_archive.clone();
            let guard = attempt.clone();
            move || {
                let _guard = guard;
                pack_file_to_tar_gz(&root, &source, &archive)
            }
        });
        let packed = select! {
            _=cancel.cancelled()=>return Ok(()),
            _=stream.read(&mut unexpected)=>return Ok(()),
            packed=pack_task=>packed?,
        };
        let archive_len = match packed {
            Ok(len) => len,
            Err(error) => {
                let _ = fs::remove_file(&input_archive).await;
                result_tx
                    .send_async(ItemResult::Complete {
                        session,
                        item_id: item.id,
                        status: ItemStatus::Failed,
                        exit_code: -1,
                        stderr: error.chain().to_string(),
                        result_dir: None,
                    })
                    .await?;
                continue;
            }
        };

        let item_name = item
            .path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| item.rel_path.clone());

        let header = KapellaJob {
            id: KapellaJobId::new(item.id as u64),
            command: BashCommand(job.command.clone()),
            env: KapellaEnv {
                snapshot,
                active_tokens,
                id: KapellaEnvId::new(job.env_id.as_str()),
                setup: job.env_setup.clone(),
                fingerprint: job.env_fingerprint.clone(),
                run_token: job.run_token.clone(),
                generation: job.env_generation,
                rerun_if: job.rerun_if.clone(),
            },
            item_name,
            archive_len,
            outputs: job.outputs.clone(),
        };

        let send = select! {
            _ = cancel.cancelled() => {
                return Ok(());
            }
            result = async {
                write_value(&mut stream, &header).await?;
                stream_file_to(&mut stream, &input_archive, archive_len).await?;
                Ok::<_, MusicError>(())
            } => result
        };

        let _ = fs::remove_file(&input_archive).await;

        if let Err(error) = send {
            warn!(error = %error.chain(), "failed to send job; requeue");
            return Ok(());
        }

        let result = select! {
            _ = cancel.cancelled() => {
                return Ok(());
            }
            result = read_value::<KapellaJobResult, _>(&mut stream) => result,
        };

        let result = match result {
            Ok(result) => result,
            Err(cbor2::de::Error::Io(error)) if error.kind() == ErrorKind::ConnectionReset => {
                return Ok(());
            }
            Err(error) => {
                return Err(MusicError::from(error));
            }
        };

        if result.id != header.id {
            return Err(io::Error::other("unexpected result id").into());
        }
        let mut stderr = String::from_utf8_lossy(&result.stderr).into_owned();
        let mut result_dir = None;
        let mut final_status = if result.exit_code == 0 {
            ItemStatus::Done
        } else {
            ItemStatus::Failed
        };

        if let Some(len) = result.outputs_archive_len {
            let recv = stream_to_file(&mut stream, &output_archive, len).await;
            match recv {
                Ok(()) => {
                    let dest = job.results_root.join(&item.rel_path);
                    let unpack = tokio::task::spawn_blocking({
                        let archive = output_archive.clone();
                        let root = job.toml_dir.clone();
                        let key = item.rel_path.clone();
                        let outputs = job.outputs.clone();
                        move || unpack_tar_gz(&archive, &root, key.as_ref(), &outputs)
                    })
                    .await;

                    match unpack.map_err(io::Error::other).and_then(|result| result) {
                        Ok(()) => result_dir = Some(dest),
                        Err(error) => {
                            let message = format!(
                                "failed to unpack outputs in {}: {}",
                                dest.display(),
                                error.chain()
                            );
                            warn!("{message}");
                            if !stderr.is_empty() && !stderr.ends_with('\n') {
                                stderr.push('\n');
                            }
                            stderr.push_str(&message);
                            final_status = ItemStatus::Failed;
                        }
                    }
                }
                Err(error) => {
                    warn!(error = %error.chain(), "failed to receive outputs archive");
                    let _ = fs::remove_file(&output_archive).await;
                    return Ok(());
                }
            }
            let _ = fs::remove_file(&output_archive).await;
        } else if result.exit_code == 0 && !job.outputs.is_empty() {
            final_status = ItemStatus::Failed;
        }

        result_tx
            .send_async(ItemResult::Complete {
                session,
                item_id: item.id,
                status: final_status,
                exit_code: result.exit_code,
                stderr,
                result_dir,
            })
            .await?;

        info!(
            item_id = item.id,
            status = ?final_status,
            exit_code = result.exit_code,
            "item finished"
        );
    }
}
