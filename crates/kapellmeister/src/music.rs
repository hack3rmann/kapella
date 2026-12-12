use crate::{
    archive::{pack_file_to_tar_gz, unpack_tar_gz},
    config::DEFAULT_MUSIC_PORT,
    store::{ItemResult, LeasedWork},
};
use cbor2::async_io::tokio::{read_value, write_value};
use display_error_chain::ErrorChainExt as _;
use flume::Sender;
use kapella_env::{KapellaEnv, KapellaEnvId, KapellaEnvSetup};
use kapella_job_info::{
    BashCommand, KapellaJob, KapellaJobId, KapellaJobResult, stream_file_to, stream_to_file,
};
use kapella_runtime_dir::staging_dir;
use kapella_store::ItemStatus;
use sha2::{Digest, Sha256};
use socket2::{SockRef, TcpKeepalive};
use std::time::Duration;
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
};
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::{
    fs,
    net::{TcpListener, TcpStream},
    select,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Debug, Error)]
enum MusicError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    CborEncode(#[from] cbor2::ser::Error),
    #[error(transparent)]
    CborDecode(#[from] cbor2::de::Error),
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
    tls: kapella_tls::TlsAcceptor,
    cancel: CancellationToken,
    result_tx: Sender<ItemResult>,
) -> io::Result<()> {
    let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DEFAULT_MUSIC_PORT));
    let mut set: JoinSet<Result<(), MusicError>> = JoinSet::new();
    let listener = TcpListener::bind(addr).await?;

    info!(address = ?addr, "listening music on");

    let mut session = 0i64;
    loop {
        let (stream, peer) = select! {
            _ = cancel.cancelled() => break,
            result = listener.accept() => result?,
            Some(result) = set.join_next() => {
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => error!(error = %error.chain(), "music handler failed"),
                    Err(error) => error!(error = %error.chain(), "music task panicked"),
                }
                continue;
            }
        };

        session += 1;
        set.spawn(handle_music(
            session,
            tls.clone(),
            peer,
            cancel.child_token(),
            stream,
            result_tx.clone(),
        ));
    }

    while let Some(result) = set.join_next().await {
        if let Err(error) = result {
            error!(error = %error.chain(), "music task panicked");
        }
    }

    Ok(())
}

async fn handle_music(
    session: i64,
    tls: kapella_tls::TlsAcceptor,
    peer: SocketAddr,
    cancel: CancellationToken,
    stream: TcpStream,
    result_tx: Sender<ItemResult>,
) -> Result<(), MusicError> {
    SockRef::from(&stream).set_tcp_keepalive(
        &TcpKeepalive::new()
            .with_time(Duration::from_secs(30))
            .with_interval(Duration::from_secs(10))
            .with_retries(3),
    )?;
    let mut stream = select! {
        _ = cancel.cancelled() => return Ok(()),
        result = tokio::time::timeout(kapella_tls::HANDSHAKE_TIMEOUT, tls.accept(stream)) =>
            result.map_err(io::Error::other)??,
    };
    kapella_tls::verify_role(
        stream.get_ref().1.peer_certificates(),
        kapella_tls::Peer::Worker,
    )?;
    let cert = &stream.get_ref().1.peer_certificates().unwrap()[0];
    let name = kapella_tls::peer_name(cert)
        .unwrap_or_else(|| format!("{:x}", Sha256::digest(cert.as_ref())));
    let fingerprint: [u8; 32] = Sha256::digest(cert.as_ref()).into();
    if stream.get_ref().1.alpn_protocol() == Some(b"kapella-control/1") {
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
            write_value(&mut stream, &(session, desired)).await?;
        }
    }
    let binding = if stream.get_ref().1.alpn_protocol() == Some(b"kapella-data/1") {
        let control =
            tokio::time::timeout(Duration::from_secs(8), read_value::<i64, _>(&mut stream))
                .await
                .map_err(io::Error::other)??;
        Some((control, fingerprint))
    } else {
        None
    };
    result_tx
        .send_async(ItemResult::Connected {
            session,
            name: name.clone(),
            ip: peer.ip().to_string(),
        })
        .await?;
    info!(?peer, %name, "authenticated worker");
    let result = serve_worker(session, &name, binding, &mut stream, cancel, &result_tx).await;
    result_tx
        .send_async(ItemResult::Disconnected { session })
        .await?;
    result
}

async fn serve_worker(
    session: i64,
    name: &str,
    binding: Option<(i64, [u8; 32])>,
    mut stream: &mut kapella_tls::ServerStream<TcpStream>,
    cancel: CancellationToken,
    result_tx: &Sender<ItemResult>,
) -> Result<(), MusicError> {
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
        let Some(LeasedWork { job, item }) = rx.recv_async().await.map_err(io::Error::other)?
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
                id: KapellaEnvId::new(job.env_id.as_str()),
                variables: job.env_vars.clone(),
                setup: KapellaEnvSetup {
                    name: job.env_setup_name.clone(),
                    bash: job.env_setup.clone(),
                },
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

                    match unpack {
                        Ok(Ok(_)) => result_dir = Some(dest),
                        Ok(Err(error)) => {
                            warn!(error = %error.chain(), "failed to unpack outputs");
                            final_status = ItemStatus::Failed;
                        }
                        Err(error) => {
                            warn!(error = %error.chain(), "unpack task panicked");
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

        let stderr = String::from_utf8_lossy(&result.stderr).into_owned();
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
