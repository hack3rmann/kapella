use crate::store::{DemuxClient, StoreCmd, StoreReply};
use cbor2::async_io::tokio::{read_value, write_value};
use display_error_chain::ErrorChainExt as _;
use flume::Sender;
use kapella_job_info::{IpcRequest, IpcResponse};
use kapella_runtime_dir::runtime_dir;
use std::{io::ErrorKind, mem::DropGuard};
use tokio::{
    fs, io,
    net::{UnixListener, UnixStream},
    select,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

pub async fn listen(
    cancel: CancellationToken,
    cmd_tx: Sender<StoreCmd>,
    demux: DemuxClient,
) -> io::Result<()> {
    let mut set = JoinSet::<Result<(), cbor2::de::Error>>::new();

    fs::create_dir_all(runtime_dir()).await?;

    let sock_path = runtime_dir().join("ipc.sock");
    let listener = loop {
        match UnixListener::bind(&sock_path) {
            Ok(listener) => break listener,
            Err(err) if err.kind() == ErrorKind::AddrInUse => {
                use std::os::unix::fs::FileTypeExt;
                if !fs::symlink_metadata(&sock_path)
                    .await?
                    .file_type()
                    .is_socket()
                {
                    return Err(err);
                }
                match UnixStream::connect(&sock_path).await {
                    Ok(_) => return Err(err),
                    Err(e) if e.kind() == ErrorKind::ConnectionRefused => (),
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                }
                warn!(path = %sock_path.display(), "removing stale socket file");
                fs::remove_file(&sock_path).await?;
            }
            Err(error) => return Err(error),
        }
    };

    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o660)).await?;
    info!(path = %sock_path.display(), "listening on ipc socket");

    let _remove_sock = DropGuard::new(sock_path, |sock_path| {
        info!(path = %sock_path.display(), "removing socket file");

        if let Err(error) = std::fs::remove_file(&sock_path) {
            error!(error = %error.chain(), path = %sock_path.display(), "cannot remove socket file");
        }
    });

    loop {
        let (stream, addr) = select! {
            result = listener.accept() => result?,
            _ = cancel.cancelled() => break,
            Some(result) = set.join_next() => {
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => error!(error = %error.chain(), "ipc handler failed"),
                    Err(error) => error!(error = %error.chain(), "ipc task panicked"),
                }
                continue
            }
        };

        info!(?addr, "new ipc connection");

        set.spawn(handle_ipc(
            cancel.child_token(),
            stream,
            cmd_tx.clone(),
            demux.clone(),
        ));
    }

    while let Some(result) = set.join_next().await {
        if let Err(error) = result {
            error!(error = %error.chain(), "ipc task panicked");
        }
    }

    Ok(())
}

async fn handle_ipc(
    cancel: CancellationToken,
    mut stream: UnixStream,
    cmd_tx: Sender<StoreCmd>,
    demux: DemuxClient,
) -> Result<(), cbor2::de::Error> {
    loop {
        let request = select! {
            _ = cancel.cancelled() => return Ok(()),
            result = read_value::<IpcRequest, _>(&mut stream) => result,
        };

        let request = match request {
            Ok(request) => request,
            Err(cbor2::de::Error::Io(error)) if error.kind() == ErrorKind::UnexpectedEof => {
                return Ok(());
            }
            Err(error) => return Err(error),
        };

        let corr = demux.next_corr();
        let reply_rx = demux.register(corr).await?;
        let command = match request {
            IpcRequest::StartJob { job_dir } => StoreCmd::StartJob { corr, job_dir },
            IpcRequest::AddPatterns { id, patterns } => {
                StoreCmd::AddPatterns { corr, id, patterns }
            }
            IpcRequest::RebuildEnv { id } => StoreCmd::RebuildEnv { corr, id },
            IpcRequest::Worker {
                name: Some(name),
                duration,
            } => StoreCmd::Control {
                corr,
                name,
                duration,
            },
            IpcRequest::Worker { name: None, .. } => {
                return Err(cbor2::de::Error::Io(io::Error::other(
                    "missing worker name",
                )));
            }
            IpcRequest::Errors(query) => StoreCmd::Errors { corr, query },
            IpcRequest::Status => StoreCmd::Status { corr },
        };
        cmd_tx
            .send_async(command)
            .await
            .map_err(|error| cbor2::de::Error::Io(io::Error::other(error.chain().to_string())))?;
        let response = match reply_rx.recv_async().await {
            Ok(StoreReply::Errors {
                result: Ok(report), ..
            }) => IpcResponse::Errors(report),
            Ok(StoreReply::WorkerRequested { name, decision, .. }) => {
                IpcResponse::WorkerRequested { name, decision }
            }
            Ok(StoreReply::Message {
                result: Ok(message),
                ..
            }) => IpcResponse::Ok { message },
            Ok(StoreReply::Message {
                result: Err(error), ..
            }) => {
                let help = match &error {
                    crate::store::actor::JobError::Results { source, .. }
                        if source.kind() == ErrorKind::PermissionDenied =>
                    {
                        Some(
                            "Grant the kapellmeister service user write and search access to the results directory, or to the job directory if results must be created.",
                        )
                    }
                    _ => None,
                };
                IpcResponse::error(&error, help)
            }
            Ok(StoreReply::Status {
                result: Ok(status), ..
            }) => IpcResponse::Status {
                // Older clients require these fields to decode the response.
                pending: status.runs.iter().map(|r| r.pending).sum(),
                leased: status.runs.iter().map(|r| r.leased).sum(),
                done: status.runs.iter().map(|r| r.done).sum(),
                failed: status.runs.iter().map(|r| r.failed).sum(),
                active_job: status
                    .runs
                    .last()
                    .filter(|r| r.state == "active")
                    .map(|r| r.job_id.clone()),
                run_id: status.runs.last().map(|r| r.run_id),
                runs: Some(status.runs),
                workers: status.workers,
            },
            Ok(StoreReply::Errors {
                result: Err(error), ..
            })
            | Ok(StoreReply::Status {
                result: Err(error), ..
            }) => IpcResponse::error(&error, None),
            Err(error) => IpcResponse::error(&error, None),
        };
        let write = select! {
            _ = cancel.cancelled() => return Ok(()),
            result = write_value(&mut stream, &response) => result,
        };

        match write {
            Ok(()) => {}
            Err(cbor2::ser::Error::Io(error)) if error.kind() == ErrorKind::BrokenPipe => {
                return Ok(());
            }
            Err(cbor2::ser::Error::Io(error)) => return Err(cbor2::de::Error::Io(error)),
            Err(error) => {
                return Err(cbor2::de::Error::Io(io::Error::other(
                    error.chain().to_string(),
                )));
            }
        }
    }
}
