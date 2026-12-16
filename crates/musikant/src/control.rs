use cbor2::async_io::tokio::{read_value, write_value};
use display_error_chain::ErrorChainExt as _;
use kapella_job_info::{IpcRequest, IpcResponse, WorkerDecision};
use russh::{
    client,
    keys::{PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate},
};
use std::sync::Arc;
use std::{
    io,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    fs,
    net::{UnixListener, UnixStream},
    process::Command,
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::warn;

type Reply = oneshot::Sender<io::Result<()>>;
struct Update {
    decision: WorkerDecision,
    reply: Reply,
}

struct MasterKey(PublicKey);

impl client::Handler for MasterKey {
    type Error = russh::Error;
    async fn check_server_key(
        &mut self,
        presented: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(
            matches!(presented, PublicKeyOrCertificate::PublicKey{key,..} if key.key_data()==self.0.key_data()),
        )
    }
}

type Connection = Arc<client::Handle<MasterKey>>;

async fn subsystem(
    connection: &Connection,
    name: &str,
) -> io::Result<russh::ChannelStream<client::Msg>> {
    let mut channel = connection
        .channel_open_session()
        .await
        .map_err(io::Error::other)?;
    channel
        .request_subsystem(true, name)
        .await
        .map_err(io::Error::other)?;
    match channel.wait().await {
        Some(russh::ChannelMsg::Success) => Ok(channel.into_stream()),
        _ => Err(io::Error::other(format!("SSH subsystem {name} rejected"))),
    }
}
async fn handle_operator(mut client: UnixStream, tx: mpsc::Sender<Update>) -> io::Result<()> {
    let request = read_value(&mut client).await.map_err(io::Error::other)?;
    let result = async {
        let IpcRequest::Worker {
            name: None,
            duration,
        } = request
        else {
            return Err(io::Error::other("expected local worker command"));
        };
        let decision = WorkerDecision::new(duration, false)?;
        apply(&tx, decision).await?;
        Ok(if decision.suspended() {
            "worker suspended"
        } else {
            "worker resumed"
        })
    }
    .await;
    let response = match result {
        Ok(message) => IpcResponse::Ok {
            message: message.into(),
        },
        Err(error) => IpcResponse::error(&error, None),
    };
    write_value(&mut client, &response)
        .await
        .map_err(io::Error::other)
}

async fn operator(socket: UnixListener, tx: mpsc::Sender<Update>) -> io::Result<()> {
    let mut clients: JoinSet<io::Result<()>> = JoinSet::new();
    loop {
        tokio::select! {
            Some(result) = clients.join_next(), if !clients.is_empty() => {
                if let Err(error) = result.map_err(io::Error::other).and_then(|r| r) {
                    warn!(error = %error.chain(), "worker IPC failed");
                }
            }
            client = socket.accept() => {
                let (client, _) = client?;
                clients.spawn(handle_operator(client, tx.clone()));
            }
        }
    }
}

async fn apply(tx: &mpsc::Sender<Update>, decision: WorkerDecision) -> io::Result<()> {
    let (reply, rx) = oneshot::channel();
    tx.send(Update { decision, reply })
        .await
        .map_err(io::Error::other)?;
    rx.await.map_err(io::Error::other)?
}

async fn sync(
    host_key: PublicKey,
    worker_key: PrivateKeyWithHashAlg,
    master: SocketAddr,
    applied: watch::Receiver<WorkerDecision>,
    tx: mpsc::Sender<Update>,
    ready: watch::Sender<Option<Connection>>,
) {
    loop {
        let mut transport = None;
        let session: io::Result<()> = async {
            let connection = timeout(Duration::from_secs(8), async {
                let mut ssh = client::connect(
                    Arc::new(client::Config::default()),
                    master,
                    MasterKey(host_key.clone()),
                )
                .await
                .map_err(io::Error::other)?;
                if !ssh
                    .authenticate_publickey("musikant", worker_key.clone())
                    .await
                    .map_err(io::Error::other)?
                    .success()
                {
                    return Err(io::Error::other("worker key rejected"));
                }
                Ok(Arc::new(ssh))
            })
            .await??;
            transport = Some(connection.clone());
            let mut socket = timeout(
                Duration::from_secs(5),
                subsystem(&connection, "kapella-control"),
            )
            .await??;
            loop {
                let current = *applied.borrow();
                let desired = timeout(Duration::from_secs(5), async {
                    write_value(&mut socket, &current)
                        .await
                        .map_err(io::Error::other)?;
                    read_value::<WorkerDecision, _>(&mut socket)
                        .await
                        .map_err(io::Error::other)
                })
                .await??;
                if desired.newer(current) {
                    apply(&tx, desired).await?;
                    continue;
                }
                ready.send_replace(Some(connection.clone()));
                sleep(Duration::from_millis(250)).await;
            }
        }
        .await;
        ready.send_replace(None);
        if let Some(ssh) = transport {
            let _ = ssh
                .disconnect(russh::Disconnect::ByApplication, "reconnect", "")
                .await;
        }
        if let Err(e) = session {
            warn!(error=%e.chain(),"worker control disconnected");
        }
        sleep(Duration::from_secs(1)).await;
    }
}

async fn stop_runner() -> io::Result<()> {
    let mut command = Command::new("systemctl");
    let slice = if let Ok(unit) = std::env::var("KAPELLA_USER_RUNNER_SLICE") {
        command.arg("--user");
        unit
    } else {
        "kapella-work.slice".into()
    };
    let status = command
        .args(["--no-ask-password", "stop", &slice])
        .status()
        .await?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "stop {slice} exited with {status}"
        )));
    }
    Ok(())
}

async fn persist(path: &Path, decision: WorkerDecision) -> io::Result<()> {
    let next = path.with_extension("next");
    fs::write(&next, serde_json::to_vec(&decision)?).await?;
    fs::File::open(&next).await?.sync_all().await?;
    fs::rename(next, path).await?;
    fs::File::open(
        path.parent()
            .ok_or_else(|| io::Error::other("missing worker state directory"))?,
    )
    .await?
    .sync_all()
    .await
}

pub async fn run(
    cancel: CancellationToken,
    worker_key: PathBuf,
    host_key: PathBuf,
    master: SocketAddr,
    runner: PathBuf,
) -> io::Result<()> {
    let host_key =
        PublicKey::from_openssh(&fs::read_to_string(host_key).await?).map_err(io::Error::other)?;
    let private = russh::keys::decode_secret_key(&fs::read_to_string(worker_key).await?, None)
        .map_err(io::Error::other)?;
    let worker_key = PrivateKeyWithHashAlg::new(Arc::new(private), None);
    let state = kapella_runtime_dir::data_dir().join("worker-decision.json");
    fs::create_dir_all(kapella_runtime_dir::data_dir()).await?;
    let mut decision: WorkerDecision = match fs::read(&state).await {
        Ok(data) => serde_json::from_slice(&data)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => WorkerDecision::default(),
        Err(e) => return Err(e),
    };
    if decision.suspended() {
        stop_runner().await?;
    }
    let dir = std::env::var_os("KAPELLA_WORKER_RUNTIME")
        .map(PathBuf::from)
        .unwrap_or_else(|| kapella_runtime_dir::runtime_dir().to_owned());
    fs::create_dir_all(&dir).await?;
    let path = dir.join("worker.sock");
    if fs::try_exists(&path).await? {
        if UnixStream::connect(&path).await.is_ok() {
            return Err(io::Error::other("worker control socket already in use"));
        }
        fs::remove_file(&path).await?;
    }
    let socket = UnixListener::bind(&path)?;
    fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660)).await?;
    let (tx, mut requests) = mpsc::channel(16);
    let (applied, applied_rx) = watch::channel(decision);
    let (ready, ready_rx) = watch::channel(None);
    let mut background = JoinSet::new();
    background.spawn(operator(socket, tx.clone()));
    background.spawn(async move {
        sync(host_key, worker_key, master, applied_rx, tx, ready).await;
        Ok(())
    });
    let mut data = JoinSet::new();
    let mut blocked = false;
    let mut retry = tokio::time::Instant::now();
    loop {
        if blocked && tokio::time::Instant::now() >= retry {
            match stop_runner().await {
                Ok(()) => {
                    blocked = false;
                    applied.send_replace(decision);
                }
                Err(error) => warn!(error=%error.chain(),"retry stopping runner"),
            }
            retry = tokio::time::Instant::now() + Duration::from_secs(1);
        }
        let session = ready_rx.borrow().clone();
        if let Some(session) = session
            && data.is_empty()
            && !blocked
            && !decision.suspended()
            && tokio::time::Instant::now() >= retry
        {
            let runner = runner.clone();
            data.spawn(async move {
                let mut stream = timeout(
                    Duration::from_secs(10),
                    subsystem(&session, "kapella-data-v2"),
                )
                .await??;
                let mut local = UnixStream::connect(runner).await?;
                tokio::io::copy_bidirectional(&mut stream, &mut local).await?;
                Ok::<_, io::Error>(())
            });
        }
        tokio::select! {
            _=cancel.cancelled()=>break,
            Some(result)=background.join_next()=>return result.map_err(io::Error::other)?,
            Some(result)=data.join_next(),if !data.is_empty()=>{
                if let Err(e) = result.map_err(io::Error::other)? {warn!(error=%e.chain(),"worker data disconnected");}
                retry=tokio::time::Instant::now()+Duration::from_secs(1);
            }
            Some(Update{decision:next,reply})=requests.recv()=>{
                let outcome=async {
                    if !next.newer(decision) && !(blocked && next == decision) {
                        return Ok(());
                    }
                    persist(&state,next).await?;
                    decision=next;
                    if next.suspended(){
                        blocked=true;
                        data.shutdown().await;
                        stop_runner().await?;
                    }
                    blocked=false;
                    applied.send_replace(next);
                    Ok(())
                }.await;
                let _=reply.send(outcome);
            }
            _=sleep(Duration::from_millis(100))=>{}
        }
    }
    fs::remove_file(path).await
}
