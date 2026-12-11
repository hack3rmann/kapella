use cbor2::async_io::tokio::{read_value, write_value};
use display_error_chain::ErrorChainExt as _;
use kapella_job_info::{IpcRequest, IpcResponse, WorkerDecision};
use kapella_tls::{ServerName, TlsConnector};
use std::{
    io,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    fs,
    net::{TcpStream, UnixListener, UnixStream},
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

async fn connect(
    tls: &TlsConnector,
    master: SocketAddr,
) -> io::Result<kapella_tls::ClientStream<TcpStream>> {
    let stream = tls
        .connect(
            ServerName::IpAddress(master.ip().into()),
            TcpStream::connect(master).await?,
        )
        .await?;
    kapella_tls::verify_role(
        stream.get_ref().1.peer_certificates(),
        kapella_tls::Peer::Master,
    )?;
    Ok(stream)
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
        Err(error) => IpcResponse::Err {
            message: error.chain().to_string(),
        },
    };
    write_value(&mut client, &response)
        .await
        .map_err(io::Error::other)
}

async fn operator(socket: UnixListener, tx: mpsc::Sender<Update>) -> io::Result<()> {
    let mut clients: JoinSet<io::Result<()>> = JoinSet::new();
    loop {
        tokio::select! {
            result = clients.join_next(), if !clients.is_empty() => {
                if let Some(Ok(Err(error))) = result {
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
    tls: TlsConnector,
    master: SocketAddr,
    applied: watch::Receiver<WorkerDecision>,
    tx: mpsc::Sender<Update>,
    ready: watch::Sender<Option<i64>>,
) {
    loop {
        let session: io::Result<()> = async {
            let mut socket = timeout(Duration::from_secs(8), connect(&tls, master)).await??;
            if socket.get_ref().1.alpn_protocol() != Some(b"kapella-control/1") {
                return Err(io::Error::other("master lacks worker control protocol"));
            }
            loop {
                let current = *applied.borrow();
                let (session, desired) = timeout(Duration::from_secs(5), async {
                    write_value(&mut socket, &current)
                        .await
                        .map_err(io::Error::other)?;
                    read_value::<(i64, WorkerDecision), _>(&mut socket)
                        .await
                        .map_err(io::Error::other)
                })
                .await??;
                if desired.newer(current) {
                    apply(&tx, desired).await?;
                    continue;
                }
                ready.send_replace(Some(session));
                sleep(Duration::from_millis(250)).await;
            }
        }
        .await;
        ready.send_replace(None);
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
    fs::File::open(path.parent().unwrap())
        .await?
        .sync_all()
        .await
}

pub async fn run(
    cancel: CancellationToken,
    creds: kapella_tls::Credentials,
    master: SocketAddr,
    runner: PathBuf,
) -> io::Result<()> {
    let tls = creds.client(false).await?;
    let control_tls = creds.client(true).await?;
    let state = kapella_runtime_dir::data_dir().join("worker-decision.json");
    fs::create_dir_all(state.parent().unwrap()).await?;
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
        sync(control_tls, master, applied_rx, tx, ready).await;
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
        let session = *ready_rx.borrow();
        if let Some(session) = session
            && data.is_empty()
            && !blocked
            && !decision.suspended()
            && tokio::time::Instant::now() >= retry
        {
            let tls = tls.clone();
            let runner = runner.clone();
            data.spawn(async move {
                let mut stream = timeout(Duration::from_secs(10), connect(&tls, master)).await??;
                write_value(&mut stream, &session)
                    .await
                    .map_err(io::Error::other)?;
                let mut local = UnixStream::connect(runner).await?;
                tokio::io::copy_bidirectional(&mut stream, &mut local).await?;
                Ok::<_, io::Error>(())
            });
        }
        tokio::select! {
            _=cancel.cancelled()=>break,
            result=background.join_next()=>return result.unwrap().map_err(io::Error::other)?,
            result=data.join_next(),if !data.is_empty()=>{
                if let Some(Ok(Err(e)))=result {warn!(error=%e.chain(),"worker data disconnected");}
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
