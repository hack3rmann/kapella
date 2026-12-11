use cbor2::async_io::tokio::{read_value, write_value};
use clap::{Parser, Subcommand};
use display_error_chain::ErrorChainExt as _;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use kapella_job_info::{KapellaJob, KapellaJobResult, cap_log, stream_file_to, stream_to_file};
use kapella_runtime_dir::staging_dir;
use std::os::fd::AsFd;
use std::{
    fs::File,
    io::{self, ErrorKind},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
};
use tar::{Archive, Builder};
use thiserror::Error;
use tokio::{
    fs, join,
    net::{TcpStream, UnixStream},
    process::Command,
    select,
    signal::unix::SignalKind,
    task::{JoinError, JoinHandle},
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[derive(Debug, Error)]
enum WorkerError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    CborEncode(#[from] cbor2::ser::Error),
    #[error(transparent)]
    CborDecode(#[from] cbor2::de::Error),
    #[error(transparent)]
    Join(#[from] JoinError),
    #[error("empty input archive")]
    EmptyArchive,
    #[error("env setup failed: {stderr}")]
    EnvSetup { stderr: String },
}

#[derive(Parser, Debug)]
#[command(version, about = "Kapella worker")]
#[command(subcommand_negates_reqs = true, args_conflicts_with_subcommands = true)]
struct Args {
    #[command(flatten)]
    tls: Option<kapella_tls::Credentials>,
    #[command(subcommand)]
    role: Option<Role>,
    #[arg(long, default_value = "/run/kapella-runner.sock")]
    runner_socket: PathBuf,
    #[arg(long, default_value_t = SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 4700)))]
    master: SocketAddr,
}
#[derive(Subcommand, Debug)]
enum Role {
    Runner {
        #[arg(long, default_value_os_t = default_env_root())]
        env_root: PathBuf,
    },
}

fn default_env_root() -> PathBuf {
    let mut path = dirs_fallback_cache();
    path.push("kapella");
    path.push("envs");
    path
}

fn dirs_fallback_cache() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME") {
        return PathBuf::from(xdg);
    }
    let mut home = std::env::home_dir().unwrap_or_else(|| PathBuf::from("."));
    home.push(".cache");
    home
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let cancel = cancel.child_token();
        async move {
            if let Some(Role::Runner { env_root }) = args.role {
                let fd = std::io::stdin().as_fd().try_clone_to_owned()?;
                let socket = std::os::unix::net::UnixStream::from(fd);
                socket.set_nonblocking(true)?;
                run_session(cancel, UnixStream::from_std(socket)?, env_root).await;
                return Ok(());
            }
            let tls = args
                .tls
                .ok_or_else(|| io::Error::other("missing mTLS credentials"))?
                .client()
                .await?;
            let tcp = TcpStream::connect(args.master).await?;
            let mut socket = tokio::time::timeout(
                kapella_tls::HANDSHAKE_TIMEOUT,
                tls.connect(
                    kapella_tls::ServerName::IpAddress(args.master.ip().into()),
                    tcp,
                ),
            )
            .await
            .map_err(io::Error::other)??;
            kapella_tls::verify_role(
                socket.get_ref().1.peer_certificates(),
                kapella_tls::Peer::Master,
            )?;
            let mut runner = UnixStream::connect(args.runner_socket).await?;
            info!(master = %args.master, "authenticated master");
            select! {
                _ = cancel.cancelled() => (),
                result = tokio::io::copy_bidirectional(&mut socket, &mut runner) => { result?; }
            }
            Ok::<_, io::Error>(())
        }
    });
    let outcome = wait_main(cancel, task)
        .await
        .map_err(io::Error::other)
        .and_then(|r| r);
    if let Err(error) = outcome {
        error!(error = %error.chain(), "musikant failed");
        std::process::exit(1);
    }
}

async fn run_session(cancel: CancellationToken, mut socket: UnixStream, env_root: PathBuf) {
    loop {
        let job = select! {
            _ = cancel.cancelled() => break,
            result = read_value::<KapellaJob, _>(&mut socket) => result,
        };

        let job = match job {
            Ok(job) => job,
            Err(cbor2::de::Error::Io(error)) if error.kind() == ErrorKind::ConnectionReset => break,
            Err(cbor2::de::Error::Io(error)) if error.kind() == ErrorKind::UnexpectedEof => break,
            Err(error) => panic!("failed to read job: {}", error.chain()),
        };

        info!(job_id = job.id.get(), command = %job.command.0, "new request");

        if let Err(error) = tokio::fs::create_dir_all(staging_dir()).await {
            panic!("failed to create staging dir: {}", error.chain());
        }

        let input_archive = staging_dir().join(format!("mu-{}-in.tar.gz", job.id.get()));
        let output_archive = staging_dir().join(format!("mu-{}-out.tar.gz", job.id.get()));
        let workdir = staging_dir().join(format!("mu-{}-work", job.id.get()));

        if let Err(error) = stream_to_file(&mut socket, &input_archive, job.archive_len).await {
            error!(error = %error.chain(), "failed to receive archive");
            break;
        }

        let result = match run_job(&job, &env_root, &input_archive, &output_archive, &workdir).await
        {
            Ok(result) => result,
            Err(error) => {
                error!(error = %error.chain(), "job execution failed");
                KapellaJobResult {
                    id: job.id,
                    exit_code: -1,
                    stdout: Vec::new(),
                    stderr: cap_log(error.chain().to_string().into_bytes()),
                    outputs_archive_len: None,
                }
            }
        };

        let outputs_len = result.outputs_archive_len;
        let write_result = select! {
            _ = cancel.cancelled() => break,
            result = async {
                write_value(&mut socket, &result).await?;
                if let Some(len) = outputs_len {
                    stream_file_to(&mut socket, &output_archive, len).await?;
                }
                Ok::<_, WorkerError>(())
            } => result
        };

        _ = join!(
            fs::remove_file(&input_archive),
            fs::remove_file(&output_archive),
            fs::remove_dir_all(&workdir),
        );

        if let Err(error) = write_result {
            error!(error = %error.chain(), "failed to write result");
            break;
        }
    }
}

async fn run_job(
    job: &KapellaJob,
    env_root: &Path,
    input_archive: &Path,
    output_archive: &Path,
    workdir: &Path,
) -> Result<KapellaJobResult, WorkerError> {
    for name in [job.env.id.as_str(), &job.env.setup.name, &job.item_name] {
        if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name)) {
            return Err(io::Error::other("invalid job component").into());
        }
    }
    fs::create_dir_all(workdir).await?;

    let env_dir = env_root.join(job.env.id.as_str());
    ensure_env(&env_dir, job).await?;

    let unpacked = {
        let archive = input_archive.to_path_buf();
        let dest = workdir.to_path_buf();
        let name = job.item_name.clone();
        tokio::task::spawn_blocking(move || unpack_tar_gz(&archive, &dest, &name)).await??
    };

    let item_path = unpacked
        .into_iter()
        .next()
        .ok_or(WorkerError::EmptyArchive)?;

    let mut command = Command::new("bash");
    command
        .args(["-c", &job.command.0])
        .current_dir(workdir)
        .env("KAPELLA_ITEM", &item_path)
        .env("KAPELLA_WORKDIR", workdir)
        .env("KAPELLA_ENV", &env_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    for (key, value) in &job.env.variables {
        command.env(key, value);
    }

    let path = std::env::var("PATH").unwrap_or_default();
    command.env("PATH", format!("{}:{path}", env_dir.join("bin").display()));

    let output = command.output().await?;
    let exit_code = output.status.code().unwrap_or_default();
    let stdout = cap_log(output.stdout);
    let mut stderr = cap_log(output.stderr);

    if exit_code != 0 {
        return Ok(KapellaJobResult {
            id: job.id,
            exit_code,
            stdout,
            stderr,
            outputs_archive_len: None,
        });
    }

    if job.outputs.is_empty() {
        return Ok(KapellaJobResult {
            id: job.id,
            exit_code,
            stdout,
            stderr,
            outputs_archive_len: None,
        });
    }

    let pack = {
        let root = workdir.to_path_buf();
        let outputs = job.outputs.clone();
        let archive = output_archive.to_path_buf();
        tokio::task::spawn_blocking(move || pack_outputs(&root, &outputs, &archive)).await?
    };

    match pack {
        Ok(len) => Ok(KapellaJobResult {
            id: job.id,
            exit_code,
            stdout,
            stderr,
            outputs_archive_len: Some(len),
        }),
        Err(error) => {
            let mut message = error.chain().to_string().into_bytes();
            stderr.append(&mut message);
            Ok(KapellaJobResult {
                id: job.id,
                exit_code: 1,
                stdout,
                stderr: cap_log(stderr),
                outputs_archive_len: None,
            })
        }
    }
}

async fn ensure_env(env_dir: &Path, job: &KapellaJob) -> Result<(), WorkerError> {
    let marker = env_dir.join(".kapella-env-ready");
    let fingerprint = job.env.fingerprint.as_str();

    if marker.exists() {
        let current = fs::read_to_string(&marker).await.unwrap_or_default();
        if current.trim() == fingerprint {
            return Ok(());
        }
        info!(
            env = %job.env.id.as_str(),
            "environment fingerprint mismatch, rebuilding"
        );
        fs::remove_dir_all(env_dir).await?;
    }

    fs::create_dir_all(env_dir).await?;
    let setup_path = env_dir.join(&job.env.setup.name);
    fs::write(&setup_path, job.env.setup.bash.as_bytes()).await?;

    let output = Command::new("bash")
        .arg(&setup_path)
        .current_dir(env_dir)
        .envs(&job.env.variables)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await?;

    if !output.status.success() {
        return Err(WorkerError::EnvSetup {
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }

    fs::write(&marker, fingerprint.as_bytes()).await?;
    info!(env = %job.env.id.as_str(), fingerprint, "environment ready");
    Ok(())
}

fn unpack_tar_gz(archive_path: &Path, dest: &Path, name: &str) -> io::Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dest)?;
    let file = File::open(archive_path)?;
    let decoder = GzDecoder::new(file);
    let mut archive = Archive::new(decoder);
    let mut written = Vec::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        if !written.is_empty() || path != Path::new(name) || !entry.header().entry_type().is_file()
        {
            return Err(io::Error::other("unexpected input archive entry"));
        }
        let out = dest.join(&path);
        if let Some(parent) = out.parent() {
            std::fs::create_dir_all(parent)?;
        }
        entry.unpack(&out)?;
        written.push(out);
    }
    Ok(written)
}

fn pack_outputs(root: &Path, relative_paths: &[String], archive_path: &Path) -> io::Result<u64> {
    if let Some(parent) = archive_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = File::create(archive_path)?;
    let encoder = GzEncoder::new(file, Compression::default());
    let mut builder = Builder::new(encoder);
    for rel in relative_paths {
        let path = root.join(rel);
        if !path.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("declared output missing: {}", path.display()),
            ));
        }
        builder.append_path_with_name(&path, rel)?;
    }
    let encoder = builder.into_inner()?;
    encoder.finish()?;
    Ok(std::fs::metadata(archive_path)?.len())
}

async fn wait_main<T>(cancel: CancellationToken, mut join: JoinHandle<T>) -> Result<T, JoinError> {
    let mut enable_stop_signal = true;

    loop {
        select! {
            result = &mut join => {
                info!("the daemon has finished");
                break result;
            }
            signal = signals(), if enable_stop_signal => {
                info!(?signal, "got stop signal, shutting down the daemon");
                cancel.cancel();
                enable_stop_signal = false;
            }
        }
    }
}

async fn signals() -> SignalKind {
    use tokio::signal::unix::signal;

    let mut int = signal(SignalKind::interrupt()).unwrap();
    let mut quit = signal(SignalKind::quit()).unwrap();
    let mut hup = signal(SignalKind::hangup()).unwrap();
    let mut term = signal(SignalKind::terminate()).unwrap();

    select! {
        _ = int.recv() => SignalKind::interrupt(),
        _ = quit.recv() => SignalKind::quit(),
        _ = hup.recv() => SignalKind::hangup(),
        _ = term.recv() => SignalKind::terminate(),
    }
}
