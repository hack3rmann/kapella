mod enroll;
mod errors;
mod tui;
use cbor2::async_io::tokio::{read_value, write_value};
use clap::{Parser, Subcommand};
use display_error_chain::ErrorChainExt as _;
use kapella_job_info::{ErrorQuery, IpcRequest, IpcResponse};
use kapella_runtime_dir::runtime_dir;
use std::{
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
};
use tokio::net::UnixStream;

const SYSTEM_SOCKET: &str = "/run/kapella/ipc.sock";

async fn connect<'a>(
    explicit: Option<&'a Path>,
    personal: &'a Path,
    system: &'a Path,
) -> Result<UnixStream, (&'a Path, io::Error)> {
    let first = explicit.unwrap_or(personal);
    match UnixStream::connect(first).await {
        Ok(stream) => Ok(stream),
        Err(e) if explicit.is_none() && first != system && e.kind() == io::ErrorKind::NotFound => {
            UnixStream::connect(system).await.map_err(|e| (system, e))
        }
        Err(e) => Err((first, e)),
    }
}

#[tokio::main]
async fn main() {
    let args = Args::parse();

    let local_worker = matches!(&args.command, ArgCommand::Worker { worker: None, .. });
    let personal = runtime_dir().join(if local_worker {
        "worker.sock"
    } else {
        "ipc.sock"
    });
    let system = if local_worker {
        "/run/kapella-worker/worker.sock"
    } else {
        SYSTEM_SOCKET
    };
    let interactive = matches!(
        args.command,
        ArgCommand::Errors {
            interactive: true,
            ..
        }
    );
    if interactive
        && !(std::io::IsTerminal::is_terminal(&io::stdin())
            && std::io::IsTerminal::is_terminal(&io::stdout()))
    {
        panic!("interactive mode requires a terminal; use kapella errors for text output");
    }
    let request = match args.command {
        ArgCommand::Master {
            command: MasterAction::Init,
        } => {
            enroll::master().unwrap_or_else(|e| panic!("{}", e.chain()));
            return;
        }
        ArgCommand::Start { job } => IpcRequest::StartJob {
            job_dir: std::path::absolute(job)
                .unwrap_or_else(|e| panic!("job directory: {}", e.chain())),
        },
        ArgCommand::Add { id, patterns } => IpcRequest::AddPatterns { id, patterns },
        ArgCommand::Env {
            command: EnvCommand::Rebuild { id },
        } => IpcRequest::RebuildEnv { id },
        ArgCommand::Worker { worker, action } => {
            let duration = match action {
                WorkerAction::Suspend { duration } => Some(duration),
                WorkerAction::Resume => None,
                local => {
                    assert!(
                        worker.is_none() && args.socket.is_none(),
                        "worker enrollment runs locally"
                    );
                    enroll::worker(local).unwrap_or_else(|e| panic!("{}", e.chain()));
                    return;
                }
            };
            kapella_job_info::WorkerDecision::new(duration, false)
                .unwrap_or_else(|e| panic!("{}", e.chain()));
            IpcRequest::Worker {
                name: worker,
                duration,
            }
        }
        ArgCommand::Errors {
            interactive: true,
            run,
            ..
        } => IpcRequest::Errors(ErrorQuery::OpenFeed(run)),
        ArgCommand::Errors { item, run, .. } => {
            IpcRequest::Errors(item.map_or(ErrorQuery::Run(run), ErrorQuery::Item))
        }
        ArgCommand::Status => IpcRequest::Status,
    };

    let mut ipc = connect(args.socket.as_deref(), &personal, Path::new(system))
        .await
        .unwrap_or_else(|(path, error)| {
            panic!(
                "failed to connect to IPC socket ({}): {}",
                path.display(),
                error.chain()
            )
        });

    if interactive {
        let IpcRequest::Errors(query) = request else {
            unreachable!()
        };
        tui::run(ipc, query)
            .await
            .unwrap_or_else(|e| panic!("{}", e.chain()));
        return;
    }
    write_value(&mut ipc, &request)
        .await
        .unwrap_or_else(|error| {
            panic!("failed to send ipc request: {}", error.chain());
        });
    let response: IpcResponse = read_value(&mut ipc).await.unwrap_or_else(|error| {
        panic!("failed to read ipc response: {}", error.chain());
    });

    match response {
        IpcResponse::Errors(report) => {
            errors::show(report).unwrap_or_else(|e| panic!("{}", e.chain()))
        }
        IpcResponse::WorkerRequested { name, decision } => {
            let confirm = async {
                loop {
                    write_value(&mut ipc, &IpcRequest::Status)
                        .await
                        .map_err(io::Error::other)?;
                    let status = read_value(&mut ipc).await.map_err(io::Error::other)?;
                    let IpcResponse::Status { workers, .. } = status else {
                        return Err(io::Error::other("expected status"));
                    };
                    let worker = workers
                        .into_iter()
                        .find(|w| w.name == name)
                        .ok_or_else(|| io::Error::other("worker missing from status"))?;
                    if worker.last_applied == Some(decision) {
                        return Ok("confirmed");
                    }
                    if worker.pending_command != Some(decision) {
                        return Ok("superseded");
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                }
            };
            let state = tokio::time::timeout(std::time::Duration::from_secs(4), confirm)
                .await
                .unwrap_or(Ok("queued; awaiting worker confirmation"))
                .unwrap_or_else(|e| panic!("{}", e.chain()));
            println!("{name}: {state}");
        }
        IpcResponse::Ok { message } => {
            println!("{message}");
        }
        IpcResponse::Status {
            pending,
            leased,
            done,
            failed,
            active_job,
            run_id,
            workers,
        } => {
            let status = serde_json::json!({
                "active_job": active_job,
                "run_id": run_id,
                "workers": workers,
                "pending": pending,
                "leased": leased,
                "done": done,
                "failed": failed,
            });
            println!(
                "{}",
                serde_json::to_string_pretty(&status).unwrap_or_else(|error| {
                    panic!("failed to serialize status json: {}", error.chain());
                })
            );
        }
        IpcResponse::Err { message } => {
            panic!("{message}");
        }
    }
}

/// Kapella client CLI
#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Use this socket exclusively. By default, try the personal socket first, then
    /// /run/kapella/ipc.sock if the personal socket is missing.
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: ArgCommand,
}

#[derive(Subcommand, Debug)]
#[command(version, about, long_about = None)]
enum ArgCommand {
    Master {
        #[command(subcommand)]
        command: MasterAction,
    },
    /// Control the local worker, or target a named worker through the master
    Worker {
        #[arg(long, global = true)]
        worker: Option<String>,
        #[command(subcommand)]
        action: WorkerAction,
    },
    /// Manage worker environments
    Env {
        #[command(subcommand)]
        command: EnvCommand,
    },
    /// Start a job from a directory containing Kapella.toml
    Start {
        /// Job directory (must contain Kapella.toml)
        job: PathBuf,
    },
    /// Add glob patterns to a running job
    Add {
        /// Job id from Kapella.toml
        id: String,
        /// Absolute dataset patterns or patterns relative to the job directory
        patterns: Vec<String>,
    },
    /// Show grouped failures for the active or last completed run
    Errors {
        /// Select a specific run
        #[arg(long)]
        run: Option<i64>,
        /// Show one failed task and its full saved stderr
        #[arg(long, conflicts_with_all = ["run", "interactive"])]
        item: Option<i64>,
        /// Browse live failure groups, workers, items and stderr
        #[arg(short, long)]
        interactive: bool,
    },
    /// Show queue status
    Status,
}

#[derive(Subcommand, Debug)]
enum MasterAction {
    Init,
}

#[derive(Subcommand, Debug)]
enum WorkerAction {
    /// Configure a local worker and print its SSH public key
    Init {
        #[arg(long)]
        master: SocketAddr,
    },
    /// Register a worker public key on the master
    Authorize {
        #[arg(long)]
        key: PathBuf,
        #[arg(long)]
        name: String,
    },
    /// Pin the master public key and enable the local worker service
    Activate {
        #[arg(long)]
        host_key: PathBuf,
    },
    Suspend {
        #[arg(default_value = "12h", value_parser = humantime::parse_duration)]
        duration: std::time::Duration,
    },
    Resume,
}

#[derive(Subcommand, Debug)]
enum EnvCommand {
    /// Force setup on each worker the next time a new job uses this environment
    Rebuild { id: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn selects_socket_before_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let personal = dir.path().join("personal");
        let system = dir.path().join("system");
        let _system = UnixListener::bind(&system).unwrap();

        let peer = |s: UnixStream| s.peer_addr().unwrap().as_pathname().unwrap().to_owned();
        assert_eq!(
            peer(connect(None, &personal, &system).await.unwrap()),
            system
        );

        let (path, error) = connect(Some(&personal), &personal, &system)
            .await
            .unwrap_err();
        assert_eq!(path, personal);
        assert_eq!(error.kind(), io::ErrorKind::NotFound);

        let listener = UnixListener::bind(&personal).unwrap();
        assert_eq!(
            peer(connect(None, &personal, &system).await.unwrap()),
            personal
        );
        assert_eq!(
            peer(connect(Some(&system), &personal, &system).await.unwrap()),
            system
        );

        fs::set_permissions(&personal, fs::Permissions::from_mode(0o000)).unwrap();
        // Privileged test processes can still connect to a mode-000 socket.
        if let Err(e) = UnixStream::connect(&personal).await {
            assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
            let (path, error) = connect(None, &personal, &system).await.unwrap_err();
            assert_eq!(path, personal);
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        }
        fs::set_permissions(&personal, fs::Permissions::from_mode(0o600)).unwrap();
        drop(listener);
        let (path, error) = connect(None, &personal, &system).await.unwrap_err();
        assert_eq!(path, personal);
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }
}
