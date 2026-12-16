use kapella_env::KapellaEnv;
use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Path, PathBuf},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// A runner confirms its protocol version before the master leases an item.
pub const RUNNER_PROTOCOL: u16 = 2;

pub const LOG_BYTE_CAP: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct BashCommand(pub String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct KapellaJobId(u64);

impl KapellaJobId {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KapellaJob {
    pub id: KapellaJobId,
    pub command: BashCommand,
    pub env: KapellaEnv,
    pub item_name: String,
    pub archive_len: u64,
    pub outputs: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KapellaJobResult {
    pub id: KapellaJobId,
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub outputs_archive_len: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum IpcRequest {
    StartJob {
        job_dir: PathBuf,
    },
    AddPatterns {
        id: String,
        patterns: Vec<String>,
    },
    Status,
    Errors(ErrorQuery),
    RebuildEnv {
        id: String,
    },
    Worker {
        name: Option<String>,
        duration: Option<std::time::Duration>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerStatus {
    pub name: String,
    pub ip: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_applied: Option<WorkerDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_command: Option<WorkerDecision>,
    #[serde(flatten)]
    pub state: WorkerState,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkerState {
    Suspended {
        suspended_until: String,
    },
    Offline,
    Idle,
    Busy {
        #[serde(default)]
        run_id: Option<i64>,
        job_id: String,
        item_id: i64,
        path: PathBuf,
        elapsed_secs: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ErrorQuery {
    Run(Option<i64>),
    Item(i64),
    OpenFeed(Option<i64>),
    FeedPage {
        scope: FeedScope,
        after: i64,
    },
    GroupPage {
        run: i64,
        reason: String,
        after: i64,
    },
}

pub const ERROR_PAGE_SIZE: usize = 128;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FeedScope {
    pub initial_runs: Vec<i64>,
    pub newer_than: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FailureEvent {
    pub sequence: i64,
    pub run: i64,
    pub job: String,
    pub reason: String,
    pub worker: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FailedMember {
    pub sequence: i64,
    pub id: i64,
    pub path: PathBuf,
    pub worker: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ErrorGroup {
    pub reason: String,
    pub count: i64,
    pub example: i64,
    pub workers: Vec<Option<String>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunErrors {
    pub run_id: i64,
    pub job: String,
    pub completed: bool,
    pub done: i64,
    pub failed: i64,
    pub groups: Vec<ErrorGroup>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ErrorReport {
    FeedOpened(FeedScope),
    Events(Vec<FailureEvent>),
    Members(Vec<FailedMember>),
    NoRuns,
    Run(RunErrors),
    Item {
        item_id: i64,
        run_id: i64,
        path: PathBuf,
        worker: Option<String>,
        exit_code: Option<i32>,
        stderr: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunProgress {
    pub run_id: i64,
    pub job_id: String,
    pub state: String,
    pub pending: u64,
    pub leased: u64,
    pub done: u64,
    pub failed: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum IpcResponse {
    Errors(ErrorReport),
    WorkerRequested {
        name: String,
        decision: WorkerDecision,
    },
    Ok {
        message: String,
    },
    Status {
        #[serde(default)]
        runs: Option<Vec<RunProgress>>,
        pending: u64,
        leased: u64,
        done: u64,
        failed: u64,
        active_job: Option<String>,
        #[serde(default)]
        run_id: Option<i64>,
        #[serde(default)]
        workers: Vec<WorkerStatus>,
    },
    Err {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        diagnostic: Option<IpcDiagnostic>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IpcDiagnostic {
    pub summary: String,
    pub causes: Vec<String>,
    pub help: Option<String>,
}

impl IpcResponse {
    pub fn error(error: &impl std::error::Error, help: Option<&str>) -> Self {
        use display_error_chain::ErrorChainExt;
        let mut causes = Vec::new();
        let mut next = error.source();
        while let Some(cause) = next {
            causes.push(cause.to_string());
            next = cause.source();
        }
        Self::Err {
            message: error.chain().to_string(),
            diagnostic: Some(IpcDiagnostic {
                summary: error.to_string(),
                causes,
                help: help.map(str::to_owned),
            }),
        }
    }
}

/// Last writer wins; coordinator breaks ties between independent clocks.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct WorkerDecision {
    pub issued_ns: i64,
    pub coordinator: bool,
    pub until_ns: Option<i64>,
}

impl WorkerDecision {
    pub fn now_ns() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(i64::MAX as u128) as i64
    }

    pub fn new(duration: Option<std::time::Duration>, coordinator: bool) -> io::Result<Self> {
        let issued_ns = Self::now_ns();
        let until_ns = duration
            .map(|d| {
                let ns = i64::try_from(d.as_nanos()).ok().filter(|v| *v > 0);
                ns.and_then(|v| issued_ns.checked_add(v))
                    .ok_or_else(|| io::Error::other("invalid suspension duration"))
            })
            .transpose()?;
        Ok(Self {
            issued_ns,
            coordinator,
            until_ns,
        })
    }

    pub fn newer(self, other: Self) -> bool {
        (self.issued_ns, self.coordinator) > (other.issued_ns, other.coordinator)
    }

    pub fn suspended(self) -> bool {
        self.until_ns.is_some_and(|end| end > Self::now_ns())
    }
}

pub fn cap_log(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.truncate(LOG_BYTE_CAP);
    bytes
}

pub async fn stream_file_to<W>(writer: &mut W, path: &Path, len: u64) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let file = tokio::fs::File::open(path).await?;
    let mut limited = file.take(len);
    let copied = tokio::io::copy(&mut limited, writer).await?;
    if copied != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("expected to stream {len} bytes, sent {copied}"),
        ));
    }
    writer.flush().await?;
    Ok(())
}

pub async fn stream_to_file<R>(reader: &mut R, path: &Path, len: u64) -> io::Result<()>
where
    R: AsyncRead + Unpin,
{
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    let file = tokio::fs::File::create(path).await?;
    let mut limited = reader.take(len);
    let mut writer = file;
    let copied = tokio::io::copy(&mut limited, &mut writer).await?;
    if copied != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("expected to receive {len} bytes, got {copied}"),
        ));
    }
    writer.flush().await?;
    Ok(())
}
