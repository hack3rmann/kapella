use kapella_job_info::IpcDiagnostic;
use miette::{Diagnostic, Report};
use std::io;
use thiserror::Error;

#[derive(Debug, Diagnostic, Error)]
#[error("{message}")]
struct Failure<E: std::error::Error + 'static> {
    message: String,
    #[source]
    source: Option<E>,
    #[help]
    help: Option<String>,
}

#[derive(Debug, Error)]
#[error("{message}")]
struct Cause {
    message: String,
    #[source]
    source: Option<Box<Cause>>,
}

pub fn remote(message: String, diagnostic: Option<IpcDiagnostic>) -> Report {
    let Some(detail) = diagnostic else {
        return miette::miette!("{message}");
    };
    let source = detail
        .causes
        .into_iter()
        .rev()
        .fold(None, |source, message| {
            Some(Box::new(Cause { message, source }))
        });
    Report::new(Failure {
        message: detail.summary,
        source,
        help: detail.help,
    })
}

pub fn socket(path: &std::path::Path, source: io::Error) -> Report {
    let help = match source.kind() {
        io::ErrorKind::PermissionDenied => Some(
            "Check your access to the IPC socket. For a system installation, check membership in kapella-operators.",
        ),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
            Some("Check that the service is running and that the socket path is correct.")
        }
        _ => None,
    };
    Report::new(Failure {
        message: format!("cannot connect to IPC socket {}", path.display()),
        source: Some(source),
        help: help.map(str::to_owned),
    })
}
