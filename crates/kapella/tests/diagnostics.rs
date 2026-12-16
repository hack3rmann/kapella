use cbor2::async_io::tokio::{read_value, write_value};
use kapella_job_info::{IpcDiagnostic, IpcRequest, IpcResponse};
use tokio::{net::UnixListener, process::Command};

#[tokio::test]
async fn start_reports_remote_failures_on_stderr() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("ipc.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let message = "cannot write job results in /jobs/example/results";
    for diagnostic in [
        None,
        Some(IpcDiagnostic {
            summary: message.into(),
            causes: vec!["Permission denied (os error 13)".into()],
            help: Some("Check the service user's permissions.".into()),
        }),
    ] {
        let response = IpcResponse::Err {
            message: message.into(),
            diagnostic: diagnostic.clone(),
        };
        let server = async {
            let (mut client, _) = listener.accept().await.unwrap();
            assert!(matches!(
                read_value(&mut client).await.unwrap(),
                IpcRequest::StartJob { .. }
            ));
            write_value(&mut client, &response).await.unwrap();
        };
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kapella"));
        cmd.arg("--socket")
            .arg(&socket)
            .args(["start", "."])
            .env("NO_COLOR", "1");
        let (output, ()) = tokio::join!(cmd.output(), server);
        let output = output.unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(message));
        assert!(!stderr.contains("panicked") && !stderr.contains('\x1b'));
        if diagnostic.is_some() {
            assert!(stderr.contains("Permission denied") && stderr.contains("help:"));
        }
    }
}
