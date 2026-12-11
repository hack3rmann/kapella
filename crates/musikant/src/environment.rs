use crate::WorkerError;
use kapella_env::KapellaEnv;
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, TryLockError},
    io::{self, ErrorKind},
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::{fs, process::Command, time::sleep};
use tracing::info;

#[derive(Serialize, Deserialize)]
struct Ready {
    fingerprint: String,
    generation: i64,
    run_token: Option<String>,
}

impl Ready {
    async fn load(path: &Path) -> Result<Option<Self>, WorkerError> {
        match fs::read_to_string(path).await {
            Ok(raw) if raw.starts_with('{') => Ok(Some(serde_json::from_str(&raw)?)),
            Ok(legacy) => Ok(Some(Self {
                fingerprint: legacy.trim().to_owned(),
                generation: 0,
                run_token: None,
            })),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

fn bash(dir: &Path, env: &KapellaEnv) -> Command {
    let mut command = Command::new("bash");
    command
        .current_dir(dir)
        .envs(&env.variables)
        .env("KAPELLA_ENV", dir)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    command
}

// Lock the directory inode through both preparation and execution. A runner from
// a different connection must not rebuild an env still used by a job.
pub(super) async fn prepare(dir: &Path, env: &KapellaEnv) -> Result<File, WorkerError> {
    fs::create_dir_all(dir).await?;
    let lock = fs::File::open(dir).await?.into_std().await;
    loop {
        match lock.try_lock() {
            Ok(()) => break,
            Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(100)).await,
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
    }

    let marker = dir.join(".kapella-env-ready");
    let resetting = dir.join(".kapella-env-resetting");
    if fs::try_exists(&resetting).await? {
        finish_reset(dir, &resetting).await?;
    }
    let ready = Ready::load(&marker).await?;
    let reason = match &ready {
        None => Some("initial setup or retry"),
        Some(state) if state.fingerprint != env.fingerprint => Some("fingerprint changed"),
        Some(state) if state.generation != env.generation => Some("requested rebuild"),
        Some(state) if state.run_token == env.run_token => return Ok(lock),
        Some(_) => {
            if let Some(check) = &env.rerun_if {
                let status = bash(dir, env).args(["-c", check]).status().await?;
                match status.code() {
                    Some(0) => Some("rerun_if succeeded"),
                    Some(_) => None,
                    None => return Err(io::Error::other("rerun_if terminated by signal").into()),
                }
            } else {
                None
            }
        }
    };

    if let Some(reason) = reason {
        info!(env = env.id.as_str(), reason, "running environment setup");
        if let Some(state) = ready {
            if state.fingerprint != env.fingerprint {
                fs::rename(&marker, &resetting).await?;
                finish_reset(dir, &resetting).await?;
            } else {
                fs::remove_file(&marker).await?;
            }
        }
        let setup_path = dir.join(&env.setup.name);
        fs::write(&setup_path, &env.setup.bash).await?;
        let output = bash(dir, env)
            .arg(&setup_path)
            .stdout(Stdio::inherit())
            .stderr(Stdio::piped())
            .spawn()?
            .wait_with_output()
            .await?;
        if !output.status.success() {
            return Err(WorkerError::EnvSetup {
                stderr: format!(
                    "{}: {}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                ),
            });
        }
    }

    let next = Ready {
        fingerprint: env.fingerprint.clone(),
        generation: env.generation,
        run_token: env.run_token.clone(),
    };
    let temp = dir.join(".kapella-env-ready.next");
    fs::write(&temp, serde_json::to_vec(&next)?).await?;
    fs::rename(temp, marker).await?;
    Ok(lock)
}

// Preserve the locked directory inode and the reset marker until cleanup succeeds.
async fn finish_reset(dir: &Path, resetting: &Path) -> io::Result<()> {
    let mut entries = fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        if entry.path() == resetting {
            continue;
        }
        if entry.file_type().await?.is_dir() {
            fs::remove_dir_all(entry.path()).await?;
        } else {
            fs::remove_file(entry.path()).await?;
        }
    }
    fs::remove_file(resetting).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use kapella_env::{KapellaEnvId, KapellaEnvSetup};
    use tempfile::tempdir;

    fn environment() -> KapellaEnv {
        KapellaEnv {
            id: KapellaEnvId::new("example"),
            variables: Default::default(),
            fingerprint: "hash".into(),
            setup: KapellaEnvSetup {
                name: "build.bash".into(),
                bash: "echo setup >> builds; test ! -f fail".into(),
            },
            rerun_if: Some("echo check >> checks; test -f update".into()),
            run_token: Some("first".into()),
            generation: 0,
        }
    }

    #[tokio::test]
    async fn legacy_marker_and_predicate_once_per_run() -> Result<(), WorkerError> {
        let temp = tempdir()?;
        let dir = temp.path();
        fs::write(dir.join(".kapella-env-ready"), "hash\n").await?;
        let mut env = environment();
        drop(prepare(dir, &env).await?);
        fs::write(dir.join("update"), "").await?;
        drop(prepare(dir, &env).await?);
        assert!(!fs::try_exists(dir.join("builds")).await?);
        env.run_token = Some("second".into());
        drop(prepare(dir, &env).await?);
        drop(prepare(dir, &env).await?);
        assert_eq!(
            fs::read_to_string(dir.join("checks")).await?,
            "check\ncheck\n"
        );
        assert_eq!(fs::read_to_string(dir.join("builds")).await?, "setup\n");
        Ok(())
    }

    #[tokio::test]
    async fn failed_rebuild_is_retried_and_fingerprint_change_cleans_env() -> Result<(), WorkerError>
    {
        let temp = tempdir()?;
        let dir = temp.path();
        let mut env = environment();
        let lock = prepare(dir, &env).await?;
        env.generation += 1;
        assert!(
            tokio::time::timeout(Duration::from_millis(150), prepare(dir, &env))
                .await
                .is_err()
        );
        drop(lock);
        fs::write(dir.join("fail"), "").await?;
        assert!(matches!(
            prepare(dir, &env).await,
            Err(WorkerError::EnvSetup { .. })
        ));
        assert!(!fs::try_exists(dir.join(".kapella-env-ready")).await?);
        fs::remove_file(dir.join("fail")).await?;
        drop(prepare(dir, &env).await?);
        assert_eq!(
            fs::read_to_string(dir.join("builds")).await?,
            "setup\nsetup\nsetup\n"
        );
        env.fingerprint = "updated".into();
        drop(prepare(dir, &env).await?);
        assert_eq!(fs::read_to_string(dir.join("builds")).await?, "setup\n");
        Ok(())
    }
}
