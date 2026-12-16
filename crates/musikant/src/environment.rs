use crate::WorkerError;
use kapella_env::KapellaEnv;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{File, TryLockError},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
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
    fn matches(&self, env: &KapellaEnv) -> bool {
        self.fingerprint == env.fingerprint && self.generation == env.generation
    }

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

fn bash(dir: &Path) -> Command {
    let mut command = Command::new("bash");
    command
        .current_dir(dir)
        .env("KAPELLA_ENV", dir)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    command
}

#[derive(Default, Serialize, Deserialize)]
struct Versions {
    latest: u64,
    pins: BTreeMap<String, u64>,
    snapshot: i64,
}

fn version_path(base: &Path, meta: &Path, version: u64) -> PathBuf {
    if version == 0 {
        base.to_owned()
    } else {
        meta.join(version.to_string())
    }
}

async fn directory_lock(
    path: &Path,
    acquire: fn(&File) -> Result<(), TryLockError>,
) -> io::Result<File> {
    let file = fs::File::open(path).await?.into_std().await;
    loop {
        match acquire(&file) {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(100)).await,
            Err(TryLockError::Error(e)) => return Err(e),
        }
    }
}

async fn predicate(dir: &Path, check: &str) -> io::Result<bool> {
    match bash(dir).args(["-c", check]).status().await?.code() {
        Some(code) => Ok(code == 0),
        None => Err(io::Error::other("rerun_if terminated by signal")),
    }
}

async fn isolated_predicate(meta: &Path, dir: &Path, check: &str) -> io::Result<bool> {
    let probe = tempfile::tempdir_in(meta)?;
    let status = Command::new("cp")
        .args(["-a", "--reflink=auto", "--"])
        .arg(dir.join("."))
        .arg(probe.path())
        .kill_on_drop(true)
        .status()
        .await?;
    if !status.success() {
        return Err(io::Error::other("cannot copy environment for rerun_if"));
    }
    predicate(probe.path(), check).await
}

// Version zero is the existing cache, which may contain absolute build paths.
pub(super) async fn prepare(base: &Path, env: &KapellaEnv) -> Result<(File, PathBuf), WorkerError> {
    let root = base
        .parent()
        .ok_or_else(|| io::Error::other("missing environment root"))?;
    let name = base
        .file_name()
        .ok_or_else(|| io::Error::other("missing environment name"))?;
    if root.file_name().is_none() {
        return Err(io::Error::other("the environment root must be a named directory").into());
    }
    let meta = root.with_added_extension("versions").join(name);
    fs::create_dir_all(base).await?;
    fs::create_dir_all(&meta).await?;
    let _guard = directory_lock(&meta, File::try_lock).await?;
    let index = meta.join("index.json");
    let mut versions: Versions = match fs::read(&index).await {
        Ok(data) => serde_json::from_slice(&data)?,
        Err(e) if e.kind() == ErrorKind::NotFound => {
            let mut versions = Versions::default();
            if let Some(ready) = Ready::load(&base.join(".kapella-env-ready")).await?
                && let Some(token) = ready.run_token
            {
                versions.pins.insert(token, 0);
            }
            versions
        }
        Err(e) => return Err(e.into()),
    };
    if env.snapshot >= versions.snapshot {
        versions.pins.retain(|token, _| {
            env.active_tokens.contains(token) || Some(token) == env.run_token.as_ref()
        });
        versions.snapshot = env.snapshot;
    }
    let dir = select_version(base, &meta, env, &mut versions).await?;
    let temp = meta.join("index.next");
    fs::write(&temp, serde_json::to_vec(&versions)?).await?;
    fs::rename(temp, index).await?;
    let lock = directory_lock(&dir, File::try_lock_shared).await?;
    collect_versions(base, &meta, &versions).await?;
    Ok((lock, dir))
}

async fn select_version(
    base: &Path,
    meta: &Path,
    env: &KapellaEnv,
    versions: &mut Versions,
) -> Result<PathBuf, WorkerError> {
    if let Some(version) = env
        .run_token
        .as_ref()
        .and_then(|token| versions.pins.get(token))
    {
        let dir = version_path(base, meta, *version);
        if Ready::load(&dir.join(".kapella-env-ready"))
            .await?
            .is_some_and(|s| s.matches(env))
        {
            return Ok(dir);
        }
        // The build cache may have been cleared independently of its index.
        if let Some(token) = &env.run_token {
            versions.pins.remove(token);
        }
    }
    let mut version = versions.latest;
    let mut dir = version_path(base, meta, version);
    // Prefer an existing compatible build when a different fingerprint was built last.
    let mut candidates: Vec<_> = versions.pins.values().copied().collect();
    candidates.sort_unstable();
    candidates.dedup();
    for candidate in std::iter::once(versions.latest).chain(candidates.into_iter().rev()) {
        let path = version_path(base, meta, candidate);
        if let Some(state) = Ready::load(&path.join(".kapella-env-ready")).await?
            && state.matches(env)
        {
            version = candidate;
            dir = path;
            break;
        }
    }
    let state = Ready::load(&dir.join(".kapella-env-ready")).await?;
    fs::create_dir_all(&dir).await?;
    let file = fs::File::open(&dir).await?.into_std().await;
    let occupied = match file.try_lock() {
        Ok(()) => versions.pins.values().any(|&v| v == version),
        Err(TryLockError::WouldBlock) => true,
        Err(TryLockError::Error(e)) => return Err(e.into()),
    };
    let matching = state.as_ref().is_some_and(|s| s.matches(env));
    let rebuild = if !matching {
        true
    } else if let Some(check) = &env.rerun_if {
        if occupied {
            isolated_predicate(meta, &dir, check).await?
        } else {
            predicate(&dir, check).await?
        }
    } else {
        false
    };
    if rebuild {
        if occupied {
            version = versions
                .latest
                .checked_add(1)
                .ok_or_else(|| io::Error::other("environment version overflow"))?;
            // A failed/interrupted clean build is never reused as a published version.
            dir = version_path(base, meta, version);
            if fs::try_exists(&dir).await? {
                fs::remove_dir_all(&dir).await?;
            }
            fs::create_dir(&dir).await?;
        } else if state
            .as_ref()
            .is_some_and(|s| s.fingerprint != env.fingerprint)
            || fs::try_exists(dir.join(".kapella-env-resetting")).await?
        {
            let resetting = dir.join(".kapella-env-resetting");
            fs::write(&resetting, "").await?;
            finish_reset(&dir, &resetting).await?;
        }
        let marker = dir.join(".kapella-env-ready");
        if fs::try_exists(&marker).await? {
            fs::remove_file(&marker).await?;
        }
        info!(env=%env.id.as_str(), version, "running environment setup");
        let output = bash(&dir)
            .args(["-c", &env.setup])
            .stdout(Stdio::inherit())
            .stderr(Stdio::piped())
            .output()
            .await?;
        if !output.status.success() {
            return Err(WorkerError::EnvSetup {
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            });
        }
        let ready = Ready {
            fingerprint: env.fingerprint.clone(),
            generation: env.generation,
            run_token: env.run_token.clone(),
        };
        let temp = dir.join(".kapella-env-ready.next");
        fs::write(&temp, serde_json::to_vec(&ready)?).await?;
        fs::rename(temp, marker).await?;
        versions.latest = version;
    }
    if let Some(token) = &env.run_token {
        versions.pins.insert(token.clone(), version);
    }

    Ok(dir)
}

async fn collect_versions(base: &Path, meta: &Path, versions: &Versions) -> io::Result<()> {
    let mut entries = fs::read_dir(meta).await?;
    while let Some(entry) = entries.next_entry().await? {
        let Some(v) = entry
            .file_name()
            .to_str()
            .and_then(|v| v.parse::<u64>().ok())
        else {
            continue;
        };
        if v == versions.latest || versions.pins.values().any(|&p| p == v) {
            continue;
        }
        let old = fs::File::open(entry.path()).await?.into_std().await;
        if old.try_lock().is_ok() {
            fs::remove_dir_all(entry.path()).await?;
        }
    }
    if versions.latest != 0
        && !versions.pins.values().any(|&v| v == 0)
        && (fs::try_exists(base.join(".kapella-env-ready")).await?
            || fs::try_exists(base.join(".kapella-env-resetting")).await?)
    {
        let old = fs::File::open(base).await?.into_std().await;
        if old.try_lock().is_ok() {
            let resetting = base.join(".kapella-env-resetting");
            fs::write(&resetting, "").await?;
            finish_reset(base, &resetting).await?;
        }
    }
    Ok(())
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
    use kapella_env::KapellaEnvId;
    use tempfile::tempdir;

    fn environment() -> KapellaEnv {
        KapellaEnv {
            id: KapellaEnvId::new("example"),
            fingerprint: "hash".into(),
            setup: "echo setup >> builds; test ! -f fail".into(),
            rerun_if: Some("echo check >> checks; test -f update".into()),
            run_token: Some("first".into()),
            generation: 0,
            active_tokens: vec![],
            snapshot: 0,
        }
    }

    #[tokio::test]
    async fn legacy_marker_and_predicate_once_per_run() -> Result<(), WorkerError> {
        let temp = tempdir()?;
        let base = temp.path().join("envs/test");
        let dir = base.as_path();
        fs::create_dir_all(dir).await?;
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
    async fn overlapping_runs_pin_versions_across_items() -> Result<(), WorkerError> {
        let tmp = tempdir()?;
        let base = tmp.path().join("envs/test");
        let root = base.as_path();
        let mut a = environment();
        a.setup = r#"printf '%s' "$KAPELLA_ENV" > build-path"#.into();
        let (live, original) = prepare(root, &a).await?;
        let mut b = a.clone();
        b.run_token = Some("second".into());
        b.active_tokens = vec!["first".into(), "second".into()];
        b.rerun_if = Some("touch checked; false".into());
        let (_, shared) = prepare(root, &b).await?;
        assert_eq!(shared, original);
        assert!(!original.join("checked").exists());
        let mut c = b.clone();
        c.run_token = Some("third".into());
        c.rerun_if = Some("touch checked; true".into());
        c.active_tokens.push("third".into());
        c.setup = "exit 9".into();
        assert!(matches!(
            prepare(root, &c).await,
            Err(WorkerError::EnvSetup { .. })
        ));
        c.setup = a.setup.clone();
        let (_, different) = prepare(root, &c).await?;
        assert_ne!(different, original);
        assert_eq!(
            fs::read_to_string(different.join("build-path")).await?,
            different.to_string_lossy()
        );
        drop(live);
        a.active_tokens = c.active_tokens.clone();
        assert_eq!(prepare(root, &a).await?.1, original);
        assert_eq!(prepare(root, &c).await?.1, different);
        c.active_tokens = vec!["third".into()];
        drop(prepare(root, &c).await?);
        assert!(!original.join("build-path").exists());
        assert!(different.join("build-path").exists());
        Ok(())
    }

    #[tokio::test]
    async fn failed_rebuild_is_retried_and_fingerprint_change_cleans_env() -> Result<(), WorkerError>
    {
        let temp = tempdir()?;
        let base = temp.path().join("envs/test");
        let dir = base.as_path();
        fs::create_dir_all(dir).await?;
        let mut env = environment();
        let lock = prepare(dir, &env).await?;
        env.generation += 1;
        env.run_token = Some("second".into());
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
        env.run_token = Some("third".into());
        drop(prepare(dir, &env).await?);
        assert_eq!(fs::read_to_string(dir.join("builds")).await?, "setup\n");
        Ok(())
    }
}
