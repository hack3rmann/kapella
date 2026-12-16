use crate::job_files::{invalid, job_dir as confined_dir, open_file, relative};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use thiserror::Error;
use tokio::fs;
use tokio::io::AsyncReadExt;

#[derive(Debug, Error)]
pub enum ManifestError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("invalid job manifest {}", path.display())]
    Toml {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("cannot resolve job directory {}", path.display())]
    Resolve {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("job path must be a directory containing Kapella.toml: {}", path.display())]
    NotADirectory { path: PathBuf },
    #[error("Kapella.toml not found in {}", path.display())]
    MissingManifest { path: PathBuf },
    #[error("failed to read env watch file {}", path.display())]
    ReadWatch {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Clone, Debug, Deserialize)]
pub struct KapellaManifest {
    pub id: String,
    pub env: EnvSection,
    pub job: JobSection,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvSection {
    pub id: String,
    pub setup: String,
    pub rerun_if: Option<String>,
    #[serde(default)]
    pub watch: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct JobSection {
    pub command: String,
    pub dataset: Vec<String>,
    #[serde(default)]
    pub outputs: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct LoadedManifest {
    pub manifest: KapellaManifest,
    pub toml_dir: PathBuf,
    pub toml_path: PathBuf,
    pub env_fingerprint: String,
    pub results_root: PathBuf,
}

impl LoadedManifest {
    /// Load a job from a directory that contains `Kapella.toml`.
    pub async fn load(job_dir: &Path) -> Result<Self, ManifestError> {
        let meta = fs::metadata(job_dir)
            .await
            .map_err(|source| ManifestError::Resolve {
                path: job_dir.to_path_buf(),
                source,
            })?;
        if !meta.is_dir() {
            return Err(ManifestError::NotADirectory {
                path: job_dir.to_path_buf(),
            });
        }

        let toml_dir =
            fs::canonicalize(job_dir)
                .await
                .map_err(|source| ManifestError::Resolve {
                    path: job_dir.to_path_buf(),
                    source,
                })?;
        let toml_path = toml_dir.join("Kapella.toml");
        if !fs::try_exists(&toml_path).await? {
            return Err(ManifestError::MissingManifest {
                path: toml_dir.clone(),
            });
        }

        let dir = confined_dir(&toml_dir)?;
        let mut raw = String::new();
        fs::File::from_std(open_file(&dir, Path::new("Kapella.toml"))?)
            .read_to_string(&mut raw)
            .await?;
        let manifest: KapellaManifest =
            toml::from_str(&raw).map_err(|source| ManifestError::Toml {
                path: toml_path.clone(),
                source,
            })?;

        if !relative(Path::new(&manifest.env.id))
            || Path::new(&manifest.env.id).components().count() != 1
            || manifest.job.outputs.iter().any(|p| !relative(Path::new(p)))
        {
            return Err(invalid("invalid environment id or output path").into());
        }
        let env_fingerprint =
            compute_env_fingerprint(&toml_dir, &manifest.env.setup, &manifest.env.watch).await?;

        let results_root = toml_dir.join("results");

        Ok(Self {
            manifest,
            toml_dir,
            toml_path,
            env_fingerprint,
            results_root,
        })
    }
}

fn resolve_job_path(toml_dir: &Path, relative_or_absolute: &str) -> PathBuf {
    let path = Path::new(relative_or_absolute);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        toml_dir.join(path)
    }
}

async fn compute_env_fingerprint(
    toml_dir: &Path,
    setup_script: &str,
    watch: &[String],
) -> Result<String, ManifestError> {
    let mut hasher = Sha256::new();
    hasher.update(b"kapella-inline-setup-v1\0");
    hasher.update((setup_script.len() as u64).to_be_bytes());
    hasher.update(setup_script.as_bytes());

    let mut watched: Vec<&str> = watch.iter().map(String::as_str).collect();
    watched.sort_unstable();

    for entry in watched {
        let path = resolve_job_path(toml_dir, entry);
        let dir = confined_dir(toml_dir)?;
        let file = open_file(
            &dir,
            path.strip_prefix(toml_dir)
                .map_err(|_| invalid("watch outside job"))?,
        )
        .map_err(|source| ManifestError::ReadWatch {
            path: path.clone(),
            source,
        })?;
        hasher.update(entry.as_bytes());
        hasher.update([0u8]);
        let mut file = fs::File::from_std(file);
        let mut buf = [0; 65536];
        loop {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
    }

    Ok(format!("{:x}", hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn inline_setup_and_watched_contents_determine_fingerprint() -> Result<(), ManifestError>
    {
        let root = tempfile::tempdir()?;
        let file = root.path().join("Kapella.toml");
        let watched = root.path().join("version");
        let manifest = r#"id = "test"
[env]
id = "test"
setup = '''
set -eu
mkdir bin
'''
watch = ["version"]
[job]
command = "true"
dataset = []
"#;
        fs::write(&watched, "first").await?;
        fs::write(&file, manifest).await?;
        let first = LoadedManifest::load(root.path()).await?;
        assert_eq!(first.manifest.env.setup, "set -eu\nmkdir bin\n");
        fs::write(&file, manifest.replace("mkdir bin", "mkdir lib")).await?;
        let second = LoadedManifest::load(root.path()).await?;
        assert_ne!(first.env_fingerprint, second.env_fingerprint);
        fs::write(&watched, "second").await?;
        let third = LoadedManifest::load(root.path()).await?;
        assert_ne!(second.env_fingerprint, third.env_fingerprint);
        fs::write(&file, manifest.replace("[env]", "[env]\nvariables = {}")).await?;
        assert!(matches!(
            LoadedManifest::load(root.path()).await,
            Err(ManifestError::Toml { .. })
        ));
        Ok(())
    }
}
