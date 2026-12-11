use crate::job_files::external_dataset_root;
use futures::StreamExt;
use glob_async::glob;
use std::{
    collections::{HashSet, VecDeque},
    path::{Path, PathBuf},
};
use thiserror::Error;
use tokio::fs;
use tokio::select;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Error)]
pub enum DatasetError {
    #[error("dataset path outside allowed input directories: {0}")]
    Outside(PathBuf),
    #[error(transparent)]
    Glob(#[from] glob_async::PatternError),
    #[error(transparent)]
    GlobWalk(#[from] glob_async::GlobError),
    #[error("cannot canonicalize {}", path.display())]
    Canonicalize {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid result path for {0}")]
    InvalidResultPath(PathBuf),
    #[error("cancelled")]
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatasetItem {
    pub path: PathBuf,
    pub rel_path: String,
}

#[derive(Debug)]
pub enum Dataset {
    Glob {
        root: PathBuf,
        pending: VecDeque<DatasetItem>,
    },
}

impl Dataset {
    pub async fn from_patterns(
        root: &Path,
        patterns: impl IntoIterator<Item = impl AsRef<str>>,
        relative_results: bool,
        cancel: CancellationToken,
    ) -> Result<Self, DatasetError> {
        let mut seen = HashSet::new();
        let mut pending = VecDeque::new();

        for pattern in patterns {
            if cancel.is_cancelled() {
                return Err(DatasetError::Cancelled);
            }

            let pattern = pattern.as_ref();
            let full_pattern = root.join(pattern);
            let external = external_dataset_root();
            let input_root = if full_pattern.starts_with(root) {
                root
            } else {
                external
                    .as_deref()
                    .filter(|dir| full_pattern.starts_with(dir))
                    .ok_or_else(|| DatasetError::Outside(full_pattern.clone()))?
            };
            if full_pattern
                .components()
                .any(|c| c == std::path::Component::ParentDir)
            {
                return Err(DatasetError::Outside(full_pattern));
            }
            let base = collection_base(root, Path::new(pattern));
            let mut entries = glob(&full_pattern.to_string_lossy())?;
            loop {
                let entry = select! {
                    _ = cancel.cancelled() => return Err(DatasetError::Cancelled),
                    entry = entries.next() => entry,
                };
                let Some(entry) = entry else {
                    break;
                };
                let path = entry?;
                if !fs::metadata(&path)
                    .await
                    .map(|m| m.is_file())
                    .unwrap_or(false)
                {
                    continue;
                }

                let abs =
                    fs::canonicalize(&path)
                        .await
                        .map_err(|source| DatasetError::Canonicalize {
                            path: path.clone(),
                            source,
                        })?;

                if !abs.starts_with(input_root) {
                    return Err(DatasetError::Outside(abs));
                }
                if !seen.insert(abs.clone()) {
                    continue;
                }

                let result_key = if relative_results {
                    let rel = path
                        .strip_prefix(&base)
                        .map_err(|_| DatasetError::InvalidResultPath(path.clone()))?;
                    let stem = rel
                        .file_stem()
                        .ok_or_else(|| DatasetError::InvalidResultPath(path.clone()))?;
                    if !crate::job_files::relative(Path::new(stem)) {
                        return Err(DatasetError::InvalidResultPath(path));
                    }
                    let key = rel.with_file_name(stem);
                    if !crate::job_files::relative(&key) || key.to_str().is_none() {
                        return Err(DatasetError::InvalidResultPath(path));
                    }
                    key
                } else {
                    match abs.strip_prefix(root) {
                        // Keep the external and job-local namespaces disjoint.
                        Ok(rel) if rel.starts_with("absolute") || rel.starts_with("local") => {
                            Path::new("local").join(rel)
                        }
                        Ok(rel) => rel.to_owned(),
                        Err(_) => Path::new("absolute").join(abs.strip_prefix("/").unwrap()),
                    }
                };
                pending.push_back(DatasetItem {
                    path: abs,
                    rel_path: result_key.to_string_lossy().into_owned(),
                });
            }
        }

        Ok(Self::Glob {
            root: root.to_path_buf(),
            pending,
        })
    }

    pub fn poll_next(&mut self) -> Option<DatasetItem> {
        match self {
            Self::Glob { pending, .. } => pending.pop_front(),
        }
    }

    pub fn into_items(mut self) -> Vec<DatasetItem> {
        let mut items = Vec::new();
        while let Some(item) = self.poll_next() {
            items.push(item);
        }
        items
    }
}

fn collection_base(job: &Path, pattern: &Path) -> PathBuf {
    let mut prefix = PathBuf::new();
    for component in pattern.components() {
        if component
            .as_os_str()
            .to_string_lossy()
            .contains(['*', '?', '['])
        {
            return job.join(prefix);
        }
        prefix.push(component);
    }
    job.join(pattern.parent().unwrap_or(Path::new("")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;

    #[tokio::test]
    async fn result_keys_follow_first_matching_pattern() {
        let temp = cap_tempfile::tempdir(cap_std::ambient_authority()).unwrap();
        let root = std::fs::canonicalize(format!("/proc/self/fd/{}", temp.as_raw_fd())).unwrap();
        temp.create_dir_all("data/group").unwrap();
        temp.write("data/group/part.v2.off", b"mesh").unwrap();
        let absolute = root.join("data/group/part.v2.off");
        for (patterns, relative, key) in [
            (
                vec!["data/**/*.off", absolute.to_str().unwrap()],
                true,
                "group/part.v2",
            ),
            (
                vec![absolute.to_str().unwrap(), "data/**/*.off"],
                true,
                "part.v2",
            ),
            (vec!["data/*/part.??.[oO]ff"], true, "group/part.v2"),
            (vec!["data/**/*.off"], false, "data/group/part.v2.off"),
        ] {
            let items = Dataset::from_patterns(&root, patterns, relative, CancellationToken::new())
                .await
                .unwrap()
                .into_items();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].rel_path, key);
        }
    }
}
