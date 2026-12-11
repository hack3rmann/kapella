//! Reopen submitted paths relative to a confined directory at the point of use.
use cap_std::{ambient_authority, fs::Dir};
use std::{
    io,
    path::{Component, Path, PathBuf},
};

pub fn job_dir(path: &Path) -> io::Result<Dir> {
    match std::env::var_os("KAPELLA_JOB_ROOT") {
        Some(root) => {
            let root = std::fs::canonicalize(root)?;
            let sub = path
                .strip_prefix(&root)
                .map_err(|_| invalid("job outside job root"))?;
            Dir::open_ambient_dir(root, ambient_authority())?.open_dir(
                if sub.as_os_str().is_empty() {
                    Path::new(".")
                } else {
                    sub
                },
            )
        }
        None => Dir::open_ambient_dir(path, ambient_authority()),
    }
}

pub fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

pub fn relative(path: &Path) -> bool {
    !path.as_os_str().is_empty() && path.components().all(|c| matches!(c, Component::Normal(_)))
}

pub fn open_file(dir: &Dir, path: &Path) -> io::Result<std::fs::File> {
    let file = dir.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid("expected regular job file"));
    }
    Ok(file.into_std())
}

/// The service limits external inputs independently of submitted job directories.
pub fn external_dataset_root() -> Option<PathBuf> {
    match std::env::var_os("KAPELLA_DATASET_ROOT") {
        Some(root) => Some(PathBuf::from(root)).filter(|p| p.is_absolute()),
        None if std::env::var_os("KAPELLA_JOB_ROOT").is_none() => Some(PathBuf::from("/")),
        None => None,
    }
}

pub fn open_dataset_file(job: &Path, source: &Path) -> io::Result<std::fs::File> {
    if let Ok(rel) = source.strip_prefix(job) {
        return open_file(&job_dir(job)?, rel);
    }
    let root = external_dataset_root().ok_or_else(|| invalid("external dataset root required"))?;
    let rel = source
        .strip_prefix(&root)
        .map_err(|_| invalid("input outside dataset root"))?;
    open_file(
        &Dir::open_ambient_dir(root.as_path(), ambient_authority())?,
        rel,
    )
}
