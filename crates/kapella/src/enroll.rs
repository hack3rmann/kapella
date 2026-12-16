use crate::WorkerAction;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use std::{
    fs::{self, File, Permissions},
    io::{self, Write},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::Command,
};
use tempfile::NamedTempFile;

const CONFIG: &str = "/etc/kapella";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Key(#[from] russh::keys::ssh_key::Error),
    #[error("existing configuration conflicts with {0}")]
    Conflict(String),
    #[error("{0}")]
    Invalid(&'static str),
}

fn locked() -> Result<File, Error> {
    if !rustix::process::geteuid().is_root() {
        return Err(Error::Invalid("run as root"));
    }
    fs::create_dir_all(CONFIG)?;
    let dir = File::open(CONFIG)?;
    dir.lock()?;
    Ok(dir)
}

fn install(path: &Path, content: &[u8], mode: u32) -> Result<(), Error> {
    match fs::read(path) {
        Ok(existing) if existing == content => return Ok(()),
        Ok(_) => return Err(Error::Conflict(path.display().to_string())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let dir = path.parent().unwrap();
    let mut tmp = NamedTempFile::new_in(dir)?;
    tmp.write_all(content)?;
    tmp.as_file()
        .set_permissions(Permissions::from_mode(mode))?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(path).map_err(|e| e.error)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn identity(path: &Path) -> Result<PrivateKey, Error> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(PrivateKey::from_openssh(text)?),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
            install(path, key.to_openssh(Default::default())?.as_bytes(), 0o600)?;
            Ok(key)
        }
        Err(e) => Err(e.into()),
    }
}

fn public(path: &Path) -> Result<PublicKey, Error> {
    let mut key = PublicKey::from_openssh(&fs::read_to_string(path)?)?;
    if key.algorithm() != Algorithm::Ed25519 {
        return Err(Error::Invalid("expected an Ed25519 public key"));
    }
    key.set_comment("");
    Ok(key)
}

pub fn master() -> Result<(), Error> {
    let _lock = locked()?;
    let dir = Path::new(CONFIG);
    fs::create_dir_all(dir.join("workers"))?;
    writeln!(
        io::stdout().lock(),
        "{}",
        identity(&dir.join("host.key"))?.public_key().to_openssh()?
    )?;
    Ok(())
}

pub fn worker(action: WorkerAction) -> Result<(), Error> {
    let _lock = locked()?;
    let dir = Path::new(CONFIG);
    match action {
        WorkerAction::Init { master } => {
            install(
                &dir.join("musikant.env"),
                format!("KAPELLA_MASTER={master}\n").as_bytes(),
                0o600,
            )?;
            writeln!(
                io::stdout().lock(),
                "{}",
                identity(&dir.join("worker.key"))?
                    .public_key()
                    .to_openssh()?
            )?;
        }
        WorkerAction::Authorize { name, key } => {
            if name.is_empty()
                || name.len() > 64
                || !name.as_bytes()[0].is_ascii_alphanumeric()
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            {
                return Err(Error::Invalid("invalid worker name"));
            }
            let key = public(&key)?;
            let workers = dir.join("workers");
            let path = workers.join(format!("{name}.pub"));
            for entry in fs::read_dir(&workers)? {
                let other = entry?.path();
                if other.extension().is_some_and(|e| e == "pub")
                    && other != path
                    && public(&other)?.key_data() == key.key_data()
                {
                    return Err(Error::Conflict(other.display().to_string()));
                }
            }
            install(&path, format!("{}\n", key.to_openssh()?).as_bytes(), 0o644)?;
        }
        WorkerAction::Activate { host_key } => {
            File::open(dir.join("worker.key"))?;
            File::open(dir.join("musikant.env"))?;
            install(
                &dir.join("master.pub"),
                format!("{}\n", public(&host_key)?.to_openssh()?).as_bytes(),
                0o644,
            )?;
            if !Command::new("systemctl")
                .args(["enable", "--now", "musikant.service"])
                .status()?
                .success()
            {
                return Err(Error::Invalid(
                    "systemctl enable --now musikant.service failed",
                ));
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    #[test]
    fn repeat_init_preserves_private_key_and_permissions() -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("worker.key");
        let key = identity(&path)?;
        assert_eq!(identity(&path)?.public_key(), key.public_key());
        assert_eq!(fs::metadata(path)?.mode() & 0o777, 0o600);
        Ok(())
    }

    #[test]
    fn repeat_activation_cannot_replace_pinned_master() -> Result<(), Error> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("master.pub");
        let first = identity(&directory.path().join("first"))?
            .public_key()
            .to_openssh()?;
        let other = identity(&directory.path().join("other"))?
            .public_key()
            .to_openssh()?;
        install(&path, first.as_bytes(), 0o644)?;
        install(&path, first.as_bytes(), 0o644)?;
        assert!(matches!(
            install(&path, other.as_bytes(), 0o644),
            Err(Error::Conflict(_))
        ));
        assert_eq!(fs::read_to_string(path)?, first);
        Ok(())
    }
}
