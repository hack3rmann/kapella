use crate::job_files::{invalid, job_dir, open_dataset_file, relative};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use std::{
    fs::{self, File},
    io,
    path::Path,
};
use tar::{Archive, Builder};

pub fn pack_file_to_tar_gz(root: &Path, source: &Path, archive_path: &Path) -> io::Result<u64> {
    if let Some(parent) = archive_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let file = File::create(archive_path)?;
    let encoder = GzEncoder::new(file, Compression::default());
    let mut builder = Builder::new(encoder);

    let name = source
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "source has no file name"))?;

    builder.append_file(name, &mut open_dataset_file(root, source)?)?;
    let encoder = builder.into_inner()?;
    encoder.finish()?;

    Ok(fs::metadata(archive_path)?.len())
}

fn results_directory(job: &Path) -> io::Result<cap_std::fs::Dir> {
    mkdirs(&job_dir(job)?, Path::new("results"))
}

pub fn check_results(job: &Path) -> io::Result<()> {
    cap_tempfile::tempdir_in(&results_directory(job)?)?.close()
}

pub fn unpack_tar_gz(
    archive_path: &Path,
    job: &Path,
    item_key: &Path,
    outputs: &[String],
) -> io::Result<()> {
    use cap_std::fs::OpenOptions;
    use std::collections::HashSet;
    if !relative(item_key) {
        return Err(invalid("invalid result item path"));
    }
    let dest = mkdirs(&results_directory(job)?, item_key)?;
    let staged = cap_tempfile::tempdir_in(&dest)?;
    let mut expected: HashSet<_> = outputs.iter().map(Path::new).collect();
    let mut archive = Archive::new(GzDecoder::new(File::open(archive_path)?));
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        if !relative(&path)
            || !entry.header().entry_type().is_file()
            || !expected.remove(path.as_path())
        {
            return Err(invalid("unexpected result archive entry"));
        }
        let parent = mkdirs(&staged, path.parent().unwrap())?;
        let name = path.file_name().unwrap();
        let mut file = parent.open_with(name, OpenOptions::new().write(true).create_new(true))?;
        io::copy(&mut entry, &mut file)?;
    }
    if !expected.is_empty() {
        return Err(invalid("missing declared output"));
    }
    for output in outputs {
        let path = Path::new(output);
        let parent = mkdirs(&dest, path.parent().unwrap())?;
        let name = path.file_name().unwrap();
        match parent.symlink_metadata(name) {
            Ok(m) if !m.is_file() => return Err(invalid("expected regular result destination")),
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => (),
        }
        staged.rename(path, &parent, name)?;
    }
    Ok(())
}

fn mkdirs(root: &cap_std::fs::Dir, path: &Path) -> io::Result<cap_std::fs::Dir> {
    use cap_fs_ext::DirExt;
    let mut dir = root.try_clone()?;
    for component in path.components() {
        let std::path::Component::Normal(name) = component else {
            return Err(invalid("invalid directory"));
        };
        match dir.create_dir(name) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
            _ => (),
        }
        dir = dir.open_dir_nofollow(name)?;
    }
    Ok(dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    // A valid entry followed by an undeclared file must leave the previous result intact.
    #[test]
    fn rejects_extra_entries_before_publishing() -> io::Result<()> {
        let tmp = cap_tempfile::tempdir(cap_std::ambient_authority())?;
        let root =
            Path::new("/proc/self/fd").join(std::os::fd::AsRawFd::as_raw_fd(&*tmp).to_string());
        let archive = root.join("output.tar.gz");
        let mut builder =
            Builder::new(GzEncoder::new(File::create(&archive)?, Compression::fast()));
        for name in ["expected", "extra"] {
            let mut header = tar::Header::new_gnu();
            header.set_size(1);
            header.set_cksum();
            builder.append_data(&mut header, name, &b"x"[..])?;
        }
        builder.into_inner()?.finish()?;
        tmp.create_dir_all("results/item")?;
        tmp.write("results/item/expected", b"original")?;
        assert!(unpack_tar_gz(&archive, &root, Path::new("item"), &["expected".into()]).is_err());
        assert_eq!(tmp.read("results/item/expected")?, b"original");
        symlink(root.join("results/item"), root.join("results/link"))?;
        assert!(
            unpack_tar_gz(
                &archive,
                &root,
                Path::new("link"),
                &["expected".into(), "extra".into()]
            )
            .is_err()
        );
        Ok(())
    }
}
