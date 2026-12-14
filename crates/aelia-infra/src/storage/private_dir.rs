use aelia_domain::CommitError;
use std::{fs, io::ErrorKind, path::Path};

pub(super) fn ensure(path: &Path, allow_existing: bool) -> Result<(), CommitError> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => verify(path),
        Err(error) if error.kind() == ErrorKind::AlreadyExists && allow_existing => verify(path),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Err(CommitError::InvalidInput),
        Err(_) => Err(CommitError::Unavailable),
    }
}

pub(super) fn verify(path: &Path) -> Result<(), CommitError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| CommitError::Unavailable)?;
    if !metadata.is_dir() {
        return Err(CommitError::WrongDatabase);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(CommitError::InsecureDirectory);
        }
    }
    Ok(())
}
