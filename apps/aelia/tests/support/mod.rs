// Shared by several test binaries; dead in those that do not need a
// temp DB, which is fine for a support helper.
#[allow(dead_code)]
pub fn private_temp() -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir().unwrap()
}
