use std::{path::Path, process::Command};

#[test]
fn explicit_init_then_status_preserves_identity_and_does_not_create_default_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let status = cli(dir.path(), &["status", path.to_str().unwrap()]);
    assert!(!status.status.success());
    assert!(!path.exists());
    let init = cli(
        dir.path(),
        &["init", path.to_str().unwrap(), "example-aelia"],
    );
    assert!(init.status.success(), "{init:?}");
    let status = cli(dir.path(), &["status", path.to_str().unwrap()]);
    assert!(status.status.success(), "{status:?}");
    assert_eq!(
        String::from_utf8(status.stdout).unwrap(),
        "entity=example-aelia\nstate_revision=0\nsequence=0\npending_jobs=0\n"
    );
    assert!(!dir.path().join("state").exists());
}

#[test]
fn config_file_is_explicit_and_unknown_fields_do_not_create_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let config = dir.path().join("bootstrap.toml");
    std::fs::write(
        &config,
        format!(
            "entity_id = \"from-config\"\nstate_dir = {:?}\nunexpected = \"bad\"\n",
            path
        ),
    )
    .unwrap();
    let rejected = cli(dir.path(), &["init", "--config", config.to_str().unwrap()]);
    assert!(!rejected.status.success());
    assert!(!path.exists());
    std::fs::write(
        &config,
        format!("entity_id = \"from-config\"\nstate_dir = {:?}\n", path),
    )
    .unwrap();
    let init = cli(
        dir.path(),
        &[
            "init",
            "--config",
            config.to_str().unwrap(),
            "--entity-id",
            "from-flag",
        ],
    );
    assert!(init.status.success(), "{init:?}");
    let status = cli(dir.path(), &["status", path.to_str().unwrap()]);
    assert!(
        String::from_utf8(status.stdout)
            .unwrap()
            .starts_with("entity=from-flag\n")
    );
}

fn cli(cwd: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(args)
        .current_dir(cwd)
        .output()
        .unwrap()
}
