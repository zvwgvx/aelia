use std::{path::Path, process::Command};

mod support;

#[test]
fn explicit_init_then_status_preserves_identity_and_does_not_create_default_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let status = cli(dir.path(), &["inspect", path.to_str().unwrap()]);
    assert!(!status.status.success());
    assert!(!path.exists());
    let init = cli(
        dir.path(),
        &["init", path.to_str().unwrap(), "example-aelia"],
    );
    assert!(init.status.success(), "{init:?}");
    let status = cli(dir.path(), &["inspect", path.to_str().unwrap()]);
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
    let status = cli(dir.path(), &["inspect", path.to_str().unwrap()]);
    assert!(
        String::from_utf8(status.stdout)
            .unwrap()
            .starts_with("entity=from-flag\n")
    );
}

#[test]
fn config_with_literal_secret_is_rejected_without_creating_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let config = dir.path().join("app.toml");
    std::fs::write(
        &config,
        format!(
            "entity_id = \"from-config\"\nstate_dir = {:?}\n\
             [engine.routes.\"agent.primary\"]\nenabled = true\nmodel = \"some-model\"\n\
             base_url = \"http://127.0.0.1:20128\"\napi_key_ref = \"sk-literal-secret-value\"\n",
            path
        ),
    )
    .unwrap();
    let rejected = cli(dir.path(), &["init", "--config", config.to_str().unwrap()]);
    assert!(!rejected.status.success(), "{rejected:?}");
    let stderr = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        stderr.contains("secret must be a reference"),
        "stderr must name the secret-ref rule: {stderr}"
    );
    assert!(!stderr.contains("sk-literal-secret-value"));
    assert!(!path.exists());
}

#[cfg(unix)]
#[test]
fn symlink_config_fails_closed_without_creating_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let real = dir.path().join("real.toml");
    std::fs::write(
        &real,
        format!("entity_id = \"from-config\"\nstate_dir = {:?}\n", path),
    )
    .unwrap();
    let link = dir.path().join("link.toml");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let rejected = cli(dir.path(), &["init", "--config", link.to_str().unwrap()]);
    assert!(!rejected.status.success(), "{rejected:?}");
    assert!(!path.exists());
}

#[test]
fn oversize_config_fails_closed_without_creating_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let config = dir.path().join("big.toml");
    std::fs::write(
        &config,
        format!(
            "entity_id = \"from-config\"\nstate_dir = {:?}\n#{}",
            path,
            "p".repeat(70_000)
        ),
    )
    .unwrap();
    let rejected = cli(dir.path(), &["init", "--config", config.to_str().unwrap()]);
    assert!(!rejected.status.success(), "{rejected:?}");
    assert!(!path.exists());
}

#[test]
fn root_dotenv_is_never_auto_loaded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    std::fs::write(
        dir.path().join(".env"),
        "AELIA_ENTITY_ID=from-dotenv\nAELIA_STATE_DIR=/nonexistent-dotenv-state\n",
    )
    .unwrap();
    let init = cli(dir.path(), &["init", "--state-dir", path.to_str().unwrap()]);
    assert!(init.status.success(), "{init:?}");
    let status = cli(dir.path(), &["inspect", path.to_str().unwrap()]);
    assert!(status.status.success(), "{status:?}");
    let text = String::from_utf8(status.stdout).unwrap();
    assert!(
        text.starts_with("entity=aelia\n"),
        "default entity must win over .env: {text}"
    );
    assert!(!Path::new("/nonexistent-dotenv-state").exists());
}

#[test]
fn declared_env_overrides_file_and_flag_overrides_env() {
    let dir = tempfile::tempdir().unwrap();
    let from_env_path = dir.path().join("from-env");
    let config = dir.path().join("app.toml");
    std::fs::write(
        &config,
        format!(
            "entity_id = \"file-entity\"\nstate_dir = {:?}\n",
            from_env_path
        ),
    )
    .unwrap();
    let init = cli_env(
        dir.path(),
        &["init", "--config", config.to_str().unwrap()],
        &[("AELIA_ENTITY_ID", "env-entity")],
    );
    assert!(init.status.success(), "{init:?}");
    let status = cli(dir.path(), &["inspect", from_env_path.to_str().unwrap()]);
    assert!(
        String::from_utf8(status.stdout)
            .unwrap()
            .starts_with("entity=env-entity\n")
    );

    let from_flag_path = dir.path().join("from-flag");
    std::fs::write(
        &config,
        format!(
            "entity_id = \"file-entity\"\nstate_dir = {:?}\n",
            from_flag_path
        ),
    )
    .unwrap();
    let init = cli_env(
        dir.path(),
        &[
            "init",
            "--config",
            config.to_str().unwrap(),
            "--entity-id",
            "flag-entity",
        ],
        &[("AELIA_ENTITY_ID", "env-entity")],
    );
    assert!(init.status.success(), "{init:?}");
    let status = cli(dir.path(), &["inspect", from_flag_path.to_str().unwrap()]);
    assert!(
        String::from_utf8(status.stdout)
            .unwrap()
            .starts_with("entity=flag-entity\n")
    );
}

#[test]
fn init_prints_redacted_config_without_secret_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let config = dir.path().join("app.toml");
    std::fs::write(
        &config,
        format!(
            "entity_id = \"from-config\"\nstate_dir = {:?}\n\
             [engine.routes.\"agent.primary\"]\nmodel = \"some-model\"\n\
             api_key_ref = \"env:AELIA_INFERENCE_API_KEY\"\n",
            path
        ),
    )
    .unwrap();
    let init = cli_env(
        dir.path(),
        &["init", "--config", config.to_str().unwrap()],
        &[("AELIA_INFERENCE_API_KEY", "test-secret-value-xyz")],
    );
    assert!(init.status.success(), "{init:?}");
    let stdout = String::from_utf8(init.stdout).unwrap();
    assert!(stdout.contains("agent.primary"), "stdout: {stdout}");
    assert!(stdout.contains("env:AELIA_INFERENCE_API_KEY"));
    assert!(
        !stdout.contains("test-secret-value-xyz"),
        "resolved secret must never be displayed: {stdout}"
    );
}

#[test]
fn configured_local_text_commits_a_distinct_canonical_source_on_each_launch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let config = dir.path().join("app.toml");
    std::fs::write(
        &config,
        format!("entity_id = \"from-config\"\nstate_dir = {:?}\n", path),
    )
    .unwrap();
    let service = support::TestService::start(&path, Some(&config));
    let run = |address| {
        service
            .command("local-text")
            .args(["sam", address, "hello"])
            .output()
            .unwrap()
    };
    let entity = aelia_domain::EntityId::new("from-config");
    let observed = run("someone-else");
    assert!(observed.status.success(), "{observed:?}");
    assert_eq!(observed.stdout, b"observe\n");
    let metric = || {
        let status = service.command("status").output().unwrap();
        assert!(status.status.success(), "{status:?}");
        serde_json::from_slice::<serde_json::Value>(&status.stdout).unwrap()
    };
    let first = metric();
    assert_eq!(first["last_decision"]["outcome"], "observe");
    let addressed = run("from-config");
    assert!(addressed.status.success(), "{addressed:?}");
    assert_eq!(addressed.stdout, b"respond\nHello.\n");
    let second = metric();
    let sequence =
        |metrics: &serde_json::Value| metrics["last_decision"]["event_sequence"].as_u64().unwrap();
    assert!(sequence(&second) > sequence(&first));
    service.stop();
    let store = aelia_infra::storage::SqliteStore::open(&path, &entity).unwrap();
    let record = store.last_participation().unwrap().unwrap();
    assert_eq!(record.sequence, sequence(&second));
    assert_eq!(
        record.decision.recipient,
        Some(aelia_domain::ActorId::new("sam"))
    );
    assert_eq!(
        record.decision.outcome,
        aelia_domain::DecisionOutcome::Respond
    );
}

#[test]
fn service_validates_provider_and_clients_never_boot_an_unverified_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let config = dir.path().join("app.toml");
    std::fs::write(
        &config,
        format!(
            "state_dir = {:?}\n[engine.routes.\"agent.primary\"]\nenabled = true\n\
             model = \"fixture\"\napi_key_ref = \"env:AELIA_INFERENCE_API_KEY\"\n",
            path
        ),
    )
    .unwrap();
    for command in ["local-text", "chat", "serve"] {
        let mut args = vec![command, "--config", config.to_str().unwrap()];
        if command == "local-text" {
            args.extend(["sam", "aelia", "hello"]);
        }
        let output = cli(dir.path(), &args);
        assert!(!output.status.success(), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        let expected = if command == "serve" {
            "agent.primary model must be nvidia/qwen/qwen4-35b-a3b"
        } else {
            "Cannot connect to AELIA Service"
        };
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{output:?}"
        );
        assert!(!path.exists());
    }
}

#[test]
fn explicit_owner_retention_and_correction_use_the_canonical_writer() {
    use aelia_infra::storage::SqliteStore;
    use std::{io::Write, process::Stdio};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let state = path.to_str().unwrap();
    let record = |args: &[&str], payload: &[u8]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(payload);
        child.wait_with_output().unwrap()
    };
    let consent = ["memory", "retain", "witness-1", "--index-eligible"];
    let admit = [consent.as_slice(), &[state, "field-observer"]].concat();
    let original = b"Tavi reported the gate open without verification.";
    let absent = record(&admit, original);
    assert!(!absent.status.success() && !path.exists());
    let entity = aelia_domain::EntityId::new("field-observer");
    let init = cli(dir.path(), &["init", state, entity.as_str()]);
    assert!(init.status.success(), "{init:?}");
    let wrong = record(
        &[consent.as_slice(), &[state, "other-entity"]].concat(),
        original,
    );
    assert!(!wrong.status.success() && wrong.stdout.is_empty());
    assert!(String::from_utf8_lossy(&wrong.stderr).contains("EntityMismatch"));
    let locked = SqliteStore::open(&path, &entity).unwrap();
    let head = locked.head().unwrap();
    let refused = record(&admit, original);
    assert!(!refused.status.success());
    assert_eq!(locked.head().unwrap(), head);
    drop(locked);
    for (args, text) in [
        (
            &["memory", "retain", "witness-1", state, entity.as_str()][..],
            &original[..],
        ),
        (
            &["memory", "retain", "witness-1", "--index-eligible", state][..],
            &original[..],
        ),
        (&admit[..], &b" \n"[..]),
        (&admit[..], &b"\xff"[..]),
        (&admit[..], &vec![b'x'; 64_001][..]),
    ] {
        let refused = record(args, text);
        assert!(!refused.status.success() && refused.stdout.is_empty());
        assert_eq!(SqliteStore::inspect_existing(&path).unwrap().1, head);
    }
    let first = record(&admit, original);
    assert!(first.status.success(), "{first:?}");
    assert_eq!(first.stdout, b"status=applied\nsequence=1\n");
    let duplicate = record(&admit, original);
    assert!(duplicate.status.success(), "{duplicate:?}");
    assert_eq!(duplicate.stdout, b"status=duplicate\nsequence=1\n");
    assert!(!record(&admit, b"a different report").status.success());

    let correction = [
        "memory",
        "correct",
        "retraction-1",
        "1",
        state,
        entity.as_str(),
    ];
    let replacement = b"Tavi retracted the report: the latch was not visible.";
    let corrected = record(&correction, replacement);
    assert!(corrected.status.success(), "{corrected:?}");
    let output = String::from_utf8(corrected.stdout).unwrap();
    let (status, sequence) = output.trim_end().split_once("\nsequence=").unwrap();
    assert_eq!(status, "status=applied");
    let sequence = sequence.parse::<u64>().unwrap();
    assert!(sequence > 1);
    let duplicate = record(&correction, replacement);
    assert!(duplicate.status.success(), "{duplicate:?}");
    assert_eq!(
        duplicate.stdout,
        format!("status=duplicate\nsequence={sequence}\n").as_bytes()
    );
    let store = SqliteStore::open(&path, &entity).unwrap();
    assert_eq!(store.head().unwrap().state_revision, head.state_revision);
    assert!(store.suppression_generation(1).unwrap() > 0);
    assert_eq!(store.read_retained(1).unwrap(), None);
    assert_eq!(
        store.read_retained(sequence).unwrap().as_deref(),
        std::str::from_utf8(replacement).ok()
    );
    assert_eq!(store.memory_diagnostics(0).unwrap().queued_retains, 1);
}

#[test]
fn explicit_owner_belief_review_tracks_correction_and_retraction() {
    use aelia_domain::{
        BeliefConfidence, BeliefReason, BeliefStatus, CanonicalCommand, EntityId, MemoryBinding,
        Retention,
    };
    use aelia_infra::storage::SqliteStore;
    use std::{io::Write, process::Stdio};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let state = path.to_str().unwrap();
    let run = |args: &[&str]| cli(dir.path(), args);
    let bind = ["memory", "bind", "juniper", state];
    let adopt = ["belief", "adopt", "reported-open", "1", state];
    assert!(!run(&bind).status.success());
    assert!(!run(&adopt).status.success());
    assert!(!path.exists());

    let entity = EntityId::new("aelia");
    let claim = "Tavi reported the latch open but did not independently verify it.";
    let mut store = SqliteStore::open(&path, &entity).unwrap();
    for (key, retention) in [
        ("report", Retention::IndexEligible),
        ("journal", Retention::Journal),
    ] {
        store
            .commit(&CanonicalCommand::Experience {
                key: key.into(),
                source: "local-operator-report".into(),
                text: claim.into(),
                retention,
            })
            .unwrap();
    }
    let before = store.head().unwrap();
    assert!(
        !run(&bind).status.success(),
        "binding bypassed the existing writer"
    );
    drop(store);
    assert!(
        !run(&adopt).status.success(),
        "adoption implicitly bound a bank"
    );
    let bound = run(&bind);
    assert!(bound.status.success(), "{bound:?}");
    assert!(run(&bind).status.success());
    assert!(!run(&["memory", "bind", "foreign", state]).status.success());
    assert!(
        !run(&["belief", "adopt", "journal", "2", state])
            .status
            .success()
    );
    assert!(
        !run(&["belief", "adopt", "absent", "3", state])
            .status
            .success()
    );
    assert_eq!(SqliteStore::inspect_existing(&path).unwrap().1, before);

    let approved = run(&adopt);
    assert!(approved.status.success(), "{approved:?}");
    assert_eq!(approved.stdout, b"status=adopted\nrevision=1\nsequence=3\n");
    assert!(!run(&adopt).status.success());
    let binding = MemoryBinding {
        bank: "juniper".into(),
        revision: 1,
        conversation: None,
    };
    let store = SqliteStore::open(&path, &entity).unwrap();
    let initial = store
        .belief_revision(&binding, "reported-open", 1)
        .unwrap()
        .unwrap();
    assert_eq!(initial.proposition.as_deref(), Some(claim));
    assert_eq!(initial.reason, BeliefReason::Reviewed);
    assert_eq!(initial.confidence, BeliefConfidence::Provisional);
    assert_eq!(initial.supporting.len(), 1);
    assert_eq!(initial.supporting[0].source_id, "aelia:1");
    assert_eq!(initial.supporting[0].source_revision, 1);
    assert_eq!(initial.supporting[0].deletion_generation, 0);
    assert_eq!(initial.supporting[0].scope, "juniper");
    assert_eq!(store.head().unwrap().state_revision, 1);
    assert_eq!(store.memory_diagnostics(0).unwrap().current_projections, 0);
    drop(store);

    let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["memory", "correct", "retraction", "1", state])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"Tavi retracted the report; the latch was not visible.")
        .unwrap();
    assert!(child.wait_with_output().unwrap().status.success());
    assert!(
        !run(&["belief", "adopt", "obsolete", "1", state])
            .status
            .success()
    );
    assert!(
        !run(&["belief", "retract", "reported-open", "2", state])
            .status
            .success()
    );
    let retracted = run(&["belief", "retract", "reported-open", "1", state]);
    assert!(retracted.status.success(), "{retracted:?}");
    assert_eq!(
        retracted.stdout,
        b"status=retracted\nrevision=2\nsequence=6\n"
    );
    let store = SqliteStore::open(&path, &entity).unwrap();
    assert_eq!(store.head().unwrap().state_revision, 3);
    assert!(
        store
            .adopted_belief(&binding, "reported-open")
            .unwrap()
            .is_none()
    );
    let old = store
        .belief_revision(&binding, "reported-open", 1)
        .unwrap()
        .unwrap();
    assert!(old.redacted && old.proposition.is_none());
    let latest = store
        .belief_revision(&binding, "reported-open", 2)
        .unwrap()
        .unwrap();
    assert_eq!(latest.status, BeliefStatus::Retracted);
    assert_eq!(latest.supporting, initial.supporting);
    assert_eq!(store.memory_diagnostics(0).unwrap().queued_retains, 1);
}

#[test]
fn owner_memory_transfer_preserves_review_history_and_reconciles_old_packages() {
    use aelia_domain::{BeliefStatus, EntityId};
    use aelia_infra::storage::{ExportPackage, SqliteStore};
    use std::{io::Write, process::Stdio};

    let dir = tempfile::tempdir().unwrap();
    let authority_path = dir.path().join("authority");
    let target_path = dir.path().join("target");
    let authority = authority_path.to_str().unwrap();
    let target = target_path.to_str().unwrap();
    let run = |args: &[&str]| cli(dir.path(), args);
    let send = |args: &[&str], bytes: &[u8]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(bytes).unwrap();
        child.wait_with_output().unwrap()
    };
    for path in [authority, target] {
        let init = run(&["init", path]);
        assert!(init.status.success(), "{init:?}");
        let bind = run(&["memory", "bind", "harbor", path]);
        assert!(bind.status.success(), "{bind:?}");
    }
    let old = b"Inez reported the crate seal intact without independent verification.";
    let retained = send(
        &["memory", "retain", "seal", "--index-eligible", authority],
        old,
    );
    assert!(retained.status.success(), "{retained:?}");
    let adopted = run(&["belief", "adopt", "seal-report", "1", authority]);
    assert!(adopted.status.success(), "{adopted:?}");
    let export = ["memory", "export", "--retained-local", authority];
    let import = ["memory", "import", "--ledger-from", authority, target];
    let unauthorized = run(&["memory", "export", authority]);
    assert!(!unauthorized.status.success() && unauthorized.stdout.is_empty());
    let package = run(&export);
    assert!(package.status.success(), "{package:?}");
    let json: serde_json::Value = serde_json::from_slice(&package.stdout).unwrap();
    assert_eq!(json["version"], 2);
    assert_eq!(json["history"].as_array().unwrap().len(), 1);
    let absent = dir.path().join("absent");
    let missing = send(
        &[
            "memory",
            "import",
            "--ledger-from",
            authority,
            absent.to_str().unwrap(),
        ],
        &package.stdout,
    );
    assert!(!missing.status.success() && !absent.exists());
    let mut oversized = package.stdout.clone();
    oversized.resize(ExportPackage::MAX_ENCODED_BYTES + 1, b' ');
    let refused = send(&import, &oversized);
    assert!(!refused.status.success() && refused.stdout.is_empty());
    let entity = EntityId::new("aelia");
    let locked = SqliteStore::open(&authority_path, &entity).unwrap();
    assert!(!run(&export).status.success());
    assert!(!send(&import, &package.stdout).status.success());
    drop(locked);
    let imported = send(&import, &package.stdout);
    assert!(imported.status.success(), "{imported:?}");
    assert_eq!(
        imported.stdout,
        b"experiences=1\nbeliefs=1\nsuppressed=0\nduplicates=0\n"
    );
    let duplicate = send(&import, &package.stdout);
    assert!(duplicate.status.success(), "{duplicate:?}");
    assert_eq!(
        duplicate.stdout,
        b"experiences=0\nbeliefs=0\nsuppressed=0\nduplicates=2\n"
    );

    let corrected = send(
        &["memory", "correct", "seal-correction", "1", authority],
        b"Inez withdrew the seal report because the crate was covered.",
    );
    assert!(corrected.status.success(), "{corrected:?}");
    let retracted = run(&["belief", "retract", "seal-report", "1", authority]);
    assert!(retracted.status.success(), "{retracted:?}");
    let stale = send(&import, &package.stdout);
    assert!(
        !stale.status.success(),
        "stale history was accepted: {stale:?}"
    );
    let store = SqliteStore::open(&target_path, &entity).unwrap();
    let binding = store.local_memory_binding().unwrap().unwrap();
    assert!(
        store
            .adopted_belief(&binding, "seal-report")
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .belief_revision(&binding, "seal-report", 1)
            .unwrap()
            .unwrap()
            .redacted
    );
    drop(store);
    let current = run(&export);
    assert!(current.status.success(), "{current:?}");
    let transfer = send(&import, &current.stdout);
    assert!(transfer.status.success(), "{transfer:?}");
    let store = SqliteStore::open(&target_path, &entity).unwrap();
    let restored = store
        .belief_revision(&binding, "seal-report", 2)
        .unwrap()
        .unwrap();
    assert_eq!(restored.status, BeliefStatus::Retracted);
    assert_eq!(store.identity_projection().unwrap().revision, 1);
    assert_eq!(store.memory_diagnostics(0).unwrap().current_projections, 0);
}

#[test]
fn owner_reflection_requires_an_existing_state_and_an_enabled_route() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let state = path.to_str().unwrap();
    let reflect = ["memory", "reflect", state];
    let missing = cli(dir.path(), &reflect);
    assert!(!missing.status.success() && !path.exists());
    assert!(cli(dir.path(), &["init", state]).status.success());
    let before = aelia_infra::storage::SqliteStore::inspect_existing(&path)
        .unwrap()
        .1;
    let disabled = cli(dir.path(), &reflect);
    assert!(!disabled.status.success() && disabled.stdout.is_empty());
    assert!(String::from_utf8_lossy(&disabled.stderr).contains("memory.reflect route is disabled"));
    assert_eq!(
        aelia_infra::storage::SqliteStore::inspect_existing(&path)
            .unwrap()
            .1,
        before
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

fn cli_env(cwd: &Path, args: &[&str], env: &[(&str, &str)]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_aelia"));
    command.env_clear().args(args).current_dir(cwd);
    for (key, value) in env {
        command.env(key, value);
    }
    command.output().unwrap()
}
