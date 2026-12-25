//! Task 6 ContractPass: typed layered config (defaults -> file -> declared
//! env -> flags) for every §10 inference route. Hermetic: no network, no
//! process env mutation beyond the injected source the loader reads.

use aelia::settings::read_config_file;
use aelia_domain::{AppConfig, ConfigError, Locality, Modality, RouteId, SecretRef};
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Minimal `key = value` writer for a config file fixture.
fn write_config(path: &std::path::Path, body: &str) {
    std::fs::write(path, body).unwrap();
}

fn layered(
    file: Option<&str>,
    env: &[(&str, &str)],
    flags: &[(&str, &str)],
) -> Result<AppConfig, ConfigError> {
    let env: BTreeMap<String, String> = env
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let flags: BTreeMap<String, String> = flags
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    AppConfig::load_layered(
        PathBuf::from("/tmp/aelia-state"),
        "aelia",
        file,
        &env,
        &flags,
    )
}

#[test]
fn storage_watermarks_layer_and_reject_inverted_thresholds() {
    let config = layered(
        Some("[storage]\nrecords_high = 300\nrecords_low = 100\n"),
        &[
            ("AELIA_STORAGE_RECORDS_HIGH", "400"),
            ("AELIA_STORAGE_RECORDS_LOW", "200"),
        ],
        &[("storage.records_high", "250")],
    )
    .unwrap();
    assert_eq!(
        (config.storage.records_low, config.storage.records_high),
        (200, 250)
    );
    for pair in [
        [
            ("storage.records_high", "10"),
            ("storage.records_low", "10"),
        ],
        [("storage.bytes_high", "5"), ("storage.bytes_low", "10")],
        [
            ("storage.free_bytes_min", "10"),
            ("storage.free_bytes_resume", "5"),
        ],
    ] {
        assert!(matches!(
            layered(None, &[], &pair),
            Err(ConfigError::InvalidLimit(_))
        ));
    }
    assert!(matches!(
        layered(Some("[storage]\nunknown = 5"), &[], &[]),
        Err(ConfigError::UnknownKey(_))
    ));
}

const ROUTE_FILE: &str = r#"
[engine.routes."agent.primary"]
enabled = true
provider = "dsharness"
model = "some-model"
model_version = "1.2.3"
base_url = "http://127.0.0.1:20128"
context_tokens = 64000
modalities = ["text"]
streaming = true
structured_output = false
locality = "local"
concurrency = 2
deadline_ms = 30000
quota_tokens_per_minute = 100000
fallback_route = "memory.extract"
api_key_ref = "env:AELIA_INFERENCE_API_KEY"
"#;

#[test]
fn file_route_fields_populate_typed_route() {
    let config = layered(Some(ROUTE_FILE), &[], &[]).unwrap();
    let route = config.engine.routes.get(&RouteId::AgentPrimary).unwrap();
    assert!(route.is_enabled());
    assert_eq!(route.model.as_deref(), Some("some-model"));
    assert_eq!(route.model_version.as_deref(), Some("1.2.3"));
    assert_eq!(route.provider.as_deref(), Some("dsharness"));
    assert_eq!(route.context_tokens, Some(64_000));
    assert_eq!(route.modalities, vec![Modality::Text]);
    assert!(route.streaming);
    assert!(!route.structured_output);
    assert_eq!(route.locality, Locality::Local);
    assert_eq!(route.concurrency, 2);
    assert_eq!(route.deadline_ms, 30_000);
    assert_eq!(route.quota_tokens_per_minute, Some(100_000));
    assert_eq!(route.fallback_route, Some(RouteId::MemoryExtract));
    assert_eq!(
        route.secret_ref,
        SecretRef::Env("AELIA_INFERENCE_API_KEY".to_owned())
    );
    // An unrelated route section stays disabled with no secret.
    let other = config.engine.routes.get(&RouteId::Reranker).unwrap();
    assert!(!other.is_enabled());
    assert_eq!(other.secret_ref, SecretRef::Unavailable);
}

#[test]
fn unknown_top_level_key_is_rejected() {
    let err = layered(Some("bogus_key = true\n"), &[], &[]).unwrap_err();
    assert!(
        matches!(err, ConfigError::UnknownKey(ref path) if path.contains("bogus_key")),
        "{err:?}"
    );
}

#[test]
fn unknown_section_and_route_keys_are_rejected() {
    let err = layered(Some("[bogus]\nx = 1\n"), &[], &[]).unwrap_err();
    assert!(
        matches!(err, ConfigError::UnknownKey(ref p) if p.contains("bogus")),
        "{err:?}"
    );
    let err = layered(
        Some("[engine.routes.\"agent.primary\"]\nbogus_field = 1\n"),
        &[],
        &[],
    )
    .unwrap_err();
    assert!(
        matches!(err, ConfigError::UnknownKey(ref p) if p.contains("bogus_field")),
        "{err:?}"
    );
}

#[test]
fn unknown_route_id_is_rejected() {
    let err = layered(
        Some("[engine.routes.\"no.such.route\"]\nmodel = \"m\"\n"),
        &[],
        &[],
    )
    .unwrap_err();
    assert!(
        matches!(err, ConfigError::UnknownRoute(ref p) if p.contains("no.such.route")),
        "{err:?}"
    );
}

#[test]
fn literal_api_key_in_file_is_secret_must_be_ref() {
    let err = layered(
        Some(
            "[engine.routes.\"agent.primary\"]\nmodel = \"m\"\napi_key_ref = \"sk-literal-123\"\n",
        ),
        &[],
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::SecretMustBeRef), "{err:?}");
    // The rejection must not echo the literal value.
    assert!(!err.to_string().contains("sk-literal-123"));
}

#[test]
fn literal_api_key_from_env_override_is_secret_must_be_ref() {
    let err = layered(
        Some(ROUTE_FILE),
        &[("AELIA_ENGINE_AGENT_PRIMARY_API_KEY_REF", "raw-literal")],
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::SecretMustBeRef), "{err:?}");
}

#[test]
fn declared_env_overrides_file_and_flags_override_env() {
    let config = layered(
        Some(ROUTE_FILE),
        &[
            ("AELIA_ENGINE_AGENT_PRIMARY_MODEL", "env-model"),
            ("AELIA_ENGINE_AGENT_PRIMARY_CONCURRENCY", "7"),
        ],
        &[("engine.agent.primary.model", "flag-model")],
    )
    .unwrap();
    let route = config.engine.routes.get(&RouteId::AgentPrimary).unwrap();
    assert_eq!(route.concurrency, 7, "env must override file");
    assert_eq!(
        route.model.as_deref(),
        Some("flag-model"),
        "flag must override env"
    );
}

#[test]
fn declared_core_env_overrides_file_core_values() {
    let file = "entity_id = \"file-entity\"\n";
    let config = layered(
        Some(file),
        &[
            ("AELIA_ENTITY_ID", "env-entity"),
            ("AELIA_STATE_DIR", "/tmp/from-env"),
        ],
        &[("core.entity_id", "flag-entity")],
    )
    .unwrap();
    assert_eq!(config.core.entity_id.as_str(), "flag-entity");
    assert_eq!(config.core.state_dir, PathBuf::from("/tmp/from-env"));
}

#[test]
fn invalid_limits_are_rejected() {
    for body in [
        "[engine.routes.\"agent.primary\"]\nconcurrency = 0\n",
        "[engine.routes.\"agent.primary\"]\ndeadline_ms = 0\n",
        "[engine.routes.\"agent.primary\"]\ncontext_tokens = 0\n",
        "[engine.routes.\"agent.primary\"]\nmax_output_tokens = 0\n",
        "[engine.routes.\"agent.primary\"]\nquota_tokens_per_minute = 0\n",
        "[engine.routes.\"agent.primary\"]\ncontext_tokens = 1000\nmax_output_tokens = 2000\n",
    ] {
        let err = layered(Some(body), &[], &[]).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidLimit(_)),
            "body {body:?} -> {err:?}"
        );
    }
}

#[test]
fn enabled_route_without_secret_ref_is_not_enabled() {
    // Enabled in file but no api_key_ref anywhere: provider stays off and
    // the redacted display must say so rather than claim a live route.
    let config = layered(
        Some("[engine.routes.\"agent.primary\"]\nenabled = true\nmodel = \"m\"\n"),
        &[],
        &[],
    )
    .unwrap();
    let route = config.engine.routes.get(&RouteId::AgentPrimary).unwrap();
    assert!(!route.is_enabled());
    assert_eq!(route.secret_ref, SecretRef::Unavailable);
    let shown = config.redacted_display();
    assert!(shown.contains("agent.primary"), "{shown}");
    assert!(shown.contains("unavailable"), "{shown}");
}

#[test]
fn enabled_route_with_only_remote_locality_is_invalid_by_default() {
    // No silent cloud fallback: locality=remote must be declared explicitly
    // (allow_remote_egress), otherwise the config is rejected up front.
    let err = layered(
        Some(
            "[engine.routes.\"agent.primary\"]\nmodel = \"m\"\nlocality = \"remote\"\napi_key_ref = \"env:K\"\n",
        ),
        &[],
        &[],
    )
    .unwrap_err();
    assert!(
        matches!(err, ConfigError::RemoteEgressNotAllowed(_)),
        "{err:?}"
    );
    // Same route is accepted once egress is declared.
    let config = layered(
        Some(
            "[core]\nallow_remote_egress = true\n[engine.routes.\"agent.primary\"]\nenabled = true\nmodel = \"m\"\nlocality = \"remote\"\napi_key_ref = \"env:K\"\n",
        ),
        &[],
        &[],
    )
    .unwrap();
    assert!(
        config
            .engine
            .routes
            .get(&RouteId::AgentPrimary)
            .unwrap()
            .is_enabled()
    );
}

#[test]
fn redacted_display_never_contains_literal_secret_material() {
    let config = layered(
        Some(ROUTE_FILE),
        &[(
            "AELIA_INFERENCE_API_KEY",
            "resolved-secret-should-not-appear",
        )],
        &[],
    )
    .unwrap();
    let shown = config.redacted_display();
    assert!(
        !shown.contains("resolved-secret-should-not-appear"),
        "{shown}"
    );
    assert!(shown.contains("env:AELIA_INFERENCE_API_KEY"), "{shown}");
    for section in [
        "[core]",
        "[engine]",
        "[identity]",
        "[participation]",
        "[cognition]",
        "[memory]",
        "[actions]",
        "[embodiment]",
    ] {
        assert!(shown.contains(section), "missing {section} in:\n{shown}");
    }
}

#[test]
fn defaults_are_disabled_and_safe_without_any_file() {
    let config = layered(None, &[], &[]).unwrap();
    assert_eq!(config.core.entity_id.as_str(), "aelia");
    assert!(!config.core.allow_remote_egress);
    for route in config.engine.routes.values() {
        assert!(!route.is_enabled());
        assert_eq!(route.locality, Locality::Local);
    }
    assert!(config.memory.hindsight_bank_id().is_none());
}

#[test]
fn hindsight_route_uses_secret_ref_only() {
    let config = layered(
        Some(
            "[memory.hindsight]\nenabled = true\nbase_url = \"http://127.0.0.1:8888\"\nbank_id = \"local-aelia\"\napi_key_ref = \"env:HINDSIGHT_API_KEY\"\n",
        ),
        &[],
        &[],
    )
    .unwrap();
    assert!(config.memory.hindsight.enabled);
    assert_eq!(
        config.memory.hindsight.secret_ref,
        SecretRef::Env("HINDSIGHT_API_KEY".to_owned())
    );
    assert_eq!(config.memory.hindsight_bank_id(), Some("local-aelia"));
}

#[test]
fn hindsight_scoped_banks_are_explicit_distinct_and_bounded() {
    let config = layered(
        Some("[memory.hindsight]\nscoped_banks=['group-bank','dm-bank']"),
        &[],
        &[],
    )
    .unwrap();
    assert!(config.memory.hindsight.bank_id.is_none());
    assert_eq!(
        config.memory.hindsight.scoped_banks,
        ["group-bank", "dm-bank"]
    );
    for selection in [
        "scoped_banks=['dm-bank','dm-bank']".into(),
        "bank_id='dm-bank'\nscoped_banks=['dm-bank']".into(),
        "scoped_banks=['../other']".into(),
        "enabled=true\nscoped_banks=['dm-bank']".into(),
        format!(
            "scoped_banks=[{}]",
            (0..65)
                .map(|i| format!("'bank-{i}'"))
                .collect::<Vec<_>>()
                .join(",")
        ),
    ] {
        assert!(
            layered(Some(&format!("[memory.hindsight]\n{selection}")), &[], &[]).is_err(),
            "{selection}"
        );
    }
}

#[test]
fn file_loader_rejects_symlink_and_oversize_and_missing() {
    use std::fs;
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real.toml");
    write_config(&real, "[core]\nentity_id = \"x\"\n");
    let link = dir.path().join("link.toml");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&real, &link).unwrap();

    let err = read_config_file(&link).unwrap_err();
    assert!(matches!(err, ConfigError::ConfigSymlink), "{err:?}");

    let big = dir.path().join("big.toml");
    fs::write(&big, "x".repeat(70_000)).unwrap();
    let err = read_config_file(&big).unwrap_err();
    assert!(matches!(err, ConfigError::ConfigTooLarge { .. }), "{err:?}");

    let missing = dir.path().join("missing.toml");
    let err = read_config_file(&missing).unwrap_err();
    assert!(matches!(err, ConfigError::ConfigUnreadable(_)), "{err:?}");
}
