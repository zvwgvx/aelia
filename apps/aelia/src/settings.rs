//! Composition-root config loading (Task 6).
//!
//! This module owns the process-facing I/O the pure domain layer must not
//! do: flag parsing, reading the *explicitly selected* config file with
//! fail-closed symlink/size guards, and collecting the declared environment
//! variables. It never auto-loads a root `.env` file. The typed schema,
//! validation and layering live in `aelia_domain::AppConfig`.

use aelia_domain::{AppConfig, ConfigError, EntityId, MAX_CONFIG_BYTES};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Read;
use std::path::{Path, PathBuf};

pub struct InitSettings {
    pub entity: EntityId,
    pub state_dir: PathBuf,
    pub config: AppConfig,
}

impl InitSettings {
    /// Load the layered config for `init`. Keeps the legacy positional and
    /// `--config/--state-dir/--entity-id` shapes working, and additionally
    /// accepts `--config-key <path> <value>` for any dotted config key
    /// (highest-precedence flag layer).
    pub fn load(
        mut args: impl Iterator<Item = OsString>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut config_path: Option<PathBuf> = None;
        let mut state_flag: Option<PathBuf> = None;
        let mut entity_flag: Option<String> = None;
        let mut flags: BTreeMap<String, String> = BTreeMap::new();
        if let Some(first) = args.next() {
            if !first.as_encoded_bytes().starts_with(b"-") {
                state_flag = Some(first.into());
                entity_flag = args
                    .next()
                    .map(string)
                    .transpose()
                    .map_err(Box::<dyn std::error::Error>::from)?;
                if args.next().is_some() {
                    return Err("Unexpected init arguments.".into());
                }
            } else {
                for_each_flag(first, args, |flag, value| {
                    match flag {
                        "--config" if config_path.is_none() => {
                            config_path = Some(PathBuf::from(value))
                        }
                        "--state-dir" if state_flag.is_none() => {
                            state_flag = Some(PathBuf::from(value))
                        }
                        "--entity-id" if entity_flag.is_none() => {
                            entity_flag = Some(string(value)?)
                        }
                        "--config-key-value" => {
                            // Packed by for_each_flag as `<key>=<value>`.
                            let packed = string(value)?;
                            let (key, val) =
                                packed.split_once('=').ok_or("Invalid --config-key.")?;
                            if flags.contains_key(key) {
                                return Err("Repeated --config-key.".into());
                            }
                            flags.insert(key.to_owned(), val.to_owned());
                        }
                        _ => return Err("Unknown or repeated init option.".into()),
                    }
                    Ok(())
                })?;
            }
        }
        Self::load_with(config_path, state_flag, entity_flag, flags)
    }

    fn load_with(
        config_path: Option<PathBuf>,
        state_flag: Option<PathBuf>,
        entity_flag: Option<String>,
        mut flags: BTreeMap<String, String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let file_text = match &config_path {
            Some(path) => Some(read_config_file(path)?),
            None => None,
        };
        // Positional/legacy flags become the top flag layer so they beat
        // declared env exactly as before.
        if let Some(state) = &state_flag {
            flags.insert(
                "core.state_dir".to_owned(),
                state.to_string_lossy().into_owned(),
            );
        }
        if let Some(entity) = &entity_flag {
            flags.insert("core.entity_id".to_owned(), entity.clone());
        }
        let env = declared_env();
        let env_state = env.get("AELIA_STATE_DIR").cloned();
        let env_entity = env.get("AELIA_ENTITY_ID").cloned();
        let default_state = state_flag
            .clone()
            .or_else(|| env_state.map(PathBuf::from))
            .unwrap_or_default();
        let default_entity = entity_flag
            .clone()
            .or(env_entity)
            .unwrap_or_else(|| "aelia".to_owned());
        let config = AppConfig::load_layered(
            default_state,
            &default_entity,
            file_text.as_deref(),
            &env,
            &flags,
        )?;
        if config.core.state_dir.as_os_str().is_empty() {
            return Err("State directory must be explicitly configured.".into());
        }
        if !config.core.state_dir.is_absolute() {
            return Err("State directory must be absolute.".into());
        }
        Ok(Self {
            entity: config.core.entity_id.clone(),
            state_dir: config.core.state_dir.clone(),
            config,
        })
    }
}

/// Read the explicitly selected config file, failing closed on symlinks,
/// non-regular files, oversize content and unreadable paths. The size cap
/// is enforced while reading (never load an unbounded file into memory).
pub fn read_config_file(path: &Path) -> Result<String, ConfigError> {
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|e| ConfigError::ConfigUnreadable(format!("{}: {e}", path.display())))?;
    if metadata.file_type().is_symlink() {
        return Err(ConfigError::ConfigSymlink);
    }
    if !metadata.is_file() {
        return Err(ConfigError::ConfigUnreadable(format!(
            "{}: not a regular file",
            path.display()
        )));
    }
    let file = std::fs::File::open(path)
        .map_err(|e| ConfigError::ConfigUnreadable(format!("{}: {e}", path.display())))?;
    let opened = file
        .metadata()
        .map_err(|e| ConfigError::ConfigUnreadable(format!("{}: {e}", path.display())))?;
    if !opened.is_file() {
        return Err(ConfigError::ConfigUnreadable(format!(
            "{}: not a regular file",
            path.display()
        )));
    }
    let mut bytes = Vec::new();
    file.take(MAX_CONFIG_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| ConfigError::ConfigUnreadable(format!("{}: {e}", path.display())))?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(ConfigError::ConfigTooLarge {
            limit: MAX_CONFIG_BYTES,
        });
    }
    String::from_utf8(bytes).map_err(|_| ConfigError::Parse("config is not valid UTF-8".to_owned()))
}

/// The declared environment whitelist. Only these names are ever consulted;
/// a `.env` file is never read and undeclared variables never influence
/// the effective config.
fn declared_env() -> BTreeMap<String, String> {
    use aelia_domain::RouteId;
    let mut names: Vec<String> = vec![
        "AELIA_ENTITY_ID".to_owned(),
        "AELIA_STATE_DIR".to_owned(),
        "AELIA_ALLOW_REMOTE_EGRESS".to_owned(),
        "AELIA_STORAGE_RECORDS_HIGH".to_owned(),
        "AELIA_STORAGE_RECORDS_LOW".to_owned(),
        "AELIA_STORAGE_BYTES_HIGH".to_owned(),
        "AELIA_STORAGE_BYTES_LOW".to_owned(),
        "AELIA_STORAGE_FREE_BYTES_MIN".to_owned(),
        "AELIA_STORAGE_FREE_BYTES_RESUME".to_owned(),
        "AELIA_MEMORY_HINDSIGHT_ENABLED".to_owned(),
        "AELIA_MEMORY_HINDSIGHT_BASE_URL".to_owned(),
        "AELIA_MEMORY_HINDSIGHT_BANK_ID".to_owned(),
        "AELIA_MEMORY_HINDSIGHT_API_KEY_REF".to_owned(),
        "AELIA_EMBODIMENT_ENDPOINT".to_owned(),
    ];
    for route in RouteId::ALL {
        let base = format!("AELIA_ENGINE_{}_", route.env_segment());
        for suffix in [
            "ENABLED",
            "PROVIDER",
            "MODEL",
            "MODEL_VERSION",
            "BASE_URL",
            "CONTEXT_TOKENS",
            "MAX_OUTPUT_TOKENS",
            "MODALITIES",
            "STREAMING",
            "STRUCTURED_OUTPUT",
            "LOCALITY",
            "CONCURRENCY",
            "DEADLINE_MS",
            "QUOTA_TOKENS_PER_MINUTE",
            "FALLBACK_ROUTE",
            "API_KEY_REF",
        ] {
            names.push(format!("{base}{suffix}"));
        }
    }
    names.sort();
    let mut out = BTreeMap::new();
    for name in names {
        if let Some(value) = std::env::var_os(&name) {
            out.insert(name, value.to_string_lossy().into_owned());
        }
    }
    out
}

fn string(value: OsString) -> Result<String, &'static str> {
    value
        .into_string()
        .map_err(|_| "An identifier is not valid UTF-8.")
}

fn for_each_flag(
    first: OsString,
    args: impl Iterator<Item = OsString>,
    mut visit: impl FnMut(&str, OsString) -> Result<(), Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::iter::once(first).chain(args);
    while let Some(flag) = args.next() {
        let flag = flag.to_str().ok_or("Invalid flag.")?;
        // `--config-key <key> <value>` consumes two further tokens.
        if flag == "--config-key" {
            let key = args.next().ok_or("Missing key for --config-key.")?;
            let key = key.to_str().ok_or("Invalid --config-key.")?.to_owned();
            let value = args.next().ok_or("Missing value for --config-key.")?;
            visit("--config-key-value", {
                // Pack key and value into one visit payload via a NUL-free
                // separator the caller splits on the first '='.
                let mut packed = OsString::from(key);
                packed.push("=");
                packed.push(value);
                packed
            })?;
            continue;
        }
        let value = args.next().ok_or("Missing value for init option.")?;
        visit(flag, value)?;
    }
    Ok(())
}

pub fn owner_root() -> std::path::PathBuf {
    std::env::var_os("AELIA_OWNER_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::env::var_os("HOME")
                .map(std::path::PathBuf::from)
                .unwrap_or_default()
                .join(".local/share/aelia")
        })
}

#[cfg(unix)]
pub fn runtime_settings(
    args: impl Iterator<Item = std::ffi::OsString>,
) -> Result<InitSettings, Box<dyn std::error::Error>> {
    let mut args = args.peekable();
    if args.peek().is_none() && std::env::var_os("AELIA_STATE_DIR").is_none() {
        return InitSettings::load(
            [
                "--config".into(),
                owner_root().join("config.toml").into_os_string(),
            ]
            .into_iter(),
        );
    }
    InitSettings::load(args)
}

#[cfg(unix)]
pub fn client_state(
    mut args: impl Iterator<Item = std::ffi::OsString>,
) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    if let Some(first) = args.next() {
        return Ok(InitSettings::load(std::iter::once(first).chain(args))?.state_dir);
    }
    if let Some(state) = std::env::var_os("AELIA_STATE_DIR") {
        let state = std::path::PathBuf::from(state);
        if !state.is_absolute() {
            return Err("State directory must be absolute.".into());
        }
        return Ok(state);
    }
    let state = owner_root().join("state");
    if !state.is_absolute() {
        return Err("State directory must be absolute.".into());
    }
    Ok(state)
}
