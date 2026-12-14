use aelia_domain::EntityId;
use serde::Deserialize;
use std::{ffi::OsString, path::PathBuf};

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    entity_id: Option<String>,
    state_dir: Option<PathBuf>,
}

pub struct InitSettings {
    pub entity: EntityId,
    pub state_dir: PathBuf,
}

impl InitSettings {
    pub fn load(mut args: impl Iterator<Item = OsString>) -> Result<Self, &'static str> {
        let mut config_path = None;
        let mut state_flag = None;
        let mut entity_flag = None;
        if let Some(first) = args.next() {
            if !first.as_encoded_bytes().starts_with(b"-") {
                state_flag = Some(first.into());
                entity_flag = args.next().map(string).transpose()?;
                if args.next().is_some() {
                    return Err("Unexpected init arguments.");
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
                        _ => return Err("Unknown or repeated init option."),
                    }
                    Ok(())
                })?;
            }
        }
        let config = match config_path {
            Some(path) => {
                use std::io::Read;
                const MAX_CONFIG_BYTES: usize = 16_384;
                if !std::fs::symlink_metadata(&path)
                    .map_err(|_| "Cannot inspect the selected config.")?
                    .is_file()
                {
                    return Err("Config must be a regular file.");
                }
                let file =
                    std::fs::File::open(path).map_err(|_| "Cannot read the selected config.")?;
                if !file
                    .metadata()
                    .map_err(|_| "Cannot inspect the selected config.")?
                    .is_file()
                {
                    return Err("Config must be a regular file.");
                }
                let mut bytes = Vec::new();
                file.take(MAX_CONFIG_BYTES as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|_| "Cannot read the selected config.")?;
                if bytes.len() > MAX_CONFIG_BYTES {
                    return Err("Config is too large.");
                }
                let text = str::from_utf8(&bytes).map_err(|_| "Config is not UTF-8.")?;
                toml::from_str(text).map_err(|_| "Invalid config or unknown configuration key.")?
            }
            None => FileConfig::default(),
        };
        let state_dir = state_flag
            .or_else(|| std::env::var_os("AELIA_V040_STATE_DIR").map(PathBuf::from))
            .or(config.state_dir)
            .filter(|path| !path.as_os_str().is_empty())
            .ok_or("State directory must be explicitly configured.")?;
        if !state_dir.is_absolute() {
            return Err("State directory must be absolute.");
        }
        let env_entity = if entity_flag.is_none() {
            std::env::var_os("AELIA_V040_ENTITY_ID")
                .map(string)
                .transpose()?
        } else {
            None
        };
        let entity = EntityId::new(
            entity_flag
                .or(env_entity)
                .or(config.entity_id)
                .unwrap_or_else(|| "aelia".to_owned()),
        );
        Ok(Self { entity, state_dir })
    }
}

fn string(value: OsString) -> Result<String, &'static str> {
    value
        .into_string()
        .map_err(|_| "An identifier is not valid UTF-8.")
}

fn for_each_flag(
    first: OsString,
    args: impl Iterator<Item = OsString>,
    mut visit: impl FnMut(&str, OsString) -> Result<(), &'static str>,
) -> Result<(), &'static str> {
    let mut args = std::iter::once(first).chain(args);
    while let Some(flag) = args.next() {
        let flag = flag.to_str().ok_or("Invalid flag.")?;
        let value = args.next().ok_or("Missing value for init option.")?;
        visit(flag, value)?;
    }
    Ok(())
}
