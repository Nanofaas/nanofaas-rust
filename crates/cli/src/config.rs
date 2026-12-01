use crate::CliError;
use crate::input::read_file_capped;
use reqwest::Url;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const DEFAULT_ENDPOINT: &str = "http://localhost:8080";
const MAX_CONFIG_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Config {
    pub current_context: Option<String>,
    pub contexts: Option<BTreeMap<String, Option<Context>>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Context {
    pub endpoint: Option<String>,
}

#[derive(Debug, Default)]
pub struct GlobalOptions {
    pub config: Option<String>,
    pub endpoint: Option<String>,
}

/// Resolves the control-plane endpoint with the Java CLI precedence:
/// `--endpoint` > `NANOFAAS_ENDPOINT` > selected context endpoint > default.
pub fn resolve_endpoint(global: &GlobalOptions) -> Result<Url, CliError> {
    let path = match &global.config {
        Some(path) => PathBuf::from(path),
        None => default_config_path()?,
    };
    let config = load_config(&path)?;

    let context_name = first_non_blank([env_value("NANOFAAS_CONTEXT"), config.current_context]);
    let context_endpoint = context_name.as_deref().and_then(|name| {
        config
            .contexts
            .as_ref()
            .and_then(|contexts| contexts.get(name))
            .and_then(|context| context.as_ref())
            .and_then(|context| context.endpoint.clone())
    });

    let endpoint = first_non_blank([
        global.endpoint.clone(),
        env_value("NANOFAAS_ENDPOINT"),
        context_endpoint,
        Some(DEFAULT_ENDPOINT.to_string()),
    ])
    .expect("the default endpoint is non-blank");

    validate_endpoint(&endpoint)
}

fn default_config_path() -> Result<PathBuf, CliError> {
    let home = std::env::var_os("HOME").map(PathBuf::from).ok_or_else(|| {
        CliError::Runtime("Unable to determine home directory for default config".to_string())
    })?;
    Ok(home.join(".config").join("nanofaas").join("config.yaml"))
}

fn load_config(path: &Path) -> Result<Config, CliError> {
    if !path.exists() {
        return Ok(Config::default());
    }
    let bytes = read_file_capped(
        path,
        MAX_CONFIG_BYTES,
        format!("Failed to read config: {}", path.display()),
        format!("Config file exceeds {MAX_CONFIG_BYTES}-byte limit"),
    )?;
    if bytes.iter().all(|byte| byte.is_ascii_whitespace()) {
        return Ok(Config::default());
    }
    serde_yaml::from_slice(&bytes)
        .map_err(|_| CliError::Runtime(format!("Failed to read config: {}", path.display())))
}

fn validate_endpoint(endpoint: &str) -> Result<Url, CliError> {
    let url = Url::parse(endpoint)
        .map_err(|_| CliError::Runtime("Invalid control-plane endpoint".to_string()))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(CliError::Runtime(
            "Invalid control-plane endpoint: scheme must be http or https".to_string(),
        ));
    }
    if url.host_str().is_none() {
        return Err(CliError::Runtime(
            "Invalid control-plane endpoint: missing host".to_string(),
        ));
    }
    Ok(url)
}

fn env_value(name: &str) -> Option<String> {
    std::env::var_os(name).and_then(|value| value.into_string().ok())
}

fn first_non_blank(values: impl IntoIterator<Item = Option<String>>) -> Option<String> {
    values
        .into_iter()
        .flatten()
        .find(|value| !value.trim().is_empty())
}
