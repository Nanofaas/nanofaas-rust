use crate::CliError;
use crate::input::{MAX_SPEC_BYTES, read_file_capped};
use nanofaas_protocol::{ExecutionMode, OffloadPolicy, ResourceSpec, RuntimeMode, ScalingConfig};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;

/// A function spec read from YAML or JSON.
///
/// Unknown top-level fields are ignored, matching the Java CLI's
/// `YamlIO` reader. All fields are serialized, including explicit nulls, as
/// Jackson does for `FunctionSpec` records.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Spec {
    pub name: Option<String>,
    pub image: Option<String>,
    pub command: Option<Vec<String>>,
    pub env: Option<BTreeMap<String, String>>,
    pub resources: Option<ResourceSpec>,
    pub timeout_ms: Option<i32>,
    pub concurrency: Option<i32>,
    pub queue_size: Option<i32>,
    pub max_retries: Option<i32>,
    pub endpoint_url: Option<String>,
    pub execution_mode: Option<ExecutionMode>,
    pub runtime_mode: Option<RuntimeMode>,
    pub runtime_command: Option<String>,
    pub scaling_config: Option<ScalingConfig>,
    pub image_pull_secrets: Option<Vec<String>>,
    pub offload: Option<OffloadPolicy>,
}

/// The management response for one function.
///
/// Mirrors Java `FunctionDetails`/`FunctionResponse` with `NON_NULL`
/// optional fields and an empty `deploymentObjects` omitted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FunctionDetails {
    pub name: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceSpec>,
    pub timeout_ms: i32,
    pub concurrency: i32,
    pub queue_size: i32,
    pub max_retries: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint_url: Option<String>,
    pub requested_execution_mode: ExecutionMode,
    pub effective_execution_mode: ExecutionMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_backend: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub degradation_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_mode: Option<RuntimeMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scaling_config: Option<ScalingConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_pull_secrets: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offload: Option<OffloadPolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deployment_objects: BTreeMap<String, String>,
}

/// The `fn list` projection: Java prints null components as `null`.
#[derive(Debug, Clone, Deserialize)]
pub struct FunctionSummary {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub image: Option<String>,
}

/// Java `InvocationRequest(input, null)` serializes all three fields,
/// including explicit nulls.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationRequest {
    pub input: Value,
    pub metadata: Option<BTreeMap<String, String>>,
    pub headers: Option<BTreeMap<String, String>>,
}

/// Java `InvocationResponse` has no `NON_NULL`, so every field is emitted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationResponse {
    pub execution_id: Option<String>,
    pub status: Option<String>,
    pub output: Option<Value>,
    pub error: Option<ErrorInfo>,
    pub status_code: Option<i32>,
    pub headers: Option<BTreeMap<String, String>>,
    pub encoding: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub code: Option<String>,
    pub message: Option<String>,
}

impl InvocationResponse {
    pub fn synthesized(status: u16, execution_id: Option<String>) -> Self {
        Self {
            execution_id,
            status: Some(
                if (200..300).contains(&status) {
                    "success"
                } else {
                    "error"
                }
                .to_string(),
            ),
            output: None,
            error: None,
            status_code: Some(i32::from(status)),
            headers: None,
            encoding: None,
        }
    }
}

pub fn parse_spec(path: &Path) -> Result<Spec, CliError> {
    let io_message = format!("Failed to read YAML: {}", path.display());
    let cap_message = format!("Spec file exceeds {MAX_SPEC_BYTES}-byte limit");
    let bytes = read_file_capped(path, MAX_SPEC_BYTES, io_message.clone(), cap_message)?;
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| ())
        .or_else(|_| parse_yaml_spec(&bytes))
        .map_err(|_| CliError::Runtime(io_message.clone()))?;
    serde_json::from_value(value).map_err(|_| CliError::Runtime(io_message))
}

// CPU quantities have Java BigDecimal semantics, including scale. serde_yaml's
// generic Value path converts decimals through f64; read these particular
// scalars as strings as well, so their original digits survive conversion.
#[derive(Deserialize)]
struct YamlCpuSpec {
    resources: Option<YamlCpuResources>,
}

#[derive(Deserialize)]
struct YamlCpuResources {
    requests: Option<YamlCpuQuantity>,
    limits: Option<YamlCpuQuantity>,
}

#[derive(Deserialize)]
struct YamlCpuQuantity {
    cpu: Option<String>,
}

fn parse_yaml_spec(bytes: &[u8]) -> Result<Value, ()> {
    let mut value: Value = serde_yaml::from_slice(bytes).map_err(|_| ())?;
    let lexemes: YamlCpuSpec = serde_yaml::from_slice(bytes).map_err(|_| ())?;
    if let Some(resources) = lexemes.resources {
        for (kind, quantity) in [
            ("requests", resources.requests),
            ("limits", resources.limits),
        ] {
            if let Some(cpu) = quantity.and_then(|quantity| quantity.cpu) {
                let number = cpu.parse::<serde_json::Number>().map_err(|_| ())?;
                let destination = value
                    .pointer_mut(&format!("/resources/{kind}/cpu"))
                    .ok_or(())?;
                *destination = Value::Number(number);
            }
        }
    }
    Ok(value)
}

/// Java `FunctionDetails.matches`/`hasImmutableDifferences` semantics for the
/// M1 EXTERNAL subset: omitted requested fields are ignored, supplied fields
/// are compared, the requested mode must match, and the effective mode must be
/// EXTERNAL.
pub fn specs_match(existing: &FunctionDetails, desired: &Spec) -> bool {
    let desired_mode = desired.execution_mode.unwrap_or(ExecutionMode::Deployment);
    if existing.requested_execution_mode != desired_mode
        || existing.effective_execution_mode != ExecutionMode::External
    {
        return false;
    }

    let Some(name) = desired.name.as_deref() else {
        return false;
    };
    if existing.name != name {
        return false;
    }
    if desired
        .image
        .as_ref()
        .is_some_and(|image| existing.image != *image)
    {
        return false;
    }
    if desired
        .command
        .as_ref()
        .is_some_and(|command| existing.command != *command)
    {
        return false;
    }
    if desired.env.as_ref().is_some_and(|env| existing.env != *env) {
        return false;
    }
    if desired
        .resources
        .as_ref()
        .is_some_and(|resources| existing.resources.as_ref() != Some(resources))
    {
        return false;
    }
    if desired
        .timeout_ms
        .is_some_and(|timeout| existing.timeout_ms != timeout)
    {
        return false;
    }
    if desired
        .concurrency
        .is_some_and(|concurrency| existing.concurrency != concurrency)
    {
        return false;
    }
    if desired
        .queue_size
        .is_some_and(|queue_size| existing.queue_size != queue_size)
    {
        return false;
    }
    if desired
        .max_retries
        .is_some_and(|retries| existing.max_retries != retries)
    {
        return false;
    }

    let endpoint_matches = desired_mode == ExecutionMode::Deployment
        || match desired.endpoint_url.as_deref() {
            None => true,
            Some(endpoint) => existing.endpoint_url.as_deref() == Some(endpoint),
        };
    if !endpoint_matches {
        return false;
    }

    if desired
        .runtime_mode
        .is_some_and(|mode| existing.runtime_mode != Some(mode))
    {
        return false;
    }
    if desired
        .runtime_command
        .as_ref()
        .is_some_and(|command| existing.runtime_command.as_deref() != Some(command.as_str()))
    {
        return false;
    }
    if desired
        .scaling_config
        .as_ref()
        .is_some_and(|scaling| existing.scaling_config.as_ref() != Some(scaling))
    {
        return false;
    }
    if desired
        .image_pull_secrets
        .as_ref()
        .is_some_and(|secrets| existing.image_pull_secrets.as_ref() != Some(secrets))
    {
        return false;
    }
    if desired
        .offload
        .as_ref()
        .is_some_and(|offload| existing.offload.as_ref() != Some(offload))
    {
        return false;
    }

    true
}
