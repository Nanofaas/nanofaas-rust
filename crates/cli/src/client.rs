use crate::CliError;
use crate::input::{MAX_BODY_BYTES, encode_path_segment};
use crate::spec::{
    FunctionDetails, FunctionSummary, InvocationRequest, InvocationResponse, Spec, specs_match,
};
use reqwest::{Client, Method, Url};
use std::time::Duration;

const MANAGEMENT_TIMEOUT: Duration = Duration::from_secs(30);
const INVOKE_TIMEOUT: Duration = Duration::from_secs(300);

pub struct ControlPlaneClient {
    base: Url,
    http: Client,
}

#[derive(Debug)]
pub enum ClientError {
    Runtime(String),
    Http { status: u16, message: String },
    Parse(&'static str),
    BodyTooLarge,
}

impl ClientError {
    pub fn into_cli(self) -> CliError {
        match self {
            Self::Runtime(message) | Self::Http { message, .. } => CliError::Runtime(message),
            Self::Parse(message) => CliError::Runtime(message.to_string()),
            Self::BodyTooLarge => {
                CliError::Runtime(format!("Response body exceeds {MAX_BODY_BYTES}-byte limit"))
            }
        }
    }
}

pub struct InvokeOutcome {
    pub http_status: u16,
    pub response: InvocationResponse,
}

struct Response {
    status: u16,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

impl ControlPlaneClient {
    pub fn new(base: Url) -> Result<Self, CliError> {
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| CliError::Runtime(format!("Failed to create HTTP client: {error}")))?;
        Ok(Self { base, http })
    }

    /// Java `FunctionApplier.apply` reduced to the M1 subset: create, or on
    /// 409 compare the effective EXTERNAL spec and either no-op or refuse.
    /// No PATCH or destructive replacement is issued.
    pub async fn apply(&self, desired: &Spec) -> Result<(), ClientError> {
        match self.register_function(desired).await {
            Ok(_) => Ok(()),
            Err(ClientError::Http { status: 409, .. }) => {
                let Some(name) = desired.name.as_deref() else {
                    return Err(ClientError::Runtime(
                        "Function name is required".to_string(),
                    ));
                };
                match self.get_function_or_null(name).await? {
                    Some(existing) => {
                        if specs_match(&existing, desired) {
                            Ok(())
                        } else {
                            Err(ClientError::Runtime(format!(
                                "Function '{name}' already exists with a different specification; updating functions is unsupported in experimental M1"
                            )))
                        }
                    }
                    None => self.register_function(desired).await.map(|_| ()),
                }
            }
            Err(error) => Err(error),
        }
    }

    pub async fn list_functions(&self) -> Result<Vec<FunctionSummary>, ClientError> {
        let url = self.endpoint("v1/functions")?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(http_error(
                response.status,
                "list functions",
                &url,
                &response.body,
            ));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse function list"))
    }

    pub async fn get_function_or_null(
        &self,
        name: &str,
    ) -> Result<Option<FunctionDetails>, ClientError> {
        let url = self.endpoint(&format!("v1/functions/{}", encode_path_segment(name)))?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        match response.status {
            404 => Ok(None),
            200 => serde_json::from_slice(&response.body)
                .map(Some)
                .map_err(|_| ClientError::Parse("Failed to parse JSON")),
            status => Err(http_error(status, "get function", &url, &response.body)),
        }
    }

    pub async fn delete_function(&self, name: &str) -> Result<(), ClientError> {
        let url = self.endpoint(&format!("v1/functions/{}", encode_path_segment(name)))?;
        let response = self
            .send(Method::DELETE, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        match response.status {
            204 | 404 => Ok(()),
            status => Err(http_error(status, "delete function", &url, &response.body)),
        }
    }

    pub async fn get_execution_json(&self, execution_id: &str) -> Result<Vec<u8>, ClientError> {
        let url = self.endpoint(&format!(
            "v1/executions/{}",
            encode_path_segment(execution_id)
        ))?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        if response.status != 200 {
            return Err(http_error(
                response.status,
                "get execution",
                &url,
                &response.body,
            ));
        }
        serde_json::from_slice::<serde_json::Value>(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse JSON"))?;
        Ok(response.body)
    }

    pub async fn invoke_sync(
        &self,
        name: &str,
        input: serde_json::Value,
        idempotency_key: Option<&str>,
        trace_id: Option<&str>,
        timeout_ms: Option<i64>,
    ) -> Result<InvokeOutcome, ClientError> {
        let url = self.endpoint(&format!(
            "v1/functions/{}:invoke",
            encode_path_segment(name)
        ))?;
        let request = InvocationRequest {
            input,
            metadata: None,
            headers: None,
        };
        let body = serde_json::to_vec(&request)
            .map_err(|_| ClientError::Parse("Failed to serialize JSON"))?;

        let mut headers = Vec::new();
        if let Some(key) = idempotency_key.filter(|key| !key.trim().is_empty()) {
            headers.push(("Idempotency-Key", key.to_string()));
        }
        if let Some(trace) = trace_id.filter(|trace| !trace.trim().is_empty()) {
            headers.push(("X-Trace-Id", trace.to_string()));
        }
        if let Some(timeout) = timeout_ms {
            headers.push(("X-Timeout-Ms", timeout.to_string()));
        }

        let response = self
            .send(
                Method::POST,
                url.clone(),
                Some(body),
                &headers,
                INVOKE_TIMEOUT,
            )
            .await?;

        let function_decided = response
            .headers
            .get("x-nanofaas-function-status")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        if response.status != 200 && !function_decided {
            return Err(http_error(
                response.status,
                "invoke function",
                &url,
                &response.body,
            ));
        }

        let execution_id = response
            .headers
            .get("x-execution-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let invocation_response = if response.body.iter().all(|byte| byte.is_ascii_whitespace()) {
            InvocationResponse::synthesized(response.status, execution_id)
        } else {
            serde_json::from_slice(&response.body)
                .map_err(|_| ClientError::Parse("Failed to parse JSON"))?
        };

        Ok(InvokeOutcome {
            http_status: response.status,
            response: invocation_response,
        })
    }

    async fn register_function(&self, spec: &Spec) -> Result<FunctionDetails, ClientError> {
        let url = self.endpoint("v1/functions")?;
        let body =
            serde_json::to_vec(spec).map_err(|_| ClientError::Parse("Failed to serialize JSON"))?;
        let response = self
            .send(
                Method::POST,
                url.clone(),
                Some(body),
                &[],
                MANAGEMENT_TIMEOUT,
            )
            .await?;
        if response.status != 201 {
            return Err(http_error(
                response.status,
                "register function",
                &url,
                &response.body,
            ));
        }
        serde_json::from_slice(&response.body)
            .map_err(|_| ClientError::Parse("Failed to parse JSON"))
    }

    /// Builds a request URL from the configured base path and one relative
    /// path. The base path is preserved and only query/fragment are dropped,
    /// matching `URI.resolve` on a base normalized with a trailing slash.
    fn endpoint(&self, relative: &str) -> Result<Url, ClientError> {
        let mut base = self.base.clone();
        base.set_query(None);
        base.set_fragment(None);
        let base = base.as_str().trim_end_matches('/');
        Url::parse(&format!("{base}/{relative}"))
            .map_err(|_| ClientError::Runtime("Invalid control-plane endpoint".to_string()))
    }

    async fn send(
        &self,
        method: Method,
        url: Url,
        body: Option<Vec<u8>>,
        headers: &[(&str, String)],
        timeout: Duration,
    ) -> Result<Response, ClientError> {
        let mut request = self
            .http
            .request(method.clone(), url.clone())
            .timeout(timeout);
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }

        let mut response = request
            .send()
            .await
            .map_err(|error| transport_error(&method, &url, error))?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    if body.len().saturating_add(chunk.len()) > MAX_BODY_BYTES {
                        return Err(ClientError::BodyTooLarge);
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(error) => return Err(transport_error(&method, &url, error)),
            }
        }
        Ok(Response {
            status,
            headers,
            body,
        })
    }
}

fn transport_error(method: &Method, url: &Url, error: reqwest::Error) -> ClientError {
    let error = error.without_url();
    ClientError::Runtime(format!(
        "Failed to call control-plane ({method} {}): {error}",
        display_url(url)
    ))
}

fn http_error(status: u16, action: &str, url: &Url, body: &[u8]) -> ClientError {
    let mut message = format!(
        "Control-plane HTTP {status} during {action} ({})",
        display_url(url)
    );
    let body = String::from_utf8_lossy(body);
    let body = body.trim();
    if !body.is_empty() {
        message.push_str(": ");
        message.push_str(body);
    }
    ClientError::Http { status, message }
}

/// Avoids printing credentials embedded in an endpoint URL.
fn display_url(url: &Url) -> String {
    let mut sanitized = url.clone();
    if !sanitized.username().is_empty() {
        let _ = sanitized.set_username("redacted");
    }
    if sanitized.password().is_some() {
        let _ = sanitized.set_password(Some("redacted"));
    }
    sanitized.to_string()
}
