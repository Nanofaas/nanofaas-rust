//! Black-box CLI contract tests.
//!
//! Every test spawns the real `nanofaas` binary and talks to a real TCP fake
//! control plane. Expectations are derived from the pinned Java CLI sources
//! (`RootCommand`, `ControlPlaneClient`, `FunctionApplier`, `InvokeCommand`,
//! `ExecGetCommand`, `ConfigStore`, `JsonInput`), not from the Rust output.

use serde_json::{Value, json};
use std::collections::VecDeque;
use std::fs::File;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const CLI_TIMEOUT: Duration = Duration::from_secs(15);
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(15);

const SPEC_YAML: &str = "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
";

// ---------------------------------------------------------------------------
// Real TCP fake control plane
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body is JSON")
    }
}

#[derive(Clone, Debug)]
struct FakeResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl FakeResponse {
    fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    fn json(status: u16, value: Value) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: serde_json::to_vec(&value).expect("fake response JSON"),
        }
    }

    fn body(status: u16, body: Vec<u8>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body,
        }
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

struct FakeServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl FakeServer {
    fn start(responses: Vec<FakeResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake server");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let addr = listener.local_addr().expect("fake server address");
        let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let recorded = Arc::clone(&requests);
        let stop = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream
                            .set_nonblocking(false)
                            .expect("blocking accepted stream");
                        stream
                            .set_read_timeout(Some(Duration::from_secs(5)))
                            .expect("read timeout");
                        stream
                            .set_write_timeout(Some(Duration::from_secs(5)))
                            .expect("write timeout");
                        let response = responses
                            .lock()
                            .expect("response queue")
                            .pop_front()
                            .unwrap_or_else(|| FakeResponse::new(500));
                        if let Some(request) = handle_connection(stream, &response) {
                            recorded.lock().expect("request log").push(request);
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            requests,
            shutdown,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn url_with_path(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().expect("request log").clone()
    }

    fn request_count(&self) -> usize {
        self.requests.lock().expect("request log").len()
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(mut stream: TcpStream, response: &FakeResponse) -> Option<RecordedRequest> {
    let request = read_request(&mut stream).ok()?;
    write_response(&mut stream, response);
    Some(request)
}

fn read_request(stream: &mut TcpStream) -> std::io::Result<RecordedRequest> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let Some(header_end) = find_header_end(&buffer) else {
            if buffer.len() > 64 * 1024 {
                return Err(std::io::Error::other("request headers too large"));
            }
            continue;
        };

        let header_text = std::str::from_utf8(&buffer[..header_end])
            .map_err(|_| std::io::Error::other("non-UTF-8 request headers"))?;
        let mut lines = header_text.split("\r\n");
        let request_line = lines.next().unwrap_or_default();
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_string();
        let target = parts.next().unwrap_or_default().to_string();

        let mut headers = Vec::new();
        let mut content_length = 0_usize;
        for line in lines {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let name = name.trim().to_string();
            let value = value.trim().to_string();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse().unwrap_or(0);
            }
            headers.push((name, value));
        }

        let mut body = buffer[header_end + 4..].to_vec();
        while body.len() < content_length {
            let read = stream.read(&mut chunk)?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        body.truncate(content_length);
        return Ok(RecordedRequest {
            method,
            target,
            headers,
            body,
        });
    }
    Err(std::io::Error::other("empty request"))
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn write_response(stream: &mut TcpStream, response: &FakeResponse) {
    let reason = match response.status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        205 => "Reset Content",
        404 => "Not Found",
        409 => "Conflict",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        _ => "Status",
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        reason,
        response.body.len()
    );
    for (name, value) in &response.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    // The client may abort a capped response early; a broken pipe here is not
    // a test failure, the assertion is on the CLI's bounded read.
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&response.body);
    let _ = stream.flush();
}

// ---------------------------------------------------------------------------
// Child process harness
// ---------------------------------------------------------------------------

struct RunResult {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

fn run_cli(
    args: &[&str],
    envs: &[(&str, Option<&str>)],
    stdin_data: Option<&[u8]>,
    home: &Path,
) -> RunResult {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nanofaas"));
    command.env_clear();
    command.env("HOME", home);
    for (key, value) in envs {
        match value {
            Some(value) => command.env(key, value),
            None => command.env_remove(key),
        };
    }
    command.args(args);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    command.stdin(if stdin_data.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });

    let mut child = command.spawn().expect("spawn nanofaas");
    if let Some(data) = stdin_data
        && let Some(mut stdin) = child.stdin.take()
    {
        let _ = stdin.write_all(data);
    }

    let deadline = Instant::now() + CLI_TIMEOUT;
    loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => {
                let mut stdout = Vec::new();
                let mut stderr = Vec::new();
                child
                    .stdout
                    .take()
                    .expect("stdout pipe")
                    .read_to_end(&mut stdout)
                    .expect("read stdout");
                child
                    .stderr
                    .take()
                    .expect("stderr pipe")
                    .read_to_end(&mut stderr)
                    .expect("read stderr");
                return RunResult {
                    status,
                    stdout: String::from_utf8_lossy(&stdout).into_owned(),
                    stderr: String::from_utf8_lossy(&stderr).into_owned(),
                };
            }
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("nanofaas timed out; args={args:?}");
                }
                thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

fn assert_exit(run: &RunResult, expected: i32) {
    assert_eq!(
        run.status.code(),
        Some(expected),
        "stdout:\n{}\nstderr:\n{}",
        run.stdout,
        run.stderr
    );
}

fn assert_stdout_json(run: &RunResult, expected: &Value) {
    let actual: Value = serde_json::from_str(run.stdout.trim()).unwrap_or_else(|error| {
        panic!(
            "stdout is not JSON ({error}); stdout:\n{}\nstderr:\n{}",
            run.stdout, run.stderr
        )
    });
    assert_eq!(&actual, expected, "stdout JSON mismatch");
}

// ---------------------------------------------------------------------------
// Temp files
// ---------------------------------------------------------------------------

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let counter = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nanofaas-cli-test-{}-{}-{}",
            std::process::id(),
            counter,
            nanos
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.path.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create temp parent");
        }
        std::fs::write(&path, contents).expect("write temp file");
        path
    }

    fn sparse(&self, relative: &str, length: u64) -> PathBuf {
        let path = self.path.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create temp parent");
        }
        let file = File::create(&path).expect("create sparse file");
        file.set_len(length).expect("set sparse length");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

// ---------------------------------------------------------------------------
// Source-derived fixtures
// ---------------------------------------------------------------------------

fn function_details(name: &str, image: &str) -> Value {
    json!({
        "name": name,
        "image": image,
        "command": [],
        "env": {},
        "timeoutMs": 30000,
        "concurrency": 4,
        "queueSize": 100,
        "maxRetries": 0,
        "endpointUrl": "http://127.0.0.1:1/echo",
        "requestedExecutionMode": "EXTERNAL",
        "effectiveExecutionMode": "EXTERNAL"
    })
}

fn apply_request_body() -> Value {
    json!({
        "name": "echo",
        "image": "example/echo:1",
        "command": null,
        "env": null,
        "resources": null,
        "timeoutMs": null,
        "concurrency": null,
        "queueSize": null,
        "maxRetries": 0,
        "endpointUrl": "http://127.0.0.1:1/echo",
        "executionMode": "EXTERNAL",
        "runtimeMode": null,
        "runtimeCommand": null,
        "scalingConfig": null,
        "imagePullSecrets": null,
        "offload": null
    })
}

fn invocation_response(execution_id: &str, status: &str, status_code: u16) -> Value {
    json!({
        "executionId": execution_id,
        "status": status,
        "output": {"ok": true},
        "error": null,
        "statusCode": status_code,
        "headers": null,
        "encoding": null
    })
}

fn synthesized_response(execution_id: Option<&str>, status: &str, status_code: u16) -> Value {
    json!({
        "executionId": execution_id,
        "status": status,
        "output": null,
        "error": null,
        "statusCode": status_code,
        "headers": null,
        "encoding": null
    })
}

fn invocation_request(input: Value) -> Value {
    json!({
        "input": input,
        "metadata": null,
        "headers": null
    })
}

fn execution_status() -> Value {
    json!({
        "executionId": "e1",
        "status": "success",
        "startedAt": "2026-12-01T10:00:00Z",
        "finishedAt": "2026-12-01T10:00:01Z",
        "output": {"ok": true},
        "error": null,
        "coldStart": false,
        "initDurationMs": 12,
        "statusCode": 200,
        "headers": null,
        "encoding": null
    })
}

// ---------------------------------------------------------------------------
// Help and usage errors
// ---------------------------------------------------------------------------

#[test]
fn help_is_available_at_every_level() {
    let home = TempDir::new();
    let cases: &[&[&str]] = &[
        &["--help"],
        &["-h"],
        &["fn", "--help"],
        &["fn", "list", "--help"],
        &["fn", "apply", "--help"],
        &["fn", "get", "--help"],
        &["fn", "delete", "--help"],
        &["invoke", "--help"],
        &["exec", "--help"],
        &["exec", "get", "--help"],
    ];
    for args in cases {
        let run = run_cli(args, &[], None, home.path());
        assert_exit(&run, 0);
        assert!(
            run.stdout.contains("Usage: nanofaas"),
            "help output for {args:?} was: {}",
            run.stdout
        );
    }
}

#[test]
fn help_wins_over_a_broken_config() {
    let home = TempDir::new();
    let config = home.write("broken.yaml", "currentContext: [");
    let run = run_cli(
        &["fn", "list", "--help", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert!(run.stdout.contains("Usage: nanofaas"));
}

#[test]
fn unknown_flag_is_a_usage_error() {
    let home = TempDir::new();
    let run = run_cli(&["fn", "list", "--bogus"], &[], None, home.path());
    assert_exit(&run, 2);
    assert!(
        run.stderr.contains("Unknown option"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn unknown_command_is_a_usage_error() {
    let home = TempDir::new();
    for args in [
        vec!["deploy"],
        vec!["enqueue", "echo"],
        vec!["controlplane", "info"],
        vec!["fn", "update", "echo"],
        vec!["exec", "watch"],
    ] {
        let run = run_cli(&args, &[], None, home.path());
        assert_exit(&run, 2);
        assert!(
            run.stderr.contains("Unknown"),
            "stderr for {args:?}: {}",
            run.stderr
        );
    }
}

#[test]
fn unsupported_m5_flags_are_rejected_explicitly() {
    let home = TempDir::new();
    let cases: &[&[&str]] = &[
        &["exec", "get", "e1", "--watch"],
        &["exec", "get", "e1", "--interval", "PT1S"],
        &["exec", "get", "e1", "--timeout", "PT5M"],
        &["fn", "apply", "--replace"],
    ];
    for args in cases {
        let run = run_cli(args, &[], None, home.path());
        assert_exit(&run, 2);
        assert!(
            run.stderr.contains("Unsupported option"),
            "stderr for {args:?}: {}",
            run.stderr
        );
    }
}

#[test]
fn missing_required_arguments_are_usage_errors() {
    let home = TempDir::new();
    let cases: &[&[&str]] = &[
        &[],
        &["fn"],
        &["fn", "apply"],
        &["fn", "get"],
        &["fn", "delete"],
        &["invoke"],
        &["invoke", "echo"],
        &["exec"],
        &["exec", "get"],
    ];
    for args in cases {
        let run = run_cli(args, &[], None, home.path());
        assert_exit(&run, 2);
    }
}

#[test]
fn extra_positional_arguments_are_usage_errors() {
    let home = TempDir::new();
    let run = run_cli(&["fn", "list", "extra"], &[], None, home.path());
    assert_exit(&run, 2);
    assert!(run.stderr.contains("Unmatched argument"));
}

// ---------------------------------------------------------------------------
// Management commands
// ---------------------------------------------------------------------------

#[test]
fn list_prints_name_and_image_per_line() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        json!([
            {"name": "alpha", "image": "registry/alpha:1"},
            {"name": "beta", "image": "registry/beta:2"}
        ]),
    )]);
    let run = run_cli(
        &["fn", "list", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        run.stdout,
        "alpha\tregistry/alpha:1\nbeta\tregistry/beta:2\n"
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/v1/functions");
    assert!(requests[0].body.is_empty());
    assert!(requests[0].header("content-type").is_none());
}

#[test]
fn list_preserves_the_endpoint_base_path() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let endpoint = server.url_with_path("/control/plane");
    let run = run_cli(
        &["fn", "list", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.requests()[0].target, "/control/plane/v1/functions");
}

#[test]
fn global_options_work_at_root_and_fn_positions() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::json(200, json!([])),
        FakeResponse::json(200, json!([])),
    ]);
    let url = server.url();

    let root = run_cli(&["--endpoint", &url, "fn", "list"], &[], None, home.path());
    assert_exit(&root, 0);
    let fn_level = run_cli(&["fn", "--endpoint", &url, "list"], &[], None, home.path());
    assert_exit(&fn_level, 0);
    assert_eq!(server.request_count(), 2);
}

#[test]
fn get_prints_function_json() {
    let home = TempDir::new();
    let details = function_details("echo", "example/echo:1");
    let server = FakeServer::start(vec![FakeResponse::json(200, details.clone())]);
    let run = run_cli(
        &["fn", "get", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &details);
    let requests = server.requests();
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/v1/functions/echo");
}

#[test]
fn get_reports_a_missing_function_as_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "FUNCTION_NOT_FOUND", "message": "Function not found"}),
    )]);
    let run = run_cli(
        &["fn", "get", "missing", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert_eq!(run.stdout, "");
    assert!(run.stderr.starts_with("Error: "), "stderr: {}", run.stderr);
    assert!(
        run.stderr.contains("Function not found: missing"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn function_names_are_percent_encoded_as_path_segments() {
    let home = TempDir::new();
    let details = function_details("a/b c", "example/echo:1");
    let server = FakeServer::start(vec![FakeResponse::json(200, details.clone())]);
    let run = run_cli(
        &["fn", "get", "a/b c", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.requests()[0].target, "/v1/functions/a%2Fb%20c");
}

#[test]
fn delete_success_is_silent() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::new(204)]);
    let run = run_cli(
        &["fn", "delete", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");
    assert_eq!(server.requests()[0].method, "DELETE");
    assert_eq!(server.requests()[0].target, "/v1/functions/echo");
}

#[test]
fn delete_404_is_an_idempotent_success() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "FUNCTION_NOT_FOUND", "message": "Function not found"}),
    )]);
    let run = run_cli(
        &["fn", "delete", "missing", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");
}

#[test]
fn delete_server_error_is_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        500,
        json!({"error": "INTERNAL", "message": "boom"}),
    )]);
    let run = run_cli(
        &["fn", "delete", "echo", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(run.stderr.contains("Control-plane HTTP 500"));
}

// ---------------------------------------------------------------------------
// Apply
// ---------------------------------------------------------------------------

#[test]
fn apply_posts_the_spec_and_stays_silent_on_201() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].target, "/v1/functions");
    assert_eq!(requests[0].header("content-type"), Some("application/json"));
    assert_eq!(requests[0].json(), apply_request_body());
}

#[test]
fn apply_accepts_json_spec_files() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.json",
        "{\"name\":\"echo\",\"image\":\"example/echo:1\",\"executionMode\":\"EXTERNAL\",\"endpointUrl\":\"http://127.0.0.1:1/echo\",\"maxRetries\":0}",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.requests()[0].json(), apply_request_body());
}

#[test]
fn apply_duplicate_with_same_effective_spec_is_a_noop() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "--file",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    assert_eq!(run.stderr, "");

    let requests = server.requests();
    let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
    assert_eq!(methods, ["POST", "GET"]);
    assert_eq!(requests[1].target, "/v1/functions/echo");
}

#[test]
fn apply_duplicate_with_a_different_image_is_refused_without_mutation() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, function_details("echo", "example/echo:2")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(run.stderr.starts_with("Error: "), "stderr: {}", run.stderr);
    assert!(
        run.stderr.contains("unsupported") && run.stderr.contains("different specification"),
        "stderr: {}",
        run.stderr
    );

    let requests = server.requests();
    let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
    assert_eq!(methods, ["POST", "GET"], "no DELETE/PATCH is allowed in M1");
}

#[test]
fn apply_does_not_overlook_supplied_resources() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
resources:
  requests:
    cpu: 0.5
    memoryMiB: 128
",
    );
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(200, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("different specification"),
        "stderr: {}",
        run.stderr
    );
    let methods: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.method.clone())
        .collect();
    assert_eq!(methods, ["POST", "GET"]);
}

#[test]
fn apply_retries_the_post_when_the_409_race_was_already_deleted() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", SPEC_YAML);
    let server = FakeServer::start(vec![
        FakeResponse::json(
            409,
            json!({"error": "FUNCTION_ALREADY_EXISTS", "message": "Function already exists"}),
        ),
        FakeResponse::json(
            404,
            json!({"error": "FUNCTION_NOT_FOUND", "message": "Function not found"}),
        ),
        FakeResponse::json(201, function_details("echo", "example/echo:1")),
    ]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "");
    let methods: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.method.clone())
        .collect();
    assert_eq!(methods, ["POST", "GET", "POST"]);
}

#[test]
fn apply_ignores_unknown_top_level_spec_fields_like_the_java_yaml_reader() {
    let home = TempDir::new();
    let spec = home.write(
        "spec.yaml",
        "\
name: echo
image: example/echo:1
executionMode: EXTERNAL
endpointUrl: http://127.0.0.1:1/echo
maxRetries: 0
futureField: ignored
",
    );
    let server = FakeServer::start(vec![FakeResponse::json(
        201,
        function_details("echo", "example/echo:1"),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let body = server.requests()[0].json();
    assert_eq!(body, apply_request_body());
    assert!(body.get("futureField").is_none());
}

#[test]
fn apply_rejects_malformed_yaml() {
    let home = TempDir::new();
    let spec = home.write("spec.yaml", "name: [\n");
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("Failed to read YAML"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

// ---------------------------------------------------------------------------
// Endpoint and config precedence
// ---------------------------------------------------------------------------

fn config_yaml(endpoint: &str) -> String {
    format!("currentContext: dev\ncontexts:\n  dev:\n    endpoint: {endpoint}\n")
}

#[test]
fn endpoint_precedence_is_cli_then_env_then_context() {
    let home = TempDir::new();
    let from_config = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let from_env = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let from_cli = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write("config.yaml", &config_yaml(&from_config.url()));

    let run = run_cli(
        &[
            "fn",
            "list",
            "--config",
            config.to_str().unwrap(),
            "--endpoint",
            &from_cli.url(),
        ],
        &[("NANOFAAS_ENDPOINT", Some(&from_env.url()))],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(from_cli.request_count(), 1);
    assert_eq!(from_env.request_count(), 0);
    assert_eq!(from_config.request_count(), 0);
}

#[test]
fn endpoint_env_overrides_the_selected_context() {
    let home = TempDir::new();
    let from_config = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let from_env = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write("config.yaml", &config_yaml(&from_config.url()));

    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[("NANOFAAS_ENDPOINT", Some(&from_env.url()))],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(from_env.request_count(), 1);
    assert_eq!(from_config.request_count(), 0);
}

#[test]
fn context_selection_is_env_then_current_context() {
    let home = TempDir::new();
    let dev = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let prod = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write(
        "config.yaml",
        &format!(
            "currentContext: dev\ncontexts:\n  dev:\n    endpoint: {}\n  prod:\n    endpoint: {}\n",
            dev.url(),
            prod.url()
        ),
    );

    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[("NANOFAAS_CONTEXT", Some("prod"))],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(prod.request_count(), 1);
    assert_eq!(dev.request_count(), 0);
}

#[test]
fn explicit_config_overrides_the_default_home_config() {
    let home = TempDir::new();
    let default_server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let explicit_server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    home.write(
        ".config/nanofaas/config.yaml",
        &config_yaml(&default_server.url()),
    );
    let explicit = home.write("explicit.yaml", &config_yaml(&explicit_server.url()));

    let run = run_cli(
        &["fn", "list", "--config", explicit.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(explicit_server.request_count(), 1);
    assert_eq!(default_server.request_count(), 0);
}

#[test]
fn config_unknown_fields_are_ignored() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(200, json!([]))]);
    let config = home.write(
        "config.yaml",
        &format!(
            "\
unknownTopLevel: ignored
currentContext: dev
contexts:
  dev:
    endpoint: {}
    unknownContextField: ignored
",
            server.url()
        ),
    );
    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(server.request_count(), 1);
}

#[test]
fn malformed_config_is_a_runtime_error() {
    let home = TempDir::new();
    let config = home.write("config.yaml", "currentContext: [\n");
    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("Failed to read config"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn invalid_endpoint_scheme_is_a_runtime_error() {
    let home = TempDir::new();
    let run = run_cli(
        &["fn", "list", "--endpoint", "ftp://127.0.0.1:1"],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(run.stderr.contains("scheme"), "stderr: {}", run.stderr);
}

#[test]
fn unavailable_endpoint_is_a_runtime_error() {
    let home = TempDir::new();
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve port");
    let addr = listener.local_addr().expect("reserved address");
    drop(listener);
    let endpoint = format!("http://{addr}");
    let run = run_cli(
        &["fn", "list", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("Failed to call control-plane"),
        "stderr: {}",
        run.stderr
    );
}

// ---------------------------------------------------------------------------
// Invoke
// ---------------------------------------------------------------------------

#[test]
fn invoke_sends_the_java_invocation_request_and_headers() {
    let home = TempDir::new();
    let body = invocation_response("e1", "success", 200);
    let server = FakeServer::start(vec![FakeResponse::json(200, body.clone())]);
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "{\"message\":\"hi\"}",
            "--timeout-ms",
            "1500",
            "--trace-id",
            "trace-1",
            "--idempotency-key",
            "idem-1",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &body);

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].target, "/v1/functions/echo:invoke");
    assert_eq!(requests[0].header("content-type"), Some("application/json"));
    assert_eq!(requests[0].header("x-timeout-ms"), Some("1500"));
    assert_eq!(requests[0].header("x-trace-id"), Some("trace-1"));
    assert_eq!(requests[0].header("idempotency-key"), Some("idem-1"));
    assert_eq!(
        requests[0].json(),
        invocation_request(json!({"message": "hi"}))
    );
}

#[test]
fn invoke_blank_trace_and_idempotency_headers_are_omitted() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "{}",
            "--trace-id",
            "",
            "--idempotency-key",
            "",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let request = &server.requests()[0];
    assert!(request.header("x-trace-id").is_none());
    assert!(request.header("idempotency-key").is_none());
}

#[test]
fn invoke_marked_404_prints_the_body_and_exits_1() {
    let home = TempDir::new();
    let body = invocation_response("e2", "error", 404);
    let server = FakeServer::start(vec![
        FakeResponse::json(404, body.clone()).header("X-NanoFaaS-Function-Status", "true"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 1);
    assert_stdout_json(&run, &body);
}

#[test]
fn invoke_platform_502_without_marker_is_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        502,
        json!({"error": "UPSTREAM", "message": "bad gateway"}),
    )]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(run.stdout.is_empty());
    assert!(
        run.stderr.contains("Control-plane HTTP 502"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn invoke_empty_204_with_marker_prints_status_code_only() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::new(204).header("X-NanoFaaS-Function-Status", "true"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, "{\"statusCode\":204}\n");
}

#[test]
fn invoke_empty_205_with_marker_synthesizes_the_envelope() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::new(205)
            .header("X-NanoFaaS-Function-Status", "true")
            .header("X-Execution-Id", "e3"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &synthesized_response(Some("e3"), "success", 205));
}

#[test]
fn invoke_empty_200_synthesizes_success_and_keeps_the_execution_id() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::new(200).header("X-Execution-Id", "e4")]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &synthesized_response(Some("e4"), "success", 200));
}

#[test]
fn invoke_marked_500_without_body_synthesizes_an_error_and_exits_1() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::new(500)
            .header("X-NanoFaaS-Function-Status", "true")
            .header("X-Execution-Id", "e5"),
    ]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 1);
    assert_stdout_json(&run, &synthesized_response(Some("e5"), "error", 500));
}

#[test]
fn invoke_http_200_error_envelope_still_exits_0() {
    let home = TempDir::new();
    let body = invocation_response("e6", "error", 500);
    let server = FakeServer::start(vec![FakeResponse::json(200, body.clone())]);
    let run = run_cli(
        &["invoke", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &body);
}

#[test]
fn invoke_reads_the_payload_from_a_file() {
    let home = TempDir::new();
    let input = home.write("input.json", "{\"from\":\"file\"}");
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let arg = format!("@{}", input.display());
    let run = run_cli(
        &["invoke", "echo", "-d", &arg, "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json(),
        invocation_request(json!({"from": "file"}))
    );
}

#[test]
fn invoke_reads_the_payload_from_stdin() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let run = run_cli(
        &["invoke", "echo", "-d", "@-", "--endpoint", &server.url()],
        &[],
        Some(b"{\"from\":\"stdin\"}"),
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].json(),
        invocation_request(json!({"from": "stdin"}))
    );
}

#[test]
fn invoke_rejects_invalid_json_without_calling_the_server() {
    let home = TempDir::new();
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &["invoke", "echo", "-d", "{", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("Invalid JSON input"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

#[test]
fn invoke_reports_a_missing_input_file() {
    let home = TempDir::new();
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "invoke",
            "echo",
            "-d",
            "@does-not-exist.json",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr
            .contains("Failed to read input: @does-not-exist.json"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn invoke_escapes_the_function_name_in_the_path() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        200,
        invocation_response("e1", "success", 200),
    )]);
    let run = run_cli(
        &["invoke", "a/b c", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        server.requests()[0].target,
        "/v1/functions/a%2Fb%20c:invoke"
    );
}

// ---------------------------------------------------------------------------
// Executions
// ---------------------------------------------------------------------------

#[test]
fn exec_get_prints_the_execution_json() {
    let home = TempDir::new();
    let body = execution_status();
    let server = FakeServer::start(vec![FakeResponse::json(200, body.clone())]);
    let run = run_cli(
        &["exec", "get", "e1", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_stdout_json(&run, &body);
    assert_eq!(server.requests()[0].method, "GET");
    assert_eq!(server.requests()[0].target, "/v1/executions/e1");
}

#[test]
fn exec_get_reports_a_missing_execution_as_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "EXECUTION_NOT_FOUND", "message": "not found"}),
    )]);
    let run = run_cli(
        &["exec", "get", "e1", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(run.stderr.contains("Control-plane HTTP 404"));
}

// ---------------------------------------------------------------------------
// Explicit M1 byte limits
// ---------------------------------------------------------------------------

#[test]
fn input_files_above_the_client_cap_are_rejected() {
    let home = TempDir::new();
    let input = home.sparse("huge.json", (MAX_BODY_BYTES + 1) as u64);
    let server = FakeServer::start(Vec::new());
    let arg = format!("@{}", input.display());
    let run = run_cli(
        &["invoke", "echo", "-d", &arg, "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("Input exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

#[test]
fn spec_files_above_the_client_cap_are_rejected() {
    let home = TempDir::new();
    let spec = home.sparse("huge.yaml", (MAX_BODY_BYTES + 1) as u64);
    let server = FakeServer::start(Vec::new());
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr.contains("Spec file exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
    assert_eq!(server.request_count(), 0);
}

#[test]
fn config_files_above_the_client_cap_are_rejected() {
    let home = TempDir::new();
    let config = home.sparse("huge-config.yaml", (MAX_BODY_BYTES + 1) as u64);
    let run = run_cli(
        &["fn", "list", "--config", config.to_str().unwrap()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr
            .contains("Config file exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
}

#[test]
fn oversized_response_bodies_are_rejected_with_a_clear_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::body(
        200,
        vec![b'x'; MAX_BODY_BYTES + 1],
    )]);
    let run = run_cli(
        &["fn", "list", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    assert!(
        run.stderr
            .contains("Response body exceeds 16777216-byte limit"),
        "stderr: {}",
        run.stderr
    );
}

// ---------------------------------------------------------------------------
// Explicit real registry integration, requiring a separately built server
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires cargo build -p nanofaas-control-plane"]
fn real_registry_process_roundtrip() {
    let binary = control_plane_binary().expect("build nanofaas-control-plane before this test");

    let home = TempDir::new();
    let api_addr = reserve_loopback_port();
    let management_addr = reserve_loopback_port();
    let mut server = ServerProcess(
        Command::new(binary)
            .env_clear()
            .args([
                "--experimental-in-memory",
                "--listen",
                &api_addr.to_string(),
                "--management-listen",
                &management_addr.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn control plane"),
    );

    wait_for_listener(&mut server.0, api_addr);

    let endpoint = format!("http://{api_addr}");
    let spec = home.write("spec.yaml", SPEC_YAML);

    let apply = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &endpoint,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&apply, 0);
    assert_eq!(apply.stdout, "");

    let list = run_cli(
        &["fn", "list", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&list, 0);
    assert_eq!(list.stdout, "echo\texample/echo:1\n");

    let get = run_cli(
        &["fn", "get", "echo", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&get, 0);
    let details: Value = serde_json::from_str(get.stdout.trim()).expect("get output JSON");
    assert_eq!(details["name"], "echo");
    assert_eq!(details["requestedExecutionMode"], "EXTERNAL");
    assert_eq!(details["effectiveExecutionMode"], "EXTERNAL");

    // Re-applying the same effective spec must be a no-op against the real
    // registry (POST 409 then GET) and stay silent.
    let repeat = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &endpoint,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&repeat, 0);
    assert_eq!(repeat.stdout, "");

    let delete = run_cli(
        &["fn", "delete", "echo", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&delete, 0);

    let missing = run_cli(
        &["fn", "get", "echo", "--endpoint", &endpoint],
        &[],
        None,
        home.path(),
    );
    assert_exit(&missing, 70);
    assert!(missing.stderr.contains("Function not found: echo"));
}

struct ServerProcess(Child);

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn reserve_loopback_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    let addr = listener.local_addr().expect("reserved address");
    drop(listener);
    addr
}

fn wait_for_listener(server: &mut Child, addr: SocketAddr) {
    let deadline = Instant::now() + SERVER_READY_TIMEOUT;
    loop {
        if let Ok(Some(status)) = server.try_wait() {
            let mut stderr = String::new();
            if let Some(mut pipe) = server.stderr.take() {
                let _ = pipe.read_to_string(&mut stderr);
            }
            panic!("control plane exited early with {status}: {stderr}");
        }
        if TcpStream::connect_timeout(&addr, Duration::from_millis(100)).is_ok() {
            return;
        }
        if Instant::now() >= deadline {
            let _ = server.kill();
            let _ = server.wait();
            panic!("control plane did not listen on {addr} in time");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn control_plane_binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("NANOFAAS_CONTROL_PLANE_BIN") {
        return Some(PathBuf::from(path));
    }
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target"));
    let candidate = target_dir.join("debug").join("nanofaas-control-plane");
    candidate.exists().then_some(candidate)
}

#[test]
fn apply_json_preserves_cpu_precision_and_scale() {
    assert_apply_cpu_lexemes(
        "json",
        r#"{"name":"echo","image":"echo:1","executionMode":"EXTERNAL","maxRetries":0,"resources":{"requests":{"cpu":1.000000000000000000001},"limits":{"cpu":0.1000}}}"#,
    );
}

#[test]
fn apply_yaml_preserves_cpu_precision_and_scale() {
    assert_apply_cpu_lexemes(
        "yaml",
        "name: echo\nimage: echo:1\nexecutionMode: EXTERNAL\nmaxRetries: 0\nresources:\n  requests:\n    cpu: 1.000000000000000000001\n  limits:\n    cpu: 0.1000\n",
    );
}

fn assert_apply_cpu_lexemes(extension: &str, text: &str) {
    let home = TempDir::new();
    let spec = home.write(&format!("precision.{extension}"), text);
    // The server rejects the invalid CPU; the CLI must not round it into a valid spec.
    let server = FakeServer::start(vec![FakeResponse::json(
        400,
        json!({"error":"VALIDATION_ERROR"}),
    )]);
    let run = run_cli(
        &[
            "fn",
            "apply",
            "-f",
            spec.to_str().unwrap(),
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 70);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let body = requests[0].json();
    assert_eq!(
        body["resources"]["requests"]["cpu"].to_string(),
        "1.000000000000000000001"
    );
    assert_eq!(body["resources"]["limits"]["cpu"].to_string(), "0.1000");
}
