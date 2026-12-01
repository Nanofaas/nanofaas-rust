# Rust CLI progress — Task 3

Date: 2026-12-01. Baseline Java: `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.
Status: **partial M1 CLI slice**. This is not Task 3 final acceptance: the
control-plane invocation changes are still under review in Task 2b, so
invocation is verified against a real TCP fake, not the Rust server.

## Workspace

- `crates/cli` — package `nanofaas-cli`, binary `nanofaas`.
- It depends only on `crates/protocol`, `serde`, `serde_json`, `serde_yaml`,
  `reqwest` 0.13 (`default-features = false`, `rustls`, `json`) and Tokio
  (current-thread runtime). It does not depend on the server crate and adds no
  CLI/TLS dependency to the core control-plane binary.
- A hand-written parser implements the public
  subset and rejects everything else.

## Implemented public subset

- `fn apply -f/--file <path>` — YAML or JSON spec.
- `fn list`.
- `fn get <name>`.
- `fn delete <name>`.
- `invoke <name> -d/--data <json|@file|@->` with `--timeout-ms`, `--trace-id`
  and `--idempotency-key`.
- `exec get <execution-id>` (single shot).
- `--endpoint`, `--config` and `--help` are accepted at the root and at
  inherited positions (for example `nanofaas --endpoint U fn list`,
  `nanofaas fn --endpoint U list`, `nanofaas fn list --endpoint U`).

Explicitly rejected as invalid CLI usage (exit 2):

- Unsupported commands (`deploy`, `enqueue`, `controlplane`, `fn update`,
  `fn test`, `fn replicas`, `exec watch`, …).
- `fn apply --replace` (destructive replacement is M5).
- `exec get --watch`, `--interval`, `--timeout` (execution watching is M5).
- Any unknown option or extra positional argument.

## Configuration and endpoint precedence

- Endpoint: `--endpoint` > `NANOFAAS_ENDPOINT` > selected context
  `endpoint` > `http://localhost:8080`.
- Context selection: `NANOFAAS_CONTEXT` > `currentContext`.
- Default config path: `~/.config/nanofaas/config.yaml` (resolved from `HOME`).
  An explicit `--config` overrides it.
- Config is read-only; there is no context management. Unknown config fields
  are ignored, as in the Java `ConfigStore`.
- The endpoint must parse as an `http`/`https` URL with a host. Query and
  fragment are dropped when requests are built; the base path is preserved.
  Credentials embedded in the endpoint are redacted from error messages.

## Output and exit codes

- `fn list` prints `NAME<TAB>IMAGE` per line.
- `fn get` prints the function details as JSON; a 404 becomes
  `Error: Function not found: NAME` (exit 70).
- `fn apply` and `fn delete` are silent on success.
- `fn delete` treats 404 as an idempotent success.
- `exec get` prints the execution JSON returned by the server (validated as
  JSON) and exits 0; non-200 is a runtime error (exit 70).
- Runtime/transport/server errors go to stderr as `Error: ...` and exit 70.
- Invalid CLI usage exits 2; help exits 0.

## Apply semantics (partial)

Java `FunctionApplier` supports mutable PATCH and destructive replacement.
The Rust M1 slice intentionally implements only:

1. `POST /v1/functions` (create).
2. On `409`, `GET /v1/functions/{name}`.
3. If the existing effective mode is EXTERNAL and every supplied field matches
   the existing function, treat the apply as a no-op.
4. Otherwise reject explicitly as an unsupported M1 update (exit 70). No
   `DELETE` or `PATCH` request is issued.
5. If the `GET` after the 409 returns 404, re-issue the create once, matching
   the Java race-recovery path.

Omitted fields are ignored in the comparison, so server-resolved defaults
(`command=[]`, `env={}`, `timeoutMs=30000`, `concurrency=4`, `queueSize=100`)
do not produce a false difference. Every supplied field, including
`resources`, scaling, runtime, pull secrets and offload, is compared.
`requestedExecutionMode` must match and `effectiveExecutionMode` must be
EXTERNAL. Replacement, rollback and full mutable PATCH remain M5/M2 work.

Note that the current Rust registry refuses an effective `maxRetries > 0`, so a
successful real-registry apply must supply `maxRetries: 0` in the spec.

## Invocation semantics

- Body: Java-shaped `{"input": <json>, "metadata": null, "headers": null}`;
  `Content-Type: application/json`.
- `Idempotency-Key` and `X-Trace-Id` are sent only when non-blank;
  `X-Timeout-Ms` is sent when supplied.
- Management timeout 30 s; invoke timeout 300 s.
- HTTP 200 is accepted without a function-status marker. Any other status is
  accepted only when `X-NanoFaaS-Function-Status` parses as `true`.
- A non-200 without the marker is a runtime error (exit 70).
- A marked 4xx/5xx prints the invocation JSON and exits 1; any 2xx exits 0
  (including a 200 carrying an error envelope).
- Empty bodies synthesize the Java envelope from the status and
  `X-Execution-Id`. A 204 prints exactly `{"statusCode":204}`. A marked empty
  205 prints the synthesized envelope with `statusCode: 205` and exits 0.

## Explicit M1 limits

Declared 16 MiB caps, with clear errors:

- control-plane response body;
- invocation input from `@file` or `@-`;
- function spec file;
- config file.

Paths are percent-encoded as path segments with Java `URLEncoder` semantics
(space as `%20`, `/` as `%2F`, UTF-8 bytes escaped). Function and execution ids
are never interpolated unescaped.

## Tests run locally

All tests use loopback only. The CLI suite spawns the real `nanofaas` child
binary and a real TCP fake control plane, asserting method, path, body, headers,
stdout, stderr and exit code.

- `cargo test -p nanofaas-cli --locked` — 54 passed, one explicit integration test ignored. Covers help and usage
  errors, unsupported M5 flags, list/get/delete, escaped names, endpoint base
  path, endpoint/config precedence (CLI > env > context, explicit `--config`,
  context selection), YAML/JSON spec parsing with unknown top-level fields,
  `@file`/`@-` input, apply create/no-op/refused-change/no-DELETE-or-PATCH,
  apply race recovery, delete 404, marked 404 vs platform 502, 200 error
  envelope, empty 204/205/200 and marked 500, malformed input/config/spec,
  unavailable endpoint, invalid scheme, and all four 16 MiB caps.
- The same suite includes `real_registry_process_roundtrip`,
  which spawns the workspace `nanofaas-control-plane` binary with
  `env_clear()` on reserved loopback ports and verifies apply/list/get/re-apply
  no-op/delete/get-missing against the real registry.
- `cargo test --workspace --locked` — CLI 54 passed, one explicit integration test ignored; existing control-plane
  suite remains at 20 passed (1 fixture + 12 registry + 7 process).
- `cargo fmt --all -- --check` — clean.
- `cargo clippy --workspace --all-targets --locked -- -D warnings` — clean.

Codex independently reproduced CPU precision loss in both JSON and YAML specs,
added two failing regressions, and corrected parsing. CPU quantities now retain
all decimal digits and trailing zeroes in both `resources.requests` and
`resources.limits`. JSON bypasses the YAML float conversion; YAML CPU scalar
text is preserved separately before constructing the exact JSON number.

The real registry integration is explicitly marked `#[ignore]`, so an unavailable
server binary cannot silently count as a passed integration. It was separately
run and passed on the local server binary. Its child process is cleaned up even
if an assertion fails. Reproduce with:

```bash
cargo build -p nanofaas-control-plane --locked
cargo test -p nanofaas-cli --locked real_registry_process_roundtrip -- --ignored --exact
```

This gives 55 CLI tests executed and passed overall. Evidence is in
`.local/task3-tests.txt` and `.local/task3-independent-checks.txt` (not committed).

## Known gaps (explicit)

- Invocation (`:invoke`) is still under review in the Rust server. The CLI
  client and its HTTP/exit semantics are verified only against the controlled
  fake; no Task 3 final acceptance is claimed from that.
- `exec get` prints the server's JSON body rather than re-serializing a typed
  `ExecutionStatus`; pretty-printed or unknown-field bodies can therefore differ
  from Java CLI output.
- Invocation output objects are re-serialized through `serde_json::Value`
  without `preserve_order`, so nested object key order may differ from Jackson
  while remaining semantically identical.
- Unknown fields inside nested spec objects (resources, scaling, offload) are
  rejected by the protocol types' `deny_unknown_fields`, whereas the Java YAML
  reader ignores unknown properties at every level. Top-level spec unknown
  fields are ignored like Java.
- Java `FunctionApplier` image-error code mapping
  (`IMAGE_NOT_FOUND`, `IMAGE_PULL_AUTH_REQUIRED`, `IMAGE_REGISTRY_UNAVAILABLE`)
  is not ported; those responses surface as the generic control-plane HTTP
  error.
- `--timeout-ms` is parsed as `i64`, while Picocli converts to Java `Integer`;
  out-of-range values differ only outside the practical range.
- The default endpoint (`http://localhost:8080`) is covered by resolution code
  but not by an integration test, to avoid depending on port 8080 being free.
- HTTPS/TLS behaviour is compiled in via rustls but no HTTPS integration test
  was run locally.
- The registry is still volatile and Task 2b dispatch/lifecycle is pending;
  Codex will run the full server integration once Task 2b is accepted.
