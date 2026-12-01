mod client;
mod config;
mod input;
mod spec;

use client::{ClientError, ControlPlaneClient};
use config::GlobalOptions;
use std::path::PathBuf;
use std::process::ExitCode;

const HELP_ROOT: &str = "\
Usage: nanofaas [--config <path>] [--endpoint <url>] <command> [<args>]

Commands:
  fn       Manage registered functions.
  invoke   Invoke a function synchronously.
  exec     Inspect executions.

Options:
  --config <path>    Config file (default: ~/.config/nanofaas/config.yaml).
  --endpoint <url>   Control-plane base URL (overrides config/env).
  -h, --help         Show this help.
";

const HELP_FN: &str = "\
Usage: nanofaas fn <subcommand> [<args>]

Subcommands:
  apply    Create a function from a YAML/JSON spec.
  list     List registered functions.
  get      Get function details by name.
  delete   Delete a function by name.
";

const HELP_APPLY: &str = "\
Usage: nanofaas fn apply -f <path> [--endpoint <url>] [--config <path>]

Options:
  -f, --file <path>   Function YAML/JSON spec (required).
  -h, --help          Show this help.

--replace is not available until M5.
";

const HELP_LIST: &str = "\
Usage: nanofaas fn list [--endpoint <url>] [--config <path>]

Prints NAME<TAB>IMAGE for each registered function.
";

const HELP_GET: &str = "\
Usage: nanofaas fn get <name> [--endpoint <url>] [--config <path>]

Prints the function details as JSON.
";

const HELP_DELETE: &str = "\
Usage: nanofaas fn delete <name> [--endpoint <url>] [--config <path>]

Deleting a missing function is a success.
";

const HELP_INVOKE: &str = "\
Usage: nanofaas invoke <name> -d <data> [options]

Options:
  -d, --data <data>          JSON payload, @file, or @- for stdin (required).
  --timeout-ms <millis>      X-Timeout-Ms header.
  --trace-id <id>            X-Trace-Id header.
  --idempotency-key <key>    Idempotency-Key header.
  --endpoint <url>           Control-plane base URL.
  --config <path>            Config file.
";

const HELP_EXEC: &str = "\
Usage: nanofaas exec <subcommand> [<args>]

Subcommands:
  get      Get execution status/result by id.
";

const HELP_EXEC_GET: &str = "\
Usage: nanofaas exec get <execution-id> [--endpoint <url>] [--config <path>]

Prints the execution status JSON.
--watch, --interval and --timeout are not available until M5.
";

#[derive(Debug)]
enum CliError {
    Usage(String),
    Runtime(String),
}

#[derive(Debug, Clone, Copy)]
enum State {
    Root,
    Fn,
    FnApply,
    FnList,
    FnGet,
    FnDelete,
    Invoke,
    Exec,
    ExecGet,
}

#[derive(Debug)]
struct Parsed {
    globals: GlobalOptions,
    command: Command,
}

#[derive(Debug)]
enum Command {
    Help(&'static str),
    FnApply {
        file: PathBuf,
    },
    FnList,
    FnGet {
        name: String,
    },
    FnDelete {
        name: String,
    },
    Invoke {
        name: String,
        data: String,
        timeout_ms: Option<i64>,
        trace_id: Option<String>,
        idempotency_key: Option<String>,
    },
    ExecGet {
        execution_id: String,
    },
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code as u8),
        Err(CliError::Usage(message)) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
        Err(CliError::Runtime(message)) => {
            eprintln!("Error: {message}");
            ExitCode::from(70)
        }
    }
}

fn run() -> Result<i32, CliError> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Parsed { globals, command } = parse_args(&args)?;

    match command {
        Command::Help(text) => {
            print!("{text}");
            Ok(0)
        }
        Command::FnApply { file } => {
            let desired = spec::parse_spec(&file)?;
            run_http(&globals, |client| async move {
                client
                    .apply(&desired)
                    .await
                    .map(|()| 0)
                    .map_err(ClientError::into_cli)
            })
        }
        Command::FnList => run_http(&globals, |client| async move {
            let functions = client
                .list_functions()
                .await
                .map_err(ClientError::into_cli)?;
            for function in functions {
                let name = function.name.as_deref().unwrap_or("null");
                let image = function.image.as_deref().unwrap_or("null");
                println!("{name}\t{image}");
            }
            Ok(0)
        }),
        Command::FnGet { name } => run_http(&globals, |client| async move {
            match client
                .get_function_or_null(&name)
                .await
                .map_err(ClientError::into_cli)?
            {
                Some(details) => {
                    let json = serde_json::to_string(&details).map_err(|error| {
                        CliError::Runtime(format!("Failed to serialize JSON: {error}"))
                    })?;
                    println!("{json}");
                    Ok(0)
                }
                None => Err(CliError::Runtime(format!("Function not found: {name}"))),
            }
        }),
        Command::FnDelete { name } => run_http(&globals, |client| async move {
            client
                .delete_function(&name)
                .await
                .map_err(ClientError::into_cli)?;
            Ok(0)
        }),
        Command::Invoke {
            name,
            data,
            timeout_ms,
            trace_id,
            idempotency_key,
        } => {
            let input = input::read_json_input(&data)?;
            run_http(&globals, |client| async move {
                let outcome = client
                    .invoke_sync(
                        &name,
                        input,
                        idempotency_key.as_deref(),
                        trace_id.as_deref(),
                        timeout_ms,
                    )
                    .await
                    .map_err(ClientError::into_cli)?;
                if outcome.http_status == 204 {
                    println!("{{\"statusCode\":204}}");
                } else {
                    let json = serde_json::to_string(&outcome.response).map_err(|error| {
                        CliError::Runtime(format!("Failed to serialize JSON: {error}"))
                    })?;
                    println!("{json}");
                }
                Ok(if (200..=299).contains(&outcome.http_status) {
                    0
                } else {
                    1
                })
            })
        }
        Command::ExecGet { execution_id } => run_http(&globals, |client| async move {
            let body = client
                .get_execution_json(&execution_id)
                .await
                .map_err(ClientError::into_cli)?;
            let text = String::from_utf8_lossy(&body);
            println!("{}", text.trim());
            Ok(0)
        }),
    }
}

fn run_http<F, Fut>(globals: &GlobalOptions, operation: F) -> Result<i32, CliError>
where
    F: FnOnce(ControlPlaneClient) -> Fut,
    Fut: std::future::Future<Output = Result<i32, CliError>>,
{
    let endpoint = config::resolve_endpoint(globals)?;
    let client = ControlPlaneClient::new(endpoint)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::Runtime(format!("Failed to create Tokio runtime: {error}")))?;
    runtime.block_on(operation(client))
}

fn parse_args(args: &[String]) -> Result<Parsed, CliError> {
    let mut globals = GlobalOptions::default();
    let mut state = State::Root;
    let mut file: Option<PathBuf> = None;
    let mut data: Option<String> = None;
    let mut timeout_ms: Option<i64> = None;
    let mut trace_id: Option<String> = None;
    let mut idempotency_key: Option<String> = None;
    let mut name: Option<String> = None;
    let mut execution_id: Option<String> = None;

    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];

        if argument == "--help" || argument == "-h" {
            return Ok(Parsed {
                globals,
                command: Command::Help(help_for(state)),
            });
        }
        if consume_global(args, &mut index, &mut globals)? {
            continue;
        }

        match state {
            State::Root => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                match argument.as_str() {
                    "fn" => state = State::Fn,
                    "invoke" => state = State::Invoke,
                    "exec" => state = State::Exec,
                    _ => {
                        return Err(CliError::Usage(format!("Unknown command: '{argument}'")));
                    }
                }
            }
            State::Fn => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                match argument.as_str() {
                    "apply" => state = State::FnApply,
                    "list" => state = State::FnList,
                    "get" => state = State::FnGet,
                    "delete" => state = State::FnDelete,
                    _ => {
                        return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'")));
                    }
                }
            }
            State::FnApply => {
                if argument == "-f" || argument == "--file" {
                    file = Some(PathBuf::from(take_value(args, &mut index, argument)?));
                    continue;
                }
                if let Some(value) = argument.strip_prefix("--file=") {
                    file = Some(PathBuf::from(value));
                } else if let Some(value) = argument.strip_prefix("-f=") {
                    file = Some(PathBuf::from(value));
                } else if argument == "--replace" {
                    return Err(unsupported("--replace", "destructive replacement is"));
                } else if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::FnList => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
            }
            State::FnGet | State::FnDelete => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                if name.is_none() {
                    name = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::Invoke => {
                if argument == "-d" || argument == "--data" {
                    data = Some(take_value(args, &mut index, argument)?);
                    continue;
                }
                if let Some(value) = argument.strip_prefix("--data=") {
                    data = Some(value.to_string());
                } else if let Some(value) = argument.strip_prefix("-d=") {
                    data = Some(value.to_string());
                } else if argument == "--timeout-ms" {
                    let value = take_value(args, &mut index, "--timeout-ms")?;
                    timeout_ms = Some(parse_timeout(&value)?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--timeout-ms=") {
                    timeout_ms = Some(parse_timeout(value)?);
                } else if argument == "--trace-id" {
                    trace_id = Some(take_value(args, &mut index, "--trace-id")?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--trace-id=") {
                    trace_id = Some(value.to_string());
                } else if argument == "--idempotency-key" {
                    idempotency_key = Some(take_value(args, &mut index, "--idempotency-key")?);
                    continue;
                } else if let Some(value) = argument.strip_prefix("--idempotency-key=") {
                    idempotency_key = Some(value.to_string());
                } else if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                } else if name.is_none() {
                    name = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
            State::Exec => {
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                match argument.as_str() {
                    "get" => state = State::ExecGet,
                    _ => {
                        return Err(CliError::Usage(format!("Unknown subcommand: '{argument}'")));
                    }
                }
            }
            State::ExecGet => {
                if argument == "--watch" || argument.starts_with("--watch=") {
                    return Err(unsupported("--watch", "execution watching is"));
                }
                if argument == "--interval" || argument.starts_with("--interval=") {
                    return Err(unsupported("--interval", "execution watching is"));
                }
                if argument == "--timeout" || argument.starts_with("--timeout=") {
                    return Err(unsupported("--timeout", "execution watching is"));
                }
                if argument.starts_with('-') {
                    return Err(unknown_option(argument));
                }
                if execution_id.is_none() {
                    execution_id = Some(argument.clone());
                } else {
                    return Err(CliError::Usage(format!("Unmatched argument: '{argument}'")));
                }
            }
        }

        index += 1;
    }

    match state {
        State::Root => Err(CliError::Usage("Missing required command".to_string())),
        State::Fn | State::Exec => Err(CliError::Usage("Missing required subcommand".to_string())),
        State::FnApply => {
            let Some(file) = file else {
                return Err(CliError::Usage(
                    "Missing required option: '--file'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::FnApply { file },
            })
        }
        State::FnList => Ok(Parsed {
            globals,
            command: Command::FnList,
        }),
        State::FnGet => {
            let Some(name) = name else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<name>'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::FnGet { name },
            })
        }
        State::FnDelete => {
            let Some(name) = name else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<name>'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::FnDelete { name },
            })
        }
        State::Invoke => {
            let Some(name) = name else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<name>'".to_string(),
                ));
            };
            let Some(data) = data else {
                return Err(CliError::Usage(
                    "Missing required option: '--data'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::Invoke {
                    name,
                    data,
                    timeout_ms,
                    trace_id,
                    idempotency_key,
                },
            })
        }
        State::ExecGet => {
            let Some(execution_id) = execution_id else {
                return Err(CliError::Usage(
                    "Missing required parameter: '<execution-id>'".to_string(),
                ));
            };
            Ok(Parsed {
                globals,
                command: Command::ExecGet { execution_id },
            })
        }
    }
}

fn consume_global(
    args: &[String],
    index: &mut usize,
    globals: &mut GlobalOptions,
) -> Result<bool, CliError> {
    let argument = &args[*index];
    if argument == "--config" {
        globals.config = Some(take_value(args, index, "--config")?);
        return Ok(true);
    }
    if let Some(value) = argument.strip_prefix("--config=") {
        globals.config = Some(value.to_string());
        *index += 1;
        return Ok(true);
    }
    if argument == "--endpoint" {
        globals.endpoint = Some(take_value(args, index, "--endpoint")?);
        return Ok(true);
    }
    if let Some(value) = argument.strip_prefix("--endpoint=") {
        globals.endpoint = Some(value.to_string());
        *index += 1;
        return Ok(true);
    }
    Ok(false)
}

fn take_value(args: &[String], index: &mut usize, option: &str) -> Result<String, CliError> {
    let value = args
        .get(*index + 1)
        .ok_or_else(|| CliError::Usage(format!("Missing value for option '{option}'")))?;
    *index += 2;
    Ok(value.clone())
}

fn parse_timeout(value: &str) -> Result<i64, CliError> {
    value.parse::<i64>().map_err(|_| {
        CliError::Usage(format!(
            "Invalid value for option '--timeout-ms': '{value}'"
        ))
    })
}

fn unknown_option(argument: &str) -> CliError {
    CliError::Usage(format!("Unknown option: '{argument}'"))
}

fn unsupported(option: &str, feature: &str) -> CliError {
    CliError::Usage(format!(
        "Unsupported option '{option}': {feature} not implemented until M5"
    ))
}

fn help_for(state: State) -> &'static str {
    match state {
        State::Root => HELP_ROOT,
        State::Fn => HELP_FN,
        State::FnApply => HELP_APPLY,
        State::FnList => HELP_LIST,
        State::FnGet => HELP_GET,
        State::FnDelete => HELP_DELETE,
        State::Invoke => HELP_INVOKE,
        State::Exec => HELP_EXEC,
        State::ExecGet => HELP_EXEC_GET,
    }
}
