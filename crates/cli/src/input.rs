use crate::CliError;
use std::fmt::Write as _;
use std::io::Read;
use std::path::Path;

/// Declared M1 bound for a control-plane response body.
pub const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Declared M1 bound for an invocation payload read from a file or stdin.
pub const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
/// Declared M1 bound for a function spec file.
pub const MAX_SPEC_BYTES: usize = 16 * 1024 * 1024;

pub fn read_file_capped(
    path: &Path,
    limit: usize,
    io_message: String,
    cap_message: String,
) -> Result<Vec<u8>, CliError> {
    let file = std::fs::File::open(path).map_err(|_| CliError::Runtime(io_message.clone()))?;
    read_capped(file, limit, &io_message, cap_message)
}

pub fn read_stdin_capped(
    limit: usize,
    io_message: String,
    cap_message: String,
) -> Result<Vec<u8>, CliError> {
    read_capped(std::io::stdin().lock(), limit, &io_message, cap_message)
}

fn read_capped<R: Read>(
    reader: R,
    limit: usize,
    io_message: &str,
    cap_message: String,
) -> Result<Vec<u8>, CliError> {
    let mut limited = reader.take(limit as u64 + 1);
    let mut buffer = Vec::new();
    limited
        .read_to_end(&mut buffer)
        .map_err(|_| CliError::Runtime(io_message.to_string()))?;
    if buffer.len() > limit {
        return Err(CliError::Runtime(cap_message));
    }
    Ok(buffer)
}

/// Reads `data` as JSON, supporting the Java CLI's `@file` and `@-` forms.
pub fn read_json_input(data: &str) -> Result<serde_json::Value, CliError> {
    let bytes = if let Some(reference) = data.strip_prefix('@') {
        if reference == "-" {
            read_stdin_capped(
                MAX_INPUT_BYTES,
                "Failed to read input: @-".to_string(),
                input_cap_message(),
            )?
        } else {
            read_file_capped(
                Path::new(reference),
                MAX_INPUT_BYTES,
                format!("Failed to read input: {data}"),
                input_cap_message(),
            )?
        }
    } else {
        data.as_bytes().to_vec()
    };
    serde_json::from_slice(&bytes).map_err(|_| CliError::Runtime("Invalid JSON input".to_string()))
}

fn input_cap_message() -> String {
    format!("Input exceeds {MAX_INPUT_BYTES}-byte limit")
}

/// Percent-encodes one path segment exactly like Java's `URLEncoder.encode`
/// followed by replacing `+` with `%20`. `*` stays literal, `~` is escaped.
pub fn encode_path_segment(segment: &str) -> String {
    let mut encoded = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => {
                encoded.push(char::from(byte));
            }
            b' ' => encoded.push_str("%20"),
            _ => {
                let _ = write!(encoded, "%{byte:02X}");
            }
        }
    }
    encoded
}
