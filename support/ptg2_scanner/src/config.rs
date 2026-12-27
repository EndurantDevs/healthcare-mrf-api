//! Environment-backed and request-scoped scanner settings.

use std::collections::HashMap;
use std::env;
use std::ffi::OsString;
use std::io;
use std::sync::{Arc, OnceLock, RwLock};

pub const READ_BUF_SIZE: usize = 8 * 1024 * 1024;
pub const DEFAULT_PROGRESS_BYTES: u64 = 256 * 1024 * 1024;
pub const DEFAULT_PROGRESS_OBJECTS: u64 = 2_000_000;
pub const DEFAULT_SPLIT_NEGOTIATED_RATES: usize = 8192;
pub const DEFAULT_COMPACT_RUST_WORKERS: usize = 16;
pub const DEFAULT_COMPACT_RUST_WORK_QUEUE: usize = 32;
pub const DEFAULT_COMPACT_COPY_ROTATE_BYTES: u64 = 128 * 1024 * 1024;
pub const DEFAULT_RAW_CHUNK_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_PARSE_IN_WORKERS: bool = true;
pub const DEFAULT_TOP_LEVEL_BYTE_SCAN: bool = true;
pub const DEFAULT_MANIFEST_MERGE_CHUNK_BYTES: usize = 512 * 1024 * 1024;
pub const DEFAULT_MANIFEST_MERGE_SORT_WORKERS: usize = 1;

pub struct MergeManifestCopyArgs {
    pub kind: String,
    pub output_path: String,
    pub input_paths: Vec<String>,
    pub chunk_max_bytes: usize,
    pub sort_workers: usize,
}

pub fn parse_merge_manifest_copy_args<I>(args: I) -> io::Result<MergeManifestCopyArgs>
where
    I: Iterator<Item = String>,
{
    const USAGE: &str = "usage: ptg2_scanner --merge-manifest-copy [--chunk-bytes <bytes>] [--sort-workers <workers>] <kind> <output_path> <input_path>...";
    let mut chunk_max_bytes = DEFAULT_MANIFEST_MERGE_CHUNK_BYTES;
    let mut sort_workers = DEFAULT_MANIFEST_MERGE_SORT_WORKERS;
    let mut remaining = args.peekable();
    while let Some(flag) = remaining.peek().map(String::as_str) {
        if flag == "--chunk-bytes" {
            let _ = remaining.next();
            let raw = remaining
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, USAGE))?;
            chunk_max_bytes = raw
                .parse::<usize>()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, USAGE))?;
        } else if flag == "--sort-workers" {
            let _ = remaining.next();
            let raw = remaining
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, USAGE))?;
            sort_workers = raw
                .parse::<usize>()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, USAGE))?;
        } else {
            break;
        }
    }
    let kind = remaining
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, USAGE))?;
    if !matches!(
        kind.as_str(),
        "manifest_serving"
            | "manifest_lean_serving"
            | "price_atom"
            | "price_set_atom"
            | "provider_group_member"
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "manifest copy merge kind must be manifest_serving, manifest_lean_serving, price_atom, price_set_atom, or provider_group_member",
        ));
    }
    let output_path = remaining
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, USAGE))?;
    Ok(MergeManifestCopyArgs {
        kind,
        output_path,
        input_paths: remaining.collect(),
        chunk_max_bytes,
        sort_workers,
    })
}

struct RequestEnvState {
    bindings: HashMap<String, String>,
    isolated_prefixes: &'static [&'static str],
}

impl RequestEnvState {
    fn isolates(&self, name: &str) -> bool {
        self.isolated_prefixes
            .iter()
            .any(|prefix| name.starts_with(prefix))
    }
}

fn active_request_env() -> &'static RwLock<Option<Arc<RequestEnvState>>> {
    static ACTIVE: OnceLock<RwLock<Option<Arc<RequestEnvState>>>> = OnceLock::new();
    ACTIVE.get_or_init(|| RwLock::new(None))
}

pub struct ScopedRequestEnv {
    previous: Option<Arc<RequestEnvState>>,
}

impl Drop for ScopedRequestEnv {
    fn drop(&mut self) {
        if let Ok(mut guard) = active_request_env().write() {
            *guard = self.previous.take();
        }
    }
}

pub fn install_request_env(
    bindings: HashMap<String, String>,
    isolated_prefixes: &'static [&'static str],
) -> ScopedRequestEnv {
    let state = Arc::new(RequestEnvState {
        bindings,
        isolated_prefixes,
    });
    let mut guard = active_request_env().write().unwrap();
    let previous = guard.replace(state);
    ScopedRequestEnv { previous }
}

pub fn read_var_os(name: &str) -> Option<OsString> {
    if let Some(state) = active_request_env().read().unwrap().as_ref() {
        if let Some(value) = state.bindings.get(name) {
            return Some(OsString::from(value));
        }
        if state.isolates(name) {
            return None;
        }
    }
    env::var_os(name)
}

pub fn read_var(name: &str) -> Result<String, env::VarError> {
    match read_var_os(name) {
        Some(value) => value.into_string().map_err(env::VarError::NotUnicode),
        None => Err(env::VarError::NotPresent),
    }
}

fn positive_usize(value: Option<&str>, default_value: usize) -> usize {
    value
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default_value)
}

fn usize_allow_zero(value: Option<&str>, default_value: usize) -> usize {
    value
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default_value)
}

fn bool_value(value: Option<&str>, default_value: bool) -> bool {
    match value.map(|value| value.trim().to_ascii_lowercase()) {
        Some(value) if matches!(value.as_str(), "1" | "true" | "yes" | "on") => true,
        Some(value) if matches!(value.as_str(), "0" | "false" | "no" | "off") => false,
        _ => default_value,
    }
}

pub fn split_interval(name: &str, default_value: usize) -> usize {
    let value = read_var(name).ok();
    positive_usize(value.as_deref(), default_value)
}

pub fn progress_interval(name: &str, default_value: u64) -> u64 {
    read_var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default_value)
}

pub fn env_usize(name: &str, default_value: usize) -> usize {
    let value = read_var(name).ok();
    positive_usize(value.as_deref(), default_value)
}

pub fn env_usize_allow_zero(name: &str, default_value: usize) -> usize {
    let value = read_var(name).ok();
    usize_allow_zero(value.as_deref(), default_value)
}

pub fn env_bool(name: &str, default_value: bool) -> bool {
    let value = read_var(name).ok();
    bool_value(value.as_deref(), default_value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_usize_uses_positive_integer_or_default() {
        assert_eq!(positive_usize(Some("12"), 4), 12);
        assert_eq!(positive_usize(Some("0"), 4), 4);
        assert_eq!(positive_usize(Some("nope"), 4), 4);
    }

    #[test]
    fn env_usize_allow_zero_preserves_explicit_disable() {
        assert_eq!(usize_allow_zero(Some("0"), 4), 0);
        assert_eq!(usize_allow_zero(Some("12"), 4), 12);
        assert_eq!(usize_allow_zero(Some("nope"), 4), 4);
    }

    #[test]
    fn env_bool_accepts_common_true_false_tokens() {
        assert!(bool_value(Some("yes"), false));
        assert!(!bool_value(Some("off"), true));
        assert!(bool_value(Some("unknown"), true));
    }

    #[test]
    fn parse_in_workers_defaults_on_but_can_be_disabled() {
        assert!(bool_value(None, DEFAULT_PARSE_IN_WORKERS));
        assert!(!bool_value(Some("false"), DEFAULT_PARSE_IN_WORKERS));
    }

    #[test]
    fn top_level_byte_scan_defaults_on_but_can_be_disabled() {
        assert!(bool_value(None, DEFAULT_TOP_LEVEL_BYTE_SCAN));
        assert!(!bool_value(Some("false"), DEFAULT_TOP_LEVEL_BYTE_SCAN));
    }

    #[test]
    fn scanner_chunk_defaults_are_promoted_and_can_be_overridden() {
        assert_eq!(DEFAULT_COMPACT_RUST_WORKERS, 16);
        assert_eq!(DEFAULT_COMPACT_RUST_WORK_QUEUE, 32);
        assert_eq!(DEFAULT_SPLIT_NEGOTIATED_RATES, 8192);
        assert_eq!(DEFAULT_RAW_CHUNK_BYTES, 33_554_432);
        assert_eq!(
            positive_usize(Some("4096"), DEFAULT_SPLIT_NEGOTIATED_RATES),
            4096
        );
        assert_eq!(
            positive_usize(Some("16777216"), DEFAULT_RAW_CHUNK_BYTES),
            16_777_216
        );
    }
}
