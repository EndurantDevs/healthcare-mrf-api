//! Typed JSON request file contract for `ptg2_scanner --compact-serving --request-file`.

use crate::config::install_request_env;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::Path;

pub const COMPACT_REQUEST_CONTRACT_VERSION: u32 = 1;
const MAX_REQUEST_FILE_BYTES: u64 = 4 * 1024 * 1024;
const ISOLATED_ENV_PREFIXES: &[&str] = &["HLTHPRT_PTG2_"];

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CompactScannerOutputs {
    pub compact_serving_copy_path: Option<String>,
    pub procedure_copy_path: Option<String>,
    pub price_code_set_copy_path: Option<String>,
    pub price_atom_copy_path: Option<String>,
    pub price_set_entry_copy_path: Option<String>,
    pub provider_set_copy_path: Option<String>,
    pub provider_group_member_copy_path: Option<String>,
    pub provider_set_component_copy_path: Option<String>,
    pub provider_set_entry_copy_path: Option<String>,
    pub provider_entry_component_copy_path: Option<String>,
    pub manifest_serving_copy_path: Option<String>,
    pub manifest_lean_serving_copy_path: Option<String>,
    pub manifest_provider_forward_sidecar_path: Option<String>,
    pub manifest_provider_inverted_sidecar_path: Option<String>,
    pub manifest_provider_set_component_sidecar_path: Option<String>,
    pub manifest_provider_component_group_sidecar_path: Option<String>,
    pub manifest_provider_group_tax_identity_sidecar_path: Option<String>,
    pub manifest_provider_group_tax_identity_v2_sidecar_path: Option<String>,
    pub manifest_provider_npi_sidecar_path: Option<String>,
    pub manifest_price_forward_sidecar_path: Option<String>,
    pub manifest_price_atom_copy_path: Option<String>,
    pub manifest_price_set_atom_copy_path: Option<String>,
    pub manifest_price_set_summary_copy_path: Option<String>,
    pub manifest_provider_group_member_copy_path: Option<String>,
    pub manifest_code_count_copy_path: Option<String>,
    pub manifest_provider_set_dictionary_copy_path: Option<String>,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CompactScannerSettings {
    pub rust_workers: Option<usize>,
    pub rust_work_queue: Option<usize>,
    pub rust_event_queue: Option<usize>,
    pub rust_split_negotiated_rates: Option<usize>,
    pub rust_parse_in_workers: Option<bool>,
    pub rust_top_level_byte_scan: Option<bool>,
    pub rust_provider_refs_in_workers: Option<bool>,
    pub rust_provider_ref_workers: Option<usize>,
    pub rust_provider_ref_queue: Option<usize>,
    pub rust_provider_ref_chunk_items: Option<usize>,
    pub rust_raw_chunk_bytes: Option<usize>,
    pub rust_provider_ref_raw_chunk_bytes: Option<usize>,
    pub rust_rapidgzip_enabled: Option<bool>,
    pub rust_rapidgzip_bin: Option<String>,
    pub rust_rapidgzip_threads: Option<usize>,
    pub rust_rapidgzip_index_threads: Option<usize>,
    pub rust_indexed_range_producers: Option<String>,
    pub rust_local_dedupe_entries: Option<usize>,
    pub rust_dedupe_high_cardinality_entries: Option<bool>,
    pub rust_group_negotiated_rate_chunks: Option<bool>,
    pub rate_schedule_observe: Option<bool>,
    pub scanner_progress_bytes: Option<u64>,
    pub scanner_progress_objects: Option<u64>,
    pub compact_serving_copy_rotate_bytes: Option<u64>,
    pub manifest_sidecar_sort_chunk_bytes: Option<usize>,
    pub manifest_sidecar_spill: Option<bool>,
    pub manifest_sidecar_write_workers: Option<usize>,
    pub v3_serving_run_partitions: Option<usize>,
    pub v3_serving_run_partition_buffer_bytes: Option<usize>,
    pub v4_inline_transform_cache_max_bytes: Option<u64>,
    pub v4_factor_cache_max_bytes: Option<u64>,
    pub source_witness_spool_max_bytes: Option<u64>,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CompactScannerRequest {
    pub contract_version: u32,
    #[serde(default)]
    pub input_path: Option<String>,
    pub snapshot_arch: String,
    pub raw_source_sha256: String,
    #[serde(default)]
    pub snapshot_id: String,
    #[serde(default)]
    pub plan_id: String,
    pub coverage_scope_id: String,
    #[serde(default)]
    pub plan_month_id: String,
    #[serde(default)]
    pub source_trace_set_hash: String,
    #[serde(default)]
    pub confidence_code: Option<String>,
    pub v3_serving_run_dir: String,
    #[serde(default)]
    pub manifest_spill_dir: Option<String>,
    pub source_witness_scratch_dir: String,
    #[serde(default)]
    pub manifest_only: Option<bool>,
    #[serde(default)]
    pub provider_graph_v4: Option<bool>,
    #[serde(default)]
    pub provider_graph_v4_factors: Option<bool>,
    #[serde(default)]
    pub invalid_price_exclusion: Option<Value>,
    #[serde(default)]
    pub tin_token_policy_id: Option<String>,
    #[serde(default)]
    pub tin_token_secret_file: Option<String>,
    #[serde(default)]
    pub outputs: CompactScannerOutputs,
    #[serde(default)]
    pub settings: CompactScannerSettings,
}

fn insert_non_empty(bindings: &mut HashMap<String, String>, key: &str, value: Option<&str>) {
    if let Some(text) = value
        && !text.is_empty()
    {
        bindings.insert(key.to_string(), text.to_string());
    }
}

fn insert_bool(bindings: &mut HashMap<String, String>, key: &str, value: Option<bool>) {
    if let Some(flag) = value {
        bindings.insert(
            key.to_string(),
            if flag { "true" } else { "false" }.to_string(),
        );
    }
}

fn insert_usize(bindings: &mut HashMap<String, String>, key: &str, value: Option<usize>) {
    if let Some(number) = value {
        bindings.insert(key.to_string(), number.to_string());
    }
}

fn insert_u64(bindings: &mut HashMap<String, String>, key: &str, value: Option<u64>) {
    if let Some(number) = value {
        bindings.insert(key.to_string(), number.to_string());
    }
}

impl CompactScannerRequest {
    pub fn from_file(path: &Path) -> io::Result<Self> {
        let metadata = fs::symlink_metadata(path).map_err(|error| {
            io::Error::new(error.kind(), "compact scanner request file is unavailable")
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "compact scanner request file must be a regular non-symlink file",
            ));
        }
        if metadata.len() > MAX_REQUEST_FILE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "compact scanner request file exceeds byte limit",
            ));
        }
        let raw_bytes = fs::read(path)?;
        let request: Self = serde_json::from_slice(&raw_bytes).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid compact scanner request JSON: {error}"),
            )
        })?;
        if request.contract_version != COMPACT_REQUEST_CONTRACT_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "unsupported compact scanner request contract_version: {}",
                    request.contract_version
                ),
            ));
        }
        Ok(request)
    }

    pub fn to_runtime_bindings(&self) -> io::Result<HashMap<String, String>> {
        let mut bindings = HashMap::new();
        bindings.insert(
            "HLTHPRT_PTG2_SNAPSHOT_ARCH".to_string(),
            self.snapshot_arch.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_RAW_SOURCE_SHA256".to_string(),
            self.raw_source_sha256.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_COMPACT_SNAPSHOT_ID".to_string(),
            self.snapshot_id.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_COMPACT_PLAN_ID".to_string(),
            self.plan_id.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_V3_COVERAGE_SCOPE_ID".to_string(),
            self.coverage_scope_id.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_COMPACT_PLAN_MONTH_ID".to_string(),
            self.plan_month_id.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_COMPACT_SOURCE_TRACE_SET_HASH".to_string(),
            self.source_trace_set_hash.clone(),
        );
        insert_non_empty(
            &mut bindings,
            "HLTHPRT_PTG2_COMPACT_CONFIDENCE_CODE",
            self.confidence_code.as_deref(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_V3_SERVING_RUN_DIR".to_string(),
            self.v3_serving_run_dir.clone(),
        );
        bindings.insert(
            "HLTHPRT_PTG2_MANIFEST_SPILL_DIR".to_string(),
            self.manifest_spill_dir
                .clone()
                .unwrap_or_else(|| self.v3_serving_run_dir.clone()),
        );
        bindings.insert(
            "HLTHPRT_PTG2_SOURCE_WITNESS_SCRATCH_DIR".to_string(),
            self.source_witness_scratch_dir.clone(),
        );
        insert_bool(
            &mut bindings,
            "HLTHPRT_PTG2_MANIFEST_ONLY",
            self.manifest_only,
        );
        insert_bool(
            &mut bindings,
            "HLTHPRT_PTG2_PROVIDER_GRAPH_V4",
            self.provider_graph_v4,
        );
        insert_bool(
            &mut bindings,
            "HLTHPRT_PTG2_PROVIDER_GRAPH_V4_FACTORS",
            self.provider_graph_v4_factors,
        );
        if let Some(ref exclusion) = self.invalid_price_exclusion {
            let encoded = serde_json::to_string(exclusion).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid invalid_price_exclusion JSON: {error}"),
                )
            })?;
            bindings.insert(
                "HLTHPRT_PTG2_INVALID_PRICE_EXCLUSION_JSON".to_string(),
                encoded,
            );
        }
        insert_non_empty(
            &mut bindings,
            "HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID",
            self.tin_token_policy_id.as_deref(),
        );
        insert_non_empty(
            &mut bindings,
            "HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE",
            self.tin_token_secret_file.as_deref(),
        );
        self.append_output_bindings(&mut bindings);
        self.append_setting_bindings(&mut bindings);
        Ok(bindings)
    }

    fn append_output_bindings(&self, bindings: &mut HashMap<String, String>) {
        let outputs = &self.outputs;
        let pairs = [
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_FORWARD_SIDECAR_PATH",
                outputs.manifest_provider_forward_sidecar_path.as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_INVERTED_SIDECAR_PATH",
                outputs.manifest_provider_inverted_sidecar_path.as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_SET_COMPONENT_SIDECAR_PATH",
                outputs
                    .manifest_provider_set_component_sidecar_path
                    .as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_COMPONENT_GROUP_SIDECAR_PATH",
                outputs
                    .manifest_provider_component_group_sidecar_path
                    .as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_SIDECAR_PATH",
                outputs
                    .manifest_provider_group_tax_identity_sidecar_path
                    .as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH",
                outputs
                    .manifest_provider_group_tax_identity_v2_sidecar_path
                    .as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PRICE_ATOM_COPY_PATH",
                outputs.manifest_price_atom_copy_path.as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PRICE_SET_ATOM_COPY_PATH",
                outputs.manifest_price_set_atom_copy_path.as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PRICE_SET_SUMMARY_COPY_PATH",
                outputs.manifest_price_set_summary_copy_path.as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_MEMBER_COPY_PATH",
                outputs.manifest_provider_group_member_copy_path.as_deref(),
            ),
            (
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_SET_DICTIONARY_COPY_PATH",
                outputs
                    .manifest_provider_set_dictionary_copy_path
                    .as_deref(),
            ),
        ];
        for (key, value) in pairs {
            insert_non_empty(bindings, key, value);
        }
    }

    fn append_setting_bindings(&self, bindings: &mut HashMap<String, String>) {
        let settings = &self.settings;
        insert_usize(bindings, "HLTHPRT_PTG2_RUST_WORKERS", settings.rust_workers);
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_WORK_QUEUE",
            settings.rust_work_queue,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_EVENT_QUEUE",
            settings.rust_event_queue,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_SPLIT_NEGOTIATED_RATES",
            settings.rust_split_negotiated_rates,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS",
            settings.rust_parse_in_workers,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RUST_TOP_LEVEL_BYTE_SCAN",
            settings.rust_top_level_byte_scan,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RUST_PROVIDER_REFS_IN_WORKERS",
            settings.rust_provider_refs_in_workers,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_PROVIDER_REF_WORKERS",
            settings.rust_provider_ref_workers,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_PROVIDER_REF_QUEUE",
            settings.rust_provider_ref_queue,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_PROVIDER_REF_CHUNK_ITEMS",
            settings.rust_provider_ref_chunk_items,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_RAW_CHUNK_BYTES",
            settings.rust_raw_chunk_bytes,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_PROVIDER_REF_RAW_CHUNK_BYTES",
            settings.rust_provider_ref_raw_chunk_bytes,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RUST_RAPIDGZIP_ENABLED",
            settings.rust_rapidgzip_enabled,
        );
        insert_non_empty(
            bindings,
            "HLTHPRT_PTG2_RUST_RAPIDGZIP_BIN",
            settings.rust_rapidgzip_bin.as_deref(),
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_RAPIDGZIP_THREADS",
            settings.rust_rapidgzip_threads,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_RAPIDGZIP_INDEX_THREADS",
            settings.rust_rapidgzip_index_threads,
        );
        insert_non_empty(
            bindings,
            "HLTHPRT_PTG2_RUST_INDEXED_RANGE_PRODUCERS",
            settings.rust_indexed_range_producers.as_deref(),
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_RUST_LOCAL_DEDUPE_ENTRIES",
            settings.rust_local_dedupe_entries,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RUST_DEDUPE_HIGH_CARDINALITY_ENTRIES",
            settings.rust_dedupe_high_cardinality_entries,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RUST_GROUP_NEGOTIATED_RATE_CHUNKS",
            settings.rust_group_negotiated_rate_chunks,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_RATE_SCHEDULE_OBSERVE",
            settings.rate_schedule_observe,
        );
        insert_u64(
            bindings,
            "HLTHPRT_PTG2_SCANNER_PROGRESS_BYTES",
            settings.scanner_progress_bytes,
        );
        insert_u64(
            bindings,
            "HLTHPRT_PTG2_SCANNER_PROGRESS_OBJECTS",
            settings.scanner_progress_objects,
        );
        insert_u64(
            bindings,
            "HLTHPRT_PTG2_COMPACT_SERVING_COPY_ROTATE_BYTES",
            settings.compact_serving_copy_rotate_bytes,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_MANIFEST_SIDECAR_SORT_CHUNK_BYTES",
            settings.manifest_sidecar_sort_chunk_bytes,
        );
        insert_bool(
            bindings,
            "HLTHPRT_PTG2_MANIFEST_SIDECAR_SPILL",
            settings.manifest_sidecar_spill,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_MANIFEST_SIDECAR_WRITE_WORKERS",
            settings.manifest_sidecar_write_workers,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_V3_SERVING_RUN_PARTITIONS",
            settings.v3_serving_run_partitions,
        );
        insert_usize(
            bindings,
            "HLTHPRT_PTG2_V3_SERVING_RUN_PARTITION_BUFFER_BYTES",
            settings.v3_serving_run_partition_buffer_bytes,
        );
        insert_u64(
            bindings,
            "HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES",
            settings.v4_inline_transform_cache_max_bytes,
        );
        insert_u64(
            bindings,
            "HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES",
            settings.v4_factor_cache_max_bytes,
        );
        insert_u64(
            bindings,
            "HLTHPRT_PTG2_SOURCE_WITNESS_SPOOL_MAX_BYTES",
            settings.source_witness_spool_max_bytes,
        );
    }
}

pub fn run_compact_serving_cli(
    args: &[String],
    scan_fn: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    const USAGE: &str =
        "usage: ptg2_scanner --compact-serving [--request-file <request_path>] <path>";
    match args {
        [first] if first != "--request-file" => scan_fn(Path::new(first)),
        [flag, request_path] if flag == "--request-file" => {
            let request = CompactScannerRequest::from_file(Path::new(request_path))?;
            let input_path = request.input_path.clone().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "compact scanner request file requires input_path when <path> is omitted",
                )
            })?;
            let bindings = request.to_runtime_bindings()?;
            let _scoped_env = install_request_env(bindings, ISOLATED_ENV_PREFIXES);
            scan_fn(Path::new(&input_path))
        }
        [flag, request_path, compact_path] if flag == "--request-file" => {
            let request = CompactScannerRequest::from_file(Path::new(request_path))?;
            if let Some(ref declared_input) = request.input_path
                && declared_input != compact_path
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "compact scanner request input_path does not match CLI <path>",
                ));
            }
            let bindings = request.to_runtime_bindings()?;
            let _scoped_env = install_request_env(bindings, ISOLATED_ENV_PREFIXES);
            scan_fn(Path::new(compact_path))
        }
        _ => Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::PathBuf;

    fn sample_request_json() -> Value {
        json!({
            "contract_version": 1,
            "input_path": "/tmp/in.json.gz",
            "snapshot_arch": "postgres_binary_v3",
            "raw_source_sha256": "a".repeat(64),
            "snapshot_id": "snap-1",
            "plan_id": "plan-1",
            "coverage_scope_id": "b".repeat(64),
            "plan_month_id": "month-1",
            "source_trace_set_hash": "trace-1",
            "confidence_code": "tic_rate_npi_tin",
            "v3_serving_run_dir": "/tmp/runs",
            "source_witness_scratch_dir": "/tmp/scratch",
            "manifest_only": true,
            "provider_graph_v4": true,
            "provider_graph_v4_factors": true,
            "invalid_price_exclusion": {"mode": "strict"},
            "tin_token_policy_id": "policy-v1",
            "tin_token_secret_file": "/tmp/tin.secret",
            "outputs": {
                "manifest_price_atom_copy_path": "/tmp/price-atom.copy",
                "manifest_provider_set_component_sidecar_path": "/tmp/set-comp.ptg2sc",
                "manifest_provider_component_group_sidecar_path": "/tmp/comp-group.ptg2sc",
                "manifest_provider_group_tax_identity_sidecar_path": "/tmp/tax.ptg2tax"
            },
            "settings": {
                "rust_workers": 4,
                "rust_work_queue": 8,
                "rust_event_queue": 32,
                "rust_split_negotiated_rates": 4096,
                "rust_parse_in_workers": true,
                "rust_top_level_byte_scan": true,
                "rust_provider_refs_in_workers": false,
                "rust_rapidgzip_enabled": false,
                "rust_rapidgzip_threads": 2,
                "scanner_progress_bytes": 1048576
            }
        })
    }

    #[test]
    fn request_file_parses_typed_fields_to_exact_runtime_bindings() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("request.json");
        fs::write(&path, serde_json::to_vec(&sample_request_json()).unwrap()).unwrap();

        let request = CompactScannerRequest::from_file(&path).expect("valid request");
        let bindings = request.to_runtime_bindings().expect("bindings");

        assert_eq!(bindings["HLTHPRT_PTG2_SNAPSHOT_ARCH"], "postgres_binary_v3");
        assert_eq!(bindings["HLTHPRT_PTG2_V3_SERVING_RUN_DIR"], "/tmp/runs");
        assert_eq!(bindings["HLTHPRT_PTG2_MANIFEST_SPILL_DIR"], "/tmp/runs");
        assert_eq!(
            bindings["HLTHPRT_PTG2_SOURCE_WITNESS_SCRATCH_DIR"],
            "/tmp/scratch"
        );
        assert_eq!(bindings["HLTHPRT_PTG2_MANIFEST_ONLY"], "true");
        assert_eq!(bindings["HLTHPRT_PTG2_PROVIDER_GRAPH_V4"], "true");
        assert_eq!(bindings["HLTHPRT_PTG2_PROVIDER_GRAPH_V4_FACTORS"], "true");
        assert_eq!(bindings["HLTHPRT_PTG2_RUST_WORKERS"], "4");
        assert_eq!(bindings["HLTHPRT_PTG2_RUST_WORK_QUEUE"], "8");
        assert_eq!(bindings["HLTHPRT_PTG2_RUST_EVENT_QUEUE"], "32");
        assert_eq!(bindings["HLTHPRT_PTG2_RUST_SPLIT_NEGOTIATED_RATES"], "4096");
        assert_eq!(
            bindings["HLTHPRT_PTG2_RUST_PROVIDER_REFS_IN_WORKERS"],
            "false"
        );
        assert_eq!(bindings["HLTHPRT_PTG2_RUST_RAPIDGZIP_ENABLED"], "false");
        assert_eq!(bindings["HLTHPRT_PTG2_SCANNER_PROGRESS_BYTES"], "1048576");
        assert_eq!(
            bindings["HLTHPRT_PTG2_INVALID_PRICE_EXCLUSION_JSON"],
            "{\"mode\":\"strict\"}"
        );
        assert_eq!(bindings["HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID"], "policy-v1");
        assert_eq!(
            bindings["HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE"],
            "/tmp/tin.secret"
        );
        assert_eq!(
            bindings["HLTHPRT_PTG2_MANIFEST_PRICE_ATOM_COPY_PATH"],
            "/tmp/price-atom.copy"
        );
    }

    #[test]
    fn request_file_rejects_unknown_fields_and_wrong_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let unknown_path = dir.path().join("unknown.json");
        let mut unknown = sample_request_json();
        unknown["unexpected_field"] = json!("nope");
        fs::write(&unknown_path, serde_json::to_vec(&unknown).unwrap()).unwrap();
        assert_eq!(
            CompactScannerRequest::from_file(&unknown_path)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );

        let wrong_version_path = dir.path().join("v2.json");
        let mut wrong_version = sample_request_json();
        wrong_version["contract_version"] = json!(2);
        fs::write(
            &wrong_version_path,
            serde_json::to_vec(&wrong_version).unwrap(),
        )
        .unwrap();
        assert_eq!(
            CompactScannerRequest::from_file(&wrong_version_path)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[cfg(unix)]
    #[test]
    fn request_file_rejects_symlink() {
        let dir = tempfile::tempdir().expect("tempdir");
        let real_path = dir.path().join("real.json");
        let link_path = dir.path().join("link.json");
        fs::write(
            &real_path,
            serde_json::to_vec(&sample_request_json()).unwrap(),
        )
        .unwrap();
        std::os::unix::fs::symlink(&real_path, &link_path).unwrap();
        assert_eq!(
            CompactScannerRequest::from_file(&link_path)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn compact_cli_rejects_mismatched_input_path_and_bad_usage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("request.json");
        fs::write(&path, serde_json::to_vec(&sample_request_json()).unwrap()).unwrap();
        let mismatch = run_compact_serving_cli(
            &[
                "--request-file".to_string(),
                path.to_string_lossy().into_owned(),
                "/tmp/different.json.gz".to_string(),
            ],
            |_| Ok(()),
        );
        assert_eq!(mismatch.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            run_compact_serving_cli(&[], |_| Ok(())).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let mut observed = PathBuf::new();
        run_compact_serving_cli(&["/tmp/direct.json".to_string()], |path| {
            observed = path.to_path_buf();
            Ok(())
        })
        .expect("legacy CLI");
        assert_eq!(observed, PathBuf::from("/tmp/direct.json"));

        let mut observed_two_arg = PathBuf::new();
        run_compact_serving_cli(
            &[
                "--request-file".to_string(),
                path.to_string_lossy().into_owned(),
            ],
            |resolved| {
                observed_two_arg = resolved.to_path_buf();
                Ok(())
            },
        )
        .expect("two-arg request-file CLI");
        assert_eq!(observed_two_arg, PathBuf::from("/tmp/in.json.gz"));

        let no_input_path = dir.path().join("no-input.json");
        let mut without_input = sample_request_json();
        without_input.as_object_mut().unwrap().remove("input_path");
        fs::write(&no_input_path, serde_json::to_vec(&without_input).unwrap()).unwrap();
        let missing_input = run_compact_serving_cli(
            &[
                "--request-file".to_string(),
                no_input_path.to_string_lossy().into_owned(),
            ],
            |_| Ok(()),
        );
        assert_eq!(
            missing_input.unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
