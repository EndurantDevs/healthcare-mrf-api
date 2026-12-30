#![recursion_limit = "512"]

mod assigned_stream;
mod finalizer_assignment;
mod ptg2_serving_binary_v3;
mod runtime_env;
mod serving_v3_copy;
mod source_witness;
mod source_witness_spool;
mod v3_finalizer;

use runtime_env as env;
#[cfg(test)]
use runtime_env::{env_bool, env_usize, progress_interval, split_interval};

use assigned_stream::AssignedFixedRecordStream;
use crossbeam_channel::{bounded, unbounded, Receiver, RecvTimeoutError, Sender, TrySendError};
use finalizer_assignment::{assign_v3_partition, preflight_owned_serving_inputs};
#[cfg(test)]
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use memchr::{memchr2, memchr3};
use ptg2_scanner::address_canon::{canon_version_json, canonicalize_copy_file};
use ptg2_scanner::address_evidence_alias::{
    derive_evidence_alias_candidates, ADDRESS_EVIDENCE_ALIAS_NATIVE_CONTRACT,
};
#[cfg(not(test))]
use ptg2_scanner::config::{env_bool, env_usize, progress_interval, split_interval};
use ptg2_scanner::config::{
    parse_merge_manifest_copy_args, DEFAULT_COMPACT_COPY_ROTATE_BYTES,
    DEFAULT_COMPACT_RUST_WORKERS, DEFAULT_COMPACT_RUST_WORK_QUEUE, DEFAULT_PARSE_IN_WORKERS,
    DEFAULT_PROGRESS_BYTES, DEFAULT_PROGRESS_OBJECTS, DEFAULT_RAW_CHUNK_BYTES,
    DEFAULT_SPLIT_NEGOTIATED_RATES, DEFAULT_TOP_LEVEL_BYTE_SCAN, READ_BUF_SIZE,
};
#[cfg(test)]
use ptg2_scanner::config::{
    DEFAULT_MANIFEST_MERGE_CHUNK_BYTES, DEFAULT_MANIFEST_MERGE_SORT_WORKERS,
};
use ptg2_scanner::copy_format::{
    emit_compact_copy_row, pg_text_array_copy_field, pg_text_copy_field, write_copy_fields,
    CompactCopyRow,
};
use ptg2_scanner::dedupe::{
    dedupe_summary_payload, emit_dedupe_summary, provider_group_global_id_from_hash,
    ProviderIdentifierQuarantine, SharedDedupe,
};
use ptg2_scanner::hashing::{
    checksum_i64_list, hash_i64_list, hash_string_list, hash_text, make_checksum, semantic_hash,
    update_hash_string_list, xxh3_63,
};
use ptg2_scanner::hospital_mrf::run_hospital_mrf_cli;
use ptg2_scanner::input::{
    buffered_json_reader, is_gzip, open_full_scan_json_reader, open_full_scan_reader,
    open_full_scan_reader_exporting_index, open_indexed_ranges_reader, open_json_reader,
    open_plain_range_json_reader, strict_utf8_reader, strict_utf8_reader_preserving_bom,
    with_buffered_json_reader_drained, RapidgzipConfig,
};
use ptg2_scanner::manifest::{
    normalized_sidecar_entries, price_set_global_id_from_sorted_atom_ids,
    provider_set_global_id_from_group_hashes_and_network_names, write_dense_member_sidecar,
    write_global_sidecar, GlobalId128, PriceAtomParts, SidecarEntry, GLOBAL_ID_BYTES,
};
#[cfg(test)]
use ptg2_scanner::manifest::{price_set_global_id_from_atom_ids, procedure_global_id};
use ptg2_scanner::normalize::{
    canonical_modifier_list, canonical_text_list, compare_canonical_decimal_text,
    deserialize_service_codes, normalize_catalog_code, normalize_code, normalize_code_system,
    normalize_string, normalize_tin_type, normalize_tin_value, service_codes_from_reader,
    strict_integer_text, strict_money_number, strict_money_number_from_reader, strict_npi_integer,
    strict_npi_list, strict_npi_partition, strict_npi_partition_allow_empty_tin_only,
    strict_string_array_from_reader, StrictNpiList,
};
use ptg2_scanner::output::{emit_json_record, emit_object};
use ptg2_scanner::progress::{
    compressed_mib_per_second, emit_progress, seconds_from_micros, ScannerSemanticProgress,
    ScannerSemanticProgressReporter,
};
use ptg2_scanner::provider_directory_projection::provider_directory_cli;
use ptg2_scanner::rate_schedule_observe::{
    rate_schedule_observe_memory_upper_bound_bytes, RateScheduleObserver, RateScheduleOccurrence,
};
use ptg2_scanner::shared_graph::{
    convert_shared_provider_graph, MembershipArtifactDescriptor, MembershipMetadata,
    SharedGraphShardDescriptor,
};
#[cfg(test)]
use ptg2_scanner::tax_identity::TinTokenPolicy;
use ptg2_scanner::tax_identity::{
    load_tin_token_policy_with, TaxIdentityObservation, TaxIdentityObservationV2, TaxIdentityState,
    TaxIdentityStateV2, TIN_TOKEN_SECRET_FILE_ENV,
};
use ptg2_scanner::tax_identity_sidecar_v2::{
    TaxIdentitySidecarV2Header, TaxIdentitySidecarV2Record, TAX_IDENTITY_SIDECAR_V2_FORMAT,
    TAX_IDENTITY_SIDECAR_V2_FORMAT_VERSION, TAX_IDENTITY_SIDECAR_V2_RECORD_BYTES,
};
use ptg2_scanner::uhc_retained::run_uhc_retain_cli;
use ptg2_scanner::v3_dense::{DenseIdentityMap, DenseIdentityValue};
use ptg2_scanner::v3_runs::{
    external_sort_provider_code_pairs, external_sort_provider_identities, parse_coverage_scope_id,
    read_code_dictionary_exact, source_key_bits, source_key_bytes, write_audit_candidate_file,
    MultiFileSortStats, NaturalLeanCode, NaturalLeanCodeFields, PreparedNaturalLeanCode,
    ScratchDurability, ScratchSyncStats, ServingRunPartitionWriter, ServingRunRecord,
    TaggedServingRunCodec, AUDIT_CANDIDATE_FORMAT, AUDIT_CANDIDATE_FORMAT_VERSION,
    AUDIT_CANDIDATE_MAX_RECORDS, AUDIT_CANDIDATE_RECORD_BYTES, AUDIT_CANDIDATE_SELECTION,
    CODE_DICTIONARY_FORMAT, CODE_DICTIONARY_FORMAT_VERSION, COVERAGE_SCOPE_ID_BYTES,
    PROVIDER_CODE_PAIR_RECORD_BYTES, PROVIDER_IDENTITY_RECORD_BYTES, SERVING_RUN_FORMAT,
    SERVING_RUN_FORMAT_VERSION, SERVING_RUN_RECORD_BYTES,
};
#[cfg(test)]
use ptg2_scanner::v3_runs::{
    natural_lean_code_identity, partition_for_record, read_code_dictionary,
    tagged_serving_run_record_bytes,
};
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::{json, value::RawValue, Map, Value};
use serving_v3_copy::*;
use sha2::{Digest, Sha256};
use source_witness::{
    validate_provider_source_record_size, RateOccurrenceWitnessInput, SourceWitnessCollector,
    SourceWitnessCoordinate, PROVIDER_SOURCE_RECORD_MAX_BYTES,
};
use source_witness_spool::ProviderSourceLocator;
use std::any::Any;
use std::cell::Cell;
use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::fmt::Display;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, BufWriter, Cursor, Read, Seek, SeekFrom, Write};
use std::panic::{self, AssertUnwindSafe};
use std::path::{Component, Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, MutexGuard,
};
use std::thread;
use std::time::{Duration, Instant};
use struson::reader::{JsonReader, JsonStreamReader, ValueType};
use struson::writer::{JsonStreamWriter, JsonWriter};
use v3_finalizer::*;
use xxhash_rust::xxh3::Xxh3;

const DEFAULT_PROVIDER_REF_CHUNK_ITEMS: usize = 1024;
const DEFAULT_INDEXED_RANGE_PRODUCERS: usize = 4;
const MAX_INDEXED_RANGE_PRODUCERS: usize = 16;
const MAX_RETAINED_CAPTURE_BYTES: usize = READ_BUF_SIZE;
const DEFAULT_V3_SERVING_RUN_PARTITIONS: usize = 64;
const DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES: usize = 64 * 1024;
const DEFAULT_LOCAL_DEDUPE_ENTRIES: usize = 131_072;
const DEFAULT_MANIFEST_SIDECAR_WRITE_WORKERS: usize = 4;
const REQUIRED_SNAPSHOT_ARCH: &str = "postgres_binary_v3";
const REQUIRED_STORAGE_GENERATION: &str = "shared_blocks_v3";
const REQUIRED_COLD_LOOKUP_CONTRACT: &str = "ptg_v3_cold_v2";
const REQUIRED_SHARED_BLOCK_LAYOUT: &str = "dense_shared_blocks_v3";
const V3_SCRATCH_DURABILITY_CONTRACT: &str = "ptg2_v3_scratch_durability_v1";
const V3_COVERAGE_SCOPE_ID_ENV: &str = "HLTHPRT_PTG2_V3_COVERAGE_SCOPE_ID";
const V3_RAW_SOURCE_SHA256_ENV: &str = "HLTHPRT_PTG2_RAW_SOURCE_SHA256";
const INVALID_PRICE_EXCLUSION_ENV: &str = "HLTHPRT_PTG2_INVALID_PRICE_EXCLUSION_JSON";
const INVALID_PRICE_EXCLUSION_MAX_JSON_BYTES: usize = 65_536;
const GROUP_NEGOTIATED_RATE_CHUNKS_ENV: &str = "HLTHPRT_PTG2_RUST_GROUP_NEGOTIATED_RATE_CHUNKS";
const RATE_SCHEDULE_OBSERVE_ENV: &str = "HLTHPRT_PTG2_RATE_SCHEDULE_OBSERVE";
const PROVIDER_GRAPH_V4_ENV: &str = "HLTHPRT_PTG2_PROVIDER_GRAPH_V4";
const PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH_ENV: &str =
    "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH";

thread_local! {
    static SIDECAR_LOCK_WAIT_MICROS: Cell<u128> = const { Cell::new(0) };
}

fn lock_manifest_sidecars(
    sidecars: &Arc<Mutex<ManifestSidecarCollector>>,
) -> MutexGuard<'_, ManifestSidecarCollector> {
    let started_at = Instant::now();
    let guard = sidecars.lock().unwrap();
    let waited = started_at.elapsed().as_micros();
    SIDECAR_LOCK_WAIT_MICROS.with(|total| total.set(total.get().saturating_add(waited)));
    guard
}

fn take_sidecar_lock_wait_micros() -> u128 {
    SIDECAR_LOCK_WAIT_MICROS.with(|total| total.replace(0))
}

fn to_io_error(error: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

fn compact_pipeline_error(
    worker_error: Option<io::Error>,
    producer_error: Option<io::Error>,
) -> Option<io::Error> {
    match (worker_error, producer_error) {
        (Some(error), Some(producer_error))
            if matches!(
                producer_error.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::BrokenPipe
            ) =>
        {
            Some(error)
        }
        (_, Some(error)) | (Some(error), None) => Some(error),
        (None, None) => None,
    }
}

fn capture_producer_error(cancelled: &AtomicBool, result: io::Result<()>) -> Option<io::Error> {
    match result {
        Ok(()) => None,
        Err(error) => {
            cancelled.store(true, Ordering::Release);
            Some(error)
        }
    }
}

fn primary_producer_failure_diagnostic(error: &io::Error) -> Option<String> {
    if matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::BrokenPipe
    ) {
        return None;
    }
    Some(format!(
        "PTG2_SCANNER_PRIMARY_FAILED\ttype=producer_error\terror={error}"
    ))
}

fn scan(path: &Path, requested: &[String]) -> io::Result<()> {
    let mut targets: HashMap<Vec<u8>, String> = HashMap::new();
    for name in requested {
        targets.insert(name.as_bytes().to_vec(), name.clone());
    }

    let total_bytes = path.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    let compressed_bytes_read = Arc::new(AtomicU64::new(0));
    let mut reader = open_json_reader(path, Arc::clone(&compressed_bytes_read))?;
    let stdout = io::stdout();
    let mut writer = BufWriter::new(stdout.lock());
    let mut buffer = vec![0u8; READ_BUF_SIZE];
    let progress_bytes_interval = DEFAULT_PROGRESS_BYTES;
    let progress_objects_interval = DEFAULT_PROGRESS_OBJECTS;
    let mut next_progress_bytes = progress_bytes_interval;
    let mut next_progress_objects = progress_objects_interval;
    let mut object_counts: HashMap<String, u64> = HashMap::new();
    let started_at = Instant::now();
    let mut depth: usize = 0;
    let mut active_name: Option<String> = None;
    let mut active_array_depth: usize = 0;
    let mut capture: Vec<u8> = Vec::new();
    let mut capture_depth: usize = 0;
    let mut in_string = false;
    let mut escape = false;
    let mut string_buffer: Option<Vec<u8>> = None;
    let mut candidate_key: Option<Vec<u8>> = None;
    let mut pending_key: Option<Vec<u8>> = None;

    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        for &byte in &buffer[..read] {
            if capture_depth > 0 {
                capture.push(byte);
            }

            if in_string {
                if let Some(ref mut string_buf) = string_buffer {
                    string_buf.push(byte);
                }
                if escape {
                    escape = false;
                } else if byte == b'\\' {
                    escape = true;
                } else if byte == b'"' {
                    in_string = false;
                    if let Some(mut string_buf) = string_buffer.take() {
                        if string_buf.last() == Some(&b'"') {
                            string_buf.pop();
                        }
                        candidate_key = Some(string_buf);
                    }
                }
                continue;
            }

            if byte == b'"' {
                in_string = true;
                escape = false;
                if depth == 1 && active_name.is_none() && capture_depth == 0 {
                    string_buffer = Some(Vec::new());
                } else {
                    string_buffer = None;
                }
                continue;
            }

            if let Some(candidate) = candidate_key.take() {
                if byte.is_ascii_whitespace() {
                    candidate_key = Some(candidate);
                    continue;
                }
                if byte == b':' {
                    pending_key = Some(candidate);
                    continue;
                }
            }

            if let Some(pending) = pending_key.take() {
                if byte.is_ascii_whitespace() {
                    pending_key = Some(pending);
                    continue;
                }
                if byte == b'[' && targets.contains_key(&pending) && depth == 1 {
                    depth += 1;
                    active_name = targets.get(&pending).cloned();
                    active_array_depth = depth;
                    continue;
                }
            }

            if active_name.is_some()
                && capture_depth == 0
                && byte == b'{'
                && depth == active_array_depth
            {
                capture.clear();
                capture.push(b'{');
                capture_depth = 1;
                depth += 1;
                continue;
            }

            match byte {
                b'{' | b'[' => {
                    if capture_depth > 0 {
                        capture_depth += 1;
                    }
                    depth += 1;
                }
                b'}' | b']' => {
                    if capture_depth > 0 {
                        capture_depth -= 1;
                        if capture_depth == 0 {
                            if let Some(ref name) = active_name {
                                emit_object(&mut writer, name, &capture)?;
                                let count = object_counts.entry(name.clone()).or_insert(0);
                                *count += 1;
                                let objects: u64 = object_counts.values().sum();
                                let bytes = compressed_bytes_read.load(Ordering::Relaxed);
                                if progress_bytes_interval > 0 && bytes >= next_progress_bytes {
                                    emit_progress(
                                        path,
                                        total_bytes,
                                        &compressed_bytes_read,
                                        &object_counts,
                                        started_at,
                                        false,
                                    );
                                    while bytes >= next_progress_bytes {
                                        next_progress_bytes += progress_bytes_interval;
                                    }
                                } else if progress_objects_interval > 0
                                    && objects >= next_progress_objects
                                {
                                    emit_progress(
                                        path,
                                        total_bytes,
                                        &compressed_bytes_read,
                                        &object_counts,
                                        started_at,
                                        false,
                                    );
                                    while objects >= next_progress_objects {
                                        next_progress_objects += progress_objects_interval;
                                    }
                                }
                            }
                            capture.clear();
                            depth = depth.saturating_sub(1);
                            continue;
                        }
                    }
                    if active_name.is_some() && byte == b']' && depth == active_array_depth {
                        active_name = None;
                        active_array_depth = 0;
                    }
                    depth = depth.saturating_sub(1);
                }
                _ => {}
            }
        }
    }
    writer.flush()?;
    emit_progress(
        path,
        total_bytes,
        &compressed_bytes_read,
        &object_counts,
        started_at,
        true,
    );
    Ok(())
}

#[derive(Clone, Debug)]
struct ProviderEntry {
    entry_hash: i64,
    provider_group_scope_hash: i64,
    provider_count: i64,
    provider_group_hashes: Vec<i64>,
    npi: Vec<i64>,
    quarantined_npi: Vec<i64>,
    quarantined_npi_text: Vec<String>,
    network_names: Vec<String>,
    source_locators: Vec<ProviderSourceLocator>,
}

impl PartialEq for ProviderEntry {
    fn eq(&self, other: &Self) -> bool {
        self.entry_hash == other.entry_hash
            && self.provider_group_scope_hash == other.provider_group_scope_hash
            && self.provider_count == other.provider_count
            && self.provider_group_hashes == other.provider_group_hashes
            && self.npi == other.npi
            && self.quarantined_npi == other.quarantined_npi
            && self.quarantined_npi_text == other.quarantined_npi_text
            && self.network_names == other.network_names
    }
}

impl Eq for ProviderEntry {}

const PROVIDER_GROUP_CONFLICT_HASH_DOMAIN: &[u8] = b"PTG2_PROVIDER_GROUP_CONFLICT_SOURCE_ID_V1\0";
const PROVIDER_GROUP_DEFINITION_HASH_DOMAIN: &[u8] =
    b"PTG2_PROVIDER_GROUP_CONFLICT_DEFINITION_V1\0";
const MAX_PROVIDER_GROUP_CONFLICTS: usize = 1024;
const MAX_PROVIDER_GROUP_CONFLICTING_DEFINITIONS: usize = 4096;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum ProviderRefKey {
    Signed(i64),
    Unsigned(u64),
    Text(Box<str>),
}

impl ProviderRefKey {
    fn from_number(number: serde_json::Number, field_name: &str) -> io::Result<Self> {
        if let Some(value) = number.as_i64() {
            return Ok(Self::Signed(value));
        }
        if let Some(value) = number.as_u64() {
            return Ok(Self::Unsigned(value));
        }
        let canonical = strict_integer_text(&Value::Number(number), field_name)?;
        Ok(Self::from(canonical))
    }
}

impl<'de> Deserialize<'de> for ProviderRefKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::value::{
            F64Deserializer, I128Deserializer, MapAccessDeserializer, U128Deserializer,
        };

        fn number_key<'de, D>(deserializer: D) -> Result<ProviderRefKey, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            let number = serde_json::Number::deserialize(deserializer)?;
            ProviderRefKey::from_number(number, "provider_references element")
                .map_err(serde::de::Error::custom)
        }

        struct ProviderRefKeyVisitor;

        impl<'de> serde::de::Visitor<'de> for ProviderRefKeyVisitor {
            type Value = ProviderRefKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON number")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(ProviderRefKey::Signed(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(match i64::try_from(value) {
                    Ok(signed) => ProviderRefKey::Signed(signed),
                    Err(_) => ProviderRefKey::Unsigned(value),
                })
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                number_key(I128Deserializer::<E>::new(value))
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                number_key(U128Deserializer::<E>::new(value))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                number_key(F64Deserializer::<E>::new(value))
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                number_key(MapAccessDeserializer::new(map))
            }
        }

        deserializer.deserialize_any(ProviderRefKeyVisitor)
    }
}

impl From<String> for ProviderRefKey {
    fn from(value: String) -> Self {
        if let Ok(integer) = value.parse::<i64>() {
            Self::Signed(integer)
        } else if let Ok(integer) = value.parse::<u64>() {
            Self::Unsigned(integer)
        } else {
            Self::Text(value.into_boxed_str())
        }
    }
}

impl From<&str> for ProviderRefKey {
    fn from(value: &str) -> Self {
        Self::from(value.to_owned())
    }
}

impl std::fmt::Display for ProviderRefKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Signed(value) => value.fmt(formatter),
            Self::Unsigned(value) => value.fmt(formatter),
            Self::Text(value) => value.fmt(formatter),
        }
    }
}

fn domain_sha256_hex(domain: &[u8], payload: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(payload);
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn provider_ref_key_sha256(raw_source_sha256: &[u8; 32], key: &ProviderRefKey) -> String {
    let mut digest = Sha256::new();
    digest.update(PROVIDER_GROUP_CONFLICT_HASH_DOMAIN);
    digest.update(raw_source_sha256);
    digest.update(key.to_string().as_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn provider_entry_definition_sha256(entry: &ProviderEntry) -> io::Result<String> {
    let payload = serde_json::to_vec(&json!({
        "entry_hash": entry.entry_hash,
        "network_names": entry.network_names,
        "npi": entry.npi,
        "provider_count": entry.provider_count,
        "provider_group_hashes": entry.provider_group_hashes,
        "provider_group_scope_hash": entry.provider_group_scope_hash,
        "quarantined_npi": entry.quarantined_npi,
        "quarantined_npi_text": entry.quarantined_npi_text,
    }))
    .map_err(to_io_error)?;
    Ok(domain_sha256_hex(
        PROVIDER_GROUP_DEFINITION_HASH_DOMAIN,
        &payload,
    ))
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ProviderGroupDefinitionConflicts {
    definitions_by_key: HashMap<ProviderRefKey, BTreeMap<i64, ProviderEntry>>,
    definition_count: usize,
}

impl ProviderGroupDefinitionConflicts {
    fn record_entry(&mut self, key: ProviderRefKey, entry: ProviderEntry) -> io::Result<()> {
        if !self.definitions_by_key.contains_key(&key)
            && self.definitions_by_key.len() >= MAX_PROVIDER_GROUP_CONFLICTS
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider group conflicts exceed 1024 identifiers",
            ));
        }
        let scope_hash = entry.provider_group_scope_hash;
        let definitions = self.definitions_by_key.entry(key).or_default();
        if let Some(existing) = definitions.get(&scope_hash).cloned() {
            if existing != entry {
                definitions.insert(scope_hash, combine_provider_entries(existing, entry));
            }
            return Ok(());
        }
        if self.definition_count >= MAX_PROVIDER_GROUP_CONFLICTING_DEFINITIONS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider group conflicts exceed 4096 definitions",
            ));
        }
        definitions.insert(scope_hash, entry);
        self.definition_count += 1;
        Ok(())
    }

    fn keys(&self) -> HashSet<ProviderRefKey> {
        self.definitions_by_key.keys().cloned().collect()
    }

    fn payload(&self, raw_source_sha256: &[u8; 32]) -> io::Result<Vec<(String, BTreeSet<String>)>> {
        let mut entries = self
            .definitions_by_key
            .iter()
            .map(|(key, definitions)| -> io::Result<_> {
                if definitions.len() < 2 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider group conflict has fewer than two definitions",
                    ));
                }
                let definition_sha256 = definitions
                    .values()
                    .map(provider_entry_definition_sha256)
                    .collect::<io::Result<BTreeSet<_>>>()?;
                if definition_sha256.len() < 2 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider group conflict definitions are not distinct",
                    ));
                }
                Ok((
                    provider_ref_key_sha256(raw_source_sha256, key),
                    definition_sha256,
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;
        entries.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        Ok(entries)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ProviderDefinitions {
    definitions_by_key: HashMap<ProviderRefKey, BTreeMap<i64, BTreeMap<String, ProviderEntry>>>,
    conflict_count: usize,
    conflicting_definition_count: usize,
}

impl ProviderDefinitions {
    fn insert(&mut self, key: ProviderRefKey, mut entry: ProviderEntry) -> io::Result<()> {
        let definition_sha256 = provider_entry_definition_sha256(&entry)?;
        let scope_hash = entry.provider_group_scope_hash;
        let prior_scope_count = self.definitions_by_key.get(&key).map_or(0, BTreeMap::len);
        let is_new_scope = !self
            .definitions_by_key
            .get(&key)
            .is_some_and(|scopes| scopes.contains_key(&scope_hash));
        if is_new_scope {
            let next_conflict_count = self
                .conflict_count
                .saturating_add(usize::from(prior_scope_count == 1));
            let next_definition_count =
                self.conflicting_definition_count
                    .saturating_add(match prior_scope_count {
                        0 => 0,
                        1 => 2,
                        _ => 1,
                    });
            if next_conflict_count > MAX_PROVIDER_GROUP_CONFLICTS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider group conflicts exceed 1024 identifiers",
                ));
            }
            if next_definition_count > MAX_PROVIDER_GROUP_CONFLICTING_DEFINITIONS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider group conflicts exceed 4096 definitions",
                ));
            }
            self.conflict_count = next_conflict_count;
            self.conflicting_definition_count = next_definition_count;
        }
        let definitions = self
            .definitions_by_key
            .entry(key)
            .or_default()
            .entry(scope_hash)
            .or_default();
        if let Some(existing) = definitions.get_mut(&definition_sha256) {
            if *existing != entry {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider definition digest collision",
                ));
            }
            existing.source_locators.append(&mut entry.source_locators);
            existing
                .source_locators
                .sort_unstable_by_key(|locator| (locator.shard, locator.offset, locator.length));
            existing.source_locators.dedup();
            existing.source_locators.truncate(1);
            return Ok(());
        }
        entry
            .source_locators
            .sort_unstable_by_key(|locator| (locator.shard, locator.offset, locator.length));
        entry.source_locators.dedup();
        entry.source_locators.truncate(1);
        definitions.insert(definition_sha256, entry);
        Ok(())
    }

    fn into_materialized(
        self,
    ) -> io::Result<(
        HashMap<ProviderRefKey, ProviderEntry>,
        ProviderGroupDefinitionConflicts,
    )> {
        let mut provider_map = HashMap::new();
        let mut conflicts = ProviderGroupDefinitionConflicts::default();
        for (key, scopes) in self.definitions_by_key {
            let is_conflict = scopes.len() > 1;
            for definitions in scopes.into_values() {
                let mut entries = definitions.into_values();
                let first = entries.next().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider definition scope is empty",
                    )
                })?;
                let entry = entries.fold(first, combine_provider_entries);
                if is_conflict {
                    conflicts.record_entry(key.clone(), entry)?;
                } else {
                    provider_map.insert(key.clone(), entry);
                }
            }
        }
        Ok((provider_map, conflicts))
    }
}

enum ProviderEntryView<'a> {
    Borrowed(&'a ProviderEntry),
    Owned(ProviderEntry),
}

impl<'a> ProviderEntryView<'a> {
    fn entry_hash(&self) -> i64 {
        match self {
            Self::Borrowed(entry) => entry.entry_hash,
            Self::Owned(entry) => entry.entry_hash,
        }
    }

    fn provider_count(&self) -> i64 {
        match self {
            Self::Borrowed(entry) => entry.provider_count,
            Self::Owned(entry) => entry.provider_count,
        }
    }

    fn provider_group_hashes(&self) -> &[i64] {
        match self {
            Self::Borrowed(entry) => &entry.provider_group_hashes,
            Self::Owned(entry) => &entry.provider_group_hashes,
        }
    }

    fn npi(&self) -> &[i64] {
        match self {
            Self::Borrowed(entry) => &entry.npi,
            Self::Owned(entry) => &entry.npi,
        }
    }

    fn network_names(&self) -> &[String] {
        match self {
            Self::Borrowed(entry) => &entry.network_names,
            Self::Owned(entry) => &entry.network_names,
        }
    }
}

#[derive(Clone, Debug)]
struct RateLite {
    provider_refs: Vec<ProviderRefKey>,
    provider_groups: Vec<Value>,
    provider_groups_raw: Option<Box<RawValue>>,
    network_names: Vec<String>,
    prices: Vec<PriceLite>,
    prepared_price_set: Option<PriceSetLite>,
}

impl PartialEq for RateLite {
    fn eq(&self, other: &Self) -> bool {
        self.provider_refs == other.provider_refs
            && self.provider_groups == other.provider_groups
            && self.provider_groups_raw.as_deref().map(RawValue::get)
                == other.provider_groups_raw.as_deref().map(RawValue::get)
            && self.network_names == other.network_names
            && self.prices == other.prices
            && self.prepared_price_set == other.prepared_price_set
    }
}

impl Eq for RateLite {}

impl RateLite {
    fn price_count(&self) -> usize {
        self.prepared_price_set
            .as_ref()
            .map_or(self.prices.len(), |price_set| price_set.atoms.len())
    }

    fn has_inline_provider_groups(&self) -> bool {
        self.provider_groups_raw
            .as_deref()
            .is_some_and(|raw| !raw_provider_groups_is_empty(raw))
            || !self.provider_groups.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PriceLite {
    negotiated_type: Option<String>,
    negotiated_rate: String,
    expiration_date: Option<String>,
    service_code: Vec<String>,
    billing_class: Option<String>,
    setting: Option<String>,
    billing_code_modifier: Vec<String>,
    additional_information: Option<String>,
}

#[derive(Deserialize)]
struct RateLiteWire {
    #[serde(default)]
    provider_references: Vec<serde_json::Number>,
    #[serde(default)]
    provider_groups: Vec<Value>,
    #[serde(default)]
    negotiated_prices: Vec<PriceLiteWire>,
    #[serde(default)]
    network_name: StringOrStrings,
    #[serde(default)]
    network_names: StringOrStrings,
}

#[derive(Deserialize)]
struct V4RateLiteWire {
    #[serde(default)]
    provider_references: Vec<ProviderRefKey>,
    #[serde(default)]
    provider_groups: Option<Box<RawValue>>,
    #[serde(default)]
    negotiated_prices: Vec<PriceLiteWire>,
    #[serde(default)]
    network_name: StringOrStrings,
    #[serde(default)]
    network_names: StringOrStrings,
}

fn raw_provider_groups_is_empty(raw: &RawValue) -> bool {
    let bytes = raw.get().as_bytes();
    let start = bytes.iter().position(|byte| !byte.is_ascii_whitespace());
    let end = bytes.iter().rposition(|byte| !byte.is_ascii_whitespace());
    matches!(
        (start, end),
        (Some(start), Some(end))
            if bytes[start] == b'['
                && bytes[end] == b']'
                && bytes[start + 1..end].iter().all(u8::is_ascii_whitespace)
    )
}

fn validate_raw_provider_groups_array(raw: &RawValue) -> io::Result<bool> {
    let bytes = raw.get().as_bytes();
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "provider_groups is empty"))?;
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .expect("nonempty JSON has a final byte");
    if bytes[start] != b'[' || bytes[end] != b']' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_groups must be a JSON array",
        ));
    }
    Ok(!bytes[start + 1..end].iter().all(u8::is_ascii_whitespace))
}

#[derive(Deserialize)]
struct PriceLiteWire {
    #[serde(default)]
    negotiated_type: Option<String>,
    negotiated_rate: serde_json::Number,
    #[serde(default)]
    expiration_date: Option<String>,
    #[serde(default, deserialize_with = "deserialize_service_codes")]
    service_code: Vec<String>,
    #[serde(default)]
    billing_class: Option<String>,
    #[serde(default)]
    setting: Option<String>,
    #[serde(default)]
    billing_code_modifier: Vec<String>,
    #[serde(default)]
    additional_information: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(untagged)]
enum StringOrStrings {
    String(String),
    Strings(Vec<String>),
    #[default]
    Missing,
}

impl StringOrStrings {
    fn append_to(self, values: &mut Vec<String>) {
        match self {
            Self::String(value) => values.push(value),
            Self::Strings(items) => values.extend(items),
            Self::Missing => {}
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PriceAtomLite {
    global_id: GlobalId128,
    source_ordinal: u64,
    negotiated_type: Option<String>,
    negotiated_rate: String,
    expiration_date: Option<String>,
    service_code: Vec<String>,
    billing_class: Option<String>,
    setting: Option<String>,
    billing_code_modifier: Vec<String>,
    additional_information: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PriceSetLite {
    global_id: GlobalId128,
    atoms: Vec<PriceAtomLite>,
    atom_ids: Vec<GlobalId128>,
}

impl PriceSetLite {
    fn minimum_negotiated_rate(&self) -> &str {
        if self.atoms.len() == 1 {
            return &self.atoms[0].negotiated_rate;
        }
        self.atoms
            .iter()
            .min_by(|left, right| {
                compare_canonical_decimal_text(&left.negotiated_rate, &right.negotiated_rate)
            })
            .expect("price sets are nonempty")
            .negotiated_rate
            .as_str()
    }
}

#[derive(Default)]
struct ManifestGlobalIdCache {
    provider_sets: HashMap<String, GlobalId128>,
}

impl ManifestGlobalIdCache {
    fn provider_set_id(
        &mut self,
        provider_set_hash: &str,
        sorted_provider_group_hashes: &[i64],
        sorted_network_names: &[String],
    ) -> GlobalId128 {
        if let Some(global_id) = self.provider_sets.get(provider_set_hash) {
            return *global_id;
        }
        let global_id = provider_set_global_id_from_group_hashes_and_network_names(
            sorted_provider_group_hashes,
            sorted_network_names,
        );
        self.provider_sets
            .insert(provider_set_hash.to_string(), global_id);
        global_id
    }
}

#[derive(Clone, Default)]
struct CopyPathConfig {
    compact: Option<String>,
    manifest_serving: Option<String>,
    manifest_lean_serving: Option<String>,
    v3_serving_run_directory: Option<String>,
    v3_coverage_scope_id: Option<[u8; COVERAGE_SCOPE_ID_BYTES]>,
    manifest_provider_forward_sidecar: Option<String>,
    manifest_provider_inverted_sidecar: Option<String>,
    manifest_provider_set_component_sidecar: Option<String>,
    manifest_provider_component_group_sidecar: Option<String>,
    manifest_provider_group_tax_identity_sidecar: Option<String>,
    manifest_provider_group_tax_identity_v2_sidecar: Option<String>,
    manifest_provider_npi_sidecar: Option<String>,
    manifest_price_forward_sidecar: Option<String>,
    manifest_price_atom: Option<String>,
    manifest_price_set_atom: Option<String>,
    manifest_price_set_summary: Option<String>,
    manifest_provider_group_member: Option<String>,
    manifest_code_count: Option<String>,
    manifest_provider_set_dictionary: Option<String>,
    procedure: Option<String>,
    price_code_set: Option<String>,
    price_atom: Option<String>,
    price_set_entry: Option<String>,
    provider_set: Option<String>,
    provider_set_component: Option<String>,
    provider_set_entry: Option<String>,
    provider_entry_component: Option<String>,
    provider_group_member: Option<String>,
    manifest_only: bool,
}

// This first admission layer is intentionally lexical. The active scanner adds
// canonical-parent and existing-relation identity checks once inputs, secrets,
// concrete worker paths, and run-scoped directories are known.
fn normalized_absolute_lexical_path(path: &str) -> io::Result<PathBuf> {
    normalized_absolute_lexical_path_value(Path::new(path))
}

fn normalized_absolute_lexical_path_value(path: &Path) -> io::Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()?.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if normalized
                    .components()
                    .next_back()
                    .is_some_and(|tail| matches!(tail, Component::Normal(_)))
                {
                    normalized.pop();
                }
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    Ok(normalized)
}

fn configured_output_paths(paths: &CopyPathConfig) -> io::Result<Vec<(&'static str, PathBuf)>> {
    let configured = [
        ("compact", paths.compact.as_deref()),
        ("manifest_serving", paths.manifest_serving.as_deref()),
        (
            "manifest_lean_serving",
            paths.manifest_lean_serving.as_deref(),
        ),
        (
            "manifest_provider_forward_sidecar",
            paths.manifest_provider_forward_sidecar.as_deref(),
        ),
        (
            "manifest_provider_inverted_sidecar",
            paths.manifest_provider_inverted_sidecar.as_deref(),
        ),
        (
            "manifest_provider_set_component_sidecar",
            paths.manifest_provider_set_component_sidecar.as_deref(),
        ),
        (
            "manifest_provider_component_group_sidecar",
            paths.manifest_provider_component_group_sidecar.as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_sidecar",
            paths
                .manifest_provider_group_tax_identity_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_v2_sidecar",
            paths
                .manifest_provider_group_tax_identity_v2_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_npi_sidecar",
            paths.manifest_provider_npi_sidecar.as_deref(),
        ),
        (
            "manifest_price_forward_sidecar",
            paths.manifest_price_forward_sidecar.as_deref(),
        ),
        ("manifest_price_atom", paths.manifest_price_atom.as_deref()),
        (
            "manifest_price_set_atom",
            paths.manifest_price_set_atom.as_deref(),
        ),
        (
            "manifest_price_set_summary",
            paths.manifest_price_set_summary.as_deref(),
        ),
        (
            "manifest_provider_group_member",
            paths.manifest_provider_group_member.as_deref(),
        ),
        ("manifest_code_count", paths.manifest_code_count.as_deref()),
        (
            "manifest_provider_set_dictionary",
            paths.manifest_provider_set_dictionary.as_deref(),
        ),
        ("procedure", paths.procedure.as_deref()),
        ("price_code_set", paths.price_code_set.as_deref()),
        ("price_atom", paths.price_atom.as_deref()),
        ("price_set_entry", paths.price_set_entry.as_deref()),
        ("provider_set", paths.provider_set.as_deref()),
        (
            "provider_set_component",
            paths.provider_set_component.as_deref(),
        ),
        ("provider_set_entry", paths.provider_set_entry.as_deref()),
        (
            "provider_entry_component",
            paths.provider_entry_component.as_deref(),
        ),
        (
            "provider_group_member",
            paths.provider_group_member.as_deref(),
        ),
    ];
    configured
        .into_iter()
        .filter_map(|(name, path)| path.map(|path| (name, path)))
        .map(|(name, path)| Ok((name, normalized_absolute_lexical_path(path)?)))
        .collect()
}

fn validate_configured_output_paths_for_tax_identity(paths: &CopyPathConfig) -> io::Result<()> {
    let mut outputs = configured_output_paths(paths)?;
    for (name, path) in [
        (
            "manifest_provider_group_tax_identity_sidecar.building",
            paths
                .manifest_provider_group_tax_identity_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_v2_sidecar.building",
            paths
                .manifest_provider_group_tax_identity_v2_sidecar
                .as_deref(),
        ),
    ] {
        if let Some(path) = path {
            outputs.push((
                name,
                normalized_absolute_lexical_path(&format!("{path}.building"))?,
            ));
        }
    }
    for (index, (left_name, left_path)) in outputs.iter().enumerate() {
        for (right_name, right_path) in &outputs[index + 1..] {
            if left_path == right_path {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("configured output paths for {left_name} and {right_name} must differ"),
                ));
            }
        }
    }
    Ok(())
}

fn configured_v4_factor_mode(paths: &CopyPathConfig) -> io::Result<bool> {
    let enabled = env_bool(PROVIDER_GRAPH_V4_ENV, false);
    let has_set_component_path = paths.manifest_provider_set_component_sidecar.is_some();
    let has_component_group_path = paths.manifest_provider_component_group_sidecar.is_some();
    let has_tax_identity_path = paths.manifest_provider_group_tax_identity_sidecar.is_some();
    let has_tax_identity_v2_path = paths
        .manifest_provider_group_tax_identity_v2_sidecar
        .is_some();
    if has_set_component_path != has_component_group_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "V4 provider factor outputs require both set-to-component and component-to-group sidecar paths",
        ));
    }
    if enabled && !has_set_component_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{PROVIDER_GRAPH_V4_ENV} requires both V4 provider factor sidecar paths"),
        ));
    }
    if enabled && !has_tax_identity_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{PROVIDER_GRAPH_V4_ENV} requires the provider-group tax identity sidecar path"
            ),
        ));
    }
    if !enabled && has_tax_identity_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity output requires V4 provider factor mode",
        ));
    }
    if has_tax_identity_v2_path && !enabled {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity v2 output requires V4 provider factor mode",
        ));
    }
    if has_tax_identity_v2_path && !has_tax_identity_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity v2 output requires the v1 sidecar path",
        ));
    }
    #[cfg(not(unix))]
    if has_tax_identity_path || has_tax_identity_v2_path {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "provider-group tax identity sidecars require Unix file-identity and durability guarantees",
        ));
    }
    if has_tax_identity_path || has_tax_identity_v2_path {
        validate_configured_output_paths_for_tax_identity(paths)?;
    }
    Ok(enabled)
}

fn configured_shared_dedupe(
    worker_count: usize,
    serving_rate_dedupe_enabled: bool,
    factor_mode: bool,
    paired_tax_identity: bool,
) -> io::Result<SharedDedupe> {
    if paired_tax_identity && !factor_mode {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "paired provider tax identity collection requires V4 provider factor mode",
        ));
    }
    if factor_mode {
        let policy = load_tin_token_policy_with(env::READ_VAR)?;
        return Ok(if paired_tax_identity {
            SharedDedupe::new_with_v4_paired_tax_identity(
                worker_count,
                serving_rate_dedupe_enabled,
                policy,
            )
        } else {
            SharedDedupe::new_with_v4_tax_identity(
                worker_count,
                serving_rate_dedupe_enabled,
                policy,
            )
        });
    }
    Ok(SharedDedupe::new_with_serving_rate_dedupe(
        worker_count,
        serving_rate_dedupe_enabled,
    ))
}

impl CopyPathConfig {
    fn from_env() -> io::Result<Self> {
        let snapshot_arch = env::var("HLTHPRT_PTG2_SNAPSHOT_ARCH").map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("HLTHPRT_PTG2_SNAPSHOT_ARCH must be exactly {REQUIRED_SNAPSHOT_ARCH}"),
            )
        })?;
        if snapshot_arch != REQUIRED_SNAPSHOT_ARCH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("HLTHPRT_PTG2_SNAPSHOT_ARCH must be exactly {REQUIRED_SNAPSHOT_ARCH}"),
            ));
        }
        if env_bool(GROUP_NEGOTIATED_RATE_CHUNKS_ENV, false) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{GROUP_NEGOTIATED_RATE_CHUNKS_ENV} must be false for strict V3 exact source multiplicity"
                ),
            ));
        }
        let v3_serving_run_directory =
            env_path("HLTHPRT_PTG2_V3_SERVING_RUN_DIR").ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HLTHPRT_PTG2_V3_SERVING_RUN_DIR must be set explicitly",
                )
            })?;
        let v3_coverage_scope_id =
            parse_coverage_scope_id(&env::var(V3_COVERAGE_SCOPE_ID_ENV).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{V3_COVERAGE_SCOPE_ID_ENV} must be set explicitly"),
                )
            })?)?;

        let config = Self {
            v3_serving_run_directory: Some(v3_serving_run_directory),
            v3_coverage_scope_id: Some(v3_coverage_scope_id),
            manifest_provider_forward_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_FORWARD_SIDECAR_PATH",
            ),
            manifest_provider_inverted_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_INVERTED_SIDECAR_PATH",
            ),
            manifest_provider_set_component_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_SET_COMPONENT_SIDECAR_PATH",
            ),
            manifest_provider_component_group_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_COMPONENT_GROUP_SIDECAR_PATH",
            ),
            manifest_provider_group_tax_identity_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_SIDECAR_PATH",
            ),
            manifest_provider_group_tax_identity_v2_sidecar: env_path(
                PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH_ENV,
            ),
            manifest_price_atom: env_path("HLTHPRT_PTG2_MANIFEST_PRICE_ATOM_COPY_PATH"),
            manifest_price_set_atom: env_path("HLTHPRT_PTG2_MANIFEST_PRICE_SET_ATOM_COPY_PATH"),
            manifest_price_set_summary: env_path(
                "HLTHPRT_PTG2_MANIFEST_PRICE_SET_SUMMARY_COPY_PATH",
            ),
            manifest_provider_group_member: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_MEMBER_COPY_PATH",
            ),
            manifest_provider_set_dictionary: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_SET_DICTIONARY_COPY_PATH",
            ),
            manifest_only: true,
            ..Self::default()
        };
        configured_v4_factor_mode(&config)?;
        Ok(config)
    }

    fn has_file_paths(&self) -> bool {
        self.compact.is_some()
            || self.manifest_serving.is_some()
            || self.manifest_lean_serving.is_some()
            || self.v3_serving_run_directory.is_some()
            || self.has_manifest_sidecar_paths()
            || self.manifest_price_atom.is_some()
            || self.manifest_price_set_atom.is_some()
            || self.manifest_price_set_summary.is_some()
            || self.manifest_provider_group_member.is_some()
            || self.manifest_code_count.is_some()
            || self.manifest_provider_set_dictionary.is_some()
            || self.procedure.is_some()
            || self.price_code_set.is_some()
            || self.price_atom.is_some()
            || self.price_set_entry.is_some()
            || self.provider_set.is_some()
            || self.provider_set_component.is_some()
            || self.provider_set_entry.is_some()
            || self.provider_entry_component.is_some()
            || self.provider_group_member.is_some()
    }

    fn has_manifest_sidecar_paths(&self) -> bool {
        self.manifest_provider_forward_sidecar.is_some()
            || self.manifest_provider_inverted_sidecar.is_some()
            || self.manifest_provider_set_component_sidecar.is_some()
            || self.manifest_provider_component_group_sidecar.is_some()
            || self.manifest_provider_group_tax_identity_sidecar.is_some()
            || self
                .manifest_provider_group_tax_identity_v2_sidecar
                .is_some()
            || self.manifest_provider_npi_sidecar.is_some()
            || self.manifest_price_forward_sidecar.is_some()
    }

    fn for_worker(&self, worker_id: usize) -> Self {
        let suffix = format!(".worker{:04}", worker_id);
        Self {
            compact: self.compact.as_ref().map(|path| format!("{path}{suffix}")),
            manifest_serving: self
                .manifest_serving
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_lean_serving: self
                .manifest_lean_serving
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            v3_serving_run_directory: self.v3_serving_run_directory.clone(),
            v3_coverage_scope_id: self.v3_coverage_scope_id,
            manifest_provider_forward_sidecar: self.manifest_provider_forward_sidecar.clone(),
            manifest_provider_inverted_sidecar: self.manifest_provider_inverted_sidecar.clone(),
            manifest_provider_set_component_sidecar: self
                .manifest_provider_set_component_sidecar
                .clone(),
            manifest_provider_component_group_sidecar: self
                .manifest_provider_component_group_sidecar
                .clone(),
            manifest_provider_group_tax_identity_sidecar: self
                .manifest_provider_group_tax_identity_sidecar
                .clone(),
            manifest_provider_group_tax_identity_v2_sidecar: self
                .manifest_provider_group_tax_identity_v2_sidecar
                .clone(),
            manifest_provider_npi_sidecar: self.manifest_provider_npi_sidecar.clone(),
            manifest_price_forward_sidecar: self.manifest_price_forward_sidecar.clone(),
            manifest_price_atom: self
                .manifest_price_atom
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_price_set_atom: self
                .manifest_price_set_atom
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_price_set_summary: self
                .manifest_price_set_summary
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_provider_group_member: self
                .manifest_provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_code_count: self
                .manifest_code_count
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_provider_set_dictionary: self
                .manifest_provider_set_dictionary
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            procedure: self
                .procedure
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            price_code_set: self
                .price_code_set
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            price_atom: self
                .price_atom
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            price_set_entry: self
                .price_set_entry
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_set: self
                .provider_set
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_set_component: self
                .provider_set_component
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_set_entry: self
                .provider_set_entry
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_entry_component: self
                .provider_entry_component
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_group_member: self
                .provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_only: self.manifest_only,
        }
    }

    fn for_provider_refs(&self) -> Self {
        let suffix = ".provider_refs";
        Self {
            compact: None,
            manifest_serving: None,
            manifest_lean_serving: None,
            v3_serving_run_directory: None,
            v3_coverage_scope_id: None,
            manifest_provider_forward_sidecar: None,
            manifest_provider_inverted_sidecar: None,
            manifest_provider_set_component_sidecar: self
                .manifest_provider_set_component_sidecar
                .clone(),
            manifest_provider_component_group_sidecar: self
                .manifest_provider_component_group_sidecar
                .clone(),
            manifest_provider_group_tax_identity_sidecar: self
                .manifest_provider_group_tax_identity_sidecar
                .clone(),
            manifest_provider_group_tax_identity_v2_sidecar: self
                .manifest_provider_group_tax_identity_v2_sidecar
                .clone(),
            manifest_provider_npi_sidecar: None,
            manifest_price_forward_sidecar: None,
            manifest_price_atom: None,
            manifest_price_set_atom: None,
            manifest_price_set_summary: None,
            manifest_provider_group_member: self
                .manifest_provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_code_count: None,
            manifest_provider_set_dictionary: None,
            procedure: None,
            price_code_set: None,
            price_atom: None,
            price_set_entry: None,
            provider_set: None,
            provider_set_component: None,
            provider_set_entry: None,
            provider_entry_component: None,
            provider_group_member: self
                .provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_only: self.manifest_only,
        }
    }
}

fn worker_owned_output_paths(paths: &CopyPathConfig) -> io::Result<Vec<(&'static str, PathBuf)>> {
    let configured = [
        ("compact", paths.compact.as_deref()),
        ("manifest_serving", paths.manifest_serving.as_deref()),
        (
            "manifest_lean_serving",
            paths.manifest_lean_serving.as_deref(),
        ),
        ("manifest_price_atom", paths.manifest_price_atom.as_deref()),
        (
            "manifest_price_set_atom",
            paths.manifest_price_set_atom.as_deref(),
        ),
        (
            "manifest_price_set_summary",
            paths.manifest_price_set_summary.as_deref(),
        ),
        (
            "manifest_provider_group_member",
            paths.manifest_provider_group_member.as_deref(),
        ),
        ("manifest_code_count", paths.manifest_code_count.as_deref()),
        (
            "manifest_provider_set_dictionary",
            paths.manifest_provider_set_dictionary.as_deref(),
        ),
        ("procedure", paths.procedure.as_deref()),
        ("price_code_set", paths.price_code_set.as_deref()),
        ("price_atom", paths.price_atom.as_deref()),
        ("price_set_entry", paths.price_set_entry.as_deref()),
        ("provider_set", paths.provider_set.as_deref()),
        (
            "provider_set_component",
            paths.provider_set_component.as_deref(),
        ),
        ("provider_set_entry", paths.provider_set_entry.as_deref()),
        (
            "provider_entry_component",
            paths.provider_entry_component.as_deref(),
        ),
        (
            "provider_group_member",
            paths.provider_group_member.as_deref(),
        ),
    ];
    configured
        .into_iter()
        .filter_map(|(name, path)| path.map(|path| (name, path)))
        .map(|(name, path)| Ok((name, normalized_absolute_lexical_path(path)?)))
        .collect()
}

fn is_rotated_worker_output(candidate: &Path, worker_output: &Path) -> bool {
    if candidate.parent() != worker_output.parent() {
        return false;
    }
    let (Some(candidate_name), Some(worker_name)) = (
        candidate.file_name().and_then(|name| name.to_str()),
        worker_output.file_name().and_then(|name| name.to_str()),
    ) else {
        return false;
    };
    let Some(rotation) = candidate_name
        .strip_prefix(worker_name)
        .and_then(|suffix| suffix.strip_prefix(".part"))
        .and_then(|suffix| suffix.strip_suffix(".ready"))
    else {
        return false;
    };
    rotation.len() >= 6 && rotation.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ExistingPathIdentity {
    device: u64,
    inode: u64,
}

#[cfg(not(unix))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ExistingPathIdentity;

fn existing_path_identity(path: &Path) -> io::Result<Option<ExistingPathIdentity>> {
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    #[cfg(unix)]
    {
        Ok(existing_metadata_identity(&metadata))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        Ok(None)
    }
}

#[cfg(unix)]
fn existing_metadata_identity(metadata: &std::fs::Metadata) -> Option<ExistingPathIdentity> {
    use std::os::unix::fs::MetadataExt;

    Some(ExistingPathIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

fn publication_coordinate(path: &Path) -> io::Result<PathBuf> {
    let lexical = normalized_absolute_lexical_path_value(path)?;
    let parent = lexical
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = lexical.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "configured tax identity path is missing its file name",
        )
    })?;
    Ok(std::fs::canonicalize(parent)?.join(file_name))
}

fn resolved_existing_path(path: &Path, publication: &Path) -> io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(canonical) => Ok(canonical),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(publication.to_path_buf()),
        Err(error) => Err(error),
    }
}

struct RuntimeCollisionPath {
    lexical: PathBuf,
    publication: PathBuf,
    resolved_existing: PathBuf,
    existing_identity: Option<ExistingPathIdentity>,
}

impl RuntimeCollisionPath {
    fn new(path: &Path) -> io::Result<Self> {
        let unavailable = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "tax identity collision coordinate could not be resolved",
            )
        };
        let publication = publication_coordinate(path).map_err(|_| unavailable())?;
        Ok(Self {
            lexical: normalized_absolute_lexical_path_value(path).map_err(|_| unavailable())?,
            resolved_existing: resolved_existing_path(path, &publication)
                .map_err(|_| unavailable())?,
            publication,
            existing_identity: existing_path_identity(path).map_err(|_| unavailable())?,
        })
    }

    fn conflicts_with(&self, other: &Self) -> bool {
        self.lexical == other.lexical
            || self.publication == other.publication
            || self.resolved_existing == other.resolved_existing
            || self.publication == other.resolved_existing
            || self.resolved_existing == other.publication
            || self
                .existing_identity
                .zip(other.existing_identity)
                .is_some_and(|(left, right)| left == right)
            || is_rotated_worker_output(&self.lexical, &other.lexical)
            || is_rotated_worker_output(&self.publication, &other.publication)
    }
}

fn validate_runtime_tax_identity_output_paths(
    paths: &CopyPathConfig,
    input_path: &Path,
    token_secret_path: &Path,
    source_witness_scratch_path: Option<&Path>,
    worker_count: usize,
    provider_ref_worker_count: usize,
) -> io::Result<()> {
    if paths.manifest_provider_group_tax_identity_sidecar.is_none()
        && paths
            .manifest_provider_group_tax_identity_v2_sidecar
            .is_none()
    {
        return Ok(());
    }
    let mut protected = Vec::with_capacity(4);
    for (name, path) in [
        (
            "manifest_provider_group_tax_identity_sidecar",
            paths
                .manifest_provider_group_tax_identity_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_v2_sidecar",
            paths
                .manifest_provider_group_tax_identity_v2_sidecar
                .as_deref(),
        ),
    ] {
        if let Some(path) = path {
            protected.push((name, RuntimeCollisionPath::new(Path::new(path))?));
            protected.push((
                if name == "manifest_provider_group_tax_identity_sidecar" {
                    "manifest_provider_group_tax_identity_sidecar.building"
                } else {
                    "manifest_provider_group_tax_identity_v2_sidecar.building"
                },
                RuntimeCollisionPath::new(Path::new(&format!("{path}.building")))?,
            ));
        }
    }
    for (index, (left_name, left_path)) in protected.iter().enumerate() {
        for (right_name, right_path) in &protected[index + 1..] {
            if left_path.conflicts_with(right_path) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured tax identity outputs {left_name} and {right_name} conflict"
                    ),
                ));
            }
        }
    }

    let mut derived = vec![
        (
            "raw_input".to_string(),
            RuntimeCollisionPath::new(input_path)?,
        ),
        (
            "token_secret".to_string(),
            RuntimeCollisionPath::new(token_secret_path)?,
        ),
    ];
    for (name, path) in configured_output_paths(paths)? {
        if matches!(
            name,
            "manifest_provider_group_tax_identity_sidecar"
                | "manifest_provider_group_tax_identity_v2_sidecar"
        ) {
            continue;
        }
        derived.push((format!("{name}.final"), RuntimeCollisionPath::new(&path)?));
    }
    for worker_id in 0..worker_count.max(1) {
        for (name, path) in worker_owned_output_paths(&paths.for_worker(worker_id))? {
            derived.push((
                format!("{name}.worker{worker_id:04}"),
                RuntimeCollisionPath::new(&path)?,
            ));
        }
    }
    let provider_ref_paths = paths.for_provider_refs();
    for worker_id in 0..provider_ref_worker_count.max(1) {
        for (name, path) in worker_owned_output_paths(&provider_ref_paths.for_worker(worker_id))? {
            derived.push((
                format!("{name}.provider_refs.worker{worker_id:04}"),
                RuntimeCollisionPath::new(&path)?,
            ));
        }
    }

    for (protected_name, protected_path) in &protected {
        for (derived_name, derived_path) in &derived {
            if protected_path.conflicts_with(derived_path) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured tax identity output {protected_name} conflicts with {derived_name}"
                    ),
                ));
            }
        }
    }

    let mut reserved_directories = Vec::with_capacity(2);
    if let Some(path) = paths.v3_serving_run_directory.as_deref() {
        reserved_directories.push((
            "serving_run_directory",
            normalized_absolute_lexical_path(path)?,
            std::fs::canonicalize(path)?,
        ));
    }
    if let Some(path) = source_witness_scratch_path {
        reserved_directories.push((
            "source_witness_scratch",
            normalized_absolute_lexical_path_value(path)?,
            std::fs::canonicalize(path)?,
        ));
    }
    for (protected_name, protected_path) in &protected {
        for (reserved_name, reserved_lexical_path, reserved_resolved_path) in &reserved_directories
        {
            if protected_path.lexical.starts_with(reserved_lexical_path)
                || protected_path
                    .publication
                    .starts_with(reserved_resolved_path)
                || protected_path
                    .resolved_existing
                    .starts_with(reserved_resolved_path)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured tax identity output {protected_name} conflicts with {reserved_name}"
                    ),
                ));
            }
        }
    }
    Ok(())
}

fn env_path(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

struct CopyFileEvent {
    record_kind: String,
    path: String,
    bytes: u64,
    row_count: u64,
    final_file: bool,
    partition: Option<usize>,
    partition_count: Option<usize>,
    format: Option<String>,
    version: Option<u32>,
    sha256: Option<String>,
}

fn emit_copy_file_event<W: Write>(writer: &mut W, event: &CopyFileEvent) -> io::Result<()> {
    let mut payload = Map::new();
    payload.insert("path".to_string(), json!(event.path));
    payload.insert("bytes".to_string(), json!(event.bytes));
    payload.insert("row_count".to_string(), json!(event.row_count));
    payload.insert("final".to_string(), json!(event.final_file));
    if let Some(partition) = event.partition {
        payload.insert("partition".to_string(), json!(partition));
    }
    if let Some(partition_count) = event.partition_count {
        payload.insert("partition_count".to_string(), json!(partition_count));
    }
    if let Some(format) = event.format.as_ref() {
        payload.insert("format".to_string(), json!(format));
    }
    if let Some(version) = event.version {
        payload.insert("version".to_string(), json!(version));
    }
    if let Some(sha256) = event.sha256.as_ref() {
        payload.insert("sha256".to_string(), json!(sha256));
    }
    emit_json_record(writer, &event.record_kind, &Value::Object(payload))
}

struct CopyFileEventGate {
    deferred: Option<Vec<CopyFileEvent>>,
    baseline_paths: HashSet<PathBuf>,
    cleanup_paths: HashSet<PathBuf>,
}

impl CopyFileEventGate {
    fn passthrough() -> Self {
        Self {
            deferred: None,
            baseline_paths: HashSet::new(),
            cleanup_paths: HashSet::new(),
        }
    }

    fn deferred_for_scan(
        paths: &CopyPathConfig,
        worker_count: usize,
        provider_ref_worker_count: usize,
    ) -> io::Result<Self> {
        let configured_paths = configured_output_paths(paths)?;
        let mut parent_directories = configured_paths
            .iter()
            .filter_map(|(_name, path)| path.parent().map(Path::to_path_buf))
            .collect::<HashSet<_>>();
        if let Some(directory) = paths.v3_serving_run_directory.as_deref() {
            parent_directories.insert(normalized_absolute_lexical_path(directory)?);
        }
        let mut baseline_paths = HashSet::new();
        for directory in parent_directories {
            match std::fs::read_dir(directory) {
                Ok(entries) => {
                    for entry in entries.filter_map(Result::ok) {
                        baseline_paths
                            .insert(normalized_absolute_lexical_path_value(&entry.path())?);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }

        let mut task_paths = configured_paths
            .into_iter()
            .map(|(_name, path)| path)
            .collect::<Vec<_>>();
        for worker_id in 0..worker_count.max(1) {
            task_paths.extend(
                worker_owned_output_paths(&paths.for_worker(worker_id))?
                    .into_iter()
                    .map(|(_name, path)| path),
            );
        }
        let provider_paths = paths.for_provider_refs();
        for worker_id in 0..provider_ref_worker_count.max(1) {
            task_paths.extend(
                worker_owned_output_paths(&provider_paths.for_worker(worker_id))?
                    .into_iter()
                    .map(|(_name, path)| path),
            );
        }
        let cleanup_paths = task_paths
            .into_iter()
            .filter(|path| !baseline_paths.contains(path))
            .collect();
        Ok(Self {
            deferred: Some(Vec::new()),
            baseline_paths,
            cleanup_paths,
        })
    }

    fn publish<W: Write>(&mut self, writer: &mut W, event: CopyFileEvent) -> io::Result<bool> {
        if let Some(events) = self.deferred.as_mut() {
            let path = normalized_absolute_lexical_path(&event.path)?;
            if !self.baseline_paths.contains(&path) {
                self.cleanup_paths.insert(path);
            }
            events.push(event);
            return Ok(false);
        }
        emit_copy_file_event(writer, &event)?;
        Ok(true)
    }

    fn release<W: Write>(&mut self, writer: &mut W) -> io::Result<()> {
        let Some(events) = self.deferred.as_mut() else {
            return Ok(());
        };
        for event in std::mem::take(events) {
            emit_copy_file_event(writer, &event)?;
        }
        writer.flush()?;
        self.deferred = None;
        self.cleanup_paths.clear();
        Ok(())
    }
}

impl Drop for CopyFileEventGate {
    fn drop(&mut self) {
        if self.deferred.is_none() {
            return;
        }
        for path in self.cleanup_paths.drain() {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn drain_copy_file_events<W: Write>(
    event_rx: &Receiver<CopyFileEvent>,
    writer: &mut W,
    gate: &mut CopyFileEventGate,
) -> io::Result<()> {
    let mut emitted = false;
    for event in event_rx.try_iter() {
        emitted |= gate.publish(writer, event)?;
    }
    if emitted {
        writer.flush()?;
    }
    Ok(())
}

fn drain_copy_file_events_until_workers_finish<W: Write, T>(
    event_rx: &Receiver<CopyFileEvent>,
    handles: &[(usize, thread::JoinHandle<T>)],
    writer: &mut W,
    gate: &mut CopyFileEventGate,
) -> io::Result<()> {
    let mut emitted = false;
    while handles
        .iter()
        .any(|(_worker_id, handle)| !handle.is_finished())
    {
        match event_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(event) => {
                emitted |= gate.publish(writer, event)?;
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    for event in event_rx.try_iter() {
        emitted |= gate.publish(writer, event)?;
    }
    if emitted {
        writer.flush()?;
    }
    Ok(())
}

fn send_worker_job<W: Write>(
    io_state: &mut InNetworkEnqueueIo<'_, W>,
    mut job: WorkerJob,
) -> io::Result<()> {
    let mut blocked_since: Option<Instant> = None;
    let queued_bytes = job.raw_byte_len();
    loop {
        if io_state
            .cancelled
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "parallel range production cancelled",
            ));
        }
        let depth_before_send = io_state.tx.len();
        io_state
            .raw_chunk_stats
            .queue_bytes
            .begin_send(queued_bytes);
        match io_state.tx.try_send(job) {
            Ok(()) => {
                io_state.raw_chunk_stats.record_queue_depth(
                    depth_before_send
                        .saturating_add(1)
                        .min(io_state.tx.capacity().unwrap_or(usize::MAX)),
                );
                if let Some(started_at) = blocked_since.take() {
                    *io_state.producer_blocked_micros = io_state
                        .producer_blocked_micros
                        .saturating_add(started_at.elapsed().as_micros());
                }
                return Ok(());
            }
            Err(TrySendError::Full(returned_job)) => {
                io_state
                    .raw_chunk_stats
                    .queue_bytes
                    .finish_receive(queued_bytes);
                if blocked_since.is_none() {
                    blocked_since = Some(Instant::now());
                    io_state.raw_chunk_stats.record_queue_blocked();
                }
                io_state
                    .raw_chunk_stats
                    .record_queue_depth(io_state.tx.capacity().unwrap_or(depth_before_send));
                job = returned_job;
                drain_copy_file_events(
                    io_state.event_rx,
                    io_state.writer,
                    io_state.copy_file_event_gate,
                )?;
                thread::yield_now();
            }
            Err(TrySendError::Disconnected(returned_job)) => {
                io_state
                    .raw_chunk_stats
                    .queue_bytes
                    .finish_receive(queued_bytes);
                if let Some(flag) = io_state.cancelled {
                    flag.store(true, Ordering::Release);
                }
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    format!(
                        "compact worker queue closed while sending {}",
                        returned_job.name()
                    ),
                ));
            }
        }
    }
}

fn send_provider_ref_batch<W: Write>(
    tx: &Sender<RawRateChunk>,
    event_rx: &Receiver<CopyFileEvent>,
    writer: &mut W,
    producer_blocked_micros: &mut u128,
    raw_chunk_stats: &mut RawChunkStats,
    gate: &mut CopyFileEventGate,
    mut batch: RawRateChunk,
) -> io::Result<()> {
    let mut blocked_since: Option<Instant> = None;
    let queued_bytes = batch.byte_len();
    loop {
        let depth_before_send = tx.len();
        raw_chunk_stats.queue_bytes.begin_send(queued_bytes);
        match tx.try_send(batch) {
            Ok(()) => {
                raw_chunk_stats.record_queue_depth(
                    depth_before_send
                        .saturating_add(1)
                        .min(tx.capacity().unwrap_or(usize::MAX)),
                );
                if let Some(started_at) = blocked_since.take() {
                    *producer_blocked_micros =
                        producer_blocked_micros.saturating_add(started_at.elapsed().as_micros());
                }
                return Ok(());
            }
            Err(TrySendError::Full(returned_batch)) => {
                raw_chunk_stats.queue_bytes.finish_receive(queued_bytes);
                if blocked_since.is_none() {
                    blocked_since = Some(Instant::now());
                    raw_chunk_stats.record_queue_blocked();
                }
                raw_chunk_stats.record_queue_depth(tx.capacity().unwrap_or(depth_before_send));
                batch = returned_batch;
                drain_copy_file_events(event_rx, writer, gate)?;
                thread::yield_now();
            }
            Err(TrySendError::Disconnected(_returned_batch)) => {
                raw_chunk_stats.queue_bytes.finish_receive(queued_bytes);
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "provider-reference worker queue closed while sending raw batch",
                ));
            }
        }
    }
}

fn panic_payload_message(payload: &(dyn Any + Send + 'static)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_string();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "non-string panic payload".to_string()
}

fn emit_worker_failure<W: Write>(
    writer: &mut W,
    worker_id: usize,
    failure_type: &str,
    message: &str,
) -> io::Result<()> {
    eprintln!(
        "PTG2_SCANNER_WORKER_FAILED\tworker_id={worker_id}\ttype={failure_type}\terror={message}"
    );
    emit_json_record(
        writer,
        "scanner_worker_error",
        &json!({
            "worker_id": worker_id,
            "type": failure_type,
            "error": message,
        }),
    )?;
    writer.flush()
}

fn log_worker_failure(worker_id: usize, failure_type: &str, message: &str) {
    eprintln!(
        "PTG2_SCANNER_WORKER_FAILED\tworker_id={worker_id}\ttype={failure_type}\terror={message}"
    );
}

fn provider_group_hash(
    tin: &Value,
    npi: &[i64],
    quarantined_npi: &[i64],
    quarantined_npi_text: &[String],
) -> i64 {
    let mut payload = vec![
        json!("provider_group"),
        json!(normalize_tin_type(tin.get("type"))),
        json!(normalize_tin_value(tin.get("value"))),
        json!(npi),
    ];
    if !quarantined_npi.is_empty() {
        let mut distinct_quarantined_npi = quarantined_npi.to_vec();
        distinct_quarantined_npi.sort_unstable();
        distinct_quarantined_npi.dedup();
        payload.push(json!({
            "quarantined_npi": distinct_quarantined_npi,
            "contract": "provider_group_quarantined_npi_v1",
        }));
    }
    if !quarantined_npi_text.is_empty() {
        let mut distinct_quarantined_npi_text = quarantined_npi_text.to_vec();
        distinct_quarantined_npi_text.sort_unstable();
        distinct_quarantined_npi_text.dedup();
        payload.push(json!({
            "quarantined_npi_text": distinct_quarantined_npi_text,
            "contract": "provider_group_quarantined_npi_text_v1",
        }));
    }
    make_checksum(payload)
}

fn validate_optional_string_value(value: Option<&Value>, field_name: &str) -> io::Result<()> {
    if value.is_none() || matches!(value, Some(Value::String(_) | Value::Null)) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{field_name} must be a JSON string or null"),
    ))
}

fn validate_provider_group(
    group: &Value,
    allow_empty_npi_tin_only: bool,
) -> io::Result<StrictNpiList> {
    let group = group.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_groups elements must be JSON objects",
        )
    })?;
    let npi_partition = if allow_empty_npi_tin_only {
        strict_npi_partition_allow_empty_tin_only(group.get("npi"))?
    } else {
        strict_npi_partition(group.get("npi"))?
    };
    if allow_empty_npi_tin_only {
        return Ok(npi_partition);
    }
    let tin = group.get("tin").and_then(Value::as_object).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider group tin must be a JSON object",
        )
    })?;
    for field_name in ["type", "value"] {
        match tin.get(field_name) {
            Some(Value::String(value)) if !value.trim().is_empty() => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("provider group tin.{field_name} must be a non-empty JSON string"),
                ));
            }
        }
    }
    validate_optional_string_value(tin.get("business_name"), "provider group tin.business_name")?;
    Ok(npi_partition)
}

fn provider_reference_network_names(provider_ref: &Value) -> io::Result<Vec<String>> {
    match provider_ref.get("network_name") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(value)) => Ok(vec![value.clone()]),
        Some(Value::Array(values)) if values.iter().all(Value::is_string) => Ok(values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()),
        Some(Value::Array(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider reference network_name elements must be strings",
        )),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider reference network_name must be a string, an array of strings, or null",
        )),
    }
}

fn provider_group_payload_canonical_json(
    provider_group_hash: i64,
    tin_type: &str,
    tin_value: &str,
    npi: &[i64],
    quarantined_npi: &[i64],
    quarantined_npi_text: &[String],
) -> String {
    let tin_type_json = serde_json::to_string(tin_type).unwrap_or_else(|_| "\"\"".to_string());
    let tin_value_json = serde_json::to_string(tin_value).unwrap_or_else(|_| "\"\"".to_string());
    let npi_json = serde_json::to_string(npi).unwrap_or_else(|_| "[]".to_string());
    if quarantined_npi.is_empty() && quarantined_npi_text.is_empty() {
        format!(
            "{{\"npi\":{npi_json},\"provider_group_hash\":{provider_group_hash},\"tin_type\":{tin_type_json},\"tin_value\":{tin_value_json}}}"
        )
    } else {
        let mut distinct_quarantined_npi = quarantined_npi.to_vec();
        distinct_quarantined_npi.sort_unstable();
        distinct_quarantined_npi.dedup();
        let quarantined_json =
            serde_json::to_string(&distinct_quarantined_npi).unwrap_or_else(|_| "[]".to_string());
        if quarantined_npi_text.is_empty() {
            return format!(
                "{{\"npi\":{npi_json},\"provider_group_hash\":{provider_group_hash},\"quarantined_npi\":{quarantined_json},\"tin_type\":{tin_type_json},\"tin_value\":{tin_value_json}}}"
            );
        }
        let mut distinct_quarantined_npi_text = quarantined_npi_text.to_vec();
        distinct_quarantined_npi_text.sort_unstable();
        distinct_quarantined_npi_text.dedup();
        let quarantined_text_json = serde_json::to_string(&distinct_quarantined_npi_text)
            .expect("provider identifier strings serialize");
        format!(
            "{{\"npi\":{npi_json},\"provider_group_hash\":{provider_group_hash},\"quarantined_npi\":{quarantined_json},\"quarantined_npi_text\":{quarantined_text_json},\"tin_type\":{tin_type_json},\"tin_value\":{tin_value_json}}}"
        )
    }
}

fn provider_set_checksum_from_group_payloads(mut group_payload_jsons: Vec<String>) -> i64 {
    group_payload_jsons.sort_unstable();
    let mut payload = String::from("[\"provider_set\",[");
    for (idx, item) in group_payload_jsons.iter().enumerate() {
        if idx > 0 {
            payload.push(',');
        }
        payload.push_str(item);
    }
    payload.push_str("]]");
    xxh3_63(payload.as_bytes()) as i64
}

fn build_provider_entry_audited(
    provider_ref: &Value,
    allow_empty_npi_tin_only: bool,
) -> io::Result<(ProviderEntry, u64)> {
    let network_names = canonical_text_list(provider_reference_network_names(provider_ref)?, false);
    let groups = provider_ref
        .get("provider_groups")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider_groups must be an array",
            )
        })?;
    if groups.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_groups must contain at least one provider group",
        ));
    }
    let build_provider_set_payload = groups.len() > 1;
    let mut group_payload_jsons: Vec<String> = Vec::new();
    let mut group_hashes: Vec<i64> = Vec::new();
    let mut group_scopes: Vec<(String, String)> = Vec::new();
    let mut provider_npis: Vec<i64> = Vec::new();
    let mut quarantined_npis: Vec<i64> = Vec::new();
    let mut quarantined_npi_texts: Vec<String> = Vec::new();
    let mut empty_npi_tin_only_normalization_count = 0u64;
    for group in groups {
        let npi_partition = validate_provider_group(group, allow_empty_npi_tin_only)?;
        if npi_partition.empty_array_normalized {
            empty_npi_tin_only_normalization_count = empty_npi_tin_only_normalization_count
                .checked_add(1)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "empty NPI TIN-only normalization count overflow",
                    )
                })?;
        }
        let tin = group.get("tin").unwrap_or(&Value::Null);
        let npi = npi_partition.valid;
        let quarantined_npi = npi_partition.quarantined;
        let quarantined_npi_text = npi_partition.quarantined_text;
        let tin_type = normalize_tin_type(tin.get("type"));
        let tin_value = normalize_tin_value(tin.get("value"));
        group_scopes.push((tin_type.clone(), tin_value.clone()));
        let group_hash = provider_group_hash(tin, &npi, &quarantined_npi, &quarantined_npi_text);
        group_hashes.push(group_hash);
        provider_npis.extend(npi.iter().copied());
        quarantined_npis.extend(quarantined_npi.iter().copied());
        quarantined_npi_texts.extend(quarantined_npi_text.iter().cloned());
        if build_provider_set_payload {
            group_payload_jsons.push(provider_group_payload_canonical_json(
                group_hash,
                &tin_type,
                &tin_value,
                &npi,
                &quarantined_npi,
                &quarantined_npi_text,
            ));
        }
    }
    group_hashes.sort_unstable();
    group_hashes.dedup();
    group_hashes.shrink_to_fit();
    provider_npis.sort_unstable();
    provider_npis.dedup();
    provider_npis.shrink_to_fit();
    quarantined_npis.sort_unstable();
    quarantined_npis.shrink_to_fit();
    quarantined_npi_texts.sort_unstable();
    quarantined_npi_texts.shrink_to_fit();
    group_scopes.sort_unstable();
    group_scopes.dedup();
    let provider_group_scope_hash = make_checksum(vec![
        json!("provider_group_scope"),
        json!(&network_names),
        json!(group_scopes),
    ]);
    let entry_hash = if build_provider_set_payload {
        provider_set_checksum_from_group_payloads(group_payload_jsons)
    } else {
        group_hashes[0]
    };
    Ok((
        ProviderEntry {
            entry_hash,
            provider_group_scope_hash,
            provider_count: i64::try_from(provider_npis.len()).unwrap_or(i64::MAX),
            provider_group_hashes: group_hashes,
            npi: provider_npis,
            quarantined_npi: quarantined_npis,
            quarantined_npi_text: quarantined_npi_texts,
            network_names,
            source_locators: Vec::new(),
        },
        empty_npi_tin_only_normalization_count,
    ))
}

#[cfg(test)]
fn build_provider_entry(provider_ref: &Value) -> io::Result<ProviderEntry> {
    build_provider_entry_audited(provider_ref, false).map(|(entry, _normalization_count)| entry)
}

fn provider_ref_key(value: &Value) -> io::Result<ProviderRefKey> {
    let Value::Number(number) = value else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_group_id must be a JSON integer",
        ));
    };
    ProviderRefKey::from_number(number.clone(), "provider_group_id")
}

#[cfg(test)]
fn provider_ref_definition(value: &Value) -> io::Result<(ProviderRefKey, ProviderEntry)> {
    provider_ref_definition_audited(value, false)
        .map(|(key, entry, _normalization_count)| (key, entry))
}

fn provider_ref_definition_audited(
    value: &Value,
    allow_empty_npi_tin_only: bool,
) -> io::Result<(ProviderRefKey, ProviderEntry, u64)> {
    let key_value = value.get("provider_group_id").ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider reference is missing provider_group_id",
        )
    })?;
    let (entry, normalization_count) =
        build_provider_entry_audited(value, allow_empty_npi_tin_only)?;
    Ok((provider_ref_key(key_value)?, entry, normalization_count))
}

fn provider_identifier_quarantine_payload(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    inline_quarantine: ProviderIdentifierQuarantine,
    provider_group_conflicts: &ProviderGroupDefinitionConflicts,
    raw_source_sha256: &[u8; 32],
) -> io::Result<Value> {
    let mut quarantine = inline_quarantine;
    for entry in provider_map.values() {
        quarantine.record(&entry.quarantined_npi)?;
        quarantine.record_text(&entry.quarantined_npi_text)?;
    }
    for definitions in provider_group_conflicts.definitions_by_key.values() {
        for entry in definitions.values() {
            quarantine.record(&entry.quarantined_npi)?;
            quarantine.record_text(&entry.quarantined_npi_text)?;
        }
    }
    quarantine.payload_with_provider_group_conflicts(
        &provider_group_conflicts.payload(raw_source_sha256)?,
    )
}

fn record_and_clear_provider_identifier_quarantine(
    provider_map: &mut HashMap<ProviderRefKey, ProviderEntry>,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    for entry in provider_map.values_mut() {
        let quarantined_npi = std::mem::take(&mut entry.quarantined_npi);
        let quarantined_npi_text = std::mem::take(&mut entry.quarantined_npi_text);
        dedupe.record_quarantined_provider_identifiers(&quarantined_npi)?;
        dedupe.record_quarantined_provider_identifier_texts(&quarantined_npi_text)?;
    }
    Ok(())
}

fn empty_npi_tin_only_normalization_payload(occurrence_count: u64) -> Value {
    const HASH_DOMAIN: &[u8] = b"PTG2_V4_EMPTY_NPI_TIN_ONLY_NORMALIZATION_V1\0";
    let mut digest = Sha256::new();
    digest.update(HASH_DOMAIN);
    digest.update(occurrence_count.to_be_bytes());
    let digest = digest.finalize();
    let mut sha256 = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut sha256, "{byte:02x}").expect("writing to a String cannot fail");
    }
    json!({
        "contract": "ptg2_v4_empty_npi_tin_only_normalization_v1",
        "source_shape": "empty_array",
        "canonical_equivalent": "zero_marker",
        "occurrence_count": occurrence_count,
        "emitted_npi_edge_count": 0,
        "sha256": sha256,
    })
}

fn scanner_summary_with_v4_empty_npi_audit(
    mut summary: Value,
    factor_mode: bool,
    occurrence_count: u64,
) -> Value {
    if factor_mode {
        summary
            .as_object_mut()
            .expect("scanner summary must be a JSON object")
            .insert(
                "empty_npi_tin_only_normalization".to_string(),
                empty_npi_tin_only_normalization_payload(occurrence_count),
            );
    }
    summary
}

#[cfg(test)]
fn insert_provider_definition(
    provider_map: &mut HashMap<ProviderRefKey, ProviderEntry>,
    key: ProviderRefKey,
    entry: ProviderEntry,
) -> io::Result<()> {
    if let Some(existing) = provider_map.get(&key).cloned() {
        if existing == entry {
            return Ok(());
        }
        if existing.provider_group_scope_hash != entry.provider_group_scope_hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("conflicting provider_group_id definition: {key}"),
            ));
        }
        provider_map.insert(key, combine_provider_entries(existing, entry));
        return Ok(());
    }
    provider_map.insert(key, entry);
    Ok(())
}

#[cfg(test)]
fn validate_preloaded_provider_definition(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    key: &ProviderRefKey,
    entry: &ProviderEntry,
) -> io::Result<()> {
    match provider_map.get(key) {
        Some(preloaded) if preloaded == entry => Ok(()),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("provider_group_id definition changed after preflight: {key}"),
        )),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("provider_group_id definition appeared after preflight: {key}"),
        )),
    }
}

fn provider_set_from_ref_keys(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    refs: &[ProviderRefKey],
) -> io::Result<Option<ProviderEntry>> {
    let mut entry_hashes: HashSet<i64> = HashSet::new();
    let mut group_hashes: HashSet<i64> = HashSet::new();
    let mut provider_npis: HashSet<i64> = HashSet::new();
    let mut quarantined_npis: Vec<i64> = Vec::new();
    let mut quarantined_npi_texts: Vec<String> = Vec::new();
    let mut network_names: HashSet<String> = HashSet::new();
    for key in refs {
        let entry = provider_map.get(key).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unresolved provider reference: {key}"),
            )
        })?;
        entry_hashes.insert(entry.entry_hash);
        for group_hash in &entry.provider_group_hashes {
            group_hashes.insert(*group_hash);
        }
        for npi in &entry.npi {
            provider_npis.insert(*npi);
        }
        quarantined_npis.extend(entry.quarantined_npi.iter().copied());
        quarantined_npi_texts.extend(entry.quarantined_npi_text.iter().cloned());
        network_names.extend(entry.network_names.iter().cloned());
    }
    if entry_hashes.is_empty() {
        return Ok(None);
    }
    let mut sorted_entry_hashes: Vec<i64> = entry_hashes.into_iter().collect();
    sorted_entry_hashes.sort_unstable();
    let mut sorted_group_hashes: Vec<i64> = group_hashes.into_iter().collect();
    sorted_group_hashes.sort_unstable();
    let mut sorted_provider_npis: Vec<i64> = provider_npis.into_iter().collect();
    sorted_provider_npis.sort_unstable();
    quarantined_npis.sort_unstable();
    quarantined_npi_texts.sort_unstable();
    let mut sorted_network_names: Vec<String> = network_names.into_iter().collect();
    sorted_network_names.sort_unstable();
    let provider_count = i64::try_from(sorted_provider_npis.len()).unwrap_or(i64::MAX);
    let entry_hash = if sorted_entry_hashes.len() == 1 {
        sorted_entry_hashes[0]
    } else {
        checksum_i64_list("provider_rate_provider_set", &sorted_entry_hashes)
    };
    Ok(Some(ProviderEntry {
        entry_hash,
        provider_group_scope_hash: 0,
        provider_count,
        provider_group_hashes: sorted_group_hashes,
        npi: sorted_provider_npis,
        quarantined_npi: quarantined_npis,
        quarantined_npi_text: quarantined_npi_texts,
        network_names: sorted_network_names,
        source_locators: Vec::new(),
    }))
}

fn combine_provider_entries(first: ProviderEntry, second: ProviderEntry) -> ProviderEntry {
    let mut scope_hashes = vec![
        first.provider_group_scope_hash,
        second.provider_group_scope_hash,
    ];
    scope_hashes.sort_unstable();
    scope_hashes.dedup();
    let provider_group_scope_hash = if scope_hashes.len() == 1 {
        scope_hashes[0]
    } else {
        checksum_i64_list("provider_group_scope_set", &scope_hashes)
    };
    let mut group_hashes: Vec<i64> = first
        .provider_group_hashes
        .into_iter()
        .chain(second.provider_group_hashes)
        .collect();
    group_hashes.sort_unstable();
    group_hashes.dedup();
    let mut provider_npis: Vec<i64> = first.npi.into_iter().chain(second.npi).collect();
    provider_npis.sort_unstable();
    provider_npis.dedup();
    let mut quarantined_npis: Vec<i64> = first
        .quarantined_npi
        .into_iter()
        .chain(second.quarantined_npi)
        .collect();
    quarantined_npis.sort_unstable();
    let mut quarantined_npi_texts: Vec<String> = first
        .quarantined_npi_text
        .into_iter()
        .chain(second.quarantined_npi_text)
        .collect();
    quarantined_npi_texts.sort_unstable();
    let mut network_names: Vec<String> = first
        .network_names
        .into_iter()
        .chain(second.network_names)
        .collect();
    network_names.sort_unstable();
    network_names.dedup();
    let mut source_locators: Vec<ProviderSourceLocator> = first
        .source_locators
        .into_iter()
        .chain(second.source_locators)
        .collect();
    source_locators.sort_unstable_by_key(|locator| (locator.shard, locator.offset, locator.length));
    source_locators.dedup();
    let provider_count = i64::try_from(provider_npis.len()).unwrap_or(i64::MAX);
    let entry_hash = if group_hashes.len() == 1 {
        group_hashes[0]
    } else {
        checksum_i64_list("provider_rate_provider_set_groups", &group_hashes)
    };
    ProviderEntry {
        entry_hash,
        provider_group_scope_hash,
        provider_count,
        provider_group_hashes: group_hashes,
        npi: provider_npis,
        quarantined_npi: quarantined_npis,
        quarantined_npi_text: quarantined_npi_texts,
        network_names,
        source_locators,
    }
}

fn provider_entry_view_from_ref_keys<'a>(
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    refs: &[ProviderRefKey],
) -> io::Result<Option<ProviderEntryView<'a>>> {
    if refs.is_empty() {
        return Ok(None);
    }
    if refs.len() == 1 {
        let key = &refs[0];
        let entry = provider_map.get(key).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unresolved provider reference: {key}"),
            )
        })?;
        return Ok(Some(ProviderEntryView::Borrowed(entry)));
    }
    Ok(provider_set_from_ref_keys(provider_map, refs)?.map(ProviderEntryView::Owned))
}

fn price_atom_from_lite(price: &PriceLite, source_ordinal: usize) -> PriceAtomLite {
    let global_id = GlobalId128::from_price_atom_parts(PriceAtomParts {
        negotiated_type: price.negotiated_type.as_deref(),
        negotiated_rate: Some(&price.negotiated_rate),
        expiration_date: price.expiration_date.as_deref(),
        service_code: &price.service_code,
        billing_class: price.billing_class.as_deref(),
        setting: price.setting.as_deref(),
        billing_code_modifier: &price.billing_code_modifier,
        additional_information: price.additional_information.as_deref(),
    });
    PriceAtomLite {
        global_id,
        source_ordinal: source_ordinal as u64,
        negotiated_type: price.negotiated_type.clone(),
        negotiated_rate: price.negotiated_rate.clone(),
        expiration_date: price.expiration_date.clone(),
        service_code: price.service_code.clone(),
        billing_class: price.billing_class.clone(),
        setting: price.setting.clone(),
        billing_code_modifier: price.billing_code_modifier.clone(),
        additional_information: price.additional_information.clone(),
    }
}

fn price_atom_from_validated_owned_lite(price: PriceLite, source_ordinal: usize) -> PriceAtomLite {
    let global_id = GlobalId128::from_price_atom_parts(PriceAtomParts {
        negotiated_type: price.negotiated_type.as_deref(),
        negotiated_rate: Some(&price.negotiated_rate),
        expiration_date: price.expiration_date.as_deref(),
        service_code: &price.service_code,
        billing_class: price.billing_class.as_deref(),
        setting: price.setting.as_deref(),
        billing_code_modifier: &price.billing_code_modifier,
        additional_information: price.additional_information.as_deref(),
    });
    PriceAtomLite {
        global_id,
        source_ordinal: source_ordinal as u64,
        negotiated_type: price.negotiated_type,
        negotiated_rate: price.negotiated_rate,
        expiration_date: price.expiration_date,
        service_code: price.service_code,
        billing_class: price.billing_class,
        setting: price.setting,
        billing_code_modifier: price.billing_code_modifier,
        additional_information: price.additional_information,
    }
}

#[cfg(test)]
fn price_code_set_hash(codes: &[String]) -> String {
    hash_string_list("price_code_set", codes)
}

fn price_set_from_atoms(atoms: Vec<PriceAtomLite>) -> Option<PriceSetLite> {
    if atoms.is_empty() {
        return None;
    }
    let mut atom_ids = atoms.iter().map(|atom| atom.global_id).collect::<Vec<_>>();
    atom_ids.sort_unstable();
    let global_id = price_set_global_id_from_sorted_atom_ids(&atom_ids);
    Some(PriceSetLite {
        global_id,
        atoms,
        atom_ids,
    })
}

#[cfg(test)]
fn price_lite_set(prices: &[PriceLite]) -> Option<PriceSetLite> {
    price_set_from_atoms(
        prices
            .iter()
            .enumerate()
            .map(|(ordinal, price)| price_atom_from_lite(price, ordinal))
            .collect(),
    )
}

enum RatePriceSet<'a> {
    Borrowed(&'a PriceSetLite),
    Owned(PriceSetLite),
}

impl std::ops::Deref for RatePriceSet<'_> {
    type Target = PriceSetLite;

    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

impl RatePriceSet<'_> {
    fn as_ref(&self) -> &PriceSetLite {
        match self {
            Self::Borrowed(price_set) => price_set,
            Self::Owned(price_set) => price_set,
        }
    }

    fn into_owned(self) -> PriceSetLite {
        match self {
            Self::Borrowed(price_set) => price_set.clone(),
            Self::Owned(price_set) => price_set,
        }
    }
}

fn rate_price_set(rate: &RateLite) -> Option<RatePriceSet<'_>> {
    match rate.prepared_price_set.as_ref() {
        Some(price_set) => Some(RatePriceSet::Borrowed(price_set)),
        None => price_set_from_atoms(
            rate.prices
                .iter()
                .enumerate()
                .map(|(ordinal, price)| price_atom_from_lite(price, ordinal))
                .collect(),
        )
        .map(RatePriceSet::Owned),
    }
}

#[cfg(test)]
fn price_atom_global_id(atom: &PriceAtomLite) -> GlobalId128 {
    atom.global_id
}

fn price_set_global_id(price_set: &PriceSetLite) -> GlobalId128 {
    price_set.global_id
}

const PROVIDER_GROUP_TAX_IDENTITY_MAGIC: &[u8; 8] = b"PTG2TAX1";
const PROVIDER_GROUP_TAX_IDENTITY_VERSION: u16 = 1;
const PROVIDER_GROUP_TAX_IDENTITY_RECORD_BYTES: u16 = 65;

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TaxIdentityOpenedFileIdentity {
    device: u64,
    inode: u64,
}

#[cfg(not(unix))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TaxIdentityOpenedFileIdentity;

fn tax_identity_opened_file_identity(
    metadata: &std::fs::Metadata,
) -> io::Result<TaxIdentityOpenedFileIdentity> {
    if !metadata.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity scratch relation is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        if metadata.nlink() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch relation has an unexpected link count",
            ));
        }
        Ok(TaxIdentityOpenedFileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(TaxIdentityOpenedFileIdentity)
    }
}

#[cfg(not(unix))]
fn sync_tax_identity_directory(path: &Path) -> io::Result<()> {
    let _ = path;
    Ok(())
}

struct TaxIdentitySidecarScratch {
    directory: tempfile::TempDir,
    artifact_path: PathBuf,
    publication_parent: PathBuf,
    publication_path: PathBuf,
    opened_identity: TaxIdentityOpenedFileIdentity,
    #[cfg(unix)]
    scratch_directory_handle: File,
    #[cfg(unix)]
    publication_parent_handle: File,
    #[cfg(unix)]
    publication_parent_identity: ExistingPathIdentity,
}

impl TaxIdentitySidecarScratch {
    fn create(output_path: &Path) -> io::Result<(Self, File)> {
        let legacy_temporary_path = PathBuf::from(format!("{}.building", output_path.display()));
        match std::fs::symlink_metadata(&legacy_temporary_path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "provider tax identity legacy scratch relation already exists",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        let parent = output_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let publication_parent = std::fs::canonicalize(parent)?;
        let publication_name = output_path.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "provider tax identity output is missing its file name",
            )
        })?;
        let publication_path = publication_parent.join(publication_name);
        let mut directory_builder = tempfile::Builder::new();
        directory_builder.prefix(".ptg2-tax-identity-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            directory_builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let directory = directory_builder.tempdir_in(&publication_parent)?;
        #[cfg(unix)]
        let scratch_directory_handle = File::open(directory.path())?;
        #[cfg(unix)]
        let publication_parent_handle = File::open(&publication_parent)?;
        #[cfg(unix)]
        let publication_parent_identity =
            existing_metadata_identity(&publication_parent_handle.metadata()?)
                .expect("Unix metadata always has a device/inode identity");
        let artifact_path = directory.path().join("artifact.building");
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;

            options.mode(0o600);
        }
        let file = options.open(&artifact_path)?;
        let opened_identity = tax_identity_opened_file_identity(&file.metadata()?)?;
        Ok((
            Self {
                directory,
                artifact_path,
                publication_parent,
                publication_path,
                opened_identity,
                #[cfg(unix)]
                scratch_directory_handle,
                #[cfg(unix)]
                publication_parent_handle,
                #[cfg(unix)]
                publication_parent_identity,
            },
            file,
        ))
    }

    fn validate_opened_relation(&self, file: &File) -> io::Result<u64> {
        let opened_metadata = file.metadata()?;
        let opened_identity = tax_identity_opened_file_identity(&opened_metadata)?;
        if opened_identity != self.opened_identity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch relation identity changed",
            ));
        }
        let path_metadata = std::fs::symlink_metadata(&self.artifact_path)?;
        if path_metadata.file_type().is_symlink()
            || tax_identity_opened_file_identity(&path_metadata)? != self.opened_identity
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch pathname was replaced",
            ));
        }
        Ok(opened_metadata.len())
    }

    fn publish(self) -> io::Result<()> {
        #[cfg(unix)]
        {
            if existing_path_identity(&self.publication_parent)?
                != Some(self.publication_parent_identity)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider tax identity publication parent identity changed",
                ));
            }
            self.scratch_directory_handle.sync_all()?;
        }
        std::fs::rename(&self.artifact_path, &self.publication_path)?;
        let published_metadata = std::fs::symlink_metadata(&self.publication_path)?;
        if published_metadata.file_type().is_symlink()
            || tax_identity_opened_file_identity(&published_metadata)? != self.opened_identity
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity publication pathname was replaced",
            ));
        }
        #[cfg(unix)]
        {
            self.scratch_directory_handle.sync_all()?;
            self.publication_parent_handle.sync_all()?;
        }
        #[cfg(not(unix))]
        sync_tax_identity_directory(&self.publication_parent)?;
        self.directory.close()?;
        #[cfg(unix)]
        self.publication_parent_handle.sync_all()?;
        Ok(())
    }
}

struct TaxIdentityArtifactWriter {
    inner: BufWriter<File>,
    byte_count: u64,
    sha256: Sha256,
}

impl TaxIdentityArtifactWriter {
    fn new(file: File) -> Self {
        Self {
            inner: BufWriter::new(file),
            byte_count: 0,
            sha256: Sha256::new(),
        }
    }

    fn finish(mut self, scratch: &TaxIdentitySidecarScratch) -> io::Result<(u64, String)> {
        self.inner.flush()?;
        self.inner.get_ref().sync_all()?;
        let metadata_bytes = scratch.validate_opened_relation(self.inner.get_ref())?;
        if metadata_bytes != self.byte_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch byte count is inconsistent",
            ));
        }
        let artifact_sha256 = sha256_hex(&self.sha256.finalize());
        drop(self.inner);
        Ok((metadata_bytes, artifact_sha256))
    }
}

impl Write for TaxIdentityArtifactWriter {
    fn write(&mut self, payload: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(payload)?;
        self.byte_count = self.byte_count.checked_add(written as u64).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch byte count overflow",
            )
        })?;
        self.sha256.update(&payload[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn emit_provider_group_tax_identity_sidecar<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    let Some(output_path) = paths
        .manifest_provider_group_tax_identity_sidecar
        .as_deref()
    else {
        return Ok(());
    };
    let policy_id = dedupe
        .provider_group_tax_identity_policy_id()
        .ok_or_else(|| io::Error::other("provider tax identity policy is not configured"))?;
    let policy_id_bytes = policy_id.as_bytes();
    let policy_id_length = u8::try_from(policy_id_bytes.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider tax identity policy id is too long",
        )
    })?;
    let output_path_value = Path::new(output_path);
    let (scratch, file) = TaxIdentitySidecarScratch::create(output_path_value)?;
    let result = (|| -> io::Result<Value> {
        let mut artifact = TaxIdentityArtifactWriter::new(file);
        artifact.write_all(PROVIDER_GROUP_TAX_IDENTITY_MAGIC)?;
        artifact.write_all(&PROVIDER_GROUP_TAX_IDENTITY_VERSION.to_le_bytes())?;
        artifact.write_all(&PROVIDER_GROUP_TAX_IDENTITY_RECORD_BYTES.to_le_bytes())?;
        artifact.write_all(&[policy_id_length])?;
        artifact.write_all(policy_id_bytes)?;
        let mut row_count = 0u64;
        let mut matched_ein_count = 0u64;
        let mut missing_count = 0u64;
        let mut malformed_count = 0u64;
        let mut unsupported_type_count = 0u64;
        dedupe.visit_provider_group_tax_identities(|group_hash, observation| {
            let hmac = match (observation.state, observation.tin_hmac_sha256) {
                (TaxIdentityState::MatchedEin, Some(hmac)) => hmac,
                (TaxIdentityState::MatchedEin, None) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "matched provider tax identity is missing its token",
                    ));
                }
                (_, None) => [0u8; 32],
                (_, Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unavailable provider tax identity carries a token",
                    ));
                }
            };
            let group_id = provider_group_global_id_from_hash(group_hash);
            artifact.write_all(&group_id.0)?;
            artifact.write_all(&[observation.state as u8])?;
            artifact.write_all(&hmac[..16])?;
            artifact.write_all(&hmac)?;
            row_count = row_count.saturating_add(1);
            match observation.state {
                TaxIdentityState::MatchedEin => {
                    matched_ein_count = matched_ein_count.saturating_add(1)
                }
                TaxIdentityState::Missing => missing_count = missing_count.saturating_add(1),
                TaxIdentityState::Malformed => malformed_count = malformed_count.saturating_add(1),
                TaxIdentityState::UnsupportedType => {
                    unsupported_type_count = unsupported_type_count.saturating_add(1)
                }
            }
            Ok(())
        })?;
        let expected_count = dedupe.unique_provider_group_count();
        if row_count != expected_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider tax identity row count {row_count} does not match provider group count {expected_count}"
                ),
            ));
        }
        let (artifact_bytes, artifact_sha256) = artifact.finish(&scratch)?;
        scratch.publish()?;
        Ok(json!({
            "path": output_path,
            "bytes": artifact_bytes,
            "row_count": row_count,
            "provider_group_count": expected_count,
            "matched_ein_count": matched_ein_count,
            "missing_count": missing_count,
            "malformed_count": malformed_count,
            "unsupported_type_count": unsupported_type_count,
            "format": "ptg2_provider_group_tax_identity_v1",
            "version": PROVIDER_GROUP_TAX_IDENTITY_VERSION,
            "record_bytes": PROVIDER_GROUP_TAX_IDENTITY_RECORD_BYTES,
            "token_policy_id": policy_id,
            "normalization_contract": "ein_ascii_digits_or_2_7_hyphen_v1",
            "hmac_contract": "hmac_sha256_ptg_tin_v1",
            "sha256": artifact_sha256,
            "final": true,
        }))
    })();
    emit_json_record(
        writer,
        "manifest_provider_group_tax_identity_sidecar_file",
        &result?,
    )?;
    writer.flush()
}

const PROVIDER_GROUP_TAX_IDENTITY_V2_NORMALIZATION_CONTRACT: &str =
    "ein_ascii_digits_or_2_7_hyphen_and_npi_10_ascii_digits_cms_80840_luhn_v2";
const PROVIDER_GROUP_TAX_IDENTITY_V2_TOKEN_MESSAGE_CONTRACT: &str =
    "healthporta_ptg_tin_v1_nul_u16be_type_length_type_u16be_value_length_value";
const PROVIDER_GROUP_TAX_IDENTITY_V2_HMAC_CONTRACT: &str = "hmac_sha256_ptg_tin_v1";
const PROVIDER_GROUP_TAX_IDENTITY_V2_TIN_ID_128_CONTRACT: &str = "first_16_bytes(tin_hmac_sha256)";
const PROVIDER_GROUP_TAX_IDENTITY_V2_FULL_HMAC_AUTHORITY_CONTRACT: &str =
    "tin_hmac_sha256_full_32_bytes_authoritative";

fn checked_tax_identity_v2_increment(count: &mut u64) -> io::Result<()> {
    *count = count.checked_add(1).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity v2 count overflow",
        )
    })?;
    Ok(())
}

fn checked_tax_identity_v2_total(counts: [u64; 5]) -> io::Result<u64> {
    counts.into_iter().try_fold(0u64, |total, count| {
        total.checked_add(count).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity v2 state total overflow",
            )
        })
    })
}

fn validate_tax_identity_v1_v2_transition(
    v1: TaxIdentityObservation,
    v2: TaxIdentityObservationV2,
) -> io::Result<()> {
    let valid = match (v1.state, v2.state) {
        (TaxIdentityState::MatchedEin, TaxIdentityStateV2::MatchedEin) => {
            v1.tin_hmac_sha256.is_some() && v1.tin_hmac_sha256 == v2.tin_hmac_sha256
        }
        (TaxIdentityState::Missing, TaxIdentityStateV2::Missing)
        | (TaxIdentityState::Malformed, TaxIdentityStateV2::Malformed) => {
            v1.tin_hmac_sha256.is_none() && v2.tin_hmac_sha256.is_none()
        }
        (TaxIdentityState::UnsupportedType, TaxIdentityStateV2::MatchedNpi) => {
            v1.tin_hmac_sha256.is_none() && v2.tin_hmac_sha256.is_some()
        }
        (
            TaxIdentityState::UnsupportedType,
            TaxIdentityStateV2::Malformed | TaxIdentityStateV2::UnsupportedType,
        ) => v1.tin_hmac_sha256.is_none() && v2.tin_hmac_sha256.is_none(),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity v1/v2 transition is invalid",
        ))
    }
}

fn validate_tax_identity_v2_group_order(
    previous_group_id: &mut Option<[u8; 16]>,
    group_id: [u8; 16],
) -> io::Result<()> {
    if previous_group_id.is_some_and(|previous| previous >= group_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity v2 group ids must be strictly increasing",
        ));
    }
    *previous_group_id = Some(group_id);
    Ok(())
}

// The private scratch rename below is atomic for this one sidecar file. It is
// not publication of an atomic multi-artifact or database bundle.
fn emit_provider_group_tax_identity_v2_sidecar<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    let Some(output_path) = paths
        .manifest_provider_group_tax_identity_v2_sidecar
        .as_deref()
    else {
        return Ok(());
    };
    let policy_id = dedupe
        .provider_group_tax_identity_policy_id()
        .ok_or_else(|| io::Error::other("provider tax identity policy is not configured"))?;
    let header = TaxIdentitySidecarV2Header::new(policy_id.to_owned())?;
    let output_path_value = Path::new(output_path);
    let (scratch, file) = TaxIdentitySidecarScratch::create(output_path_value)?;
    let result = (|| -> io::Result<Value> {
        let mut artifact = TaxIdentityArtifactWriter::new(file);
        artifact.write_all(&header.encode())?;
        let mut row_count = 0u64;
        let mut matched_ein_count = 0u64;
        let mut matched_npi_count = 0u64;
        let mut missing_count = 0u64;
        let mut malformed_count = 0u64;
        let mut unsupported_type_count = 0u64;
        let mut previous_group_id = None;
        dedupe.visit_provider_group_tax_identity_pairs(|group_hash, v1, observation| {
            validate_tax_identity_v1_v2_transition(v1, observation)?;
            let hmac = match (observation.state, observation.tin_hmac_sha256) {
                (TaxIdentityStateV2::MatchedEin | TaxIdentityStateV2::MatchedNpi, Some(hmac)) => {
                    hmac
                }
                (TaxIdentityStateV2::MatchedEin | TaxIdentityStateV2::MatchedNpi, None) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "matched provider tax identity v2 is missing its token",
                    ));
                }
                (_, None) => [0u8; 32],
                (_, Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unavailable provider tax identity v2 carries a token",
                    ));
                }
            };
            let mut locator = [0u8; 16];
            locator.copy_from_slice(&hmac[..16]);
            let group_id = provider_group_global_id_from_hash(group_hash);
            validate_tax_identity_v2_group_order(&mut previous_group_id, group_id.0)?;
            let record =
                TaxIdentitySidecarV2Record::new(group_id.0, observation.state, locator, hmac)?;
            artifact.write_all(&record.encode())?;
            checked_tax_identity_v2_increment(&mut row_count)?;
            let state_count = match observation.state {
                TaxIdentityStateV2::MatchedEin => &mut matched_ein_count,
                TaxIdentityStateV2::MatchedNpi => &mut matched_npi_count,
                TaxIdentityStateV2::Missing => &mut missing_count,
                TaxIdentityStateV2::Malformed => &mut malformed_count,
                TaxIdentityStateV2::UnsupportedType => &mut unsupported_type_count,
            };
            checked_tax_identity_v2_increment(state_count)
        })?;
        let expected_count = dedupe.unique_provider_group_count();
        if row_count != expected_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider tax identity v2 row count {row_count} does not match provider group count {expected_count}",
                ),
            ));
        }
        let state_total = checked_tax_identity_v2_total([
            matched_ein_count,
            matched_npi_count,
            missing_count,
            malformed_count,
            unsupported_type_count,
        ])?;
        if state_total != row_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity v2 state counts do not match its row count",
            ));
        }
        let (artifact_bytes, artifact_sha256) = artifact.finish(&scratch)?;
        scratch.publish()?;
        Ok(json!({
            "path": output_path,
            "bytes": artifact_bytes,
            "row_count": row_count,
            "provider_group_count": expected_count,
            "matched_ein_count": matched_ein_count,
            "matched_npi_count": matched_npi_count,
            "missing_count": missing_count,
            "malformed_count": malformed_count,
            "unsupported_type_count": unsupported_type_count,
            "format": TAX_IDENTITY_SIDECAR_V2_FORMAT,
            "version": TAX_IDENTITY_SIDECAR_V2_FORMAT_VERSION,
            "record_bytes": TAX_IDENTITY_SIDECAR_V2_RECORD_BYTES,
            "token_policy_id": policy_id,
            "normalization_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_NORMALIZATION_CONTRACT,
            "token_message_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_TOKEN_MESSAGE_CONTRACT,
            "hmac_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_HMAC_CONTRACT,
            "tin_id_128_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_TIN_ID_128_CONTRACT,
            "full_hmac_authority_contract":
                PROVIDER_GROUP_TAX_IDENTITY_V2_FULL_HMAC_AUTHORITY_CONTRACT,
            "sha256": artifact_sha256,
            "final": true,
        }))
    })();
    emit_json_record(
        writer,
        "manifest_provider_group_tax_identity_v2_sidecar_file",
        &result?,
    )?;
    writer.flush()
}

fn emit_provider_group_tax_identity_sidecars<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    let has_v1 = paths.manifest_provider_group_tax_identity_sidecar.is_some();
    let has_v2 = paths
        .manifest_provider_group_tax_identity_v2_sidecar
        .is_some();
    if has_v2 && !has_v1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity v2 output requires the v1 sidecar path",
        ));
    }
    if !has_v2 {
        return emit_provider_group_tax_identity_sidecar(writer, paths, dedupe);
    }

    // Buffer success frames so none is attempted before both per-file scratch
    // renames succeed. The two final renames are not bundle-atomic: a later
    // failure can leave a complete orphan final as a scratch asset for bundle
    // admission/recovery. Finals are never deleted here. A later frame-write
    // failure fails the scan but can still leave a partially written frame.
    let mut buffered_events = Vec::new();
    emit_provider_group_tax_identity_sidecar(&mut buffered_events, paths, dedupe)?;
    emit_provider_group_tax_identity_v2_sidecar(&mut buffered_events, paths, dedupe)?;
    writer.write_all(&buffered_events)?;
    writer.flush()
}

fn provider_component_global_id_from_hash(provider_component_hash: i64) -> GlobalId128 {
    let hash_text = provider_component_hash.to_string();
    GlobalId128::from_parts("provider_component_manifest_v1", &[&hash_text])
}

fn npi_member_id(npi: i64) -> GlobalId128 {
    let mut out = [0u8; 16];
    out[8..16].copy_from_slice(&(npi as u64).to_be_bytes());
    GlobalId128(out)
}

struct V3ServingOutputRecord {
    code: PreparedNaturalLeanCode,
    provider_set_id: GlobalId128,
    provider_count: i64,
    price_set_id: GlobalId128,
}

fn prepare_v3_serving_code_once(
    sink: &mut V3ServingRunSink,
    prepared: &mut Option<PreparedNaturalLeanCode>,
    fields: V3ServingCodeFields<'_>,
) -> io::Result<PreparedNaturalLeanCode> {
    if let Some(code) = *prepared {
        return Ok(code);
    }
    let code = sink.prepare_code(fields)?;
    *prepared = Some(code);
    Ok(code)
}

fn write_v3_serving_output(
    sink: &mut V3ServingRunSink,
    output: V3ServingOutputRecord,
) -> io::Result<()> {
    sink.write_record(
        output.code,
        output.provider_set_id,
        output.provider_count,
        output.price_set_id,
    )
}

struct ManifestPairSpool {
    path: PathBuf,
    writer: BufWriter<File>,
    row_count: u64,
}

const MANIFEST_PAIR_RECORD_BYTES: usize = GLOBAL_ID_BYTES * 2;
const DEFAULT_MANIFEST_PAIR_SORT_CHUNK_BYTES: usize = 256 * 1024 * 1024;
const MANIFEST_FINALIZE_PROGRESS_PAIR_BATCH: u64 = 4_096;
const MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH: u64 = 1_048_576;

struct ManifestFinalizeProgress {
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    pending_bytes: u64,
    pending_pairs: u64,
}

impl ManifestFinalizeProgress {
    fn new(semantic_progress: Option<Arc<ScannerSemanticProgress>>) -> Self {
        Self {
            semantic_progress,
            pending_bytes: 0,
            pending_pairs: 0,
        }
    }

    fn record(&mut self, bytes_processed: u64, pairs_processed: u64) {
        if self.semantic_progress.is_none() {
            return;
        }
        self.pending_bytes = self.pending_bytes.saturating_add(bytes_processed);
        self.pending_pairs = self.pending_pairs.saturating_add(pairs_processed);
        let byte_batch = MANIFEST_FINALIZE_PROGRESS_PAIR_BATCH * MANIFEST_PAIR_RECORD_BYTES as u64;
        if self.pending_pairs >= MANIFEST_FINALIZE_PROGRESS_PAIR_BATCH
            || self.pending_bytes >= byte_batch
        {
            self.flush();
        }
    }

    fn record_chunk_sorted(&mut self) {
        self.flush();
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_work(0, 0, 1, 0);
        }
    }

    fn record_chunk_merged(&mut self) {
        self.flush();
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_work(0, 0, 0, 1);
        }
    }

    fn record_sort_comparisons(&mut self, comparisons: u64) {
        self.flush();
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_sort_comparisons(comparisons);
        }
    }

    fn flush(&mut self) {
        if self.pending_bytes == 0 && self.pending_pairs == 0 {
            return;
        }
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_work(self.pending_bytes, self.pending_pairs, 0, 0);
        }
        self.pending_bytes = 0;
        self.pending_pairs = 0;
    }
}

impl Drop for ManifestFinalizeProgress {
    fn drop(&mut self) {
        self.flush();
    }
}

impl ManifestPairSpool {
    fn new(kind: &str) -> io::Result<Self> {
        let base_dir = env::var_os("HLTHPRT_PTG2_MANIFEST_SPILL_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(env::temp_dir);
        std::fs::create_dir_all(&base_dir)?;
        let process_id = std::process::id();
        for attempt in 0..1000u32 {
            let path = base_dir.join(format!(
                "ptg2_manifest_{kind}_{process_id}_{:?}_{attempt}.pairs",
                thread::current().id()
            ));
            match OpenOptions::new().create_new(true).write(true).open(&path) {
                Ok(file) => {
                    return Ok(Self {
                        path,
                        writer: BufWriter::new(file),
                        row_count: 0,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "unable to allocate PTG2 manifest spill file",
        ))
    }

    fn push(&mut self, owner: GlobalId128, member: GlobalId128) -> io::Result<()> {
        self.writer.write_all(&owner.0)?;
        self.writer.write_all(&member.0)?;
        self.row_count = self.row_count.saturating_add(1);
        Ok(())
    }

    fn entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        self.writer.flush()?;
        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut pairs = Vec::with_capacity(self.row_count.min(usize::MAX as u64) as usize);
        let mut buffer = [0u8; GLOBAL_ID_BYTES * 2];
        loop {
            match reader.read_exact(&mut buffer) {
                Ok(()) => {
                    let mut owner = [0u8; GLOBAL_ID_BYTES];
                    owner.copy_from_slice(&buffer[..GLOBAL_ID_BYTES]);
                    let mut member = [0u8; GLOBAL_ID_BYTES];
                    member.copy_from_slice(&buffer[GLOBAL_ID_BYTES..]);
                    pairs.push((GlobalId128(owner), vec![GlobalId128(member)]));
                }
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(error),
            }
        }
        Ok(normalized_sidecar_entries(pairs))
    }

    fn write_standard_sidecar(&mut self, path: &str) -> io::Result<(u64, u64)> {
        let pairs = self.sorted_unique_pairs()?;
        let entry_count = count_pair_owners(&pairs);
        let member_count = pairs.len() as u64;

        ensure_manifest_sidecar_parent(path)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(b"PTG2MNSC")?;
        writer.write_all(&1u32.to_le_bytes())?;
        writer.write_all(&entry_count.to_le_bytes())?;

        let mut offset = 0u64;
        let mut index = 0usize;
        while index < pairs.len() {
            let owner = &pairs[index][..GLOBAL_ID_BYTES];
            let start = index;
            index += 1;
            while index < pairs.len() && &pairs[index][..GLOBAL_ID_BYTES] == owner {
                index += 1;
            }
            let count = (index - start) as u32;
            writer.write_all(owner)?;
            writer.write_all(&offset.to_le_bytes())?;
            writer.write_all(&count.to_le_bytes())?;
            offset = offset.saturating_add(u64::from(count));
        }
        for pair in &pairs {
            writer.write_all(&pair[GLOBAL_ID_BYTES..])?;
        }
        writer.flush()?;
        Ok((entry_count, member_count))
    }

    fn write_dense_sidecar(&mut self, path: &str) -> io::Result<(u64, u64)> {
        self.write_dense_sidecar_with_progress(path, None)
    }

    fn write_dense_sidecar_with_progress(
        &mut self,
        path: &str,
        semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    ) -> io::Result<(u64, u64)> {
        let chunk_bytes = DEFAULT_MANIFEST_PAIR_SORT_CHUNK_BYTES.max(MANIFEST_PAIR_RECORD_BYTES);
        self.write_dense_sidecar_with_chunk_bytes_and_progress(path, chunk_bytes, semantic_progress)
    }

    #[cfg(test)]
    fn write_dense_sidecar_with_chunk_bytes(
        &mut self,
        path: &str,
        chunk_bytes: usize,
    ) -> io::Result<(u64, u64)> {
        self.write_dense_sidecar_with_chunk_bytes_and_progress(path, chunk_bytes, None)
    }

    fn write_dense_sidecar_with_chunk_bytes_and_progress(
        &mut self,
        path: &str,
        chunk_bytes: usize,
        semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    ) -> io::Result<(u64, u64)> {
        if let Some(progress) = semantic_progress.as_ref() {
            progress.record_scan_finalize_job_started();
        }
        let completion_progress = semantic_progress.clone();
        let mut finalize_progress = ManifestFinalizeProgress::new(semantic_progress);
        let spool_bytes = self
            .row_count
            .saturating_mul(MANIFEST_PAIR_RECORD_BYTES as u64);
        let result = if spool_bytes <= chunk_bytes as u64 {
            self.write_dense_sidecar_in_memory(path, &mut finalize_progress)
        } else {
            self.write_dense_sidecar_external(path, chunk_bytes, &mut finalize_progress)
        };
        finalize_progress.flush();
        if result.is_ok()
            && let Some(progress) = completion_progress
        {
            progress.record_scan_finalize_job_completed();
        }
        result
    }

    fn write_dense_sidecar_in_memory(
        &mut self,
        path: &str,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<(u64, u64)> {
        let pairs = self.sorted_unique_pairs_with_progress(finalize_progress)?;
        let entry_count = count_pair_owners(&pairs);
        let member_count = pairs.len() as u64;
        let mut member_ids: Vec<[u8; GLOBAL_ID_BYTES]> = pairs
            .iter()
            .map(|pair| {
                let mut member = [0u8; GLOBAL_ID_BYTES];
                member.copy_from_slice(&pair[GLOBAL_ID_BYTES..]);
                member
            })
            .collect();
        sort_manifest_member_ids_with_progress(&mut member_ids, finalize_progress);
        dedup_manifest_member_ids_with_progress(&mut member_ids, finalize_progress);

        ensure_manifest_sidecar_parent(path)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(b"PTG2MNDS")?;
        writer.write_all(&1u32.to_le_bytes())?;
        writer.write_all(&entry_count.to_le_bytes())?;
        writer.write_all(&(member_ids.len() as u64).to_le_bytes())?;
        finalize_progress.record(28, 0);

        let mut offset = 0u64;
        let mut index = 0usize;
        while index < pairs.len() {
            let owner = &pairs[index][..GLOBAL_ID_BYTES];
            let start = index;
            index += 1;
            while index < pairs.len() && &pairs[index][..GLOBAL_ID_BYTES] == owner {
                index += 1;
            }
            let count = (index - start) as u32;
            writer.write_all(owner)?;
            writer.write_all(&offset.to_le_bytes())?;
            writer.write_all(&count.to_le_bytes())?;
            offset = offset.saturating_add(u64::from(count));
            finalize_progress.record(28, count as u64);
        }
        for member_id in &member_ids {
            writer.write_all(member_id)?;
            finalize_progress.record(GLOBAL_ID_BYTES as u64, 0);
        }
        for pair in &pairs {
            let mut member = [0u8; GLOBAL_ID_BYTES];
            member.copy_from_slice(&pair[GLOBAL_ID_BYTES..]);
            let local_id = member_ids.binary_search(&member).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "dense sidecar member is missing from local dictionary",
                )
            })? as u32;
            writer.write_all(&local_id.to_le_bytes())?;
            finalize_progress.record(u32::BITS as u64 / 8, 1);
        }
        writer.flush()?;
        Ok((entry_count, member_count))
    }

    fn write_dense_sidecar_external(
        &mut self,
        path: &str,
        chunk_bytes: usize,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<(u64, u64)> {
        self.writer.flush()?;
        let mut temporary_files = ManifestPairTemporaryFiles::default();
        let chunk_paths =
            self.write_sorted_pair_chunks(chunk_bytes, &mut temporary_files, finalize_progress)?;
        let merged = merge_sorted_pair_chunks(
            &self.path,
            &chunk_paths,
            &mut temporary_files,
            finalize_progress,
        )?;
        for chunk_path in &chunk_paths {
            let _ = std::fs::remove_file(chunk_path);
        }
        write_dense_sidecar_from_sorted_pairs(path, &merged, finalize_progress)
    }

    fn write_sorted_pair_chunks(
        &self,
        chunk_bytes: usize,
        temporary_files: &mut ManifestPairTemporaryFiles,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<Vec<PathBuf>> {
        let records_per_chunk = (chunk_bytes / MANIFEST_PAIR_RECORD_BYTES).max(1);
        let mut reader = BufReader::new(File::open(&self.path)?);
        let mut chunk_paths = Vec::new();
        loop {
            let mut pairs = Vec::with_capacity(records_per_chunk);
            while pairs.len() < records_per_chunk {
                let Some(pair) = read_manifest_pair(&mut reader)? else {
                    break;
                };
                pairs.push(pair);
                finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            }
            if pairs.is_empty() {
                break;
            }
            sort_manifest_pairs_with_progress(&mut pairs, finalize_progress);
            dedup_manifest_pairs_with_progress(&mut pairs, finalize_progress);
            finalize_progress.record_chunk_sorted();
            let chunk_path =
                manifest_pair_temporary_path(&self.path, "sorted-chunk", chunk_paths.len());
            let mut writer = BufWriter::new(File::create(&chunk_path)?);
            for pair in pairs {
                writer.write_all(&pair)?;
                finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            }
            writer.flush()?;
            temporary_files.track(chunk_path.clone());
            chunk_paths.push(chunk_path);
        }
        Ok(chunk_paths)
    }

    fn sorted_unique_pairs(&mut self) -> io::Result<Vec<[u8; GLOBAL_ID_BYTES * 2]>> {
        let mut finalize_progress = ManifestFinalizeProgress::new(None);
        self.sorted_unique_pairs_with_progress(&mut finalize_progress)
    }

    fn sorted_unique_pairs_with_progress(
        &mut self,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<Vec<[u8; GLOBAL_ID_BYTES * 2]>> {
        self.writer.flush()?;
        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut pairs: Vec<[u8; GLOBAL_ID_BYTES * 2]> =
            Vec::with_capacity(self.row_count.min(usize::MAX as u64) as usize);
        loop {
            let mut pair = [0u8; GLOBAL_ID_BYTES * 2];
            match reader.read_exact(&mut pair) {
                Ok(()) => {
                    pairs.push(pair);
                    finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
                }
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(error),
            }
        }
        sort_manifest_pairs_with_progress(&mut pairs, finalize_progress);
        dedup_manifest_pairs_with_progress(&mut pairs, finalize_progress);
        finalize_progress.record_chunk_sorted();
        Ok(pairs)
    }
}

#[derive(Default)]
struct ManifestPairTemporaryFiles {
    paths: Vec<PathBuf>,
}

impl ManifestPairTemporaryFiles {
    fn track(&mut self, path: PathBuf) {
        self.paths.push(path);
    }
}

impl Drop for ManifestPairTemporaryFiles {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

struct MergedManifestPairs {
    path: PathBuf,
    entry_count: u64,
    member_count: u64,
    member_ids: Vec<[u8; GLOBAL_ID_BYTES]>,
}

#[derive(Eq)]
struct ManifestPairMergeItem {
    pair: [u8; MANIFEST_PAIR_RECORD_BYTES],
    reader_index: usize,
}

impl Ord for ManifestPairMergeItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .pair
            .cmp(&self.pair)
            .then_with(|| other.reader_index.cmp(&self.reader_index))
    }
}

impl PartialOrd for ManifestPairMergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ManifestPairMergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.pair == other.pair && self.reader_index == other.reader_index
    }
}

fn manifest_pair_temporary_path(source_path: &Path, kind: &str, index: usize) -> PathBuf {
    let source_name = source_path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("ptg2-manifest-pairs");
    source_path.with_file_name(format!("{source_name}.{kind}.{index}"))
}

fn read_manifest_pair<R: Read>(
    reader: &mut R,
) -> io::Result<Option<[u8; MANIFEST_PAIR_RECORD_BYTES]>> {
    let mut pair = [0u8; MANIFEST_PAIR_RECORD_BYTES];
    let mut offset = 0usize;
    while offset < pair.len() {
        let bytes_read = reader.read(&mut pair[offset..])?;
        if bytes_read == 0 {
            if offset == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "manifest pair spool ended with a partial record",
            ));
        }
        offset += bytes_read;
    }
    Ok(Some(pair))
}

fn record_manifest_pair_comparisons(
    finalize_progress: &mut ManifestFinalizeProgress,
    comparisons: u64,
) {
    finalize_progress.record_sort_comparisons(comparisons);
}

fn sort_manifest_pairs_with_progress(
    pairs: &mut [[u8; MANIFEST_PAIR_RECORD_BYTES]],
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        pairs.sort_unstable();
        return;
    }
    let mut comparisons = 0u64;
    pairs.sort_unstable_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_pair_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left.cmp(right)
    });
    record_manifest_pair_comparisons(finalize_progress, comparisons);
}

fn dedup_manifest_pairs_with_progress(
    pairs: &mut Vec<[u8; MANIFEST_PAIR_RECORD_BYTES]>,
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        pairs.dedup();
        return;
    }
    let mut comparisons = 0u64;
    pairs.dedup_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_pair_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left == right
    });
    record_manifest_pair_comparisons(finalize_progress, comparisons);
}

fn record_manifest_member_comparisons(
    finalize_progress: &mut ManifestFinalizeProgress,
    comparisons: u64,
) {
    finalize_progress.record_sort_comparisons(comparisons);
}

fn sort_manifest_member_ids_with_progress(
    member_ids: &mut [[u8; GLOBAL_ID_BYTES]],
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        member_ids.sort_unstable();
        return;
    }
    let mut comparisons = 0u64;
    member_ids.sort_unstable_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_member_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left.cmp(right)
    });
    record_manifest_member_comparisons(finalize_progress, comparisons);
}

fn dedup_manifest_member_ids_with_progress(
    member_ids: &mut Vec<[u8; GLOBAL_ID_BYTES]>,
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        member_ids.dedup();
        return;
    }
    let mut comparisons = 0u64;
    member_ids.dedup_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_member_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left == right
    });
    record_manifest_member_comparisons(finalize_progress, comparisons);
}

fn merge_sorted_pair_chunks(
    source_path: &Path,
    chunk_paths: &[PathBuf],
    temporary_files: &mut ManifestPairTemporaryFiles,
    finalize_progress: &mut ManifestFinalizeProgress,
) -> io::Result<MergedManifestPairs> {
    let merged_path = manifest_pair_temporary_path(source_path, "sorted-unique", 0);
    let mut output = BufWriter::new(File::create(&merged_path)?);
    temporary_files.track(merged_path.clone());
    let mut readers = Vec::with_capacity(chunk_paths.len());
    for chunk_path in chunk_paths {
        readers.push(BufReader::new(File::open(chunk_path)?));
    }
    let mut heap = BinaryHeap::new();
    for (reader_index, reader) in readers.iter_mut().enumerate() {
        if let Some(pair) = read_manifest_pair(reader)? {
            finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            heap.push(ManifestPairMergeItem { pair, reader_index });
        } else {
            finalize_progress.record_chunk_merged();
        }
    }

    let mut previous_pair = None;
    let mut previous_owner = None;
    let mut member_ids = HashSet::new();
    let mut entry_count = 0u64;
    let mut member_count = 0u64;
    while let Some(item) = heap.pop() {
        if previous_pair != Some(item.pair) {
            let mut owner = [0u8; GLOBAL_ID_BYTES];
            owner.copy_from_slice(&item.pair[..GLOBAL_ID_BYTES]);
            if previous_owner != Some(owner) {
                entry_count = entry_count.saturating_add(1);
                previous_owner = Some(owner);
            }
            let mut member = [0u8; GLOBAL_ID_BYTES];
            member.copy_from_slice(&item.pair[GLOBAL_ID_BYTES..]);
            member_ids.insert(member);
            output.write_all(&item.pair)?;
            finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            member_count = member_count.saturating_add(1);
            previous_pair = Some(item.pair);
        }
        if let Some(pair) = read_manifest_pair(&mut readers[item.reader_index])? {
            finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            heap.push(ManifestPairMergeItem {
                pair,
                reader_index: item.reader_index,
            });
        } else {
            finalize_progress.record_chunk_merged();
        }
    }
    output.flush()?;
    let mut member_ids: Vec<[u8; GLOBAL_ID_BYTES]> = member_ids.into_iter().collect();
    sort_manifest_member_ids_with_progress(&mut member_ids, finalize_progress);
    Ok(MergedManifestPairs {
        path: merged_path,
        entry_count,
        member_count,
        member_ids,
    })
}

fn write_dense_sidecar_from_sorted_pairs(
    output_path: &str,
    merged: &MergedManifestPairs,
    finalize_progress: &mut ManifestFinalizeProgress,
) -> io::Result<(u64, u64)> {
    ensure_manifest_sidecar_parent(output_path)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(output_path)?;
    let mut writer = BufWriter::new(file);
    writer.write_all(b"PTG2MNDS")?;
    writer.write_all(&1u32.to_le_bytes())?;
    writer.write_all(&merged.entry_count.to_le_bytes())?;
    writer.write_all(&(merged.member_ids.len() as u64).to_le_bytes())?;
    finalize_progress.record(28, 0);
    write_dense_sidecar_owner_index(
        &mut writer,
        &merged.path,
        merged.entry_count,
        finalize_progress,
    )?;
    for member_id in &merged.member_ids {
        writer.write_all(member_id)?;
        finalize_progress.record(GLOBAL_ID_BYTES as u64, 0);
    }
    let mut local_ids = HashMap::with_capacity(merged.member_ids.len());
    for (index, member_id) in merged.member_ids.iter().copied().enumerate() {
        let local_id = u32::try_from(index).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "dense sidecar member dictionary exceeds u32 capacity",
            )
        })?;
        local_ids.insert(member_id, local_id);
        finalize_progress.record(GLOBAL_ID_BYTES as u64, 0);
    }
    let mut reader = BufReader::new(File::open(&merged.path)?);
    while let Some(pair) = read_manifest_pair(&mut reader)? {
        finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
        let mut member = [0u8; GLOBAL_ID_BYTES];
        member.copy_from_slice(&pair[GLOBAL_ID_BYTES..]);
        let local_id = local_ids.get(&member).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "dense sidecar member is missing from local dictionary",
            )
        })?;
        writer.write_all(&local_id.to_le_bytes())?;
        finalize_progress.record(u32::BITS as u64 / 8, 1);
    }
    writer.flush()?;
    Ok((merged.entry_count, merged.member_count))
}

fn write_dense_sidecar_owner_index<W: Write>(
    writer: &mut W,
    pair_path: &Path,
    expected_entry_count: u64,
    finalize_progress: &mut ManifestFinalizeProgress,
) -> io::Result<()> {
    let mut reader = BufReader::new(File::open(pair_path)?);
    let mut current_owner = None;
    let mut current_count = 0u32;
    let mut offset = 0u64;
    let mut written_entries = 0u64;
    while let Some(pair) = read_manifest_pair(&mut reader)? {
        finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
        let mut owner = [0u8; GLOBAL_ID_BYTES];
        owner.copy_from_slice(&pair[..GLOBAL_ID_BYTES]);
        if current_owner == Some(owner) {
            current_count = current_count.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "dense sidecar owner exceeds u32 member capacity",
                )
            })?;
            continue;
        }
        if let Some(previous_owner) = current_owner.replace(owner) {
            write_dense_sidecar_owner(writer, &previous_owner, offset, current_count)?;
            finalize_progress.record(28, u64::from(current_count));
            offset = offset.saturating_add(u64::from(current_count));
            written_entries = written_entries.saturating_add(1);
        }
        current_count = 1;
    }
    if let Some(owner) = current_owner {
        write_dense_sidecar_owner(writer, &owner, offset, current_count)?;
        finalize_progress.record(28, u64::from(current_count));
        written_entries = written_entries.saturating_add(1);
    }
    if written_entries != expected_entry_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "dense sidecar owner count changed during external sort",
        ));
    }
    Ok(())
}

fn write_dense_sidecar_owner<W: Write>(
    writer: &mut W,
    owner: &[u8; GLOBAL_ID_BYTES],
    offset: u64,
    count: u32,
) -> io::Result<()> {
    writer.write_all(owner)?;
    writer.write_all(&offset.to_le_bytes())?;
    writer.write_all(&count.to_le_bytes())
}

fn count_pair_owners(pairs: &[[u8; GLOBAL_ID_BYTES * 2]]) -> u64 {
    let mut entry_count = 0u64;
    let mut previous_owner: Option<[u8; GLOBAL_ID_BYTES]> = None;
    for pair in pairs {
        let mut owner = [0u8; GLOBAL_ID_BYTES];
        owner.copy_from_slice(&pair[..GLOBAL_ID_BYTES]);
        if previous_owner != Some(owner) {
            entry_count = entry_count.saturating_add(1);
            previous_owner = Some(owner);
        }
    }
    entry_count
}

impl Drop for ManifestPairSpool {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

struct ManifestSidecarSpools {
    provider_forward: Option<ManifestPairSpool>,
    provider_inverted: Option<ManifestPairSpool>,
    provider_set_component: Option<ManifestPairSpool>,
    provider_component_group: Option<ManifestPairSpool>,
    provider_npi: Option<ManifestPairSpool>,
    price_forward: Option<ManifestPairSpool>,
}

impl ManifestSidecarSpools {
    fn for_paths(paths: &CopyPathConfig) -> io::Result<Self> {
        Ok(Self {
            provider_forward: manifest_pair_spool_if(
                paths.manifest_provider_forward_sidecar.is_some(),
                "provider_forward",
            )?,
            provider_inverted: manifest_pair_spool_if(
                paths.manifest_provider_inverted_sidecar.is_some(),
                "provider_inverted",
            )?,
            provider_set_component: manifest_pair_spool_if(
                paths.manifest_provider_set_component_sidecar.is_some(),
                "provider_set_component",
            )?,
            provider_component_group: manifest_pair_spool_if(
                paths.manifest_provider_component_group_sidecar.is_some(),
                "provider_component_group",
            )?,
            provider_npi: manifest_pair_spool_if(
                paths.manifest_provider_npi_sidecar.is_some(),
                "provider_npi",
            )?,
            price_forward: manifest_pair_spool_if(
                paths.manifest_price_forward_sidecar.is_some(),
                "price_forward",
            )?,
        })
    }

    #[cfg(test)]
    fn all() -> io::Result<Self> {
        Ok(Self {
            provider_forward: Some(ManifestPairSpool::new("provider_forward")?),
            provider_inverted: Some(ManifestPairSpool::new("provider_inverted")?),
            provider_set_component: Some(ManifestPairSpool::new("provider_set_component")?),
            provider_component_group: Some(ManifestPairSpool::new("provider_component_group")?),
            provider_npi: Some(ManifestPairSpool::new("provider_npi")?),
            price_forward: Some(ManifestPairSpool::new("price_forward")?),
        })
    }
}

fn manifest_pair_spool_if(enabled: bool, kind: &str) -> io::Result<Option<ManifestPairSpool>> {
    enabled.then(|| ManifestPairSpool::new(kind)).transpose()
}

#[derive(Default)]
struct ManifestSidecarCollector {
    provider_forward: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    provider_inverted: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    provider_set_component: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    provider_component_group: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    provider_npi: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    price_forward: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    spools: Option<ManifestSidecarSpools>,
}

impl ManifestSidecarCollector {
    fn for_import(paths: &CopyPathConfig) -> io::Result<Self> {
        Ok(Self {
            spools: Some(ManifestSidecarSpools::for_paths(paths)?),
            ..Self::default()
        })
    }

    fn record_provider_set(
        &mut self,
        provider_set_global_id: GlobalId128,
        provider_group_hashes: &[i64],
        provider_component_hashes: &[i64],
        provider_npis: &[i64],
    ) -> io::Result<()> {
        let mut provider_group_ids: Vec<GlobalId128> = provider_group_hashes
            .iter()
            .map(|hash| provider_group_global_id_from_hash(*hash))
            .collect();
        provider_group_ids.sort_unstable();
        provider_group_ids.dedup();
        if let Some(spools) = self.spools.as_mut() {
            for provider_group_id in provider_group_ids.iter().copied() {
                if let Some(spool) = spools.provider_forward.as_mut() {
                    spool.push(provider_set_global_id, provider_group_id)?;
                }
                if let Some(spool) = spools.provider_inverted.as_mut() {
                    spool.push(provider_group_id, provider_set_global_id)?;
                }
            }
        } else {
            self.provider_forward
                .entry(provider_set_global_id)
                .or_default()
                .extend(provider_group_ids.iter().copied());
            for provider_group_id in provider_group_ids {
                self.provider_inverted
                    .entry(provider_group_id)
                    .or_default()
                    .push(provider_set_global_id);
            }
        }
        let mut provider_component_ids: Vec<GlobalId128> = provider_component_hashes
            .iter()
            .map(|hash| provider_component_global_id_from_hash(*hash))
            .collect();
        provider_component_ids.sort_unstable();
        provider_component_ids.dedup();
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.provider_set_component.as_mut() {
                for provider_component_id in provider_component_ids {
                    spool.push(provider_set_global_id, provider_component_id)?;
                }
            }
        } else {
            self.provider_set_component
                .entry(provider_set_global_id)
                .or_default()
                .extend(provider_component_ids);
        }
        let provider_npi_ids = provider_npis
            .iter()
            .copied()
            .filter(|npi| *npi > 0)
            .map(npi_member_id)
            .collect::<Vec<_>>();
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.provider_npi.as_mut() {
                for provider_npi_id in provider_npi_ids {
                    spool.push(provider_set_global_id, provider_npi_id)?;
                }
            }
        } else {
            self.provider_npi
                .entry(provider_set_global_id)
                .or_default()
                .extend(provider_npi_ids);
        }
        Ok(())
    }

    fn record_provider_component(
        &mut self,
        provider_component_hash: i64,
        provider_group_hashes: &[i64],
    ) -> io::Result<()> {
        let provider_component_id = provider_component_global_id_from_hash(provider_component_hash);
        let mut provider_group_ids: Vec<GlobalId128> = provider_group_hashes
            .iter()
            .map(|hash| provider_group_global_id_from_hash(*hash))
            .collect();
        provider_group_ids.sort_unstable();
        provider_group_ids.dedup();
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.provider_component_group.as_mut() {
                for provider_group_id in provider_group_ids {
                    spool.push(provider_component_id, provider_group_id)?;
                }
            }
        } else {
            self.provider_component_group
                .entry(provider_component_id)
                .or_default()
                .extend(provider_group_ids);
        }
        Ok(())
    }

    fn record_price_set(&mut self, price_set: &PriceSetLite) -> io::Result<()> {
        let price_set_global_id = price_set_global_id(price_set);
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.price_forward.as_mut() {
                for &price_atom_id in &price_set.atom_ids {
                    spool.push(price_set_global_id, price_atom_id)?;
                }
            }
        } else {
            self.price_forward
                .entry(price_set_global_id)
                .or_default()
                .extend(price_set.atom_ids.iter().copied());
        }
        Ok(())
    }

    fn provider_forward_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_forward.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.provider_forward.clone()))
    }

    fn provider_inverted_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_inverted.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.provider_inverted.clone()))
    }

    fn provider_set_component_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_set_component.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(
            self.provider_set_component.clone(),
        ))
    }

    fn provider_component_group_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_component_group.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(
            self.provider_component_group.clone(),
        ))
    }

    fn provider_npi_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_npi.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.provider_npi.clone()))
    }

    fn price_forward_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.price_forward.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.price_forward.clone()))
    }

    fn write_spooled_standard_sidecar(
        &mut self,
        sidecar_name: &str,
        path: &str,
        dense_members: bool,
    ) -> io::Result<Option<(u64, u64)>> {
        let Some(spools) = self.spools.as_mut() else {
            return Ok(None);
        };
        let spool = match sidecar_name {
            "provider_forward" => spools.provider_forward.as_mut(),
            "provider_inverted" => spools.provider_inverted.as_mut(),
            "provider_set_component" => spools.provider_set_component.as_mut(),
            "provider_component_group" => spools.provider_component_group.as_mut(),
            "provider_npi" => spools.provider_npi.as_mut(),
            "price_forward" => spools.price_forward.as_mut(),
            _ => return Ok(None),
        };
        let Some(spool) = spool else {
            return Ok(None);
        };
        let metrics = if dense_members {
            spool.write_dense_sidecar(path)?
        } else {
            spool.write_standard_sidecar(path)?
        };
        Ok(Some(metrics))
    }
}

struct ManifestSidecarWriteJob {
    order: usize,
    record_kind: &'static str,
    path: String,
    spool: ManifestPairSpool,
}

struct ManifestSidecarWriteResult {
    order: usize,
    record_kind: &'static str,
    path: String,
    entry_count: u64,
}

fn configured_spooled_manifest_sidecars(
    paths: &CopyPathConfig,
    collector: &mut ManifestSidecarCollector,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<Option<Vec<ManifestSidecarWriteResult>>> {
    let Some(spools) = collector.spools.take() else {
        return Ok(None);
    };
    let ManifestSidecarSpools {
        provider_forward,
        provider_inverted,
        provider_set_component,
        provider_component_group,
        provider_npi,
        price_forward,
    } = spools;
    let mut jobs = Vec::new();
    push_manifest_sidecar_write_job(
        &mut jobs,
        0,
        "provider_forward",
        "manifest_provider_forward_sidecar_file",
        paths.manifest_provider_forward_sidecar.as_deref(),
        provider_forward,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        1,
        "provider_inverted",
        "manifest_provider_inverted_sidecar_file",
        paths.manifest_provider_inverted_sidecar.as_deref(),
        provider_inverted,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        2,
        "provider_set_component",
        "manifest_provider_set_component_sidecar_file",
        paths.manifest_provider_set_component_sidecar.as_deref(),
        provider_set_component,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        3,
        "provider_component_group",
        "manifest_provider_component_group_sidecar_file",
        paths.manifest_provider_component_group_sidecar.as_deref(),
        provider_component_group,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        4,
        "provider_npi",
        "manifest_provider_npi_sidecar_file",
        paths.manifest_provider_npi_sidecar.as_deref(),
        provider_npi,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        5,
        "price_forward",
        "manifest_price_forward_sidecar_file",
        paths.manifest_price_forward_sidecar.as_deref(),
        price_forward,
    )?;
    let worker_count = DEFAULT_MANIFEST_SIDECAR_WRITE_WORKERS
        .max(1)
        .min(jobs.len().max(1));
    write_manifest_sidecar_jobs(jobs, worker_count, semantic_progress).map(Some)
}

fn push_manifest_sidecar_write_job(
    jobs: &mut Vec<ManifestSidecarWriteJob>,
    order: usize,
    sidecar_name: &'static str,
    record_kind: &'static str,
    path: Option<&str>,
    spool: Option<ManifestPairSpool>,
) -> io::Result<()> {
    match (path, spool) {
        (Some(path), Some(spool)) => jobs.push(ManifestSidecarWriteJob {
            order,
            record_kind,
            path: path.to_string(),
            spool,
        }),
        (Some(_), None) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("configured manifest sidecar {sidecar_name} has no spool"),
            ));
        }
        (None, _) => {}
    }
    Ok(())
}

fn write_manifest_sidecar_jobs(
    jobs: Vec<ManifestSidecarWriteJob>,
    worker_count: usize,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<Vec<ManifestSidecarWriteResult>> {
    let mut pending_jobs = jobs.into_iter();
    let mut results = Vec::new();
    loop {
        let batch: Vec<ManifestSidecarWriteJob> =
            pending_jobs.by_ref().take(worker_count.max(1)).collect();
        if batch.is_empty() {
            break;
        }
        if batch.len() == 1 {
            results.push(write_manifest_sidecar_job(
                batch.into_iter().next().unwrap(),
                semantic_progress.clone(),
            )?);
            continue;
        }
        let handles: Vec<_> = batch
            .into_iter()
            .map(|job| {
                let semantic_progress = semantic_progress.clone();
                thread::spawn(move || write_manifest_sidecar_job(job, semantic_progress))
            })
            .collect();
        let mut first_error = None;
        for handle in handles {
            let result = match handle.join() {
                Ok(result) => result,
                Err(payload) => Err(io::Error::other(format!(
                    "manifest sidecar writer panicked: {}",
                    panic_payload_message(payload.as_ref())
                ))),
            };
            match result {
                Ok(result) => results.push(result),
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
    }
    results.sort_unstable_by_key(|result| result.order);
    Ok(results)
}

fn write_manifest_sidecar_job(
    mut job: ManifestSidecarWriteJob,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<ManifestSidecarWriteResult> {
    ensure_manifest_sidecar_parent(&job.path)?;
    let spool_path = job.spool.path.display().to_string();
    let (entry_count, _member_count) = job
        .spool
        .write_dense_sidecar_with_progress(&job.path, semantic_progress)
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "failed to finalize {} from manifest spool {} into {}: {}",
                    job.record_kind, spool_path, job.path, error
                ),
            )
        })?;
    Ok(ManifestSidecarWriteResult {
        order: job.order,
        record_kind: job.record_kind,
        path: job.path,
        entry_count,
    })
}

fn ensure_manifest_sidecar_parent(path: &str) -> io::Result<()> {
    let output_path = Path::new(path);
    let Some(parent) = output_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    else {
        return Ok(());
    };
    std::fs::create_dir_all(parent).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "failed to create manifest sidecar directory {} for {}: {}",
                parent.display(),
                output_path.display(),
                error
            ),
        )
    })
}

fn emit_manifest_sidecar_file<W: Write>(
    writer: &mut W,
    record_kind: &str,
    path: &str,
    entries: &[SidecarEntry],
    dense_members: bool,
) -> io::Result<()> {
    ensure_manifest_sidecar_parent(path)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)?;
    let mut sidecar_writer = BufWriter::new(file);
    if dense_members {
        write_dense_member_sidecar(&mut sidecar_writer, entries)?;
    } else {
        write_global_sidecar(&mut sidecar_writer, entries)?;
    }
    sidecar_writer.flush()?;
    let bytes = sidecar_writer.get_ref().metadata()?.len();
    drop(sidecar_writer);
    emit_copy_file_event(
        writer,
        &CopyFileEvent {
            record_kind: record_kind.to_string(),
            path: path.to_string(),
            bytes,
            row_count: entries.len() as u64,
            final_file: true,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        },
    )
}

fn emit_manifest_sidecar_path<W: Write>(
    writer: &mut W,
    record_kind: &str,
    path: &str,
    entry_count: u64,
) -> io::Result<()> {
    let bytes = std::fs::metadata(path)
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("manifest sidecar output {path} is unavailable before emission: {error}"),
            )
        })?
        .len();
    emit_copy_file_event(
        writer,
        &CopyFileEvent {
            record_kind: record_kind.to_string(),
            path: path.to_string(),
            bytes,
            row_count: entry_count,
            final_file: true,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        },
    )
}

fn emit_configured_manifest_sidecars<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    collector: Option<&mut ManifestSidecarCollector>,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<()> {
    let Some(collector) = collector else {
        return Ok(());
    };
    if let Some(results) =
        configured_spooled_manifest_sidecars(paths, collector, semantic_progress)?
    {
        for result in results {
            emit_manifest_sidecar_path(
                writer,
                result.record_kind,
                &result.path,
                result.entry_count,
            )?;
        }
        return Ok(());
    }
    if let Some(path) = paths.manifest_provider_forward_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_forward", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_forward_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_forward_sidecar_file",
                path,
                &collector.provider_forward_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_inverted_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_inverted", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_inverted_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_inverted_sidecar_file",
                path,
                &collector.provider_inverted_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_set_component_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_set_component", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_set_component_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_set_component_sidecar_file",
                path,
                &collector.provider_set_component_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_component_group_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_component_group", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_component_group_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_component_group_sidecar_file",
                path,
                &collector.provider_component_group_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_npi_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_npi", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_npi_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_npi_sidecar_file",
                path,
                &collector.provider_npi_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_price_forward_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("price_forward", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_price_forward_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_price_forward_sidecar_file",
                path,
                &collector.price_forward_entries()?,
                true,
            )?;
        }
    }
    Ok(())
}

struct TimedFileWriter {
    file: File,
    write_micros: u128,
}

impl TimedFileWriter {
    fn new(file: File) -> Self {
        Self {
            file,
            write_micros: 0,
        }
    }
}

impl Write for TimedFileWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let started_at = Instant::now();
        let result = self.file.write(buffer);
        self.write_micros = self
            .write_micros
            .saturating_add(started_at.elapsed().as_micros());
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        let started_at = Instant::now();
        let result = self.file.flush();
        self.write_micros = self
            .write_micros
            .saturating_add(started_at.elapsed().as_micros());
        result
    }
}

struct CompactCopySink {
    base_path: Option<String>,
    record_kind: String,
    writer: Option<BufWriter<TimedFileWriter>>,
    chunk_index: u64,
    row_count: u64,
    rotate_bytes: u64,
    completed_write_micros: u128,
}

impl CompactCopySink {
    fn new_file(base_path: String, rotate_bytes: u64) -> io::Result<Self> {
        Ok(Self {
            writer: Some(Self::open_writer(&base_path)?),
            base_path: Some(base_path),
            record_kind: "compact_copy_file".to_string(),
            chunk_index: 0,
            row_count: 0,
            rotate_bytes,
            completed_write_micros: 0,
        })
    }

    fn new_named_file(base_path: String, rotate_bytes: u64, record_kind: &str) -> io::Result<Self> {
        Ok(Self {
            writer: Some(Self::open_writer(&base_path)?),
            base_path: Some(base_path),
            record_kind: record_kind.to_string(),
            chunk_index: 0,
            row_count: 0,
            rotate_bytes,
            completed_write_micros: 0,
        })
    }

    fn open_writer(path: &str) -> io::Result<BufWriter<TimedFileWriter>> {
        Ok(BufWriter::new(TimedFileWriter::new(
            OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(path)?,
        )))
    }

    fn write_micros(&self) -> u128 {
        self.completed_write_micros.saturating_add(
            self.writer
                .as_ref()
                .map_or(0, |writer| writer.get_ref().write_micros),
        )
    }

    fn write_row(&mut self, row: &CompactCopyRow<'_>) -> io::Result<()> {
        let writer = self.writer.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        emit_compact_copy_row(writer, row)?;
        self.row_count += 1;
        Ok(())
    }

    fn maybe_rotate_silent(&mut self) -> io::Result<Option<CopyFileEvent>> {
        if self.rotate_bytes == 0 {
            return Ok(None);
        }
        let writer = self.writer.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        writer.flush()?;
        let bytes = writer.get_ref().file.metadata()?.len();
        if bytes < self.rotate_bytes {
            return Ok(None);
        }
        let base_path = self.base_path.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "compact copy path is not configured",
            )
        })?;
        let ready_path = format!("{}.part{:06}.ready", base_path, self.chunk_index);
        self.chunk_index += 1;
        self.completed_write_micros = self
            .completed_write_micros
            .saturating_add(writer.get_ref().write_micros);
        let old_writer = self.writer.take();
        drop(old_writer);
        std::fs::rename(base_path, &ready_path)?;
        self.writer = Some(Self::open_writer(base_path)?);
        let event = CopyFileEvent {
            record_kind: self.record_kind.clone(),
            path: ready_path,
            bytes,
            row_count: self.row_count,
            final_file: false,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        };
        self.row_count = 0;
        Ok(Some(event))
    }

    #[cfg(test)]
    fn finish<W: Write>(mut self, stdout: &mut W) -> io::Result<()> {
        let mut writer = self.writer.take().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        writer.flush()?;
        let bytes = writer.get_ref().file.metadata()?.len();
        drop(writer);
        if bytes > 0 {
            emit_json_record(
                stdout,
                &self.record_kind,
                &json!({
                    "path": self.base_path.unwrap_or_default(),
                    "bytes": bytes,
                    "row_count": self.row_count,
                    "final": true,
                }),
            )?;
            stdout.flush()?;
        }
        Ok(())
    }

    fn finish_silent(mut self) -> io::Result<Option<CopyFileEvent>> {
        let mut writer = self.writer.take().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        writer.flush()?;
        let bytes = writer.get_ref().file.metadata()?.len();
        drop(writer);
        if bytes == 0 {
            return Ok(None);
        }
        Ok(Some(CopyFileEvent {
            record_kind: self.record_kind,
            path: self.base_path.unwrap_or_default(),
            bytes,
            row_count: self.row_count,
            final_file: true,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        }))
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct ServingRunMetrics {
    file_count: u64,
    row_count: u64,
    bytes: u64,
    code_dictionary_file_count: u64,
    code_dictionary_row_count: u64,
    code_dictionary_bytes: u64,
}

impl ServingRunMetrics {
    fn record(&mut self, event: &CopyFileEvent) {
        if event.record_kind != "v3_serving_run_partition_file" {
            return;
        }
        self.file_count = self.file_count.saturating_add(1);
        self.row_count = self.row_count.saturating_add(event.row_count);
        self.bytes = self.bytes.saturating_add(event.bytes);
    }

    fn record_code_dictionary(&mut self, event: &CopyFileEvent) {
        if event.record_kind != "v3_serving_code_dictionary_file" {
            return;
        }
        self.code_dictionary_file_count = self.code_dictionary_file_count.saturating_add(1);
        self.code_dictionary_row_count = self
            .code_dictionary_row_count
            .saturating_add(event.row_count);
        self.code_dictionary_bytes = self.code_dictionary_bytes.saturating_add(event.bytes);
    }
}

struct V3ServingRunSink {
    writer: ServingRunPartitionWriter,
    coverage_scope_id: [u8; COVERAGE_SCOPE_ID_BYTES],
}

#[derive(Clone, Copy)]
struct V3ServingCodeFields<'a> {
    reported_code_system: Option<&'a str>,
    reported_code: Option<&'a str>,
    negotiation_arrangement: Option<&'a str>,
    billing_code_type_version: Option<&'a str>,
    procedure_name: Option<&'a str>,
    procedure_description: Option<&'a str>,
}

impl V3ServingRunSink {
    fn new(
        directory: &str,
        writer_token: &str,
        coverage_scope_id: [u8; COVERAGE_SCOPE_ID_BYTES],
    ) -> io::Result<Self> {
        let partition_count = DEFAULT_V3_SERVING_RUN_PARTITIONS;
        let buffer_bytes = DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES;
        let writer = ServingRunPartitionWriter::with_buffer_capacity(
            directory,
            partition_count,
            writer_token,
            buffer_bytes,
        )?;
        Ok(Self {
            writer,
            coverage_scope_id,
        })
    }

    fn prepare_code(
        &mut self,
        code: V3ServingCodeFields<'_>,
    ) -> io::Result<PreparedNaturalLeanCode> {
        self.writer
            .register_natural_lean_code(NaturalLeanCodeFields {
                coverage_scope_id: &self.coverage_scope_id,
                reported_code_system: code.reported_code_system,
                reported_code: code.reported_code,
                negotiation_arrangement: code.negotiation_arrangement,
                billing_code_type_version: code.billing_code_type_version,
                name: code.procedure_name,
                description: code.procedure_description,
            })
    }

    fn write_record(
        &mut self,
        code: PreparedNaturalLeanCode,
        provider_set_id: GlobalId128,
        provider_count: i64,
        price_set_id: GlobalId128,
    ) -> io::Result<()> {
        let provider_count = u32::try_from(provider_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("provider_count is outside the v3 u32 range: {provider_count}"),
            )
        })?;
        let record = ServingRunRecord {
            code_id: code.code_id(),
            provider_set_id: provider_set_id.0,
            price_set_id: price_set_id.0,
            provider_count,
        };
        self.writer
            .write_prepared_natural_lean_record(&record, code)?;
        Ok(())
    }

    fn write_micros(&self) -> u128 {
        0
    }

    fn maybe_rotate_silent(&mut self) -> io::Result<Vec<CopyFileEvent>> {
        Ok(Vec::new())
    }

    fn finish_silent(self) -> io::Result<(Vec<CopyFileEvent>, ServingRunMetrics)> {
        serving_run_partition_events(self.writer)
    }
}

fn serving_run_partition_events(
    writer: ServingRunPartitionWriter,
) -> io::Result<(Vec<CopyFileEvent>, ServingRunMetrics)> {
    let mut metrics = ServingRunMetrics::default();
    let output = writer.finish()?;
    let mut events = output
        .partition_files
        .into_iter()
        .map(|file| {
            let event = CopyFileEvent {
                record_kind: "v3_serving_run_partition_file".to_string(),
                path: file.path.display().to_string(),
                bytes: file.bytes,
                row_count: file.record_count,
                final_file: true,
                partition: Some(file.partition_index),
                partition_count: Some(file.partition_count),
                format: Some(SERVING_RUN_FORMAT.to_string()),
                version: Some(SERVING_RUN_FORMAT_VERSION),
                sha256: Some(sha256_hex(&file.sha256)),
            };
            metrics.record(&event);
            event
        })
        .collect::<Vec<_>>();
    if let Some(file) = output.code_dictionary_file {
        let event = CopyFileEvent {
            record_kind: "v3_serving_code_dictionary_file".to_string(),
            path: file.path.display().to_string(),
            bytes: file.bytes,
            row_count: file.record_count,
            final_file: true,
            partition: None,
            partition_count: None,
            format: Some(ptg2_scanner::v3_runs::CODE_DICTIONARY_FORMAT.to_string()),
            version: Some(ptg2_scanner::v3_runs::CODE_DICTIONARY_FORMAT_VERSION),
            sha256: Some(sha256_hex(&file.sha256)),
        };
        metrics.record_code_dictionary(&event);
        events.push(event);
    }
    Ok((events, metrics))
}

struct DictionaryCopySinks {
    manifest_price_atom: Option<CompactCopySink>,
    manifest_price_set_atom: Option<CompactCopySink>,
    manifest_price_set_summary: Option<CompactCopySink>,
    manifest_provider_group_member: Option<CompactCopySink>,
    manifest_code_count: Option<CompactCopySink>,
    manifest_provider_set_dictionary: Option<CompactCopySink>,
    procedure: Option<CompactCopySink>,
    price_code_set: Option<CompactCopySink>,
    price_atom: Option<CompactCopySink>,
    price_set_entry: Option<CompactCopySink>,
    provider_set: Option<CompactCopySink>,
    provider_set_component: Option<CompactCopySink>,
    provider_set_entry: Option<CompactCopySink>,
    provider_entry_component: Option<CompactCopySink>,
    provider_group_member: Option<CompactCopySink>,
}

impl DictionaryCopySinks {
    fn from_paths(paths: &CopyPathConfig, rotate_bytes: u64) -> io::Result<Self> {
        Ok(Self {
            manifest_price_atom: match &paths.manifest_price_atom {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_price_atom_copy_file",
                )?),
                None => None,
            },
            manifest_price_set_atom: match &paths.manifest_price_set_atom {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_price_set_atom_copy_file",
                )?),
                None => None,
            },
            manifest_price_set_summary: match &paths.manifest_price_set_summary {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_price_set_summary_copy_file",
                )?),
                None => None,
            },
            manifest_provider_group_member: match &paths.manifest_provider_group_member {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_provider_group_member_copy_file",
                )?),
                None => None,
            },
            manifest_code_count: match &paths.manifest_code_count {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_code_count_copy_file",
                )?),
                None => None,
            },
            manifest_provider_set_dictionary: match &paths.manifest_provider_set_dictionary {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_provider_set_dictionary_copy_file",
                )?),
                None => None,
            },
            procedure: match &paths.procedure {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "procedure_copy_file",
                )?),
                None => None,
            },
            price_code_set: match &paths.price_code_set {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "price_code_set_copy_file",
                )?),
                None => None,
            },
            price_atom: match &paths.price_atom {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "price_atom_copy_file",
                )?),
                None => None,
            },
            price_set_entry: match (&paths.price_set_entry, paths.manifest_only) {
                (_, true) => None,
                (Some(path), false) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "price_set_entry_copy_file",
                )?),
                (None, false) => None,
            },
            provider_set: match &paths.provider_set {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_set_copy_file",
                )?),
                None => None,
            },
            provider_set_component: match (&paths.provider_set_component, paths.manifest_only) {
                (_, true) => None,
                (Some(path), false) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_set_component_copy_file",
                )?),
                (None, false) => None,
            },
            provider_set_entry: match &paths.provider_set_entry {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_set_entry_copy_file",
                )?),
                None => None,
            },
            provider_entry_component: match &paths.provider_entry_component {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_entry_component_copy_file",
                )?),
                None => None,
            },
            provider_group_member: match &paths.provider_group_member {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_group_member_copy_file",
                )?),
                None => None,
            },
        })
    }

    fn write_micros(&self) -> u128 {
        [
            self.manifest_price_atom.as_ref(),
            self.manifest_price_set_atom.as_ref(),
            self.manifest_price_set_summary.as_ref(),
            self.manifest_provider_group_member.as_ref(),
            self.manifest_code_count.as_ref(),
            self.manifest_provider_set_dictionary.as_ref(),
            self.procedure.as_ref(),
            self.price_code_set.as_ref(),
            self.price_atom.as_ref(),
            self.price_set_entry.as_ref(),
            self.provider_set.as_ref(),
            self.provider_set_component.as_ref(),
            self.provider_set_entry.as_ref(),
            self.provider_entry_component.as_ref(),
            self.provider_group_member.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(CompactCopySink::write_micros)
        .sum()
    }

    fn maybe_rotate_silent(&mut self) -> io::Result<Vec<CopyFileEvent>> {
        let mut events = Vec::new();
        if let Some(sink) = self.manifest_price_atom.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_atom.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_summary.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_group_member.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_code_count.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_set_dictionary.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.procedure.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_code_set.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_atom.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_set_entry.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_component.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_entry.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_entry_component.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_group_member.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        Ok(events)
    }

    #[cfg(test)]
    fn finish<W: Write>(mut self, writer: &mut W) -> io::Result<()> {
        if let Some(sink) = self.manifest_price_atom.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_price_set_atom.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_price_set_summary.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_provider_group_member.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_code_count.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_provider_set_dictionary.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.procedure.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.price_code_set.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.price_atom.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.price_set_entry.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_set.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_set_component.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_set_entry.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_entry_component.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_group_member.take() {
            sink.finish(writer)?;
        }
        Ok(())
    }

    fn finish_silent(mut self) -> io::Result<Vec<CopyFileEvent>> {
        let mut events = Vec::new();
        if let Some(sink) = self.manifest_price_atom.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_atom.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_summary.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_group_member.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_code_count.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_set_dictionary.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.procedure.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_code_set.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_atom.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_set_entry.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_component.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_entry.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_entry_component.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_group_member.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        Ok(events)
    }

    fn write_procedure(
        &mut self,
        procedure_hash: &str,
        procedure_value: &Value,
        _procedure_payload: &Value,
    ) -> io::Result<bool> {
        let Some(sink) = self.procedure.as_mut() else {
            return Ok(false);
        };
        let billing_code_type_version =
            strict_optional_source_metadata_text(procedure_value, "billing_code_type_version")?;
        let procedure_name = strict_optional_source_metadata_text(procedure_value, "name")?;
        let procedure_description =
            strict_optional_source_metadata_text(procedure_value, "description")?;
        let fields = [
            pg_text_copy_field(Some(procedure_hash)),
            pg_text_copy_field(
                normalize_string(procedure_value.get("billing_code_type")).as_deref(),
            ),
            pg_text_copy_field(billing_code_type_version.as_deref()),
            pg_text_copy_field(normalize_string(procedure_value.get("billing_code")).as_deref()),
            pg_text_copy_field(procedure_name.as_deref()),
            pg_text_copy_field(procedure_description.as_deref()),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "procedure copy writer is closed")
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    fn write_price_atom(&mut self, atom: &PriceAtomLite) -> io::Result<bool> {
        let Some(sink) = self.price_atom.as_mut() else {
            return Ok(false);
        };
        let price_atom_id = atom.global_id.to_hex();
        let service_code_set_hash = hash_string_list("price_code_set", &atom.service_code);
        let billing_code_modifier_set_hash =
            hash_string_list("price_code_set", &atom.billing_code_modifier);
        let fields = [
            pg_text_copy_field(Some(&price_atom_id)),
            pg_text_copy_field(atom.negotiated_type.as_deref()),
            pg_text_copy_field(Some(&atom.negotiated_rate)),
            pg_text_copy_field(atom.expiration_date.as_deref()),
            pg_text_copy_field(Some(&service_code_set_hash)),
            pg_text_copy_field(atom.billing_class.as_deref()),
            pg_text_copy_field(atom.setting.as_deref()),
            pg_text_copy_field(Some(&billing_code_modifier_set_hash)),
            pg_text_copy_field(atom.additional_information.as_deref()),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price atom copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    fn write_manifest_price_atom(&mut self, atom: &PriceAtomLite) -> io::Result<bool> {
        let Some(sink) = self.manifest_price_atom.as_mut() else {
            return Ok(false);
        };
        let price_atom_global_id = atom.global_id.to_hex();
        let fields = [
            pg_text_copy_field(Some(&price_atom_global_id)),
            pg_text_copy_field(atom.negotiated_type.as_deref()),
            pg_text_copy_field(Some(&atom.negotiated_rate)),
            pg_text_copy_field(atom.expiration_date.as_deref()),
            pg_text_array_copy_field(&atom.service_code),
            pg_text_copy_field(atom.billing_class.as_deref()),
            pg_text_copy_field(atom.setting.as_deref()),
            pg_text_array_copy_field(&atom.billing_code_modifier),
            pg_text_copy_field(atom.additional_information.as_deref()),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest price atom copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    fn write_manifest_price_set_atoms(&mut self, price_set: &PriceSetLite) -> io::Result<()> {
        let Some(sink) = self.manifest_price_set_atom.as_mut() else {
            return Ok(());
        };
        let price_set_global_id = price_set_global_id(price_set).to_hex();
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest price-set atom copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for atom in &price_set.atoms {
            let price_atom_global_id = atom.global_id.to_hex();
            let fields = [
                pg_text_copy_field(Some(&price_set_global_id)),
                pg_text_copy_field(Some(&price_atom_global_id)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    fn write_manifest_price_set_summary(&mut self, price_set: &PriceSetLite) -> io::Result<()> {
        let Some(sink) = self.manifest_price_set_summary.as_mut() else {
            return Ok(());
        };
        let price_set_global_id = price_set_global_id(price_set).to_hex();
        let fields = [
            pg_text_copy_field(Some(&price_set_global_id)),
            pg_text_copy_field(Some(price_set.minimum_negotiated_rate())),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest price-set summary copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(())
    }

    fn write_price_code_set(&mut self, code_set_hash: &str, codes: &[String]) -> io::Result<()> {
        let Some(sink) = self.price_code_set.as_mut() else {
            return Ok(());
        };
        let fields = [
            pg_text_copy_field(Some(code_set_hash)),
            pg_text_array_copy_field(codes),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price code set copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(())
    }

    #[cfg(test)]
    fn write_price_code_sets_for_atom(
        &mut self,
        atom: &PriceAtomLite,
        emitted_price_code_sets: &mut HashSet<String>,
    ) -> io::Result<()> {
        if self.price_code_set.is_none() {
            return Ok(());
        }
        let service_code_set_hash = hash_string_list("price_code_set", &atom.service_code);
        if emitted_price_code_sets.insert(service_code_set_hash.clone()) {
            self.write_price_code_set(&service_code_set_hash, &atom.service_code)?;
        }
        let modifier_set_hash = hash_string_list("price_code_set", &atom.billing_code_modifier);
        if emitted_price_code_sets.insert(modifier_set_hash.clone()) {
            self.write_price_code_set(&modifier_set_hash, &atom.billing_code_modifier)?;
        }
        Ok(())
    }

    fn write_price_code_sets_for_atom_shared(
        &mut self,
        atom: &PriceAtomLite,
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        if self.price_code_set.is_none() {
            return Ok(());
        }
        let service_code_set_hash = hash_string_list("price_code_set", &atom.service_code);
        if dedupe.insert_price_code_set(&service_code_set_hash) {
            self.write_price_code_set(&service_code_set_hash, &atom.service_code)?;
        }
        let modifier_set_hash = hash_string_list("price_code_set", &atom.billing_code_modifier);
        if dedupe.insert_price_code_set(&modifier_set_hash) {
            self.write_price_code_set(&modifier_set_hash, &atom.billing_code_modifier)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn write_price_atoms(
        &mut self,
        atoms: &[PriceAtomLite],
        emitted_price_code_sets: &mut HashSet<String>,
        emitted_price_atoms: &mut HashSet<GlobalId128>,
    ) -> io::Result<()> {
        for atom in atoms {
            if emitted_price_atoms.insert(atom.global_id) {
                self.write_price_code_sets_for_atom(atom, emitted_price_code_sets)?;
                self.write_price_atom(atom)?;
                self.write_manifest_price_atom(atom)?;
            }
        }
        Ok(())
    }

    fn write_price_atoms_shared(
        &mut self,
        atoms: &[PriceAtomLite],
        dedupe: &SharedDedupe,
        worker_dedupe_cache: &mut WorkerDedupeCache,
    ) -> io::Result<()> {
        for atom in atoms {
            if worker_dedupe_cache.insert_price_atom(dedupe, atom.global_id) {
                self.write_price_code_sets_for_atom_shared(atom, dedupe)?;
                self.write_price_atom(atom)?;
                self.write_manifest_price_atom(atom)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn write_price_set_entries(
        &mut self,
        price_set_id: GlobalId128,
        price_atom_ids: &[GlobalId128],
        emitted_price_set_entries: &mut HashSet<(GlobalId128, GlobalId128)>,
    ) -> io::Result<()> {
        let Some(sink) = self.price_set_entry.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price set entry copy writer is closed",
            )
        })?;
        let price_set_id_hex = price_set_id.to_hex();
        let mut rows_written = 0u64;
        for price_atom_id in price_atom_ids {
            if !emitted_price_set_entries.insert((price_set_id, *price_atom_id)) {
                continue;
            }
            let price_atom_id_hex = price_atom_id.to_hex();
            let fields = [
                pg_text_copy_field(Some(&price_set_id_hex)),
                pg_text_copy_field(Some(&price_atom_id_hex)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    fn write_price_set_entries_shared(
        &mut self,
        price_set_id: GlobalId128,
        price_atom_ids: &[GlobalId128],
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        let Some(sink) = self.price_set_entry.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price set entry copy writer is closed",
            )
        })?;
        let price_set_id_hex = price_set_id.to_hex();
        let mut rows_written = 0u64;
        for price_atom_id in price_atom_ids {
            if !dedupe.insert_price_set_entry(price_set_id, *price_atom_id) {
                continue;
            }
            let price_atom_id_hex = price_atom_id.to_hex();
            let fields = [
                pg_text_copy_field(Some(&price_set_id_hex)),
                pg_text_copy_field(Some(&price_atom_id_hex)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    fn write_provider_set(
        &mut self,
        provider_set_hash: &str,
        provider_count: i64,
        _sorted_provider_hashes: &[i64],
    ) -> io::Result<bool> {
        let Some(sink) = self.provider_set.as_mut() else {
            return Ok(false);
        };
        let provider_count_text = provider_count.to_string();
        let fields = [
            pg_text_copy_field(Some(provider_set_hash)),
            pg_text_copy_field(Some(&provider_count_text)),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider set copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    fn write_manifest_provider_set_dictionary(
        &mut self,
        provider_set_global_id_128: &str,
        provider_count: i64,
        network_names: &[String],
    ) -> io::Result<()> {
        let Some(sink) = self.manifest_provider_set_dictionary.as_mut() else {
            return Ok(());
        };
        let provider_count = u32::try_from(provider_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("provider_count is outside the v3 u32 range: {provider_count}"),
            )
        })?;
        let provider_count_text = provider_count.to_string();
        let fields = [
            pg_text_copy_field(Some(provider_set_global_id_128)),
            pg_text_copy_field(Some(&provider_count_text)),
            pg_text_array_copy_field(network_names),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest provider-set dictionary copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(())
    }

    fn write_manifest_code_count(
        &mut self,
        plan_id: &str,
        reported_code_system: Option<&str>,
        reported_code: Option<&str>,
        rate_count: usize,
    ) -> io::Result<()> {
        let Some(sink) = self.manifest_code_count.as_mut() else {
            return Ok(());
        };
        if rate_count == 0 {
            return Ok(());
        }
        let rate_count_text = rate_count.to_string();
        let fields = [
            pg_text_copy_field(Some(plan_id)),
            pg_text_copy_field(reported_code_system),
            pg_text_copy_field(reported_code),
            pg_text_copy_field(Some(&rate_count_text)),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest code-count copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(())
    }

    #[cfg(test)]
    fn write_provider_set_entries(
        &mut self,
        provider_set_hash: &str,
        provider_entry_hashes: &[i64],
        emitted_entries: &mut HashSet<(String, i64)>,
    ) -> io::Result<()> {
        let Some(sink) = self.provider_set_entry.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider set entry copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for provider_entry_hash in provider_entry_hashes {
            if !emitted_entries.insert((provider_set_hash.to_string(), *provider_entry_hash)) {
                continue;
            }
            let entry_hash_text = provider_entry_hash.to_string();
            let fields = [
                pg_text_copy_field(Some(provider_set_hash)),
                pg_text_copy_field(Some(&entry_hash_text)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    #[cfg(test)]
    fn write_provider_set_components(
        &mut self,
        provider_set_hash: &str,
        provider_group_hashes: &[i64],
        emitted_components: &mut HashSet<(String, i64)>,
    ) -> io::Result<()> {
        let Some(sink) = self.provider_set_component.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider set component copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for provider_group_hash in provider_group_hashes {
            if !emitted_components.insert((provider_set_hash.to_string(), *provider_group_hash)) {
                continue;
            }
            let group_hash_text = provider_group_hash.to_string();
            let fields = [
                pg_text_copy_field(Some(provider_set_hash)),
                pg_text_copy_field(Some(&group_hash_text)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    fn write_provider_set_components_shared(
        &mut self,
        provider_set_hash: &str,
        provider_group_hashes: &[i64],
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        let Some(sink) = self.provider_set_component.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider set component copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for provider_group_hash in provider_group_hashes {
            if !dedupe.insert_provider_set_component(provider_set_hash, *provider_group_hash) {
                continue;
            }
            let group_hash_text = provider_group_hash.to_string();
            let fields = [
                pg_text_copy_field(Some(provider_set_hash)),
                pg_text_copy_field(Some(&group_hash_text)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    fn write_provider_set_entries_shared(
        &mut self,
        provider_set_hash: &str,
        provider_entry_hashes: &[i64],
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        let Some(sink) = self.provider_set_entry.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider set entry copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for provider_entry_hash in provider_entry_hashes {
            if !dedupe.insert_provider_set_entry(provider_set_hash, *provider_entry_hash) {
                continue;
            }
            let entry_hash_text = provider_entry_hash.to_string();
            let fields = [
                pg_text_copy_field(Some(provider_set_hash)),
                pg_text_copy_field(Some(&entry_hash_text)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    #[cfg(test)]
    fn write_provider_entry_components(
        &mut self,
        provider_entry_hash: i64,
        provider_group_hashes: &[i64],
        emitted_components: &mut HashSet<(i64, i64)>,
    ) -> io::Result<()> {
        let Some(sink) = self.provider_entry_component.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider entry component copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for provider_group_hash in provider_group_hashes {
            if !emitted_components.insert((provider_entry_hash, *provider_group_hash)) {
                continue;
            }
            let entry_hash_text = provider_entry_hash.to_string();
            let group_hash_text = provider_group_hash.to_string();
            let fields = [
                pg_text_copy_field(Some(&entry_hash_text)),
                pg_text_copy_field(Some(&group_hash_text)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    fn write_provider_entry_components_shared(
        &mut self,
        provider_entry_hash: i64,
        provider_group_hashes: &[i64],
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        let Some(sink) = self.provider_entry_component.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "provider entry component copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for provider_group_hash in provider_group_hashes {
            if !dedupe.insert_provider_entry_component(provider_entry_hash, *provider_group_hash) {
                continue;
            }
            let entry_hash_text = provider_entry_hash.to_string();
            let group_hash_text = provider_group_hash.to_string();
            let fields = [
                pg_text_copy_field(Some(&entry_hash_text)),
                pg_text_copy_field(Some(&group_hash_text)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    #[cfg(test)]
    fn write_provider_group_members(
        &mut self,
        provider_ref: &Value,
        emitted_members: &mut HashSet<(i64, i64)>,
    ) -> io::Result<()> {
        let Some(groups) = provider_ref
            .get("provider_groups")
            .and_then(Value::as_array)
        else {
            return Ok(());
        };
        let mut rows_written = 0u64;
        let mut manifest_rows_written = 0u64;
        for group in groups {
            let tin = group.get("tin").unwrap_or(&Value::Null);
            let npi_partition = strict_npi_partition(group.get("npi"))?;
            let group_hash = provider_group_hash(
                tin,
                &npi_partition.valid,
                &npi_partition.quarantined,
                &npi_partition.quarantined_text,
            );
            let npi = npi_partition.valid;
            let provider_group_global_id = provider_group_global_id_from_hash(group_hash).to_hex();
            for npi_value in &npi {
                if !emitted_members.insert((group_hash, *npi_value)) {
                    continue;
                }
                let mut npi_buffer = itoa::Buffer::new();
                let npi_text = npi_buffer.format(*npi_value);
                if let Some(sink) = self.provider_group_member.as_mut() {
                    let writer = sink.writer.as_mut().ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "provider group member copy writer is closed",
                        )
                    })?;
                    let mut group_hash_buffer = itoa::Buffer::new();
                    let group_hash_text = group_hash_buffer.format(group_hash);
                    let fields = [
                        pg_text_copy_field(Some(group_hash_text)),
                        pg_text_copy_field(Some(npi_text)),
                    ];
                    write_copy_fields(writer, &fields)?;
                    rows_written += 1;
                }
                if let Some(sink) = self.manifest_provider_group_member.as_mut() {
                    let writer = sink.writer.as_mut().ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "manifest provider group member copy writer is closed",
                        )
                    })?;
                    let fields = [
                        pg_text_copy_field(Some(&provider_group_global_id)),
                        pg_text_copy_field(Some(npi_text)),
                    ];
                    write_copy_fields(writer, &fields)?;
                    manifest_rows_written += 1;
                }
            }
        }
        if let Some(sink) = self.provider_group_member.as_mut() {
            sink.row_count += rows_written;
        }
        if let Some(sink) = self.manifest_provider_group_member.as_mut() {
            sink.row_count += manifest_rows_written;
        }
        Ok(())
    }

    fn write_provider_group_members_shared(
        &mut self,
        provider_ref: &Value,
        dedupe: &SharedDedupe,
        allow_empty_npi_tin_only: bool,
    ) -> io::Result<()> {
        let Some(groups) = provider_ref
            .get("provider_groups")
            .and_then(Value::as_array)
        else {
            return Ok(());
        };
        let mut rows_written = 0u64;
        let mut manifest_rows_written = 0u64;
        for group in groups {
            let tin = group.get("tin").unwrap_or(&Value::Null);
            let npi_partition = if allow_empty_npi_tin_only {
                strict_npi_partition_allow_empty_tin_only(group.get("npi"))?
            } else {
                strict_npi_partition(group.get("npi"))?
            };
            let group_hash = provider_group_hash(
                tin,
                &npi_partition.valid,
                &npi_partition.quarantined,
                &npi_partition.quarantined_text,
            );
            let npi = npi_partition.valid;
            let inserted = if allow_empty_npi_tin_only {
                dedupe.insert_provider_group_with_tax_identity(group_hash, group.get("tin"))?
            } else {
                dedupe.insert_provider_group(group_hash)
            };
            if !inserted {
                continue;
            }
            let provider_group_global_id = provider_group_global_id_from_hash(group_hash).to_hex();
            for npi_value in &npi {
                if !dedupe.insert_provider_group_member(group_hash, *npi_value) {
                    continue;
                }
                let mut npi_buffer = itoa::Buffer::new();
                let npi_text = npi_buffer.format(*npi_value);
                if let Some(sink) = self.provider_group_member.as_mut() {
                    let writer = sink.writer.as_mut().ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "provider group member copy writer is closed",
                        )
                    })?;
                    let mut group_hash_buffer = itoa::Buffer::new();
                    let group_hash_text = group_hash_buffer.format(group_hash);
                    let fields = [
                        pg_text_copy_field(Some(group_hash_text)),
                        pg_text_copy_field(Some(npi_text)),
                    ];
                    write_copy_fields(writer, &fields)?;
                    rows_written += 1;
                }
                if let Some(sink) = self.manifest_provider_group_member.as_mut() {
                    let writer = sink.writer.as_mut().ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "manifest provider group member copy writer is closed",
                        )
                    })?;
                    let fields = [
                        pg_text_copy_field(Some(&provider_group_global_id)),
                        pg_text_copy_field(Some(npi_text)),
                    ];
                    write_copy_fields(writer, &fields)?;
                    manifest_rows_written += 1;
                }
            }
        }
        if let Some(sink) = self.provider_group_member.as_mut() {
            sink.row_count += rows_written;
        }
        if let Some(sink) = self.manifest_provider_group_member.as_mut() {
            sink.row_count += manifest_rows_written;
        }
        Ok(())
    }
}

#[cfg(test)]
type ParsedCompactRate = (PriceSetLite, i64, Vec<i64>, Vec<i64>, i64, Vec<String>);
type ProviderEntryComponents = BTreeMap<i64, Vec<i64>>;

struct GroupedPriceSet {
    price_set: PriceSetLite,
    provider_entry_hashes: HashSet<i64>,
    provider_group_hashes: HashSet<i64>,
    provider_npis: HashSet<i64>,
    provider_count: i64,
    network_names: HashSet<String>,
    provider_entry_components: ProviderEntryComponents,
}

impl
    From<(
        PriceSetLite,
        HashSet<i64>,
        HashSet<i64>,
        HashSet<i64>,
        i64,
        HashSet<String>,
        ProviderEntryComponents,
    )> for GroupedPriceSet
{
    fn from(
        value: (
            PriceSetLite,
            HashSet<i64>,
            HashSet<i64>,
            HashSet<i64>,
            i64,
            HashSet<String>,
            ProviderEntryComponents,
        ),
    ) -> Self {
        Self {
            price_set: value.0,
            provider_entry_hashes: value.1,
            provider_group_hashes: value.2,
            provider_npis: value.3,
            provider_count: value.4,
            network_names: value.5,
            provider_entry_components: value.6,
        }
    }
}

#[cfg(test)]
struct LocalCompactOutputs<'a, W: Write> {
    writer: &'a mut W,
    compact_copy_writer: &'a mut Option<CompactCopySink>,
    manifest_serving_copy_writer: &'a mut Option<V3ServingRunSink>,
    dictionary_copy_sinks: &'a mut DictionaryCopySinks,
    manifest_sidecars: Option<&'a mut ManifestSidecarCollector>,
    record_price_forward_sidecar: bool,
    suppress_legacy_row_output: bool,
}

#[cfg(test)]
struct LocalCompactDedupe<'a> {
    price_code_sets: &'a mut HashSet<String>,
    price_atoms: &'a mut HashSet<GlobalId128>,
    price_sets: &'a mut HashSet<GlobalId128>,
    price_set_entries: &'a mut HashSet<(GlobalId128, GlobalId128)>,
    provider_sets: &'a mut HashSet<String>,
    provider_set_components: &'a mut HashSet<(String, i64)>,
    provider_set_entries: &'a mut HashSet<(String, i64)>,
    provider_entry_components: &'a mut HashSet<(i64, i64)>,
    procedures: &'a mut HashSet<String>,
    provider_group_members: &'a mut HashSet<(i64, i64)>,
    provider_identifier_quarantine: &'a mut ProviderIdentifierQuarantine,
}

#[cfg(test)]
struct CompactRateBatch<'a> {
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    manifest_global_id_cache: &'a mut ManifestGlobalIdCache,
    rates: &'a [RateLite],
    procedure_value: &'a Value,
    context: &'a CompactContext,
}

struct LegacyServingIdentity {
    rate_pack_hash: String,
    serving_rate_id: String,
}

fn legacy_serving_identity(
    suppress_legacy_row_output: bool,
    context: &CompactContext,
    procedure_hash: &str,
    provider_set_hash: &str,
    price_set_hash: &str,
    billing_code: &str,
) -> Option<LegacyServingIdentity> {
    if suppress_legacy_row_output {
        return None;
    }
    let rate_pack_hash = hash_text(
        "serving_rate_pack",
        &[
            context.snapshot_id.clone(),
            procedure_hash.to_string(),
            provider_set_hash.to_string(),
            price_set_hash.to_string(),
        ],
    );
    let serving_rate_id = hash_text(
        "serving_rate_id",
        &[
            context.snapshot_id.clone(),
            context.plan_id.clone(),
            billing_code.to_string(),
            rate_pack_hash.clone(),
        ],
    );
    Some(LegacyServingIdentity {
        rate_pack_hash,
        serving_rate_id,
    })
}

fn procedure_identity_payload(procedure_value: &Value) -> Value {
    let billing_code_type = normalize_code_system(procedure_value.get("billing_code_type"));
    let billing_code = normalize_catalog_code(
        procedure_value.get("billing_code"),
        billing_code_type.as_deref(),
    );
    json!({
        "billing_code_type": billing_code_type,
        "billing_code_type_version": normalize_code(procedure_value.get("billing_code_type_version")),
        "billing_code": billing_code,
        "negotiation_arrangement": normalize_code(procedure_value.get("negotiation_arrangement")),
    })
}

fn strict_optional_source_metadata_text(
    procedure_value: &Value,
    field_name: &str,
) -> io::Result<Option<String>> {
    match procedure_value.get(field_name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.trim().to_string())),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("procedure {field_name} must be a string or null"),
        )),
    }
}

#[cfg(test)]
fn process_compact_rate_lites<W: Write>(
    outputs: &mut LocalCompactOutputs<'_, W>,
    dedupe: &mut LocalCompactDedupe<'_>,
    batch: &mut CompactRateBatch<'_>,
) -> io::Result<()> {
    let writer = &mut outputs.writer;
    let compact_copy_writer = &mut outputs.compact_copy_writer;
    let manifest_serving_copy_writer = &mut outputs.manifest_serving_copy_writer;
    let dictionary_copy_sinks = &mut outputs.dictionary_copy_sinks;
    let provider_map = batch.provider_map;
    let manifest_global_id_cache = &mut batch.manifest_global_id_cache;
    let rates = batch.rates;
    let procedure_value = batch.procedure_value;
    let context = batch.context;
    if rates.is_empty() {
        return Ok(());
    }
    let procedure = procedure_value.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "procedure must be a JSON object",
        )
    })?;
    if !procedure_has_queryable_code(procedure) {
        return Ok(());
    }
    let reported_code_system = normalize_code_system(procedure_value.get("billing_code_type"));
    let reported_code = normalize_catalog_code(
        procedure_value.get("billing_code"),
        reported_code_system.as_deref(),
    );
    let billing_code = reported_code.clone().unwrap_or_default();
    let billing_code_type = reported_code_system.clone().unwrap_or_default();
    let negotiation_arrangement = normalize_code(procedure_value.get("negotiation_arrangement"));
    let billing_code_type_version =
        strict_optional_source_metadata_text(procedure_value, "billing_code_type_version")?;
    let procedure_name = strict_optional_source_metadata_text(procedure_value, "name")?;
    let procedure_description =
        strict_optional_source_metadata_text(procedure_value, "description")?;
    let v3_serving_code_fields = V3ServingCodeFields {
        reported_code_system: reported_code_system.as_deref(),
        reported_code: reported_code.as_deref(),
        negotiation_arrangement: negotiation_arrangement.as_deref(),
        billing_code_type_version: billing_code_type_version.as_deref(),
        procedure_name: procedure_name.as_deref(),
        procedure_description: procedure_description.as_deref(),
    };
    let mut prepared_v3_serving_code = None;
    let procedure_payload = procedure_identity_payload(procedure_value);
    let procedure_hash = semantic_hash("procedure", procedure_payload.clone());
    if dedupe.procedures.insert(procedure_hash.clone())
        && !dictionary_copy_sinks.write_procedure(
            &procedure_hash,
            procedure_value,
            &procedure_payload,
        )?
        && !outputs.suppress_legacy_row_output
    {
        emit_json_record(
            writer,
            "procedure",
            &json!({
                "procedure_hash": procedure_hash,
                "hash_prefix": &procedure_hash[..procedure_hash.len().min(16)],
                "billing_code_type": procedure_value.get("billing_code_type").cloned().unwrap_or(Value::Null),
                "billing_code_type_version": procedure_value.get("billing_code_type_version").cloned().unwrap_or(Value::Null),
                "billing_code": procedure_value.get("billing_code").cloned().unwrap_or(Value::Null),
                "name": procedure_value.get("name").cloned().unwrap_or(Value::Null),
                "description": procedure_value.get("description").cloned().unwrap_or(Value::Null),
                "canonical_payload": procedure_payload.clone(),
            }),
        )?;
    }

    let mut parsed_rates: Vec<ParsedCompactRate> = Vec::new();
    for rate in rates {
        let provider_entry = if !rate.provider_groups.is_empty() {
            let provider_ref = json!({"provider_groups": rate.provider_groups});
            dictionary_copy_sinks
                .write_provider_group_members(&provider_ref, dedupe.provider_group_members)?;
            let inline_entry = build_provider_entry_audited(&provider_ref, false)
                .map(|(entry, _normalization_count)| entry)?;
            dedupe
                .provider_identifier_quarantine
                .record(&inline_entry.quarantined_npi)?;
            dedupe
                .provider_identifier_quarantine
                .record_text(&inline_entry.quarantined_npi_text)?;
            if rate.provider_refs.is_empty() {
                inline_entry
            } else {
                let Some(referenced_entry) =
                    provider_set_from_ref_keys(provider_map, &rate.provider_refs)?
                else {
                    continue;
                };
                combine_provider_entries(referenced_entry, inline_entry)
            }
        } else {
            match provider_set_from_ref_keys(provider_map, &rate.provider_refs)? {
                Some(entry) => entry,
                None => continue,
            }
        };
        let Some(price_set) = rate_price_set(rate) else {
            continue;
        };
        let network_names = rate_network_names(rate, &provider_entry.network_names, context);
        parsed_rates.push((
            price_set.into_owned(),
            provider_entry.entry_hash,
            provider_entry.provider_group_hashes,
            provider_entry.npi,
            provider_entry.provider_count,
            network_names,
        ));
    }

    if env_bool(GROUP_NEGOTIATED_RATE_CHUNKS_ENV, false) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{GROUP_NEGOTIATED_RATE_CHUNKS_ENV} must be false for strict V3 exact source multiplicity"
            ),
        ));
    }
    let grouped: Vec<GroupedPriceSet> = parsed_rates
        .into_iter()
        .map(
            |(
                price_set,
                provider_entry_hash,
                mut provider_group_hashes,
                provider_npis,
                provider_count,
                network_names,
            )| {
                provider_group_hashes.sort_unstable();
                provider_group_hashes.dedup();
                let mut provider_entry_hashes = HashSet::new();
                provider_entry_hashes.insert(provider_entry_hash);
                let provider_group_hashes_set = provider_group_hashes
                    .iter()
                    .copied()
                    .collect::<HashSet<_>>();
                let provider_npis = provider_npis
                    .into_iter()
                    .filter(|npi| *npi > 0)
                    .collect::<HashSet<_>>();
                let mut provider_entry_components = BTreeMap::new();
                provider_entry_components.insert(provider_entry_hash, provider_group_hashes);
                GroupedPriceSet {
                    price_set,
                    provider_entry_hashes,
                    provider_group_hashes: provider_group_hashes_set,
                    provider_npis,
                    provider_count,
                    network_names: network_names.into_iter().collect(),
                    provider_entry_components,
                }
            },
        )
        .collect();

    dictionary_copy_sinks.write_manifest_code_count(
        &context.plan_id,
        reported_code_system.as_deref(),
        reported_code.as_deref(),
        grouped.len(),
    )?;

    for group in grouped {
        let mut sorted_provider_entry_hashes: Vec<i64> =
            group.provider_entry_hashes.into_iter().collect();
        sorted_provider_entry_hashes.sort_unstable();
        let mut sorted_provider_hashes: Vec<i64> =
            group.provider_group_hashes.into_iter().collect();
        sorted_provider_hashes.sort_unstable();
        let mut sorted_provider_npis: Vec<i64> = group.provider_npis.into_iter().collect();
        sorted_provider_npis.sort_unstable();
        let mut network_names: Vec<String> = group.network_names.into_iter().collect();
        network_names.sort_unstable();
        let provider_set_hash = provider_set_scope_hash(&sorted_provider_hashes, &network_names);
        let provider_count = if sorted_provider_npis.is_empty() {
            group.provider_count
        } else {
            i64::try_from(sorted_provider_npis.len()).unwrap_or(i64::MAX)
        };
        let provider_set_global_id = manifest_global_id_cache.provider_set_id(
            &provider_set_hash,
            &sorted_provider_hashes,
            &network_names,
        );
        let legacy_price_set_id =
            (!outputs.suppress_legacy_row_output).then(|| group.price_set.global_id.to_hex());
        let legacy_identity = legacy_serving_identity(
            outputs.suppress_legacy_row_output,
            context,
            &procedure_hash,
            &provider_set_hash,
            legacy_price_set_id.as_deref().unwrap_or_default(),
            &billing_code,
        );
        if dedupe.price_sets.insert(group.price_set.global_id) {
            if outputs.record_price_forward_sidecar {
                let sidecars = outputs.manifest_sidecars.as_deref_mut().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "price-forward sidecar output requires a manifest sidecar collector",
                    )
                })?;
                sidecars.record_price_set(&group.price_set)?;
            }
            dictionary_copy_sinks.write_price_atoms(
                &group.price_set.atoms,
                dedupe.price_code_sets,
                dedupe.price_atoms,
            )?;
            dictionary_copy_sinks.write_manifest_price_set_atoms(&group.price_set)?;
            dictionary_copy_sinks.write_manifest_price_set_summary(&group.price_set)?;
            dictionary_copy_sinks.write_price_set_entries(
                group.price_set.global_id,
                &group.price_set.atom_ids,
                dedupe.price_set_entries,
            )?;
        }
        if dedupe.provider_sets.insert(provider_set_hash.clone()) {
            let provider_set_global_id_128 = provider_set_global_id.to_hex();
            dictionary_copy_sinks.write_manifest_provider_set_dictionary(
                &provider_set_global_id_128,
                provider_count,
                &network_names,
            )?;
            if let Some(sidecars) = outputs.manifest_sidecars.as_deref_mut() {
                for (component_hash, component_groups) in &group.provider_entry_components {
                    sidecars.record_provider_component(*component_hash, component_groups)?;
                }
                sidecars.record_provider_set(
                    provider_set_global_id,
                    &sorted_provider_hashes,
                    &sorted_provider_entry_hashes,
                    &sorted_provider_npis,
                )?;
            }
            if !dictionary_copy_sinks.write_provider_set(
                &provider_set_hash,
                provider_count,
                &sorted_provider_hashes,
            )? && !outputs.suppress_legacy_row_output
            {
                emit_json_record(
                    writer,
                    "provider_set",
                    &json!({
                        "provider_set_hash": provider_set_hash,
                        "hash_prefix": &provider_set_hash[..provider_set_hash.len().min(16)],
                        "provider_count": provider_count,
                        "npi": Value::Null,
                        "tin_type": "set",
                        "tin_value": Value::Null,
                        "canonical_payload": {
                            "provider_group_hashes": sorted_provider_hashes,
                            "provider_group_count": sorted_provider_hashes.len(),
                            "provider_count": provider_count,
                            "provider_count_mode": "exact_npi_union",
                            "npi_inline": false,
                            "tin_type": "set",
                            "tin_value": Value::Null,
                        },
                    }),
                )?;
            }
            dictionary_copy_sinks.write_provider_set_entries(
                &provider_set_hash,
                &sorted_provider_entry_hashes,
                dedupe.provider_set_entries,
            )?;
            dictionary_copy_sinks.write_provider_set_components(
                &provider_set_hash,
                &sorted_provider_hashes,
                dedupe.provider_set_components,
            )?;
            for provider_entry_hash in &sorted_provider_entry_hashes {
                let components = group
                    .provider_entry_components
                    .get(provider_entry_hash)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                dictionary_copy_sinks.write_provider_entry_components(
                    *provider_entry_hash,
                    components,
                    dedupe.provider_entry_components,
                )?;
            }
        }
        if let Some(legacy_identity) = legacy_identity {
            let price_set_hash = legacy_price_set_id.as_deref().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "legacy serving identity is missing its price-set key",
                )
            })?;
            if let Some(copy_writer) = compact_copy_writer.as_mut() {
                copy_writer.write_row(&CompactCopyRow {
                    serving_rate_id: &legacy_identity.serving_rate_id,
                    snapshot_id: &context.snapshot_id,
                    plan_id: &context.plan_id,
                    procedure_hash: &procedure_hash,
                    procedure_code: None,
                    reported_code_system: reported_code_system.as_deref(),
                    reported_code: reported_code.as_deref(),
                    provider_set_hash: &provider_set_hash,
                    provider_count,
                    price_set_hash,
                    source_trace_set_hash: &context.source_trace_set_hash,
                    network_names: &network_names,
                })?;
            } else {
                emit_json_record(
                    writer,
                    "serving_rate_compact",
                    &json!({
                        "serving_rate_id": legacy_identity.serving_rate_id,
                        "snapshot_id": context.snapshot_id.clone(),
                        "plan_id": context.plan_id.clone(),
                        "plan_month_id": context.plan_month_id.clone(),
                        "procedure_hash": procedure_hash,
                        "procedure_code": Value::Null,
                        "reported_code_system": reported_code_system.clone(),
                        "reported_code": reported_code.clone(),
                        "billing_code": billing_code,
                        "billing_code_type": billing_code_type,
                        "rate_pack_hash": legacy_identity.rate_pack_hash,
                        "provider_set_hash": provider_set_hash,
                        "provider_count": provider_count,
                        "price_set_hash": price_set_hash,
                        "source_trace_set_hash": context.source_trace_set_hash.clone(),
                        "network_names": network_names,
                        "confidence_code": context.confidence_code.clone(),
                    }),
                )?;
            }
        }
        if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
            let code = prepare_v3_serving_code_once(
                copy_writer,
                &mut prepared_v3_serving_code,
                v3_serving_code_fields,
            )?;
            write_v3_serving_output(
                copy_writer,
                V3ServingOutputRecord {
                    code,
                    provider_set_id: provider_set_global_id,
                    provider_count,
                    price_set_id: group.price_set.global_id,
                },
            )?;
        }
    }
    Ok(())
}

#[derive(Clone)]
struct CompactContext {
    snapshot_id: String,
    plan_id: String,
    plan_month_id: String,
    source_trace_set_hash: String,
    confidence_code: String,
    source_witness: Arc<SourceWitnessCollector>,
    invalid_price_exclusion: Option<Arc<InvalidPriceExclusionPolicy>>,
}

#[derive(Default)]
struct SourceWitnessPopulationDelta {
    rate_rows: u64,
    unqueryable_rate_rows: u64,
    occurrence_count: u64,
}

impl SourceWitnessPopulationDelta {
    fn record_rate(&mut self, occurrence_count: u64) -> io::Result<()> {
        self.rate_rows = self.rate_rows.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "source witness rate-row population overflow",
            )
        })?;
        if occurrence_count == 0 {
            self.unqueryable_rate_rows =
                self.unqueryable_rate_rows.checked_add(1).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "source witness unqueryable population overflow",
                    )
                })?;
        }
        self.occurrence_count = self
            .occurrence_count
            .checked_add(occurrence_count)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "source witness occurrence population overflow",
                )
            })?;
        Ok(())
    }

    fn flush(self, collector: &SourceWitnessCollector) -> io::Result<()> {
        if self.rate_rows == 0 {
            return Ok(());
        }
        collector.record_rate_population(
            self.rate_rows,
            self.unqueryable_rate_rows,
            self.occurrence_count,
        )
    }
}

fn rate_network_names(
    rate: &RateLite,
    provider_network_names: &[String],
    _context: &CompactContext,
) -> Vec<String> {
    let mut network_names = rate.network_names.clone();
    network_names.extend_from_slice(provider_network_names);
    canonical_text_list(network_names, false)
}

fn source_rate_witness_expected() -> Value {
    json!({
        "contract": "ptg2_v3_source_rate_occurrence_expected_v2",
    })
}

fn mark_source_rate_unqueryable(
    population_delta: &mut SourceWitnessPopulationDelta,
) -> io::Result<()> {
    population_delta.record_rate(0)
}

fn npi_source_coordinate(groups: &[Value], selected_npi: i64) -> Option<(usize, usize)> {
    for (group_ordinal, group) in groups.iter().enumerate() {
        let npi_values = group.get("npi")?.as_array()?;
        for (npi_ordinal, raw_npi) in npi_values.iter().enumerate() {
            if strict_npi_integer(raw_npi, "provider group npi element").ok() == Some(selected_npi)
            {
                return Some((group_ordinal, npi_ordinal));
            }
        }
    }
    None
}

fn linked_provider_source_evidence(
    rate: &RateLite,
    inline_provider_groups: &[Value],
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    context: &CompactContext,
    selected_npi: i64,
) -> io::Result<(Value, Option<ProviderSourceLocator>, Option<[u8; 32]>)> {
    if let Some((group_ordinal, npi_ordinal)) =
        npi_source_coordinate(inline_provider_groups, selected_npi)
    {
        return Ok((
            json!({
                "source_kind": "inline_provider_group",
                "provider_group_ordinal": group_ordinal,
                "npi_ordinal": npi_ordinal,
            }),
            None,
            None,
        ));
    }
    for provider_reference in &rate.provider_refs {
        let provider_entry = provider_map.get(provider_reference).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unresolved provider reference: {provider_reference}"),
            )
        })?;
        if provider_entry.npi.binary_search(&selected_npi).is_err() {
            continue;
        }
        if provider_entry.source_locators.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "queryable source occurrence is missing linked provider evidence",
            ));
        }
        for locator in provider_entry.source_locators.iter().copied() {
            let raw_provider = context.source_witness.read_provider_source(locator)?;
            let provider_value = parse_json_value_from_raw_bytes(&raw_provider)?;
            let provider_group_id = provider_value.get("provider_group_id").ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "linked provider evidence is missing provider_group_id",
                )
            })?;
            if provider_ref_key(provider_group_id)? != *provider_reference {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "linked provider evidence has a mismatched provider_group_id",
                ));
            }
            let groups = provider_value
                .get("provider_groups")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "linked provider evidence is missing provider_groups",
                    )
                })?;
            let Some((group_ordinal, npi_ordinal)) = npi_source_coordinate(groups, selected_npi)
            else {
                continue;
            };
            return Ok((
                json!({
                    "source_kind": "provider_reference",
                    "provider_reference_id": provider_reference.to_string(),
                    "provider_group_ordinal": group_ordinal,
                    "npi_ordinal": npi_ordinal,
                }),
                Some(locator),
                Some(Sha256::digest(&raw_provider).into()),
            ));
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "linked provider evidence does not contain the selected NPI",
        ));
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "selected source occurrence NPI has no raw provider evidence",
    ))
}

#[derive(Clone, Copy)]
enum EmittedProviderNpis<'a> {
    Exact(&'a [i64]),
    Factor {
        provider_count: u64,
        inline_npis: &'a [i64],
    },
}

impl EmittedProviderNpis<'_> {
    fn len(self) -> u64 {
        match self {
            Self::Exact(npis) => u64::try_from(npis.len()).unwrap_or(u64::MAX),
            Self::Factor { provider_count, .. } => provider_count,
        }
    }

    fn nth(
        self,
        ordinal: u64,
        rate: &RateLite,
        provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    ) -> io::Result<i64> {
        match self {
            Self::Exact(npis) => {
                let Some(npi) = npis.get(ordinal as usize).copied() else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "source witness NPI ordinal is outside the exact provider set",
                    ));
                };
                Ok(npi)
            }
            Self::Factor { inline_npis, .. } => {
                let mut lists = Vec::with_capacity(
                    rate.provider_refs.len() + usize::from(!inline_npis.is_empty()),
                );
                for key in &rate.provider_refs {
                    let Some(entry) = provider_map.get(key) else {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("unresolved provider reference: {key}"),
                        ));
                    };
                    lists.push(entry.npi.as_slice());
                }
                if !inline_npis.is_empty() {
                    lists.push(inline_npis);
                }
                let Some(npi) = sorted_unique_i64_nth(&lists, ordinal) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "source witness NPI ordinal is outside the factored provider set",
                    ));
                };
                Ok(npi)
            }
        }
    }
}

struct EmittedSourceRateWitnessInput<'a> {
    procedure: &'a Map<String, Value>,
    rate: &'a RateLite,
    inline_provider_groups: &'a [Value],
    emitted_provider_npis: EmittedProviderNpis<'a>,
    emitted_price_count: usize,
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    context: &'a CompactContext,
    coordinate: SourceWitnessCoordinate,
    procedure_json: &'a [u8],
    raw_rate: &'a [u8],
    population_delta: &'a mut SourceWitnessPopulationDelta,
}

fn capture_emitted_source_rate_occurrences(
    input: EmittedSourceRateWitnessInput<'_>,
) -> io::Result<()> {
    let EmittedSourceRateWitnessInput {
        procedure,
        rate,
        inline_provider_groups,
        emitted_provider_npis,
        emitted_price_count,
        provider_map,
        context,
        coordinate,
        procedure_json,
        raw_rate,
        population_delta,
    } = input;
    if emitted_price_count != rate.price_count() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source witness price population differs from emitted V3 prices",
        ));
    }
    if emitted_provider_npis.len() == 0 || emitted_price_count == 0 {
        return population_delta.record_rate(0);
    }
    let provider_count = emitted_provider_npis.len();
    let price_count = u64::try_from(emitted_price_count).map_err(to_io_error)?;
    let occurrence_count = provider_count.checked_mul(price_count).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "queryable source occurrence population overflow",
        )
    })?;
    population_delta.record_rate(occurrence_count)?;
    let candidates = context
        .source_witness
        .rate_occurrence_candidates_untracked(
            coordinate,
            procedure_json,
            raw_rate,
            occurrence_count,
        )?;
    if candidates.is_empty() {
        return Ok(());
    }
    let rate_source_locator = context
        .source_witness
        .store_rate_source(coordinate, procedure, raw_rate)?;
    let price_set = rate_price_set(rate).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "source witness rate is missing its emitted price set",
        )
    })?;
    for candidate in candidates {
        let emitted_price_ordinal = candidate.occurrence_index / provider_count;
        let price_ordinal = price_set
            .as_ref()
            .atoms
            .get(emitted_price_ordinal as usize)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "source witness price ordinal is outside the emitted price set",
                )
            })?
            .source_ordinal;
        let provider_ordinal = candidate.occurrence_index % provider_count;
        let selected_npi = emitted_provider_npis.nth(provider_ordinal, rate, provider_map)?;
        let (provider_evidence, linked_provider_locator, linked_provider_sha256) =
            linked_provider_source_evidence(
                rate,
                inline_provider_groups,
                provider_map,
                context,
                selected_npi,
            )?;
        context
            .source_witness
            .commit_rate_occurrence(RateOccurrenceWitnessInput {
                candidate,
                coordinate,
                price_ordinal,
                provider_ordinal,
                provider_evidence: &provider_evidence,
                rate_source_locator,
                raw_rate,
                linked_provider_locator,
                linked_provider_sha256,
                expected: &source_rate_witness_expected(),
            })?;
    }
    Ok(())
}

fn source_provider_witness_expected(key: &ProviderRefKey, _entry: &ProviderEntry) -> Value {
    json!({
        "contract": "ptg2_v3_source_provider_expected_v2",
        "provider_group_id": key.to_string(),
    })
}

fn provider_set_scope_hash(
    sorted_provider_group_hashes: &[i64],
    sorted_network_names: &[String],
) -> String {
    hash_text(
        "provider_set_network_scope_v1",
        &[
            hash_i64_list("provider_set_members_v1", sorted_provider_group_hashes),
            hash_string_list("provider_set_network_names_v1", sorted_network_names),
        ],
    )
}

struct ProviderSetScopeCache {
    buckets: HashMap<i64, Vec<ProviderSetScopeCacheEntry>>,
    entry_count: usize,
    v4_factors: V4ProviderSetFactorCache,
}

const PROVIDER_SET_SCOPE_CACHE_MAX_ENTRIES: usize = 131_072;

impl Default for ProviderSetScopeCache {
    fn default() -> Self {
        Self::with_v4_factor_mode(false)
    }
}

impl ProviderSetScopeCache {
    fn configured(
        shared: Arc<V4ProviderSetFactorSharedCache>,
        provider_graph_v4_factor_mode: bool,
    ) -> Self {
        Self {
            buckets: HashMap::new(),
            entry_count: 0,
            v4_factors: V4ProviderSetFactorCache::new(provider_graph_v4_factor_mode, shared),
        }
    }

    fn with_v4_factor_mode(enabled: bool) -> Self {
        let shared = Arc::new(V4ProviderSetFactorSharedCache::new(u64::MAX));
        Self {
            buckets: HashMap::new(),
            entry_count: 0,
            v4_factors: V4ProviderSetFactorCache::new(enabled, shared),
        }
    }

    fn v4_factor_mode(&self) -> bool {
        self.v4_factors.enabled
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct V4ProviderSetFactorMetrics {
    reference_only_rates: u64,
    inline_only_rates: u64,
    mixed_rates: u64,
    cache_hits: u64,
    cache_misses: u64,
    cache_resets: u64,
    npi_union_attempts: u64,
    flat_group_union_attempts: u64,
}

#[derive(Debug)]
struct V4ProviderSetFactorCacheEntry {
    component_hashes: Vec<i64>,
    network_names: Vec<String>,
    provider_set_hash: String,
    provider_set_global_id: GlobalId128,
    provider_count: i64,
}

const V4_PROVIDER_FACTOR_CACHE_SHARDS: usize = 64;
const DEFAULT_V4_PROVIDER_FACTOR_CACHE_MAX_BYTES: usize = 1024 * 1024 * 1024;
const V4_INLINE_PROVIDER_TRANSFORM_CACHE_SHARDS: usize = 16;
const DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum V4InlineProviderTransformCacheKeyKind {
    ExactRawJson,
    ParsedCanonicalJson,
}

fn v4_inline_provider_transform_digest(
    kind: V4InlineProviderTransformCacheKeyKind,
    bytes: &[u8],
) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(b"ptg2_v4_inline_provider_groups_raw_v1");
    hasher.update(&[match kind {
        V4InlineProviderTransformCacheKeyKind::ExactRawJson => 1,
        V4InlineProviderTransformCacheKeyKind::ParsedCanonicalJson => 2,
    }]);
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
    hasher.digest()
}

#[derive(Debug)]
struct V4InlineProviderTransform {
    cache_key_kind: V4InlineProviderTransformCacheKeyKind,
    cache_key: Arc<[u8]>,
    provider_groups: Arc<[Value]>,
    entry: ProviderEntry,
    empty_npi_tin_only_normalization_count: u64,
    provider_group_attempts: u64,
}

fn estimated_json_value_heap_bytes(value: &Value) -> u64 {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(value) => value.capacity() as u64,
        Value::Array(values) => {
            (values.capacity() * std::mem::size_of::<Value>()) as u64
                + values
                    .iter()
                    .map(estimated_json_value_heap_bytes)
                    .sum::<u64>()
        }
        Value::Object(values) => values
            .iter()
            .map(|(key, value)| {
                (std::mem::size_of::<String>() + std::mem::size_of::<Value>() + 64) as u64
                    + key.capacity() as u64
                    + estimated_json_value_heap_bytes(value)
            })
            .sum(),
    }
}

fn estimated_v4_inline_provider_transform_bytes(transform: &V4InlineProviderTransform) -> u64 {
    let network_name_bytes = transform
        .entry
        .network_names
        .iter()
        .map(|value| value.capacity() as u64)
        .sum::<u64>();
    let quarantined_npi_text_bytes = transform
        .entry
        .quarantined_npi_text
        .iter()
        .map(|value| value.capacity() as u64)
        .sum::<u64>();
    (std::mem::size_of::<V4InlineProviderTransform>() as u64)
        .saturating_add(transform.cache_key.len() as u64)
        .saturating_add((transform.provider_groups.len() * std::mem::size_of::<Value>()) as u64)
        .saturating_add(
            transform
                .provider_groups
                .iter()
                .map(estimated_json_value_heap_bytes)
                .sum::<u64>(),
        )
        .saturating_add(
            (transform.entry.provider_group_hashes.capacity() * std::mem::size_of::<i64>()) as u64,
        )
        .saturating_add((transform.entry.npi.capacity() * std::mem::size_of::<i64>()) as u64)
        .saturating_add(
            (transform.entry.quarantined_npi.capacity() * std::mem::size_of::<i64>()) as u64,
        )
        .saturating_add(
            (transform.entry.quarantined_npi_text.capacity() * std::mem::size_of::<String>())
                as u64,
        )
        .saturating_add(quarantined_npi_text_bytes)
        .saturating_add(
            (transform.entry.network_names.capacity() * std::mem::size_of::<String>()) as u64,
        )
        .saturating_add(network_name_bytes)
        // Conservatively cover the Arc, collision bucket, and HashMap entry.
        .saturating_add(512)
}

#[derive(Default)]
struct V4InlineProviderTransformCacheShard {
    buckets: HashMap<u64, Vec<Arc<V4InlineProviderTransform>>>,
    entry_count: u64,
    estimated_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct V4InlineProviderTransformCacheSnapshot {
    hits: u64,
    misses: u64,
    transforms: u64,
    evictions: u64,
    evicted_entries: u64,
    bypasses: u64,
    entries: u64,
    estimated_bytes: u64,
    peak_estimated_bytes: u64,
    max_estimated_bytes: u64,
}

struct V4InlineProviderTransformSharedCache {
    shards: Vec<Mutex<V4InlineProviderTransformCacheShard>>,
    shard_max_estimated_bytes: Vec<u64>,
    hits: AtomicU64,
    misses: AtomicU64,
    transforms: AtomicU64,
    evictions: AtomicU64,
    evicted_entries: AtomicU64,
    bypasses: AtomicU64,
    entry_count: AtomicU64,
    estimated_bytes: AtomicU64,
    peak_estimated_bytes: AtomicU64,
    max_estimated_bytes: u64,
}

impl V4InlineProviderTransformSharedCache {
    fn configured() -> io::Result<Self> {
        let name = "HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES";
        let max_bytes = match env::var(name) {
            Ok(raw) => raw.trim().parse::<u64>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be a non-negative integer byte count"),
                )
            })?,
            Err(env::VarError::NotPresent) => {
                DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES as u64
            }
            Err(error) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} is unreadable: {error}"),
                ));
            }
        };
        Ok(Self::new(max_bytes))
    }

    fn new(max_estimated_bytes: u64) -> Self {
        Self::new_with_shards(
            max_estimated_bytes,
            V4_INLINE_PROVIDER_TRANSFORM_CACHE_SHARDS,
        )
    }

    fn new_with_shards(max_estimated_bytes: u64, shard_count: usize) -> Self {
        let shard_count = shard_count.max(1);
        let base = max_estimated_bytes / shard_count as u64;
        let remainder = max_estimated_bytes % shard_count as u64;
        let shard_max_estimated_bytes = (0..shard_count)
            .map(|index| base + u64::from((index as u64) < remainder))
            .collect();
        Self {
            shards: (0..shard_count)
                .map(|_| Mutex::new(V4InlineProviderTransformCacheShard::default()))
                .collect(),
            shard_max_estimated_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            transforms: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            evicted_entries: AtomicU64::new(0),
            bypasses: AtomicU64::new(0),
            entry_count: AtomicU64::new(0),
            estimated_bytes: AtomicU64::new(0),
            peak_estimated_bytes: AtomicU64::new(0),
            max_estimated_bytes,
        }
    }

    fn resolve_or_insert(
        &self,
        digest: u64,
        cache_key_kind: V4InlineProviderTransformCacheKeyKind,
        cache_key: &[u8],
        build: impl FnOnce() -> io::Result<(Vec<Value>, ProviderEntry, u64, u64)>,
    ) -> io::Result<(Arc<V4InlineProviderTransform>, bool)> {
        let shard_index = digest as usize % self.shards.len();
        let mut shard = self.shards[shard_index]
            .lock()
            .map_err(|_| io::Error::other("V4 inline transform cache lock poisoned"))?;
        if let Some(transform) = shard.buckets.get(&digest).and_then(|bucket| {
            bucket.iter().find(|entry| {
                entry.cache_key_kind == cache_key_kind && entry.cache_key.as_ref() == cache_key
            })
        }) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok((Arc::clone(transform), true));
        }

        self.misses.fetch_add(1, Ordering::Relaxed);
        self.transforms.fetch_add(1, Ordering::Relaxed);
        let (
            provider_groups,
            entry,
            empty_npi_tin_only_normalization_count,
            provider_group_attempts,
        ) = build()?;
        let transform = Arc::new(V4InlineProviderTransform {
            cache_key_kind,
            cache_key: Arc::from(cache_key),
            provider_groups: provider_groups.into(),
            entry,
            empty_npi_tin_only_normalization_count,
            provider_group_attempts,
        });
        let estimated_bytes = estimated_v4_inline_provider_transform_bytes(&transform);
        let shard_max_estimated_bytes = self.shard_max_estimated_bytes[shard_index];
        if estimated_bytes > shard_max_estimated_bytes {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            return Ok((transform, false));
        }

        if shard.estimated_bytes.saturating_add(estimated_bytes) > shard_max_estimated_bytes {
            let evicted_entries = shard.entry_count;
            let evicted_bytes = shard.estimated_bytes;
            shard.buckets.clear();
            shard.entry_count = 0;
            shard.estimated_bytes = 0;
            self.entry_count
                .fetch_sub(evicted_entries, Ordering::AcqRel);
            self.estimated_bytes
                .fetch_sub(evicted_bytes, Ordering::AcqRel);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            self.evicted_entries
                .fetch_add(evicted_entries, Ordering::Relaxed);
        }

        shard
            .buckets
            .entry(digest)
            .or_default()
            .push(Arc::clone(&transform));
        shard.entry_count = shard.entry_count.saturating_add(1);
        shard.estimated_bytes = shard.estimated_bytes.saturating_add(estimated_bytes);
        self.entry_count.fetch_add(1, Ordering::AcqRel);
        let total_estimated_bytes = self
            .estimated_bytes
            .fetch_add(estimated_bytes, Ordering::AcqRel)
            .saturating_add(estimated_bytes);
        self.peak_estimated_bytes
            .fetch_max(total_estimated_bytes, Ordering::AcqRel);
        debug_assert!(total_estimated_bytes <= self.max_estimated_bytes);
        Ok((transform, false))
    }

    fn snapshot(&self) -> V4InlineProviderTransformCacheSnapshot {
        V4InlineProviderTransformCacheSnapshot {
            hits: self.hits.load(Ordering::Acquire),
            misses: self.misses.load(Ordering::Acquire),
            transforms: self.transforms.load(Ordering::Acquire),
            evictions: self.evictions.load(Ordering::Acquire),
            evicted_entries: self.evicted_entries.load(Ordering::Acquire),
            bypasses: self.bypasses.load(Ordering::Acquire),
            entries: self.entry_count.load(Ordering::Acquire),
            estimated_bytes: self.estimated_bytes.load(Ordering::Acquire),
            peak_estimated_bytes: self.peak_estimated_bytes.load(Ordering::Acquire),
            max_estimated_bytes: self.max_estimated_bytes,
        }
    }
}

struct V4ProviderSetFactorSharedCache {
    buckets: Vec<Mutex<HashMap<i64, Vec<Arc<V4ProviderSetFactorCacheEntry>>>>>,
    entry_count: AtomicU64,
    estimated_bytes: AtomicU64,
    max_estimated_bytes: u64,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    inline_transforms: V4InlineProviderTransformSharedCache,
}

impl V4ProviderSetFactorSharedCache {
    #[cfg(test)]
    fn configured() -> io::Result<Self> {
        Self::configured_for_mode(true)
    }

    fn configured_for_mode(provider_graph_v4_factor_mode: bool) -> io::Result<Self> {
        let name = "HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES";
        let max_bytes = match env::var(name) {
            Ok(raw) => {
                let Some(max_bytes) = raw.trim().parse::<u64>().ok().filter(|value| *value > 0)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{name} must be a positive integer byte count"),
                    ));
                };
                max_bytes
            }
            Err(env::VarError::NotPresent) => DEFAULT_V4_PROVIDER_FACTOR_CACHE_MAX_BYTES as u64,
            Err(error) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} is unreadable: {error}"),
                ));
            }
        };
        let inline_transforms = if provider_graph_v4_factor_mode {
            V4InlineProviderTransformSharedCache::configured()?
        } else {
            V4InlineProviderTransformSharedCache::new(0)
        };
        Ok(Self::new_with_inline_transforms_for_mode(
            max_bytes,
            inline_transforms,
            provider_graph_v4_factor_mode,
        ))
    }

    fn new(max_estimated_bytes: u64) -> Self {
        Self::new_with_inline_transforms(
            max_estimated_bytes,
            V4InlineProviderTransformSharedCache::new(
                DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES as u64,
            ),
        )
    }

    fn new_with_inline_transforms(
        max_estimated_bytes: u64,
        inline_transforms: V4InlineProviderTransformSharedCache,
    ) -> Self {
        Self::new_with_inline_transforms_for_mode(max_estimated_bytes, inline_transforms, true)
    }

    fn new_with_inline_transforms_for_mode(
        max_estimated_bytes: u64,
        inline_transforms: V4InlineProviderTransformSharedCache,
        provider_graph_v4_factor_mode: bool,
    ) -> Self {
        Self {
            buckets: (0..V4_PROVIDER_FACTOR_CACHE_SHARDS)
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
            entry_count: AtomicU64::new(0),
            estimated_bytes: AtomicU64::new(0),
            max_estimated_bytes,
            semantic_progress: provider_graph_v4_factor_mode
                .then(|| Arc::new(ScannerSemanticProgress::default())),
            inline_transforms,
        }
    }

    fn insert_reserved_bytes(&self, amount: u64) -> io::Result<()> {
        let previous = self.estimated_bytes.fetch_add(amount, Ordering::AcqRel);
        if previous.saturating_add(amount) > self.max_estimated_bytes {
            self.estimated_bytes.fetch_sub(amount, Ordering::AcqRel);
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "V4 provider factor cache admission rejected estimated {} bytes above configured limit {}",
                    previous.saturating_add(amount),
                    self.max_estimated_bytes,
                ),
            ));
        }
        Ok(())
    }

    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.entry_count.load(Ordering::Acquire),
            self.estimated_bytes.load(Ordering::Acquire),
            self.max_estimated_bytes,
        )
    }

    fn semantic_progress_if_enabled(&self) -> Option<Arc<ScannerSemanticProgress>> {
        self.semantic_progress.as_ref().map(Arc::clone)
    }
}

struct V4ProviderSetFactorCache {
    enabled: bool,
    buckets: HashMap<i64, Vec<Arc<V4ProviderSetFactorCacheEntry>>>,
    shared: Arc<V4ProviderSetFactorSharedCache>,
    metrics: V4ProviderSetFactorMetrics,
}

impl V4ProviderSetFactorCache {
    fn new(enabled: bool, shared: Arc<V4ProviderSetFactorSharedCache>) -> Self {
        Self {
            enabled,
            buckets: HashMap::new(),
            shared,
            metrics: V4ProviderSetFactorMetrics::default(),
        }
    }

    fn resolve(
        &mut self,
        provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
        provider_refs: &[ProviderRefKey],
        inline: Option<&ProviderEntry>,
        rate: &RateLite,
        context: &CompactContext,
    ) -> io::Result<Option<Arc<V4ProviderSetFactorCacheEntry>>> {
        debug_assert!(self.enabled);
        let semantic_progress = self
            .shared
            .semantic_progress
            .as_deref()
            .expect("enabled V4 factor cache must retain semantic progress");
        match (provider_refs.is_empty(), inline.is_some()) {
            (false, false) => {
                self.metrics.reference_only_rates =
                    self.metrics.reference_only_rates.saturating_add(1)
            }
            (true, true) => {
                self.metrics.inline_only_rates = self.metrics.inline_only_rates.saturating_add(1)
            }
            (false, true) => self.metrics.mixed_rates = self.metrics.mixed_rates.saturating_add(1),
            (true, false) => return Ok(None),
        }

        // Only component IDs and small network labels participate in the hot
        // cache probe. The exact group/NPI unions run only on a shared cache
        // miss and are streamed without retaining the expanded vectors.
        let mut component_hashes =
            Vec::with_capacity(provider_refs.len() + usize::from(inline.is_some()));
        let mut provider_network_names = Vec::new();
        for key in provider_refs {
            let Some(entry) = provider_map.get(key) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unresolved provider reference: {key}"),
                ));
            };
            component_hashes.push(entry.entry_hash);
            provider_network_names.extend(entry.network_names.iter().cloned());
        }
        if let Some(entry) = inline {
            component_hashes.push(entry.entry_hash);
            provider_network_names.extend(entry.network_names.iter().cloned());
        }
        component_hashes.sort_unstable();
        component_hashes.dedup();
        provider_network_names = canonical_text_list(provider_network_names, false);
        if component_hashes.is_empty() {
            return Ok(None);
        }
        let network_names = rate_network_names(rate, &provider_network_names, context);
        let component_key =
            checksum_i64_list("provider_set_factor_components_v1", &component_hashes);
        let network_key = hash_string_list("provider_set_factor_networks_v1", &network_names);
        let mut key_payload = component_key.to_string();
        key_payload.push('\x1f');
        key_payload.push_str(&network_key);
        let bucket_key = xxh3_63(key_payload.as_bytes()) as i64;
        if let Some(entry_index) = self.buckets.get(&bucket_key).and_then(|bucket| {
            bucket.iter().position(|entry| {
                entry.component_hashes == component_hashes && entry.network_names == network_names
            })
        }) {
            self.metrics.cache_hits = self.metrics.cache_hits.saturating_add(1);
            return Ok(self
                .buckets
                .get(&bucket_key)
                .and_then(|bucket| bucket.get(entry_index))
                .cloned());
        }

        // References were validated above; preserve first-entry selection before the shared lock.
        let mut components = BTreeMap::new();
        for key in provider_refs {
            let entry = &provider_map[key];
            components.entry(entry.entry_hash).or_insert(entry);
        }
        if let Some(entry) = inline {
            components.entry(entry.entry_hash).or_insert(entry);
        }
        self.metrics.cache_misses = self.metrics.cache_misses.saturating_add(1);
        let shared_index = (bucket_key as u64 as usize) % self.shared.buckets.len();
        let mut shared_bucket = self.shared.buckets[shared_index].lock().unwrap();
        let shared_entry = if let Some(entry) = shared_bucket
            .get(&bucket_key)
            .and_then(|bucket| {
                bucket.iter().find(|entry| {
                    entry.component_hashes == component_hashes
                        && entry.network_names == network_names
                })
            })
            .cloned()
        {
            entry
        } else {
            let group_lists = components
                .values()
                .map(|entry| entry.provider_group_hashes.as_slice())
                .collect::<Vec<_>>();
            let npi_lists = components
                .values()
                .map(|entry| entry.npi.as_slice())
                .collect::<Vec<_>>();
            let (provider_set_hash, provider_set_global_id) =
                legacy_provider_set_identity_from_sorted_lists(
                    &group_lists,
                    &network_names,
                    semantic_progress,
                )?;
            let provider_count =
                i64::try_from(sorted_unique_i64_count_with_visits(&npi_lists, |amount| {
                    semantic_progress.record_provider_npi_union_visits(amount);
                }))
                .unwrap_or(i64::MAX);
            let entry = Arc::new(V4ProviderSetFactorCacheEntry {
                component_hashes: component_hashes.clone(),
                network_names: network_names.clone(),
                provider_set_hash,
                provider_set_global_id,
                provider_count,
            });
            let estimated_bytes = estimated_v4_factor_entry_bytes(&entry);
            self.shared.insert_reserved_bytes(estimated_bytes)?;
            shared_bucket
                .entry(bucket_key)
                .or_default()
                .push(Arc::clone(&entry));
            self.shared.entry_count.fetch_add(1, Ordering::AcqRel);
            self.metrics.flat_group_union_attempts =
                self.metrics.flat_group_union_attempts.saturating_add(1);
            self.metrics.npi_union_attempts = self.metrics.npi_union_attempts.saturating_add(1);
            entry
        };
        drop(shared_bucket);
        self.buckets
            .entry(bucket_key)
            .or_default()
            .push(Arc::clone(&shared_entry));
        Ok(Some(shared_entry))
    }
}

fn estimated_v4_factor_entry_bytes(entry: &V4ProviderSetFactorCacheEntry) -> u64 {
    let strings = entry
        .network_names
        .iter()
        .map(|value| value.capacity() as u64)
        .sum::<u64>();
    (std::mem::size_of::<V4ProviderSetFactorCacheEntry>() as u64)
        .saturating_add((entry.component_hashes.capacity() * std::mem::size_of::<i64>()) as u64)
        .saturating_add((entry.network_names.capacity() * std::mem::size_of::<String>()) as u64)
        .saturating_add(strings)
        .saturating_add(entry.provider_set_hash.capacity() as u64)
        // Conservatively cover the shared HashMap bucket plus per-worker
        // front-cache Arc/map entries without retaining any union members.
        .saturating_add(1024)
}

const SEMANTIC_UNION_VISIT_BATCH: u64 = 65_536;

fn for_each_sorted_unique_i64_with_visits(
    lists: &[&[i64]],
    mut consume: impl FnMut(i64),
    mut record_visits: impl FnMut(u64),
) -> u64 {
    let mut heap = BinaryHeap::new();
    for (list_index, list) in lists.iter().enumerate() {
        if let Some(&value) = list.first() {
            heap.push(Reverse((value, list_index, 0usize)));
        }
    }
    let mut previous = None;
    let mut count = 0u64;
    let mut pending_visits = 0u64;
    while let Some(Reverse((value, list_index, item_index))) = heap.pop() {
        pending_visits = pending_visits.saturating_add(1);
        if pending_visits >= SEMANTIC_UNION_VISIT_BATCH {
            record_visits(pending_visits);
            pending_visits = 0;
        }
        if previous != Some(value) {
            consume(value);
            count = count.saturating_add(1);
            previous = Some(value);
        }
        let next_index = item_index + 1;
        if let Some(&next) = lists[list_index].get(next_index) {
            heap.push(Reverse((next, list_index, next_index)));
        }
    }
    record_visits(pending_visits);
    count
}

fn sorted_unique_i64_count_with_visits(lists: &[&[i64]], record_visits: impl FnMut(u64)) -> u64 {
    for_each_sorted_unique_i64_with_visits(lists, |_| {}, record_visits)
}

fn sorted_unique_i64_nth(lists: &[&[i64]], wanted: u64) -> Option<i64> {
    let mut heap = BinaryHeap::new();
    for (list_index, list) in lists.iter().enumerate() {
        if let Some(&value) = list.first() {
            heap.push(Reverse((value, list_index, 0usize)));
        }
    }
    let mut previous = None;
    let mut ordinal = 0u64;
    while let Some(Reverse((value, list_index, item_index))) = heap.pop() {
        if previous != Some(value) {
            if ordinal == wanted {
                return Some(value);
            }
            ordinal = ordinal.saturating_add(1);
            previous = Some(value);
        }
        let next_index = item_index + 1;
        if let Some(&next) = lists[list_index].get(next_index) {
            heap.push(Reverse((next, list_index, next_index)));
        }
    }
    None
}

fn update_v4_factor_hash_field(hasher: &mut Xxh3, value: &[u8]) {
    let mut length = itoa::Buffer::new();
    hasher.update(b"\x1f");
    hasher.update(length.format(value.len()).as_bytes());
    hasher.update(b":");
    hasher.update(value);
}

fn legacy_provider_set_identity_from_sorted_lists(
    group_lists: &[&[i64]],
    network_names: &[String],
    semantic_progress: &ScannerSemanticProgress,
) -> io::Result<(String, GlobalId128)> {
    let group_count = sorted_unique_i64_count_with_visits(group_lists, |amount| {
        semantic_progress.record_provider_group_union_visits(amount);
    });
    let group_count = match usize::try_from(group_count) {
        Ok(group_count) => group_count,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 provider group union exceeds addressable identity width",
            ));
        }
    };
    let mut member_hasher = Xxh3::new();
    member_hasher.update(b"provider_set_members_v1");
    member_hasher.update(b"I");
    let mut count_buffer = itoa::Buffer::new();
    update_v4_factor_hash_field(
        &mut member_hasher,
        count_buffer.format(group_count).as_bytes(),
    );
    let mut global_hasher = Xxh3::new();
    global_hasher.update(b"provider_set_network_manifest_v1");
    for_each_sorted_unique_i64_with_visits(
        group_lists,
        |group| {
            let mut value_buffer = itoa::Buffer::new();
            update_v4_factor_hash_field(&mut member_hasher, value_buffer.format(group).as_bytes());
            global_hasher.update(b"\x1fgroup:");
            global_hasher.update(&group.to_le_bytes());
        },
        |amount| {
            semantic_progress.record_provider_group_union_visits(amount);
        },
    );
    let group_digest = format!("{:016x}", member_hasher.digest() & ((1u64 << 63) - 1));
    let provider_set_hash = hash_text(
        "provider_set_network_scope_v1",
        &[
            group_digest,
            hash_string_list("provider_set_network_names_v1", network_names),
        ],
    );
    update_hash_string_list(&mut global_hasher, network_names);
    Ok((
        provider_set_hash,
        GlobalId128(global_hasher.digest128().to_le_bytes()),
    ))
}

struct ProviderSetScopeCacheEntry {
    provider_group_hashes: Vec<i64>,
    provider_network_names: Vec<String>,
    rate_network_names: Vec<String>,
    provider_set_hash: String,
    provider_set_global_id: GlobalId128,
    network_names: Vec<String>,
}

struct CachedProviderSetScope<'a> {
    provider_set_hash: &'a str,
    provider_set_global_id: GlobalId128,
    network_names: &'a [String],
}

impl ProviderSetScopeCache {
    fn resolve<'a>(
        &'a mut self,
        provider_entry: &ProviderEntryView<'_>,
        rate: &RateLite,
        context: &CompactContext,
    ) -> CachedProviderSetScope<'a> {
        if self.entry_count >= PROVIDER_SET_SCOPE_CACHE_MAX_ENTRIES {
            self.buckets.clear();
            self.entry_count = 0;
        }
        let bucket = self.buckets.entry(provider_entry.entry_hash()).or_default();
        let entry_index = bucket.iter().position(|entry| {
            entry.provider_group_hashes == provider_entry.provider_group_hashes()
                && entry.provider_network_names == provider_entry.network_names()
                && entry.rate_network_names == rate.network_names
        });
        let entry_index = match entry_index {
            Some(entry_index) => entry_index,
            None => {
                let network_names =
                    rate_network_names(rate, provider_entry.network_names(), context);
                let provider_set_hash =
                    provider_set_scope_hash(provider_entry.provider_group_hashes(), &network_names);
                let provider_set_global_id =
                    provider_set_global_id_from_group_hashes_and_network_names(
                        provider_entry.provider_group_hashes(),
                        &network_names,
                    );
                bucket.push(ProviderSetScopeCacheEntry {
                    provider_group_hashes: provider_entry.provider_group_hashes().to_vec(),
                    provider_network_names: provider_entry.network_names().to_vec(),
                    rate_network_names: rate.network_names.clone(),
                    provider_set_hash,
                    provider_set_global_id,
                    network_names,
                });
                self.entry_count += 1;
                bucket.len() - 1
            }
        };
        let entry = &bucket[entry_index];
        CachedProviderSetScope {
            provider_set_hash: &entry.provider_set_hash,
            provider_set_global_id: entry.provider_set_global_id,
            network_names: &entry.network_names,
        }
    }
}

enum WorkerJob {
    Rates {
        procedure: Map<String, Value>,
        rates: Vec<RateLite>,
    },
    RawRates {
        procedure: Map<String, Value>,
        raw_rates: RawRateChunk,
    },
}

#[derive(Clone, Copy)]
struct RawRateSpan {
    start: usize,
    end: usize,
    coordinate: SourceWitnessCoordinate,
}

#[derive(Clone, Copy)]
struct SourceRateWitnessInput<'a> {
    coordinate: SourceWitnessCoordinate,
    raw_rate: &'a [u8],
}

struct RawRateChunk {
    bytes: Vec<u8>,
    spans: Vec<RawRateSpan>,
}

impl RawRateChunk {
    fn with_capacity(rate_capacity: usize, byte_capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(byte_capacity),
            spans: Vec::with_capacity(rate_capacity),
        }
    }

    fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    fn len(&self) -> usize {
        self.spans.len()
    }

    fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    #[cfg(test)]
    fn push_current_value_span(&mut self, start: usize) {
        let item_ordinal = self.spans.len() as u64;
        self.push_current_value_span_at(start, SourceWitnessCoordinate::new(0, item_ordinal));
    }

    fn push_current_value_span_at(&mut self, start: usize, coordinate: SourceWitnessCoordinate) {
        self.spans.push(RawRateSpan {
            start,
            end: self.bytes.len(),
            coordinate,
        });
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.spans
            .iter()
            .map(|span| &self.bytes[span.start..span.end])
    }

    fn iter_with_coordinates(&self) -> impl Iterator<Item = (SourceWitnessCoordinate, &[u8])> {
        self.spans
            .iter()
            .map(|span| (span.coordinate, &self.bytes[span.start..span.end]))
    }

    fn clear_for_recycle(&mut self) {
        self.bytes.clear();
        self.spans.clear();
    }
}

#[derive(Default)]
struct QueueByteMetrics {
    queued_bytes: AtomicU64,
    peak_queued_bytes: AtomicU64,
}

impl QueueByteMetrics {
    fn begin_send(&self, byte_count: usize) {
        let byte_count = byte_count as u64;
        let queued = self
            .queued_bytes
            .fetch_add(byte_count, Ordering::Relaxed)
            .saturating_add(byte_count);
        self.peak_queued_bytes.fetch_max(queued, Ordering::Relaxed);
    }

    fn finish_receive(&self, byte_count: usize) {
        let byte_count = byte_count as u64;
        let _ = self
            .queued_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                Some(queued.saturating_sub(byte_count))
            });
    }

    fn peak_bytes(&self) -> u64 {
        self.peak_queued_bytes.load(Ordering::Relaxed)
    }

    fn current_bytes(&self) -> u64 {
        self.queued_bytes.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
struct RawChunkStats {
    chunk_count: u64,
    total_bytes: u64,
    max_bytes: usize,
    max_rates: usize,
    queue_high_water: usize,
    queue_blocked_sends: u64,
    capture_micros: u128,
    framing_micros: u128,
    buffer_allocations: u64,
    buffer_reuses: u64,
    queue_bytes: Arc<QueueByteMetrics>,
    recycle_rx: Option<Receiver<RawRateChunk>>,
}

impl RawChunkStats {
    fn merge_from(&mut self, other: &Self) {
        self.chunk_count = self.chunk_count.saturating_add(other.chunk_count);
        self.total_bytes = self.total_bytes.saturating_add(other.total_bytes);
        self.max_bytes = self.max_bytes.max(other.max_bytes);
        self.max_rates = self.max_rates.max(other.max_rates);
        self.queue_high_water = self.queue_high_water.max(other.queue_high_water);
        self.queue_blocked_sends = self
            .queue_blocked_sends
            .saturating_add(other.queue_blocked_sends);
        self.capture_micros = self.capture_micros.saturating_add(other.capture_micros);
        self.framing_micros = self.framing_micros.saturating_add(other.framing_micros);
        self.buffer_allocations = self
            .buffer_allocations
            .saturating_add(other.buffer_allocations);
        self.buffer_reuses = self.buffer_reuses.saturating_add(other.buffer_reuses);
    }

    fn record(&mut self, rate_count: usize, byte_count: usize) {
        self.chunk_count = self.chunk_count.saturating_add(1);
        self.total_bytes = self.total_bytes.saturating_add(byte_count as u64);
        self.max_bytes = self.max_bytes.max(byte_count);
        self.max_rates = self.max_rates.max(rate_count);
    }

    fn enable_recycling(&mut self, capacity: usize) -> Sender<RawRateChunk> {
        let (recycle_tx, recycle_rx) = bounded(capacity.max(1));
        self.recycle_rx = Some(recycle_rx);
        recycle_tx
    }

    fn allocate_chunk(&mut self, rate_capacity: usize, byte_capacity: usize) -> RawRateChunk {
        self.buffer_allocations = self.buffer_allocations.saturating_add(1);
        RawRateChunk::with_capacity(rate_capacity, byte_capacity)
    }

    fn acquire_chunk(
        &mut self,
        rate_capacity: usize,
        byte_capacity: usize,
        max_retain_byte_capacity: usize,
    ) -> RawRateChunk {
        let byte_capacity = byte_capacity.min(max_retain_byte_capacity);
        if let Some(mut recycled) = self
            .recycle_rx
            .as_ref()
            .and_then(|recycle_rx| recycle_rx.try_recv().ok())
        {
            self.buffer_reuses = self.buffer_reuses.saturating_add(1);
            if recycled.bytes.capacity() > max_retain_byte_capacity {
                recycled.bytes = Vec::with_capacity(byte_capacity);
            } else {
                recycled.bytes.clear();
            }
            if recycled.spans.capacity() > rate_capacity {
                recycled.spans = Vec::with_capacity(rate_capacity);
            } else {
                recycled.spans.clear();
            }
            return recycled;
        }
        self.allocate_chunk(rate_capacity, byte_capacity)
    }

    fn take_filled_chunk(
        &mut self,
        chunk: &mut RawRateChunk,
        rate_capacity: usize,
        max_retain_byte_capacity: usize,
    ) -> RawRateChunk {
        let retained_byte_capacity = chunk.bytes.capacity().min(max_retain_byte_capacity);
        let mut replacement = self.acquire_chunk(
            rate_capacity,
            retained_byte_capacity,
            max_retain_byte_capacity,
        );
        std::mem::swap(chunk, &mut replacement);
        replacement
    }

    fn record_queue_depth(&mut self, depth: usize) {
        self.queue_high_water = self.queue_high_water.max(depth);
    }

    fn record_queue_blocked(&mut self) {
        self.queue_blocked_sends = self.queue_blocked_sends.saturating_add(1);
    }

    fn record_capture_batch(&mut self, started_at: Option<Instant>) {
        if let Some(started_at) = started_at {
            self.capture_micros = self
                .capture_micros
                .saturating_add(started_at.elapsed().as_micros());
        }
    }
}

fn take_vec_replacing_with_capacity<T>(values: &mut Vec<T>, capacity: usize) -> Vec<T> {
    let mut replacement = Vec::with_capacity(capacity);
    std::mem::swap(values, &mut replacement);
    replacement
}

fn clear_vec_retain_bounded_capacity<T>(values: &mut Vec<T>, max_retain_capacity: usize) {
    if values.capacity() > max_retain_capacity {
        *values = Vec::with_capacity(max_retain_capacity);
    } else {
        values.clear();
    }
}

#[derive(Default)]
struct ProviderRefWorkerMetrics {
    worker_id: usize,
    jobs: u64,
    provider_refs: u64,
    raw_bytes: u64,
    parse_micros: u128,
    transform_micros: u128,
    write_micros: u128,
    elapsed_micros: u128,
}

impl ProviderRefWorkerMetrics {
    fn payload(&self) -> Value {
        let elapsed_seconds = seconds_from_micros(self.elapsed_micros);
        json!({
            "worker_id": self.worker_id,
            "jobs": self.jobs,
            "provider_refs": self.provider_refs,
            "raw_bytes": self.raw_bytes,
            "parse_seconds": seconds_from_micros(self.parse_micros),
            "transform_seconds": seconds_from_micros(self.transform_micros),
            "write_seconds": seconds_from_micros(self.write_micros),
            "elapsed_seconds": elapsed_seconds,
            "jobs_per_second": if elapsed_seconds > 0.0 { self.jobs as f64 / elapsed_seconds } else { 0.0 },
            "provider_refs_per_second": if elapsed_seconds > 0.0 { self.provider_refs as f64 / elapsed_seconds } else { 0.0 },
            "raw_mib_s": compressed_mib_per_second(self.raw_bytes, elapsed_seconds),
        })
    }
}

#[derive(Default)]
struct CompactWorkerMetrics {
    worker_id: usize,
    jobs: u64,
    rates_seen: u64,
    rates_parsed: u64,
    typed_rate_parses: u64,
    streaming_rate_parse_fallbacks: u64,
    raw_bytes: u64,
    parse_micros: u128,
    transform_micros: u128,
    write_micros: u128,
    sidecar_lock_wait_micros: u128,
    elapsed_micros: u128,
    serving_run_files: u64,
    serving_run_rows: u64,
    serving_run_bytes: u64,
    serving_code_dictionary_files: u64,
    serving_code_dictionary_rows: u64,
    serving_code_dictionary_bytes: u64,
    local_price_set_dedupe_hits: u64,
    local_price_atom_dedupe_hits: u64,
    local_provider_set_dedupe_hits: u64,
    local_price_set_dedupe_resets: u64,
    local_price_atom_dedupe_resets: u64,
    local_provider_set_dedupe_resets: u64,
    provider_graph_v4_factor_mode: bool,
    provider_graph_v4_reference_only_rates: u64,
    provider_graph_v4_inline_only_rates: u64,
    provider_graph_v4_mixed_rates: u64,
    provider_graph_v4_factor_cache_hits: u64,
    provider_graph_v4_factor_cache_misses: u64,
    provider_graph_v4_factor_cache_resets: u64,
    provider_graph_v4_npi_union_attempts: u64,
    provider_graph_v4_flat_group_union_attempts: u64,
}

impl CompactWorkerMetrics {
    fn payload(&self) -> Value {
        let elapsed_seconds = seconds_from_micros(self.elapsed_micros);
        json!({
            "worker_id": self.worker_id,
            "jobs": self.jobs,
            "rates_seen": self.rates_seen,
            "rates_parsed": self.rates_parsed,
            "typed_rate_parses": self.typed_rate_parses,
            "streaming_rate_parse_fallbacks": self.streaming_rate_parse_fallbacks,
            "raw_bytes": self.raw_bytes,
            "parse_seconds": seconds_from_micros(self.parse_micros),
            "transform_seconds": seconds_from_micros(self.transform_micros),
            "write_seconds": seconds_from_micros(self.write_micros),
            "sidecar_lock_wait_seconds": seconds_from_micros(self.sidecar_lock_wait_micros),
            "serving_run_files": self.serving_run_files,
            "serving_run_rows": self.serving_run_rows,
            "serving_run_bytes": self.serving_run_bytes,
            "serving_code_dictionary_files": self.serving_code_dictionary_files,
            "serving_code_dictionary_rows": self.serving_code_dictionary_rows,
            "serving_code_dictionary_bytes": self.serving_code_dictionary_bytes,
            "local_price_set_dedupe_hits": self.local_price_set_dedupe_hits,
            "local_price_atom_dedupe_hits": self.local_price_atom_dedupe_hits,
            "local_provider_set_dedupe_hits": self.local_provider_set_dedupe_hits,
            "local_price_set_dedupe_resets": self.local_price_set_dedupe_resets,
            "local_price_atom_dedupe_resets": self.local_price_atom_dedupe_resets,
            "local_provider_set_dedupe_resets": self.local_provider_set_dedupe_resets,
            "factor_mode": self.provider_graph_v4_factor_mode,
            "provider_graph_v4_factor_mode": self.provider_graph_v4_factor_mode,
            "provider_graph_v4_reference_only_rates": self.provider_graph_v4_reference_only_rates,
            "provider_graph_v4_inline_only_rates": self.provider_graph_v4_inline_only_rates,
            "provider_graph_v4_mixed_rates": self.provider_graph_v4_mixed_rates,
            "provider_graph_v4_factor_cache_hits": self.provider_graph_v4_factor_cache_hits,
            "provider_graph_v4_factor_cache_misses": self.provider_graph_v4_factor_cache_misses,
            "provider_graph_v4_factor_cache_resets": self.provider_graph_v4_factor_cache_resets,
            "provider_graph_v4_npi_union_attempts": self.provider_graph_v4_npi_union_attempts,
            "provider_graph_v4_flat_group_union_attempts": self.provider_graph_v4_flat_group_union_attempts,
            "elapsed_seconds": elapsed_seconds,
            "jobs_per_second": if elapsed_seconds > 0.0 { self.jobs as f64 / elapsed_seconds } else { 0.0 },
            "rates_per_second": if elapsed_seconds > 0.0 { self.rates_seen as f64 / elapsed_seconds } else { 0.0 },
            "raw_mib_s": compressed_mib_per_second(self.raw_bytes, elapsed_seconds),
        })
    }
}

struct ProviderRefWorkerOutput {
    provider_definitions: ProviderDefinitions,
    events: Vec<CopyFileEvent>,
    metrics: ProviderRefWorkerMetrics,
}

struct CompactWorkerOutput {
    events: Vec<CopyFileEvent>,
    metrics: CompactWorkerMetrics,
    invalid_price_exclusions: Vec<InvalidPriceExclusionObservation>,
    invalid_price_emptied_rates: u64,
}

type ProviderRefWorkerSender = Sender<RawRateChunk>;
type ProviderRefWorkerHandle = thread::JoinHandle<io::Result<ProviderRefWorkerOutput>>;
type ProviderRefWorkerHandles = Vec<(usize, ProviderRefWorkerHandle)>;

impl WorkerJob {
    fn name(&self) -> &'static str {
        match self {
            WorkerJob::Rates { .. } => "rates",
            WorkerJob::RawRates { .. } => "raw rates",
        }
    }

    fn raw_byte_len(&self) -> usize {
        match self {
            WorkerJob::Rates { .. } => 0,
            WorkerJob::RawRates { raw_rates, .. } => raw_rates.byte_len(),
        }
    }
}

#[derive(Clone, Copy)]
struct ProviderRefBatchContext<'a> {
    dedupe: &'a SharedDedupe,
    source_witness: &'a SourceWitnessCollector,
    manifest_sidecars: Option<&'a Arc<Mutex<ManifestSidecarCollector>>>,
    allow_empty_npi_tin_only: bool,
    defer_definition_outputs: bool,
}

fn write_provider_definition_outputs(
    value: &Value,
    entry: &ProviderEntry,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    context: &ProviderRefBatchContext<'_>,
) -> io::Result<()> {
    if let Some(sidecars) = context.manifest_sidecars {
        lock_manifest_sidecars(sidecars)
            .record_provider_component(entry.entry_hash, &entry.provider_group_hashes)?;
    }
    dictionary_copy_sinks.write_provider_group_members_shared(
        value,
        context.dedupe,
        context.allow_empty_npi_tin_only,
    )
}

fn process_provider_ref_raw_batch_with_metrics(
    raw_refs: &RawRateChunk,
    provider_definitions: &mut ProviderDefinitions,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    context: ProviderRefBatchContext<'_>,
    metrics: &mut ProviderRefWorkerMetrics,
) -> io::Result<()> {
    for (coordinate, raw_ref) in raw_refs.iter_with_coordinates() {
        let witness_priority = context
            .source_witness
            .provider_priority_if_candidate(coordinate, raw_ref)?;
        let parse_started_at = Instant::now();
        let value = parse_json_value_from_raw_bytes(raw_ref)?;
        metrics.parse_micros = metrics
            .parse_micros
            .saturating_add(parse_started_at.elapsed().as_micros());

        let transform_started_at = Instant::now();
        let provider_entry =
            provider_ref_definition_audited(&value, context.allow_empty_npi_tin_only)?;
        metrics.transform_micros = metrics
            .transform_micros
            .saturating_add(transform_started_at.elapsed().as_micros());

        let (key, mut entry, empty_npi_tin_only_normalization_count) = provider_entry;
        let source_locator = context
            .source_witness
            .store_provider_source(metrics.worker_id, raw_ref)?;
        entry.source_locators.push(source_locator);
        if let Some(priority) = witness_priority {
            context.source_witness.commit_provider_reference(
                priority,
                coordinate,
                source_locator,
                raw_ref,
                &source_provider_witness_expected(&key, &entry),
            )?;
        }
        if context.defer_definition_outputs {
            provider_definitions.insert(key, entry)?;
        } else {
            let write_started_at = Instant::now();
            write_provider_definition_outputs(&value, &entry, dictionary_copy_sinks, &context)?;
            metrics.write_micros = metrics
                .write_micros
                .saturating_add(write_started_at.elapsed().as_micros());
            provider_definitions.insert(key, entry)?;
        }
        context
            .dedupe
            .record_empty_npi_tin_only_normalizations(empty_npi_tin_only_normalization_count);
        metrics.provider_refs = metrics.provider_refs.saturating_add(1);
    }
    Ok(())
}

#[cfg(test)]
fn process_provider_ref_raw_batch(
    raw_refs: &RawRateChunk,
    provider_map: &mut HashMap<ProviderRefKey, ProviderEntry>,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    allow_empty_npi_tin_only: bool,
) -> io::Result<u64> {
    let mut metrics = ProviderRefWorkerMetrics::default();
    let source_witness = SourceWitnessCollector::new(&"00".repeat(32))?;
    source_witness.configure_provider_spools(1)?;
    let mut provider_definitions = ProviderDefinitions::default();
    for (key, entry) in std::mem::take(provider_map) {
        provider_definitions.insert(key, entry)?;
    }
    let result = process_provider_ref_raw_batch_with_metrics(
        raw_refs,
        &mut provider_definitions,
        dictionary_copy_sinks,
        ProviderRefBatchContext {
            dedupe,
            source_witness: &source_witness,
            manifest_sidecars: None,
            allow_empty_npi_tin_only,
            defer_definition_outputs: false,
        },
        &mut metrics,
    );
    result?;
    let (materialized, conflicts) = provider_definitions.into_materialized()?;
    *provider_map = materialized;
    if !conflicts.definitions_by_key.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider group conflict requires a complete rate scan",
        ));
    }
    Ok(metrics.provider_refs)
}

#[derive(Clone)]
struct ProviderRefWorkerConfig {
    dedupe: Arc<SharedDedupe>,
    source_witness: Arc<SourceWitnessCollector>,
    manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    copy_paths: CopyPathConfig,
    rotate_bytes: u64,
    queue_bytes: Arc<QueueByteMetrics>,
    recycle_tx: Option<Sender<RawRateChunk>>,
    allow_empty_npi_tin_only: bool,
}

fn provider_ref_worker_loop(
    worker_id: usize,
    rx: Receiver<RawRateChunk>,
    config: ProviderRefWorkerConfig,
) -> io::Result<ProviderRefWorkerOutput> {
    let started_at = Instant::now();
    let worker_paths = config.copy_paths.for_worker(worker_id);
    let mut dictionary_copy_sinks =
        DictionaryCopySinks::from_paths(&worker_paths, config.rotate_bytes)?;
    let mut provider_definitions = ProviderDefinitions::default();
    let mut events = Vec::new();
    let mut metrics = ProviderRefWorkerMetrics {
        worker_id,
        ..ProviderRefWorkerMetrics::default()
    };

    for mut raw_refs in rx.iter() {
        config.queue_bytes.finish_receive(raw_refs.byte_len());
        metrics.jobs = metrics.jobs.saturating_add(1);
        metrics.raw_bytes = metrics.raw_bytes.saturating_add(raw_refs.byte_len() as u64);
        process_provider_ref_raw_batch_with_metrics(
            &raw_refs,
            &mut provider_definitions,
            &mut dictionary_copy_sinks,
            ProviderRefBatchContext {
                dedupe: &config.dedupe,
                source_witness: &config.source_witness,
                manifest_sidecars: config.manifest_sidecars.as_ref(),
                allow_empty_npi_tin_only: config.allow_empty_npi_tin_only,
                defer_definition_outputs: true,
            },
            &mut metrics,
        )?;
        let write_started_at = Instant::now();
        events.extend(dictionary_copy_sinks.maybe_rotate_silent()?);
        metrics.write_micros = metrics
            .write_micros
            .saturating_add(write_started_at.elapsed().as_micros());
        if let Some(recycle_tx) = config.recycle_tx.as_ref() {
            raw_refs.clear_for_recycle();
            let _ = recycle_tx.try_send(raw_refs);
        }
    }
    let write_started_at = Instant::now();
    events.extend(dictionary_copy_sinks.finish_silent()?);
    metrics.write_micros = metrics
        .write_micros
        .saturating_add(write_started_at.elapsed().as_micros());
    metrics.elapsed_micros = started_at.elapsed().as_micros();

    Ok(ProviderRefWorkerOutput {
        provider_definitions,
        events,
        metrics,
    })
}

struct PrefixReader<R: Read> {
    prefix: Cursor<Vec<u8>>,
    inner: R,
}

impl<R: Read> PrefixReader<R> {
    fn new(prefix: Vec<u8>, inner: R) -> Self {
        Self {
            prefix: Cursor::new(prefix),
            inner,
        }
    }
}

impl<R: Read> Read for PrefixReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.prefix.read(buf)?;
        if read > 0 {
            return Ok(read);
        }
        self.inner.read(buf)
    }
}

fn drain_reader_to_eof(reader: &mut impl Read) -> io::Result<()> {
    let mut discard = vec![0u8; 64 * 1024];
    while reader.read(&mut discard)? > 0 {}
    Ok(())
}

struct BufferedJsonByteReader<R: Read> {
    inner: R,
    buffer: Vec<u8>,
    pos: usize,
    filled: usize,
}

struct JsonDelimiterStack {
    inline: [u8; 64],
    len: usize,
    heap: Option<Vec<u8>>,
}

impl JsonDelimiterStack {
    fn new(first: u8) -> Self {
        let mut stack = Self {
            inline: [0; 64],
            len: 0,
            heap: None,
        };
        stack.push(match first {
            b'{' => b'}',
            b'[' => b']',
            _ => unreachable!(),
        });
        stack
    }

    fn push(&mut self, delimiter: u8) {
        if let Some(heap) = self.heap.as_mut() {
            heap.push(delimiter);
        } else if self.len < self.inline.len() {
            self.inline[self.len] = delimiter;
            self.len += 1;
        } else {
            let mut heap = Vec::with_capacity(self.inline.len() * 2);
            heap.extend_from_slice(&self.inline);
            heap.push(delimiter);
            self.heap = Some(heap);
        }
    }

    fn pop(&mut self) -> Option<u8> {
        if let Some(heap) = self.heap.as_mut() {
            return heap.pop();
        }
        if self.len == 0 {
            return None;
        }
        self.len -= 1;
        Some(self.inline[self.len])
    }

    fn is_empty(&self) -> bool {
        self.heap
            .as_ref()
            .map_or(self.len == 0, |heap| heap.is_empty())
    }
}

impl<R: Read> BufferedJsonByteReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            buffer: vec![0u8; READ_BUF_SIZE],
            pos: 0,
            filled: 0,
        }
    }

    fn fill(&mut self) -> io::Result<bool> {
        if self.pos < self.filled {
            return Ok(true);
        }
        self.filled = self.inner.read(&mut self.buffer)?;
        self.pos = 0;
        Ok(self.filled > 0)
    }

    fn peek_byte(&mut self) -> io::Result<Option<u8>> {
        if !self.fill()? {
            return Ok(None);
        }
        Ok(Some(self.buffer[self.pos]))
    }

    fn next_byte(&mut self) -> io::Result<Option<u8>> {
        if !self.fill()? {
            return Ok(None);
        }
        let byte = self.buffer[self.pos];
        self.pos += 1;
        Ok(Some(byte))
    }

    fn skip_whitespace(&mut self) -> io::Result<()> {
        while matches!(self.peek_byte()?, Some(b' ' | b'\n' | b'\r' | b'\t')) {
            self.pos += 1;
        }
        Ok(())
    }

    fn consume_if(&mut self, expected: u8) -> io::Result<bool> {
        self.skip_whitespace()?;
        if self.peek_byte()? == Some(expected) {
            self.pos += 1;
            return Ok(true);
        }
        Ok(false)
    }

    fn expect_byte(&mut self, expected: u8) -> io::Result<()> {
        self.skip_whitespace()?;
        match self.next_byte()? {
            Some(actual) if actual == expected => Ok(()),
            Some(actual) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "expected JSON byte {:?}, got {:?}",
                    expected as char, actual as char
                ),
            )),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("expected JSON byte {:?}", expected as char),
            )),
        }
    }

    fn read_string_name<'a>(
        &mut self,
        bytes: &'a mut Vec<u8>,
        decoded: &'a mut String,
    ) -> io::Result<&'a str> {
        self.skip_whitespace()?;
        if self.next_byte()? != Some(b'"') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected JSON string",
            ));
        }
        bytes.clear();
        bytes.push(b'"');
        let mut escape = false;
        loop {
            let Some(byte) = self.next_byte()? else {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unterminated JSON string",
                ));
            };
            bytes.push(byte);
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                break;
            }
        }
        let inner = &bytes[1..bytes.len().saturating_sub(1)];
        if !inner.contains(&b'\\') {
            return std::str::from_utf8(inner).map_err(to_io_error);
        }
        *decoded = serde_json::from_slice(bytes).map_err(to_io_error)?;
        Ok(decoded.as_str())
    }

    fn capture_value_bytes_into(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        bytes.clear();
        self.capture_value_bytes_append(bytes)
    }

    fn capture_value_bytes_append(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        self.skip_whitespace()?;
        let Some(first) = self.next_byte()? else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "expected JSON value",
            ));
        };
        bytes.push(first);
        match first {
            b'"' => {
                self.capture_string_tail(bytes)?;
            }
            b'{' | b'[' => {
                self.capture_nested_tail(bytes, first)?;
            }
            _ => loop {
                if !self.fill()? {
                    break;
                }
                let start = self.pos;
                while self.pos < self.filled {
                    let byte = self.buffer[self.pos];
                    if matches!(byte, b',' | b']' | b'}' | b' ' | b'\n' | b'\r' | b'\t') {
                        break;
                    }
                    self.pos += 1;
                }
                bytes.extend_from_slice(&self.buffer[start..self.pos]);
                if self.pos < self.filled {
                    break;
                }
            },
        }
        Ok(())
    }

    #[cfg(test)]
    fn capture_object_bytes_append(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        self.skip_whitespace()?;
        if self.next_byte()? != Some(b'{') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected JSON object",
            ));
        }
        bytes.push(b'{');
        self.capture_object_tail_append(bytes)
    }

    fn capture_next_array_object_bytes_append(
        &mut self,
        bytes: &mut Vec<u8>,
        first: &mut bool,
    ) -> io::Result<bool> {
        self.skip_whitespace()?;
        if *first {
            match self.next_byte()? {
                Some(b']') => return Ok(false),
                Some(b'{') => *first = false,
                Some(_) | None => {
                    *first = false;
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "expected JSON object",
                    ));
                }
            }
        } else {
            match self.next_byte()? {
                Some(b']') => return Ok(false),
                Some(b',') => {}
                Some(actual) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("expected JSON byte {:?}, got {:?}", ',', actual as char),
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("expected JSON byte {:?}", ','),
                    ));
                }
            }
            self.skip_whitespace()?;
            if self.next_byte()? != Some(b'{') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected JSON object",
                ));
            }
        }
        bytes.push(b'{');
        self.capture_object_tail_append(bytes)?;
        Ok(true)
    }

    fn capture_object_tail_append(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        let mut depth = 1usize;
        let mut in_string = false;
        let mut escaped = false;
        'capture: loop {
            if !self.fill()? {
                break;
            }
            let start = self.pos;
            while self.pos < self.filled {
                if in_string {
                    if escaped {
                        self.pos += 1;
                        escaped = false;
                        continue;
                    }
                    let remaining = &self.buffer[self.pos..self.filled];
                    let Some(offset) = memchr2(b'\\', b'"', remaining) else {
                        self.pos = self.filled;
                        break;
                    };
                    self.pos += offset + 1;
                    if self.buffer[self.pos - 1] == b'\\' {
                        escaped = true;
                    } else {
                        in_string = false;
                    }
                    continue;
                }
                let remaining = &self.buffer[self.pos..self.filled];
                let Some(offset) = memchr3(b'"', b'{', b'}', remaining) else {
                    self.pos = self.filled;
                    break;
                };
                self.pos += offset + 1;
                match self.buffer[self.pos - 1] {
                    b'"' => in_string = true,
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            bytes.extend_from_slice(&self.buffer[start..self.pos]);
                            break 'capture;
                        }
                    }
                    _ => unreachable!(),
                }
            }
            bytes.extend_from_slice(&self.buffer[start..self.pos]);
        }
        if depth == 0 {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unterminated JSON object",
            ))
        }
    }

    fn capture_string_tail(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        let mut escape = false;
        'capture: loop {
            if !self.fill()? {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unterminated JSON string",
                ));
            }
            let start = self.pos;
            while self.pos < self.filled {
                let byte = self.buffer[self.pos];
                self.pos += 1;
                if escape {
                    escape = false;
                } else if byte == b'\\' {
                    escape = true;
                } else if byte == b'"' {
                    bytes.extend_from_slice(&self.buffer[start..self.pos]);
                    break 'capture;
                }
            }
            bytes.extend_from_slice(&self.buffer[start..self.pos]);
        }
        Ok(())
    }

    fn capture_nested_tail(&mut self, bytes: &mut Vec<u8>, first: u8) -> io::Result<()> {
        let mut stack = JsonDelimiterStack::new(first);
        let mut in_string = false;
        let mut escape = false;
        'capture: loop {
            if !self.fill()? {
                break;
            }
            let start = self.pos;
            while self.pos < self.filled {
                let byte = self.buffer[self.pos];
                self.pos += 1;
                if in_string {
                    if escape {
                        escape = false;
                    } else if byte == b'\\' {
                        escape = true;
                    } else if byte == b'"' {
                        in_string = false;
                    }
                    continue;
                }
                match byte {
                    b'"' => {
                        in_string = true;
                        escape = false;
                    }
                    b'{' => stack.push(b'}'),
                    b'[' => stack.push(b']'),
                    b'}' | b']' => {
                        if stack.pop() != Some(byte) {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "mismatched JSON delimiter",
                            ));
                        }
                        if stack.is_empty() {
                            bytes.extend_from_slice(&self.buffer[start..self.pos]);
                            break 'capture;
                        }
                    }
                    _ => {}
                }
            }
            bytes.extend_from_slice(&self.buffer[start..self.pos]);
        }
        if stack.is_empty() {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unterminated JSON value",
            ))
        }
    }

    fn into_unread_reader(self) -> PrefixReader<R> {
        PrefixReader::new(self.buffer[self.pos..self.filled].to_vec(), self.inner)
    }

    fn drain_inner_to_eof(&mut self) -> io::Result<()> {
        self.pos = self.filled;
        drain_reader_to_eof(&mut self.inner)
    }
}

fn next_array_value<R: Read>(
    reader: &mut BufferedJsonByteReader<R>,
    first: &mut bool,
) -> io::Result<bool> {
    reader.skip_whitespace()?;
    if reader.consume_if(b']')? {
        return Ok(false);
    }
    if *first {
        *first = false;
    } else {
        reader.expect_byte(b',')?;
        reader.skip_whitespace()?;
    }
    Ok(true)
}

fn mark_compact_top_level_array_seen(
    name: &str,
    saw_provider_references: &mut bool,
    saw_in_network: &mut bool,
) -> io::Result<()> {
    let seen = match name {
        "provider_references" => saw_provider_references,
        "in_network" => saw_in_network,
        _ => return Ok(()),
    };
    if std::mem::replace(seen, true) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "duplicate PTG top-level array",
        ));
    }
    Ok(())
}

fn finish_compact_rate_object<R: Read>(
    mut json_reader: JsonStreamReader<R>,
    mut saw_provider_references: bool,
    mut saw_in_network: bool,
) -> io::Result<()> {
    while json_reader.has_next().map_err(to_io_error)? {
        let name = json_reader.next_name_owned().map_err(to_io_error)?;
        mark_compact_top_level_array_seen(
            &name,
            &mut saw_provider_references,
            &mut saw_in_network,
        )?;
        json_reader.skip_value().map_err(to_io_error)?;
    }
    json_reader.end_object().map_err(to_io_error)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)
}

fn validate_compact_rate_object_suffix<R: Read>(reader: R) -> io::Result<()> {
    let prefix = br#"{"provider_references":null,"in_network":null"#.to_vec();
    let mut json_reader = buffered_json_reader(PrefixReader::new(prefix, reader));
    json_reader.begin_object().map_err(to_io_error)?;
    finish_compact_rate_object(json_reader, false, false)
}

struct JoinedProviderRefs {
    provider_map: HashMap<ProviderRefKey, ProviderEntry>,
    provider_group_conflicts: ProviderGroupDefinitionConflicts,
    events: Vec<CopyFileEvent>,
    worker_metrics: Vec<ProviderRefWorkerMetrics>,
    worker_join_seconds: f64,
    map_merge_seconds: f64,
}

fn merge_provider_definition_pair(
    mut left: ProviderDefinitions,
    right: ProviderDefinitions,
) -> io::Result<ProviderDefinitions> {
    for (key, scopes) in right.definitions_by_key {
        for definitions in scopes.into_values() {
            for entry in definitions.into_values() {
                left.insert(key.clone(), entry)?;
            }
        }
    }
    Ok(left)
}

fn merge_provider_definitions_pairwise(
    mut provider_definitions: Vec<(usize, ProviderDefinitions)>,
) -> io::Result<ProviderDefinitions> {
    provider_definitions.sort_unstable_by_key(|(worker_id, _definitions)| *worker_id);
    while provider_definitions.len() > 1 {
        provider_definitions = provider_definitions
            .into_par_iter()
            .chunks(2)
            .map(|chunk| {
                let mut maps = chunk.into_iter();
                let left = maps.next().expect("provider map chunk is non-empty");
                match maps.next() {
                    Some(right) => merge_provider_definition_pair(left.1, right.1)
                        .map(|definitions| (right.0, definitions)),
                    None => Ok(left),
                }
            })
            .collect::<io::Result<Vec<_>>>()?;
    }
    Ok(provider_definitions
        .pop()
        .map_or_else(ProviderDefinitions::default, |(_worker_id, definitions)| {
            definitions
        }))
}

#[cfg(test)]
fn merge_provider_maps_pairwise(
    provider_maps: Vec<(usize, HashMap<ProviderRefKey, ProviderEntry>)>,
) -> io::Result<HashMap<ProviderRefKey, ProviderEntry>> {
    let provider_definitions = provider_maps
        .into_iter()
        .map(|(worker_id, provider_map)| -> io::Result<_> {
            let mut definitions = ProviderDefinitions::default();
            for (key, entry) in provider_map {
                definitions.insert(key, entry)?;
            }
            Ok((worker_id, definitions))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let merged = merge_provider_definitions_pairwise(provider_definitions)?;
    let (provider_map, conflicts) = merged.into_materialized()?;
    if let Some(key) = conflicts.definitions_by_key.keys().next() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("conflicting provider_group_id definition: {key}"),
        ));
    }
    Ok(provider_map)
}

fn join_provider_ref_workers<W: Write>(
    writer: &mut W,
    provider_handles: ProviderRefWorkerHandles,
) -> io::Result<JoinedProviderRefs> {
    let worker_join_started_at = Instant::now();
    let mut provider_worker_error: Option<io::Error> = None;
    let mut provider_definitions = Vec::with_capacity(provider_handles.len());
    let mut copy_file_events = Vec::new();
    let mut worker_metrics = Vec::new();
    for (worker_id, handle) in provider_handles {
        match handle.join() {
            Ok(Ok(output)) => {
                provider_definitions.push((worker_id, output.provider_definitions));
                copy_file_events.extend(output.events);
                worker_metrics.push(output.metrics);
            }
            Ok(Err(err)) => {
                let message = err.to_string();
                emit_worker_failure(writer, worker_id, "provider_ref_error", &message)?;
                if provider_worker_error.is_none() {
                    provider_worker_error = Some(err);
                }
            }
            Err(payload) => {
                let message = panic_payload_message(payload.as_ref());
                emit_worker_failure(writer, worker_id, "provider_ref_panic", &message)?;
                if provider_worker_error.is_none() {
                    provider_worker_error = Some(io::Error::other(format!(
                        "provider-reference worker {worker_id} panicked: {message}"
                    )));
                }
            }
        }
    }
    if let Some(err) = provider_worker_error {
        return Err(err);
    }
    let worker_join_seconds = worker_join_started_at.elapsed().as_secs_f64();
    let map_merge_started_at = Instant::now();
    let provider_definitions = merge_provider_definitions_pairwise(provider_definitions)?;
    let (provider_map, provider_group_conflicts) = provider_definitions.into_materialized()?;
    let map_merge_seconds = map_merge_started_at.elapsed().as_secs_f64();
    worker_metrics.sort_unstable_by_key(|metrics| metrics.worker_id);
    Ok(JoinedProviderRefs {
        provider_map,
        provider_group_conflicts,
        events: copy_file_events,
        worker_metrics,
        worker_join_seconds,
        map_merge_seconds,
    })
}

struct ProviderDefinitionOutput {
    worker_id: usize,
    events: Vec<CopyFileEvent>,
    elapsed_micros: u128,
}

fn validate_replayed_provider_definition(
    expected_key: &ProviderRefKey,
    expected_entry: &ProviderEntry,
    context: ProviderRefBatchContext<'_>,
) -> io::Result<()> {
    let mut replayed_entry: Option<ProviderEntry> = None;
    for locator in expected_entry.source_locators.iter().copied() {
        let raw_provider = context.source_witness.read_provider_source(locator)?;
        let value = parse_json_value_from_raw_bytes(&raw_provider)?;
        let (source_key, mut source_entry, _normalization_count) =
            provider_ref_definition_audited(&value, context.allow_empty_npi_tin_only)?;
        if source_key != *expected_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "retained provider definition differs from its source spool",
            ));
        }
        source_entry.source_locators.push(locator);
        replayed_entry = Some(match replayed_entry {
            Some(existing) => combine_provider_entries(existing, source_entry),
            None => source_entry,
        });
    }
    let replayed_entry = replayed_entry.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "retained provider definition is missing its source locator",
        )
    })?;
    if replayed_entry != *expected_entry
        || replayed_entry.source_locators != expected_entry.source_locators
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "retained provider definition differs from its source spool",
        ));
    }
    Ok(())
}

fn emit_provider_definition_outputs(
    provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
    worker_count: usize,
    copy_paths: &CopyPathConfig,
    rotate_bytes: u64,
    context: ProviderRefBatchContext<'_>,
) -> io::Result<Vec<ProviderDefinitionOutput>> {
    let mut definitions_by_worker = vec![Vec::new(); worker_count];
    for (key, entry) in provider_map {
        let first_locator = entry.source_locators.first().copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "retained provider definition is missing its source locator",
            )
        })?;
        let definitions = definitions_by_worker
            .get_mut(first_locator.shard as usize)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "retained provider definition source shard is out of range",
                )
            })?;
        definitions.push((key, entry));
    }

    for definitions in &mut definitions_by_worker {
        definitions.sort_unstable_by_key(|(key, entry)| {
            let locator = entry
                .source_locators
                .first()
                .expect("retained provider definition locator was validated");
            (locator.offset, key.to_string())
        });
    }
    definitions_by_worker
        .par_iter()
        .try_for_each(|definitions| {
            definitions.iter().try_for_each(|(key, entry)| {
                validate_replayed_provider_definition(key, entry, context)
            })
        })?;

    definitions_by_worker
        .into_par_iter()
        .enumerate()
        .map(|(worker_id, definitions)| {
            let started_at = Instant::now();
            let worker_paths = copy_paths.for_worker(worker_id);
            let mut dictionary_copy_sinks =
                DictionaryCopySinks::from_paths(&worker_paths, rotate_bytes)?;
            let mut events = Vec::new();
            for (expected_key, expected_entry) in definitions {
                for locator in expected_entry.source_locators.iter().copied() {
                    let raw_provider = context.source_witness.read_provider_source(locator)?;
                    let value = parse_json_value_from_raw_bytes(&raw_provider)?;
                    let (source_key, mut source_entry, _normalization_count) =
                        provider_ref_definition_audited(&value, context.allow_empty_npi_tin_only)?;
                    if source_key != *expected_key {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "retained provider definition differs from its source spool",
                        ));
                    }
                    source_entry.source_locators.push(locator);
                    write_provider_definition_outputs(
                        &value,
                        &source_entry,
                        &mut dictionary_copy_sinks,
                        &context,
                    )?;
                    events.extend(dictionary_copy_sinks.maybe_rotate_silent()?);
                }
                if let Some(sidecars) = context.manifest_sidecars {
                    lock_manifest_sidecars(sidecars).record_provider_component(
                        expected_entry.entry_hash,
                        &expected_entry.provider_group_hashes,
                    )?;
                }
            }
            events.extend(dictionary_copy_sinks.finish_silent()?);
            Ok(ProviderDefinitionOutput {
                worker_id,
                events,
                elapsed_micros: started_at.elapsed().as_micros(),
            })
        })
        .collect()
}

fn spawn_provider_ref_workers(
    provider_ref_worker_count: usize,
    provider_ref_queue_size: usize,
    config: ProviderRefWorkerConfig,
) -> (ProviderRefWorkerSender, ProviderRefWorkerHandles) {
    let (provider_tx, provider_rx) = bounded::<RawRateChunk>(provider_ref_queue_size);
    let mut provider_handles = Vec::with_capacity(provider_ref_worker_count);
    for worker_id in 0..provider_ref_worker_count {
        let worker_rx = provider_rx.clone();
        let worker_config = config.clone();
        provider_handles.push((
            worker_id,
            thread::spawn(move || {
                let result = panic::catch_unwind(AssertUnwindSafe(|| {
                    provider_ref_worker_loop(worker_id, worker_rx, worker_config)
                }));
                match result {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(err)) => {
                        log_worker_failure(worker_id, "provider_ref_error", &err.to_string());
                        Err(err)
                    }
                    Err(payload) => {
                        let message = panic_payload_message(payload.as_ref());
                        log_worker_failure(worker_id, "provider_ref_panic", &message);
                        Err(io::Error::other(format!(
                            "provider-reference worker {worker_id} panicked: {message}"
                        )))
                    }
                }
            }),
        ));
    }
    drop(provider_rx);
    (provider_tx, provider_handles)
}

struct SharedCompactState<'a, W: Write> {
    writer: &'a mut W,
    compact_copy_writer: &'a mut Option<CompactCopySink>,
    manifest_serving_copy_writer: &'a mut Option<V3ServingRunSink>,
    dictionary_copy_sinks: &'a mut DictionaryCopySinks,
    manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    record_price_forward_sidecar: bool,
    suppress_legacy_row_output: bool,
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    dedupe: &'a SharedDedupe,
    worker_dedupe_cache: &'a mut WorkerDedupeCache,
    provider_set_scope_cache: &'a mut ProviderSetScopeCache,
    manifest_global_id_cache: &'a mut ManifestGlobalIdCache,
    context: &'a CompactContext,
}

struct WorkerDedupeCache {
    max_entries: usize,
    price_atoms: HashSet<GlobalId128>,
    price_sets: HashSet<GlobalId128>,
    provider_sets: HashSet<GlobalId128>,
    price_atom_hits: u64,
    price_set_hits: u64,
    provider_set_hits: u64,
    price_atom_resets: u64,
    price_set_resets: u64,
    provider_set_resets: u64,
}

impl WorkerDedupeCache {
    fn new(max_entries: usize) -> Self {
        let initial_capacity = max_entries.min(4_096);
        Self {
            max_entries,
            price_atoms: HashSet::with_capacity(initial_capacity),
            price_sets: HashSet::with_capacity(initial_capacity),
            provider_sets: HashSet::with_capacity(initial_capacity),
            price_atom_hits: 0,
            price_set_hits: 0,
            provider_set_hits: 0,
            price_atom_resets: 0,
            price_set_resets: 0,
            provider_set_resets: 0,
        }
    }

    fn from_env() -> Self {
        Self::new(DEFAULT_LOCAL_DEDUPE_ENTRIES)
    }

    fn insert_price_set(&mut self, dedupe: &SharedDedupe, key: GlobalId128) -> bool {
        if self.max_entries == 0 {
            return dedupe.insert_price_set(key);
        }
        if !self.price_sets.insert(key) {
            self.price_set_hits = self.price_set_hits.saturating_add(1);
            return false;
        }
        if self.price_sets.len() > self.max_entries {
            self.price_sets.clear();
            self.price_sets.insert(key);
            self.price_set_resets = self.price_set_resets.saturating_add(1);
        }
        dedupe.insert_price_set(key)
    }

    fn insert_price_atom(&mut self, dedupe: &SharedDedupe, key: GlobalId128) -> bool {
        if self.max_entries == 0 {
            return dedupe.insert_price_atom(key);
        }
        if !self.price_atoms.insert(key) {
            self.price_atom_hits = self.price_atom_hits.saturating_add(1);
            return false;
        }
        if self.price_atoms.len() > self.max_entries {
            self.price_atoms.clear();
            self.price_atoms.insert(key);
            self.price_atom_resets = self.price_atom_resets.saturating_add(1);
        }
        dedupe.insert_price_atom(key)
    }

    fn insert_provider_set(&mut self, dedupe: &SharedDedupe, key: GlobalId128) -> bool {
        if self.max_entries == 0 {
            return dedupe.insert_provider_set(key);
        }
        if !self.provider_sets.insert(key) {
            self.provider_set_hits = self.provider_set_hits.saturating_add(1);
            return false;
        }
        if self.provider_sets.len() > self.max_entries {
            self.provider_sets.clear();
            self.provider_sets.insert(key);
            self.provider_set_resets = self.provider_set_resets.saturating_add(1);
        }
        dedupe.insert_provider_set(key)
    }

    fn flush_duplicate_counts(&self, dedupe: &SharedDedupe) {
        dedupe.record_local_price_atom_duplicates(self.price_atom_hits);
        dedupe.record_local_price_set_duplicates(self.price_set_hits);
        dedupe.record_local_provider_set_duplicates(self.provider_set_hits);
    }
}

fn provider_entry_view_for_worker_rate<'a>(
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    rate: &RateLite,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
) -> io::Result<Option<ProviderEntryView<'a>>> {
    if rate.provider_groups.is_empty() {
        return provider_entry_view_from_ref_keys(provider_map, &rate.provider_refs);
    }

    let provider_ref = json!({"provider_groups": rate.provider_groups});
    dictionary_copy_sinks.write_provider_group_members_shared(&provider_ref, dedupe, false)?;
    let inline_entry = build_provider_entry_audited(&provider_ref, false)
        .map(|(entry, _normalization_count)| entry)?;
    dedupe.record_quarantined_provider_identifiers(&inline_entry.quarantined_npi)?;
    dedupe.record_quarantined_provider_identifier_texts(&inline_entry.quarantined_npi_text)?;
    if rate.provider_refs.is_empty() {
        return Ok(Some(ProviderEntryView::Owned(inline_entry)));
    }
    let Some(referenced_entry) = provider_set_from_ref_keys(provider_map, &rate.provider_refs)?
    else {
        return Ok(None);
    };
    Ok(Some(ProviderEntryView::Owned(combine_provider_entries(
        referenced_entry,
        inline_entry,
    ))))
}

fn resolve_v4_inline_provider_transform_with_key(
    cache_key_kind: V4InlineProviderTransformCacheKeyKind,
    cache_key: &[u8],
    parsed_provider_groups: Option<&[Value]>,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    cache: &V4InlineProviderTransformSharedCache,
) -> io::Result<Arc<V4InlineProviderTransform>> {
    let digest = v4_inline_provider_transform_digest(cache_key_kind, cache_key);
    let (transform, cache_hit) =
        cache.resolve_or_insert(digest, cache_key_kind, cache_key, || {
            let provider_groups = match parsed_provider_groups {
                Some(provider_groups) => provider_groups.to_vec(),
                None => serde_json::from_slice::<Vec<Value>>(cache_key).map_err(to_io_error)?,
            };
            let provider_ref = json!({"provider_groups": &provider_groups});
            dictionary_copy_sinks.write_provider_group_members_shared(
                &provider_ref,
                dedupe,
                true,
            )?;
            let (entry, empty_npi_tin_only_normalization_count) =
                build_provider_entry_audited(&provider_ref, true)?;
            let provider_group_attempts = provider_groups.len() as u64;
            Ok((
                provider_groups,
                entry,
                empty_npi_tin_only_normalization_count,
                provider_group_attempts,
            ))
        })?;
    if cache_hit {
        dedupe.record_cached_provider_group_attempts(transform.provider_group_attempts);
    }
    dedupe
        .record_empty_npi_tin_only_normalizations(transform.empty_npi_tin_only_normalization_count);
    dedupe.record_quarantined_provider_identifiers(&transform.entry.quarantined_npi)?;
    dedupe.record_quarantined_provider_identifier_texts(&transform.entry.quarantined_npi_text)?;
    Ok(transform)
}

fn resolve_v4_inline_provider_transform(
    rate: &RateLite,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    cache: &V4InlineProviderTransformSharedCache,
) -> io::Result<Arc<V4InlineProviderTransform>> {
    if let Some(raw_provider_groups) = rate.provider_groups_raw.as_deref() {
        return resolve_v4_inline_provider_transform_with_key(
            V4InlineProviderTransformCacheKeyKind::ExactRawJson,
            raw_provider_groups.get().as_bytes(),
            None,
            dictionary_copy_sinks,
            dedupe,
            cache,
        );
    }
    let canonical_provider_groups =
        serde_json::to_vec(&rate.provider_groups).map_err(to_io_error)?;
    resolve_v4_inline_provider_transform_with_key(
        V4InlineProviderTransformCacheKeyKind::ParsedCanonicalJson,
        &canonical_provider_groups,
        Some(&rate.provider_groups),
        dictionary_copy_sinks,
        dedupe,
        cache,
    )
}

enum ResolvedWorkerProvider<'a> {
    Legacy {
        entry: ProviderEntryView<'a>,
        component_hashes: [i64; 1],
    },
    V4Factor {
        entry: Arc<V4ProviderSetFactorCacheEntry>,
        inline_transform: Option<Arc<V4InlineProviderTransform>>,
    },
}

impl ResolvedWorkerProvider<'_> {
    fn component_hashes(&self) -> &[i64] {
        match self {
            Self::Legacy {
                component_hashes, ..
            } => component_hashes,
            Self::V4Factor { entry, .. } => &entry.component_hashes,
        }
    }

    fn provider_group_hashes(&self) -> &[i64] {
        match self {
            Self::Legacy { entry, .. } => entry.provider_group_hashes(),
            Self::V4Factor { .. } => &[],
        }
    }

    fn provider_npis(&self) -> &[i64] {
        match self {
            Self::Legacy { entry, .. } => entry.npi(),
            Self::V4Factor { .. } => &[],
        }
    }

    fn provider_count(&self) -> i64 {
        match self {
            Self::Legacy { entry, .. } => entry.provider_count(),
            Self::V4Factor { entry, .. } => entry.provider_count,
        }
    }

    fn is_v4_factor(&self) -> bool {
        matches!(self, Self::V4Factor { .. })
    }

    fn inline_component(&self) -> Option<(i64, &[i64])> {
        match self {
            Self::V4Factor {
                inline_transform: Some(transform),
                ..
            } => Some((
                transform.entry.entry_hash,
                &transform.entry.provider_group_hashes,
            )),
            _ => None,
        }
    }

    fn legacy_entry(&self) -> Option<&ProviderEntryView<'_>> {
        match self {
            Self::Legacy { entry, .. } => Some(entry),
            Self::V4Factor { .. } => None,
        }
    }

    fn factor_entry(&self) -> Option<&V4ProviderSetFactorCacheEntry> {
        match self {
            Self::V4Factor { entry, .. } => Some(entry),
            Self::Legacy { .. } => None,
        }
    }

    fn factor_inline_npis(&self) -> &[i64] {
        match self {
            Self::V4Factor {
                inline_transform: Some(transform),
                ..
            } => &transform.entry.npi,
            _ => &[],
        }
    }

    fn inline_provider_groups(&self) -> &[Value] {
        match self {
            Self::V4Factor {
                inline_transform: Some(transform),
                ..
            } => &transform.provider_groups,
            _ => &[],
        }
    }

    fn emitted_npis(&self) -> EmittedProviderNpis<'_> {
        match self {
            Self::Legacy { entry, .. } => EmittedProviderNpis::Exact(entry.npi()),
            Self::V4Factor { entry, .. } => EmittedProviderNpis::Factor {
                provider_count: u64::try_from(entry.provider_count).unwrap_or(u64::MAX),
                inline_npis: self.factor_inline_npis(),
            },
        }
    }
}

fn resolve_worker_provider<'a>(
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    rate: &RateLite,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    provider_set_scope_cache: &mut ProviderSetScopeCache,
    context: &CompactContext,
) -> io::Result<Option<ResolvedWorkerProvider<'a>>> {
    if !provider_set_scope_cache.v4_factor_mode() {
        let Some(entry) =
            provider_entry_view_for_worker_rate(provider_map, rate, dictionary_copy_sinks, dedupe)?
        else {
            return Ok(None);
        };
        let component_hashes = [entry.entry_hash()];
        return Ok(Some(ResolvedWorkerProvider::Legacy {
            entry,
            component_hashes,
        }));
    }

    let inline_entry = if !rate.has_inline_provider_groups() {
        None
    } else {
        Some(resolve_v4_inline_provider_transform(
            rate,
            dictionary_copy_sinks,
            dedupe,
            &provider_set_scope_cache.v4_factors.shared.inline_transforms,
        )?)
    };
    let Some(entry) = provider_set_scope_cache.v4_factors.resolve(
        provider_map,
        &rate.provider_refs,
        inline_entry.as_ref().map(|entry| &entry.entry),
        rate,
        context,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(ResolvedWorkerProvider::V4Factor {
        entry,
        inline_transform: inline_entry,
    }))
}

fn record_skipped_inline_provider_quarantine(
    rate: &RateLite,
    dedupe: &SharedDedupe,
    allow_empty_npi_tin_only: bool,
) -> io::Result<()> {
    let parsed_provider_groups;
    let provider_groups = if let Some(raw_provider_groups) = rate.provider_groups_raw.as_deref() {
        parsed_provider_groups =
            serde_json::from_str::<Vec<Value>>(raw_provider_groups.get()).map_err(to_io_error)?;
        parsed_provider_groups.as_slice()
    } else {
        rate.provider_groups.as_slice()
    };
    if provider_groups.is_empty() {
        return Ok(());
    }
    for provider_group in provider_groups {
        let partition = if allow_empty_npi_tin_only {
            strict_npi_partition_allow_empty_tin_only(provider_group.get("npi"))?
        } else {
            strict_npi_partition(provider_group.get("npi"))?
        };
        dedupe.record_quarantined_provider_identifiers(&partition.quarantined)?;
        dedupe.record_quarantined_provider_identifier_texts(&partition.quarantined_text)?;
    }
    Ok(())
}

fn process_compact_rate_lites_worker<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
) -> io::Result<()> {
    process_compact_rate_lites_worker_inner(state, rates, procedure_value, false, None)
}

fn process_compact_rate_lites_worker_with_source<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
    source_inputs: &[SourceRateWitnessInput<'_>],
) -> io::Result<()> {
    process_compact_rate_lites_worker_inner(
        state,
        rates,
        procedure_value,
        false,
        Some(source_inputs),
    )
}

#[cfg(test)]
fn process_compact_rate_lites_worker_with_grouping<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
    group_negotiated_rate_chunks: bool,
) -> io::Result<()> {
    process_compact_rate_lites_worker_inner(
        state,
        rates,
        procedure_value,
        group_negotiated_rate_chunks,
        None,
    )
}

fn validate_unreferenced_provider_group_conflicts(
    rates: &[RateLite],
    provider_group_conflicts: &HashSet<ProviderRefKey>,
) -> io::Result<()> {
    if let Some(referenced_conflict) = rates.iter().find_map(|rate| {
        rate.provider_refs
            .iter()
            .find(|key| provider_group_conflicts.contains(*key))
    }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("referenced conflicting provider_group_id definition: {referenced_conflict}"),
        ));
    }
    Ok(())
}

fn process_compact_rate_lites_worker_inner<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
    group_negotiated_rate_chunks: bool,
    source_inputs: Option<&[SourceRateWitnessInput<'_>]>,
) -> io::Result<()> {
    if group_negotiated_rate_chunks {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 negotiated-rate grouping would lose exact source multiplicity",
        ));
    }
    if source_inputs.is_some_and(|inputs| inputs.len() != rates.len()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source witness evidence is not aligned with parsed rates",
        ));
    }
    if source_inputs.is_some() && state.manifest_serving_copy_writer.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source witness evidence requires the strict V3 serving writer",
        ));
    }
    let source_procedure = source_inputs
        .map(|_| {
            procedure_value.as_object().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "source witness procedure must be a JSON object",
                )
            })
        })
        .transpose()?;
    let source_procedure_json = source_inputs
        .map(|_| serde_json::to_vec(procedure_value).map_err(to_io_error))
        .transpose()?;
    let writer = &mut state.writer;
    let compact_copy_writer = &mut state.compact_copy_writer;
    let manifest_serving_copy_writer = &mut state.manifest_serving_copy_writer;
    let dictionary_copy_sinks = &mut state.dictionary_copy_sinks;
    let manifest_sidecars = state.manifest_sidecars.as_ref();
    let provider_map = state.provider_map;
    let dedupe = state.dedupe;
    let provider_set_scope_cache = &mut state.provider_set_scope_cache;
    let manifest_global_id_cache = &mut state.manifest_global_id_cache;
    let context = state.context;
    if rates.is_empty() {
        return Ok(());
    }
    let procedure = procedure_value.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "procedure must be a JSON object",
        )
    })?;
    let mut source_witness_population = SourceWitnessPopulationDelta::default();
    if !procedure_has_queryable_code(procedure) {
        for rate in rates {
            record_skipped_inline_provider_quarantine(
                rate,
                dedupe,
                provider_set_scope_cache.v4_factor_mode(),
            )?;
        }
        if let Some(source_inputs) = source_inputs {
            for _source_input in source_inputs {
                mark_source_rate_unqueryable(&mut source_witness_population)?;
            }
        }
        source_witness_population.flush(&context.source_witness)?;
        return Ok(());
    }
    let reported_code_system = normalize_code_system(procedure_value.get("billing_code_type"));
    let reported_code = normalize_catalog_code(
        procedure_value.get("billing_code"),
        reported_code_system.as_deref(),
    );
    let billing_code = reported_code.clone().unwrap_or_default();
    let billing_code_type = reported_code_system.clone().unwrap_or_default();
    let negotiation_arrangement = normalize_code(procedure_value.get("negotiation_arrangement"));
    let billing_code_type_version =
        strict_optional_source_metadata_text(procedure_value, "billing_code_type_version")?;
    let procedure_name = strict_optional_source_metadata_text(procedure_value, "name")?;
    let procedure_description =
        strict_optional_source_metadata_text(procedure_value, "description")?;
    let v3_serving_code_fields = V3ServingCodeFields {
        reported_code_system: reported_code_system.as_deref(),
        reported_code: reported_code.as_deref(),
        negotiation_arrangement: negotiation_arrangement.as_deref(),
        billing_code_type_version: billing_code_type_version.as_deref(),
        procedure_name: procedure_name.as_deref(),
        procedure_description: procedure_description.as_deref(),
    };
    let mut prepared_v3_serving_code = None;
    let procedure_payload = procedure_identity_payload(procedure_value);
    let procedure_hash = semantic_hash("procedure", procedure_payload.clone());
    if dedupe.insert_procedure(&procedure_hash)
        && !dictionary_copy_sinks.write_procedure(
            &procedure_hash,
            procedure_value,
            &procedure_payload,
        )?
        && !state.suppress_legacy_row_output
    {
        emit_json_record(
            writer,
            "procedure",
            &json!({
                "procedure_hash": procedure_hash,
                "hash_prefix": &procedure_hash[..procedure_hash.len().min(16)],
                "billing_code_type": procedure_value.get("billing_code_type").cloned().unwrap_or(Value::Null),
                "billing_code_type_version": procedure_value.get("billing_code_type_version").cloned().unwrap_or(Value::Null),
                "billing_code": procedure_value.get("billing_code").cloned().unwrap_or(Value::Null),
                "name": procedure_value.get("name").cloned().unwrap_or(Value::Null),
                "description": procedure_value.get("description").cloned().unwrap_or(Value::Null),
                "canonical_payload": procedure_payload.clone(),
            }),
        )?;
    }

    if !group_negotiated_rate_chunks {
        let mut code_count_rows = 0usize;
        for (rate_index, rate) in rates.iter().enumerate() {
            if let Some(semantic_progress) = provider_set_scope_cache
                .v4_factors
                .shared
                .semantic_progress
                .as_ref()
            {
                semantic_progress.record_negotiated_rate_transform_started();
            }
            let source_input = source_inputs.map(|inputs| inputs[rate_index]);
            if let Some(unresolved_reference) = rate
                .provider_refs
                .iter()
                .find(|provider_reference| !provider_map.contains_key(*provider_reference))
            {
                if source_input.is_some() {
                    record_skipped_inline_provider_quarantine(
                        rate,
                        dedupe,
                        provider_set_scope_cache.v4_factor_mode(),
                    )?;
                    mark_source_rate_unqueryable(&mut source_witness_population)?;
                    continue;
                }
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unresolved provider reference: {unresolved_reference}"),
                ));
            }
            let Some(provider_resolution) = resolve_worker_provider(
                provider_map,
                rate,
                dictionary_copy_sinks,
                dedupe,
                provider_set_scope_cache,
                context,
            )?
            else {
                if source_input.is_some() {
                    mark_source_rate_unqueryable(&mut source_witness_population)?;
                }
                continue;
            };
            let Some(price_set) = rate_price_set(rate) else {
                if source_input.is_some() {
                    mark_source_rate_unqueryable(&mut source_witness_population)?;
                }
                continue;
            };
            let sorted_provider_entry_hashes = provider_resolution.component_hashes();
            let sorted_provider_hashes = provider_resolution.provider_group_hashes();
            let sorted_provider_npis = provider_resolution.provider_npis();
            let provider_count = provider_resolution.provider_count();
            let provider_set_scope = if let Some(entry) = provider_resolution.factor_entry() {
                CachedProviderSetScope {
                    provider_set_hash: &entry.provider_set_hash,
                    provider_set_global_id: entry.provider_set_global_id,
                    network_names: &entry.network_names,
                }
            } else {
                provider_set_scope_cache.resolve(
                    provider_resolution
                        .legacy_entry()
                        .expect("legacy provider resolution has an entry"),
                    rate,
                    context,
                )
            };
            let provider_set_hash = provider_set_scope.provider_set_hash;
            let provider_set_global_id = provider_set_scope.provider_set_global_id;
            let network_names = provider_set_scope.network_names;
            let legacy_price_set_id =
                (!state.suppress_legacy_row_output).then(|| price_set.global_id.to_hex());
            let legacy_identity = legacy_serving_identity(
                state.suppress_legacy_row_output,
                context,
                &procedure_hash,
                provider_set_hash,
                legacy_price_set_id.as_deref().unwrap_or_default(),
                &billing_code,
            );
            if state
                .worker_dedupe_cache
                .insert_price_set(dedupe, price_set.global_id)
            {
                if state.record_price_forward_sidecar {
                    let sidecars = manifest_sidecars.ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "price-forward sidecar output requires a manifest sidecar collector",
                        )
                    })?;
                    lock_manifest_sidecars(sidecars).record_price_set(price_set.as_ref())?;
                }
                dictionary_copy_sinks.write_price_atoms_shared(
                    &price_set.atoms,
                    dedupe,
                    state.worker_dedupe_cache,
                )?;
                dictionary_copy_sinks.write_manifest_price_set_atoms(price_set.as_ref())?;
                dictionary_copy_sinks.write_manifest_price_set_summary(price_set.as_ref())?;
                dictionary_copy_sinks.write_price_set_entries_shared(
                    price_set.global_id,
                    &price_set.atom_ids,
                    dedupe,
                )?;
            }
            if state
                .worker_dedupe_cache
                .insert_provider_set(dedupe, provider_set_global_id)
            {
                let provider_set_global_id_128 = provider_set_global_id.to_hex();
                dictionary_copy_sinks.write_manifest_provider_set_dictionary(
                    &provider_set_global_id_128,
                    provider_count,
                    network_names,
                )?;
                if let Some(sidecars) = manifest_sidecars {
                    let mut sidecars = lock_manifest_sidecars(sidecars);
                    if provider_resolution.is_v4_factor() {
                        if let Some((component_hash, component_groups)) =
                            provider_resolution.inline_component()
                        {
                            sidecars.record_provider_component(component_hash, component_groups)?;
                        }
                        sidecars.record_provider_set(
                            provider_set_global_id,
                            &[],
                            sorted_provider_entry_hashes,
                            &[],
                        )?;
                    } else {
                        if rate.provider_refs.len() != 1 || !rate.provider_groups.is_empty() {
                            sidecars.record_provider_component(
                                sorted_provider_entry_hashes[0],
                                sorted_provider_hashes,
                            )?;
                        }
                        sidecars.record_provider_set(
                            provider_set_global_id,
                            sorted_provider_hashes,
                            sorted_provider_entry_hashes,
                            sorted_provider_npis,
                        )?;
                    }
                }
                if !provider_resolution.is_v4_factor() {
                    if !dictionary_copy_sinks.write_provider_set(
                        provider_set_hash,
                        provider_count,
                        sorted_provider_hashes,
                    )? && !state.suppress_legacy_row_output
                    {
                        emit_json_record(
                            writer,
                            "provider_set",
                            &json!({
                                "provider_set_hash": provider_set_hash,
                                "hash_prefix": &provider_set_hash[..provider_set_hash.len().min(16)],
                                "provider_count": provider_count,
                                "npi": Value::Null,
                                "tin_type": "set",
                                "tin_value": Value::Null,
                                "canonical_payload": {
                                    "provider_group_hashes": sorted_provider_hashes,
                                    "provider_group_count": sorted_provider_hashes.len(),
                                    "provider_count": provider_count,
                                    "provider_count_mode": "exact_npi_union",
                                    "npi_inline": false,
                                    "tin_type": "set",
                                    "tin_value": Value::Null,
                                },
                            }),
                        )?;
                    }
                    dictionary_copy_sinks.write_provider_set_entries_shared(
                        provider_set_hash,
                        sorted_provider_entry_hashes,
                        dedupe,
                    )?;
                    dictionary_copy_sinks.write_provider_set_components_shared(
                        provider_set_hash,
                        sorted_provider_hashes,
                        dedupe,
                    )?;
                    dictionary_copy_sinks.write_provider_entry_components_shared(
                        sorted_provider_entry_hashes[0],
                        sorted_provider_hashes,
                        dedupe,
                    )?;
                }
            }
            let unique_for_legacy = match legacy_identity {
                Some(legacy_identity) => {
                    let price_set_hash = legacy_price_set_id.as_deref().ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "legacy serving identity is missing its price-set key",
                        )
                    })?;
                    let unique = dedupe
                        .insert_serving_rate(&legacy_identity.serving_rate_id)
                        .ok_or_else(|| {
                            io::Error::other(
                                "legacy serving-rate output requires serving-rate dedupe",
                            )
                        })?;
                    if unique {
                        if let Some(copy_writer) = compact_copy_writer.as_mut() {
                            copy_writer.write_row(&CompactCopyRow {
                                serving_rate_id: &legacy_identity.serving_rate_id,
                                snapshot_id: &context.snapshot_id,
                                plan_id: &context.plan_id,
                                procedure_hash: &procedure_hash,
                                procedure_code: None,
                                reported_code_system: reported_code_system.as_deref(),
                                reported_code: reported_code.as_deref(),
                                provider_set_hash,
                                provider_count,
                                price_set_hash,
                                source_trace_set_hash: &context.source_trace_set_hash,
                                network_names,
                            })?;
                        } else {
                            emit_json_record(
                                writer,
                                "serving_rate_compact",
                                &json!({
                                    "serving_rate_id": legacy_identity.serving_rate_id,
                                    "snapshot_id": context.snapshot_id.clone(),
                                    "plan_id": context.plan_id.clone(),
                                    "plan_month_id": context.plan_month_id.clone(),
                                    "procedure_hash": procedure_hash,
                                    "procedure_code": Value::Null,
                                    "reported_code_system": reported_code_system.clone(),
                                    "reported_code": reported_code.clone(),
                                    "billing_code": billing_code,
                                    "billing_code_type": billing_code_type,
                                    "rate_pack_hash": legacy_identity.rate_pack_hash,
                                    "provider_set_hash": provider_set_hash,
                                    "provider_count": provider_count,
                                    "price_set_hash": price_set_hash,
                                    "source_trace_set_hash": context.source_trace_set_hash.clone(),
                                    "network_names": network_names,
                                    "confidence_code": context.confidence_code.clone(),
                                }),
                            )?;
                        }
                    }
                    unique
                }
                None => false,
            };
            if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
                code_count_rows += 1;
                let code = prepare_v3_serving_code_once(
                    copy_writer,
                    &mut prepared_v3_serving_code,
                    v3_serving_code_fields,
                )?;
                write_v3_serving_output(
                    copy_writer,
                    V3ServingOutputRecord {
                        code,
                        provider_set_id: provider_set_global_id,
                        provider_count,
                        price_set_id: price_set.global_id,
                    },
                )?;
                if let Some(source_input) = source_input {
                    capture_emitted_source_rate_occurrences(EmittedSourceRateWitnessInput {
                        procedure: source_procedure.expect("source procedure validated above"),
                        rate,
                        inline_provider_groups: if provider_resolution.is_v4_factor() {
                            provider_resolution.inline_provider_groups()
                        } else {
                            &rate.provider_groups
                        },
                        emitted_provider_npis: provider_resolution.emitted_npis(),
                        emitted_price_count: price_set.atoms.len(),
                        provider_map,
                        context,
                        coordinate: source_input.coordinate,
                        procedure_json: source_procedure_json
                            .as_deref()
                            .expect("source procedure JSON created above"),
                        raw_rate: source_input.raw_rate,
                        population_delta: &mut source_witness_population,
                    })?;
                }
            } else if unique_for_legacy {
                code_count_rows += 1;
            }
        }
        dictionary_copy_sinks.write_manifest_code_count(
            &context.plan_id,
            reported_code_system.as_deref(),
            reported_code.as_deref(),
            code_count_rows,
        )?;
        source_witness_population.flush(&context.source_witness)?;
        return Ok(());
    }

    let mut by_price_set: BTreeMap<GlobalId128, GroupedPriceSet> = BTreeMap::new();
    for rate in rates {
        let Some(provider_entry) =
            provider_entry_view_for_worker_rate(provider_map, rate, dictionary_copy_sinks, dedupe)?
        else {
            continue;
        };
        let Some(price_set) = rate_price_set(rate) else {
            continue;
        };
        let provider_entry_hash = provider_entry.entry_hash();
        let group = by_price_set
            .entry(price_set.global_id)
            .or_insert_with(|| GroupedPriceSet {
                price_set: price_set.into_owned(),
                provider_entry_hashes: HashSet::new(),
                provider_group_hashes: HashSet::new(),
                provider_npis: HashSet::new(),
                provider_count: 0,
                network_names: HashSet::new(),
                provider_entry_components: BTreeMap::new(),
            });
        group.network_names.extend(rate_network_names(
            rate,
            provider_entry.network_names(),
            context,
        ));
        group
            .provider_group_hashes
            .extend(provider_entry.provider_group_hashes().iter().copied());
        group
            .provider_npis
            .extend(provider_entry.npi().iter().copied().filter(|npi| *npi > 0));
        if group.provider_entry_hashes.insert(provider_entry_hash) {
            group.provider_count += provider_entry.provider_count();
            group.provider_entry_components.insert(
                provider_entry_hash,
                provider_entry.provider_group_hashes().to_vec(),
            );
        }
    }
    let grouped: Vec<GroupedPriceSet> = by_price_set.into_values().collect();

    let mut code_count_rows = 0usize;
    for group in grouped {
        let mut sorted_provider_entry_hashes: Vec<i64> =
            group.provider_entry_hashes.into_iter().collect();
        sorted_provider_entry_hashes.sort_unstable();
        let mut sorted_provider_hashes: Vec<i64> =
            group.provider_group_hashes.into_iter().collect();
        sorted_provider_hashes.sort_unstable();
        let mut sorted_provider_npis: Vec<i64> = group.provider_npis.into_iter().collect();
        sorted_provider_npis.sort_unstable();
        let mut network_names: Vec<String> = group.network_names.into_iter().collect();
        network_names.sort_unstable();
        let provider_set_hash = provider_set_scope_hash(&sorted_provider_hashes, &network_names);
        let provider_count = if sorted_provider_npis.is_empty() {
            group.provider_count
        } else {
            i64::try_from(sorted_provider_npis.len()).unwrap_or(i64::MAX)
        };
        let provider_set_global_id = manifest_global_id_cache.provider_set_id(
            &provider_set_hash,
            &sorted_provider_hashes,
            &network_names,
        );
        let legacy_price_set_id =
            (!state.suppress_legacy_row_output).then(|| group.price_set.global_id.to_hex());
        let legacy_identity = legacy_serving_identity(
            state.suppress_legacy_row_output,
            context,
            &procedure_hash,
            &provider_set_hash,
            legacy_price_set_id.as_deref().unwrap_or_default(),
            &billing_code,
        );
        if state
            .worker_dedupe_cache
            .insert_price_set(dedupe, group.price_set.global_id)
        {
            if state.record_price_forward_sidecar {
                let sidecars = manifest_sidecars.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "price-forward sidecar output requires a manifest sidecar collector",
                    )
                })?;
                lock_manifest_sidecars(sidecars).record_price_set(&group.price_set)?;
            }
            dictionary_copy_sinks.write_price_atoms_shared(
                &group.price_set.atoms,
                dedupe,
                state.worker_dedupe_cache,
            )?;
            dictionary_copy_sinks.write_manifest_price_set_atoms(&group.price_set)?;
            dictionary_copy_sinks.write_manifest_price_set_summary(&group.price_set)?;
            dictionary_copy_sinks.write_price_set_entries_shared(
                group.price_set.global_id,
                &group.price_set.atom_ids,
                dedupe,
            )?;
        }
        if state
            .worker_dedupe_cache
            .insert_provider_set(dedupe, provider_set_global_id)
        {
            let provider_set_global_id_128 = provider_set_global_id.to_hex();
            dictionary_copy_sinks.write_manifest_provider_set_dictionary(
                &provider_set_global_id_128,
                provider_count,
                &network_names,
            )?;
            if let Some(sidecars) = manifest_sidecars {
                let mut sidecars = lock_manifest_sidecars(sidecars);
                for (component_hash, component_groups) in &group.provider_entry_components {
                    sidecars.record_provider_component(*component_hash, component_groups)?;
                }
                sidecars.record_provider_set(
                    provider_set_global_id,
                    &sorted_provider_hashes,
                    &sorted_provider_entry_hashes,
                    &sorted_provider_npis,
                )?;
            }
            if !dictionary_copy_sinks.write_provider_set(
                &provider_set_hash,
                provider_count,
                &sorted_provider_hashes,
            )? && !state.suppress_legacy_row_output
            {
                emit_json_record(
                    writer,
                    "provider_set",
                    &json!({
                        "provider_set_hash": provider_set_hash,
                        "hash_prefix": &provider_set_hash[..provider_set_hash.len().min(16)],
                        "provider_count": provider_count,
                        "npi": Value::Null,
                        "tin_type": "set",
                        "tin_value": Value::Null,
                        "canonical_payload": {
                            "provider_group_hashes": sorted_provider_hashes,
                            "provider_group_count": sorted_provider_hashes.len(),
                            "provider_count": provider_count,
                            "provider_count_mode": "exact_npi_union",
                            "npi_inline": false,
                            "tin_type": "set",
                            "tin_value": Value::Null,
                        },
                    }),
                )?;
            }
            dictionary_copy_sinks.write_provider_set_entries_shared(
                &provider_set_hash,
                &sorted_provider_entry_hashes,
                dedupe,
            )?;
            dictionary_copy_sinks.write_provider_set_components_shared(
                &provider_set_hash,
                &sorted_provider_hashes,
                dedupe,
            )?;
            for provider_entry_hash in &sorted_provider_entry_hashes {
                let components = group
                    .provider_entry_components
                    .get(provider_entry_hash)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                dictionary_copy_sinks.write_provider_entry_components_shared(
                    *provider_entry_hash,
                    components,
                    dedupe,
                )?;
            }
        }
        let unique_for_legacy = match legacy_identity {
            Some(legacy_identity) => {
                let price_set_hash = legacy_price_set_id.as_deref().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "legacy serving identity is missing its price-set key",
                    )
                })?;
                let unique = dedupe
                    .insert_serving_rate(&legacy_identity.serving_rate_id)
                    .ok_or_else(|| {
                        io::Error::other("legacy serving-rate output requires serving-rate dedupe")
                    })?;
                if unique {
                    if let Some(copy_writer) = compact_copy_writer.as_mut() {
                        copy_writer.write_row(&CompactCopyRow {
                            serving_rate_id: &legacy_identity.serving_rate_id,
                            snapshot_id: &context.snapshot_id,
                            plan_id: &context.plan_id,
                            procedure_hash: &procedure_hash,
                            procedure_code: None,
                            reported_code_system: reported_code_system.as_deref(),
                            reported_code: reported_code.as_deref(),
                            provider_set_hash: &provider_set_hash,
                            provider_count,
                            price_set_hash,
                            source_trace_set_hash: &context.source_trace_set_hash,
                            network_names: &network_names,
                        })?;
                    } else {
                        emit_json_record(
                            writer,
                            "serving_rate_compact",
                            &json!({
                                "serving_rate_id": legacy_identity.serving_rate_id,
                                "snapshot_id": context.snapshot_id.clone(),
                                "plan_id": context.plan_id.clone(),
                                "plan_month_id": context.plan_month_id.clone(),
                                "procedure_hash": procedure_hash,
                                "procedure_code": Value::Null,
                                "reported_code_system": reported_code_system.clone(),
                                "reported_code": reported_code.clone(),
                                "billing_code": billing_code,
                                "billing_code_type": billing_code_type,
                                "rate_pack_hash": legacy_identity.rate_pack_hash,
                                "provider_set_hash": provider_set_hash,
                                "provider_count": provider_count,
                                "price_set_hash": price_set_hash,
                                "source_trace_set_hash": context.source_trace_set_hash.clone(),
                                "network_names": network_names,
                                "confidence_code": context.confidence_code.clone(),
                            }),
                        )?;
                    }
                }
                unique
            }
            None => false,
        };
        if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
            code_count_rows += 1;
            let code = prepare_v3_serving_code_once(
                copy_writer,
                &mut prepared_v3_serving_code,
                v3_serving_code_fields,
            )?;
            write_v3_serving_output(
                copy_writer,
                V3ServingOutputRecord {
                    code,
                    provider_set_id: provider_set_global_id,
                    provider_count,
                    price_set_id: group.price_set.global_id,
                },
            )?;
        } else if unique_for_legacy {
            code_count_rows += 1;
        }
    }
    dictionary_copy_sinks.write_manifest_code_count(
        &context.plan_id,
        reported_code_system.as_deref(),
        reported_code.as_deref(),
        code_count_rows,
    )?;
    Ok(())
}

struct ParsedRateLite {
    rate: RateLite,
    exclusions: Vec<InvalidPriceExclusionObservation>,
    emptied_rate: bool,
}

fn read_rate_lite_struson<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    allow_empty_npi_tin_only: bool,
) -> io::Result<Option<RateLite>> {
    read_rate_lite_struson_with_exclusion(
        json_reader,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|parsed| Some(parsed.rate))
}

fn read_rate_lite_struson_with_exclusion<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    let mut provider_refs: Vec<ProviderRefKey> = Vec::new();
    let mut provider_groups: Vec<Value> = Vec::new();
    let mut network_names: Vec<String> = Vec::new();
    let mut price_atoms: Vec<PriceAtomLite> = Vec::new();
    let mut exclusions = Vec::new();
    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let field = match json_reader.next_name().map_err(to_io_error)? {
            "provider_groups" => 1,
            "provider_references" => 2,
            "negotiated_prices" => 3,
            "network_name" | "network_names" => 4,
            _ => 0,
        };
        match field {
            1 => {
                json_reader.begin_array().map_err(to_io_error)?;
                while json_reader.has_next().map_err(to_io_error)? {
                    let value: Value = json_reader.deserialize_next().map_err(to_io_error)?;
                    if allow_empty_npi_tin_only {
                        strict_npi_partition_allow_empty_tin_only(value.get("npi"))?;
                    } else {
                        strict_npi_list(value.get("npi"))?;
                    }
                    provider_groups.push(value);
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            2 => {
                json_reader.begin_array().map_err(to_io_error)?;
                while json_reader.has_next().map_err(to_io_error)? {
                    let value: Value = json_reader.deserialize_next().map_err(to_io_error)?;
                    let Value::Number(number) = value else {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "provider_references element must be a JSON integer",
                        ));
                    };
                    provider_refs.push(ProviderRefKey::from_number(
                        number,
                        "provider_references element",
                    )?);
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            3 => {
                json_reader.begin_array().map_err(to_io_error)?;
                let mut price_ordinal = 0usize;
                while json_reader.has_next().map_err(to_io_error)? {
                    if let Some(price) = read_price_lite_struson(json_reader)? {
                        match price_atom_from_owned_lite_with_exclusion(
                            price,
                            price_ordinal,
                            coordinate,
                            policy,
                        )? {
                            ParsedPriceAtom::Retained(atom) => price_atoms.push(atom),
                            ParsedPriceAtom::Excluded(observation) => exclusions.push(observation),
                        }
                        price_ordinal = price_ordinal.saturating_add(1);
                    }
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            4 => {
                network_names.extend(strict_string_or_array_from_reader(
                    json_reader,
                    "network_name",
                )?);
            }
            _ => {
                json_reader.skip_value().map_err(to_io_error)?;
            }
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    if provider_refs.is_empty() && provider_groups.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one provider reference or inline provider group",
        ));
    }
    if price_atoms.is_empty() && exclusions.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one negotiated price",
        ));
    }
    let emptied_rate = price_atoms.is_empty();
    Ok(ParsedRateLite {
        rate: RateLite {
            provider_refs,
            provider_groups,
            provider_groups_raw: None,
            network_names: canonical_text_list(network_names, false),
            prices: Vec::new(),
            prepared_price_set: price_set_from_atoms(price_atoms),
        },
        exclusions,
        emptied_rate,
    })
}

fn transfer_next_value_to_bytes_append<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    bytes: &mut Vec<u8>,
) -> io::Result<()> {
    {
        let mut json_writer = JsonStreamWriter::new(bytes);
        json_reader
            .transfer_to(&mut json_writer)
            .map_err(to_io_error)?;
        json_writer.finish_document().map_err(to_io_error)?;
    }
    Ok(())
}

fn parse_json_value_from_raw_bytes(raw: &[u8]) -> io::Result<Value> {
    serde_json::from_slice(raw).map_err(to_io_error)
}

fn trim_optional_wire_text(value: Option<String>) -> Option<String> {
    let value = value?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else if trimmed.len() == value.len() {
        Some(value)
    } else {
        Some(trimmed.to_owned())
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct InvalidPriceExclusionObservation {
    coordinate: SourceWitnessCoordinate,
    price_ordinal: u64,
    invalid_value_sha256: [u8; 32],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvalidPriceExclusionEntryWire {
    object_ordinal: u64,
    rate_ordinal: u64,
    price_ordinal: u64,
    invalid_value_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvalidPriceExclusionExpectationWire {
    contract: String,
    reason: String,
    raw_source_sha256: String,
    excluded_price_count: u64,
    emptied_rate_count: u64,
    entries: Vec<InvalidPriceExclusionEntryWire>,
    sha256: String,
}

#[derive(Clone)]
struct InvalidPriceExclusionPolicy {
    expected: Vec<InvalidPriceExclusionObservation>,
    emptied_rate_count: u64,
    sha256: String,
}

impl InvalidPriceExclusionPolicy {
    fn from_env(raw_source_sha256: &str) -> io::Result<Option<Self>> {
        let raw_policy = match env::var(INVALID_PRICE_EXCLUSION_ENV) {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => return Ok(None),
            Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
        };
        if raw_policy.len() > INVALID_PRICE_EXCLUSION_MAX_JSON_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid price exclusion expectation exceeds transport limit",
            ));
        }
        let wire: InvalidPriceExclusionExpectationWire =
            serde_json::from_str(&raw_policy).map_err(to_io_error)?;
        if wire.contract != "ptg2_invalid_price_exclusion_source_v1"
            || wire.reason != "invalid_iso_calendar_date"
            || wire.raw_source_sha256 != raw_source_sha256
            || wire.entries.is_empty()
            || wire.entries.len() > 1024
            || wire.excluded_price_count != wire.entries.len() as u64
            || wire.emptied_rate_count > wire.excluded_price_count
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid price exclusion expectation is incompatible",
            ));
        }
        decode_v4_finalizer_pack_sha256(&wire.raw_source_sha256, "raw source SHA-256")?;
        let mut expected = wire
            .entries
            .into_iter()
            .map(|entry| {
                Ok(InvalidPriceExclusionObservation {
                    coordinate: SourceWitnessCoordinate::new(
                        entry.object_ordinal,
                        entry.rate_ordinal,
                    ),
                    price_ordinal: entry.price_ordinal,
                    invalid_value_sha256: decode_v4_finalizer_pack_sha256(
                        &entry.invalid_value_sha256,
                        "invalid price value SHA-256",
                    )?,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let supplied_order = expected.clone();
        expected.sort_unstable();
        if expected != supplied_order
            || expected.windows(2).any(|entries| entries[0] == entries[1])
            || invalid_price_exclusion_source_sha256(&expected) != wire.sha256
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid price exclusion expectation digest or order does not match",
            ));
        }
        Ok(Some(Self {
            expected,
            emptied_rate_count: wire.emptied_rate_count,
            sha256: wire.sha256,
        }))
    }

    fn authorize(
        &self,
        coordinate: SourceWitnessCoordinate,
        price_ordinal: u64,
        invalid_value: &str,
    ) -> Option<InvalidPriceExclusionObservation> {
        let observation = InvalidPriceExclusionObservation {
            coordinate,
            price_ordinal,
            invalid_value_sha256: invalid_price_value_sha256(invalid_value),
        };
        self.expected
            .binary_search(&observation)
            .is_ok()
            .then_some(observation)
    }

    fn validate_observed(
        &self,
        mut observed: Vec<InvalidPriceExclusionObservation>,
        emptied_rate_count: u64,
    ) -> io::Result<Value> {
        observed.sort_unstable();
        if observed != self.expected || emptied_rate_count != self.emptied_rate_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "observed invalid price exclusions do not match the exact expectation",
            ));
        }
        Ok(json!({
            "contract": "ptg2_invalid_price_exclusion_source_v1",
            "reason": "invalid_iso_calendar_date",
            "excluded_price_count": observed.len(),
            "emptied_rate_count": emptied_rate_count,
            "sha256": self.sha256,
        }))
    }
}

fn invalid_price_value_sha256(value: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"PTG2_INVALID_PRICE_EXCLUSION_VALUE_V1\0");
    digest.update(value.as_bytes());
    digest.finalize().into()
}

fn invalid_price_exclusion_source_sha256(
    observations: &[InvalidPriceExclusionObservation],
) -> String {
    let mut digest = Sha256::new();
    digest.update(b"PTG2_INVALID_PRICE_EXCLUSION_SOURCE_V1\0");
    for observation in observations {
        digest.update(observation.coordinate.object_ordinal.to_be_bytes());
        digest.update(observation.coordinate.rate_ordinal.to_be_bytes());
        digest.update(observation.price_ordinal.to_be_bytes());
        digest.update(observation.invalid_value_sha256);
    }
    sha256_hex(&digest.finalize())
}

enum ParsedPriceAtom {
    Retained(PriceAtomLite),
    Excluded(InvalidPriceExclusionObservation),
}

fn price_atom_from_owned_lite_with_exclusion(
    mut price: PriceLite,
    source_ordinal: usize,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedPriceAtom> {
    let normalized_expiration = trim_optional_wire_text(price.expiration_date);
    match strict_optional_iso_calendar_date(normalized_expiration.clone()) {
        Ok(expiration_date) => {
            price.expiration_date = expiration_date;
            Ok(ParsedPriceAtom::Retained(
                price_atom_from_validated_owned_lite(price, source_ordinal),
            ))
        }
        Err(error) => {
            let Some(observation) = policy.and_then(|policy| {
                policy.authorize(
                    coordinate,
                    source_ordinal as u64,
                    normalized_expiration.as_deref().unwrap_or_default(),
                )
            }) else {
                return Err(error);
            };
            Ok(ParsedPriceAtom::Excluded(observation))
        }
    }
}

fn strict_optional_iso_calendar_date(value: Option<String>) -> io::Result<Option<String>> {
    let Some(value) = trim_optional_wire_text(value) else {
        return Ok(None);
    };
    let mut parts = value.split('-');
    let (Some(year), Some(month), Some(day), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid_expiration_date());
    };
    if year.len() != 4
        || month.len() != 2
        || day.len() != 2
        || !year.bytes().all(|byte| byte.is_ascii_digit())
        || !month.bytes().all(|byte| byte.is_ascii_digit())
        || !day.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(invalid_expiration_date());
    }
    let (Ok(year), Ok(month), Ok(day)) = (
        year.parse::<u32>(),
        month.parse::<u32>(),
        day.parse::<u32>(),
    ) else {
        return Err(invalid_expiration_date());
    };
    let leap_year =
        year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let maximum_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap_year => 29,
        2 => 28,
        _ => return Err(invalid_expiration_date()),
    };
    if year == 0 || day == 0 || day > maximum_day {
        return Err(invalid_expiration_date());
    }
    Ok(Some(value))
}

fn invalid_expiration_date() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "expiration_date must be an exact ISO calendar date",
    )
}

#[cfg(test)]
fn read_rate_lite_bytes_typed(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
) -> io::Result<Option<RateLite>> {
    read_rate_lite_bytes_typed_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|parsed| Some(parsed.rate))
}

fn read_rate_lite_bytes_typed_with_exclusion(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    if allow_empty_npi_tin_only {
        return read_rate_lite_bytes_typed_v4_with_exclusion(raw, coordinate, policy);
    }
    let wire: RateLiteWire = serde_json::from_slice(raw).map_err(to_io_error)?;
    let mut provider_refs = Vec::with_capacity(wire.provider_references.len());
    for provider_reference in wire.provider_references {
        provider_refs.push(ProviderRefKey::from_number(
            provider_reference,
            "provider_references element",
        )?);
    }
    for provider_group in &wire.provider_groups {
        strict_npi_list(provider_group.get("npi"))?;
    }
    if provider_refs.is_empty() && wire.provider_groups.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one provider reference or inline provider group",
        ));
    }
    if wire.negotiated_prices.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one negotiated price",
        ));
    }

    let mut network_names = Vec::new();
    wire.network_name.append_to(&mut network_names);
    wire.network_names.append_to(&mut network_names);
    let mut price_atoms = Vec::with_capacity(wire.negotiated_prices.len());
    let mut exclusions = Vec::new();
    for (price_ordinal, price) in wire.negotiated_prices.into_iter().enumerate() {
        let price = PriceLite {
            negotiated_type: trim_optional_wire_text(price.negotiated_type),
            negotiated_rate: strict_money_number(&Value::Number(price.negotiated_rate))?,
            expiration_date: trim_optional_wire_text(price.expiration_date),
            service_code: canonical_text_list(price.service_code, false),
            billing_class: trim_optional_wire_text(price.billing_class),
            setting: trim_optional_wire_text(price.setting),
            billing_code_modifier: canonical_modifier_list(price.billing_code_modifier),
            additional_information: trim_optional_wire_text(price.additional_information),
        };
        match price_atom_from_owned_lite_with_exclusion(price, price_ordinal, coordinate, policy)? {
            ParsedPriceAtom::Retained(atom) => price_atoms.push(atom),
            ParsedPriceAtom::Excluded(observation) => exclusions.push(observation),
        }
    }
    let emptied_rate = price_atoms.is_empty();
    Ok(ParsedRateLite {
        rate: RateLite {
            provider_refs,
            provider_groups: wire.provider_groups,
            provider_groups_raw: None,
            network_names: canonical_text_list(network_names, false),
            prices: Vec::new(),
            prepared_price_set: price_set_from_atoms(price_atoms),
        },
        exclusions,
        emptied_rate,
    })
}

fn read_rate_lite_bytes_typed_v4_with_exclusion(
    raw: &[u8],
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    let wire: V4RateLiteWire = serde_json::from_slice(raw).map_err(to_io_error)?;
    let has_inline_provider_groups = wire
        .provider_groups
        .as_deref()
        .map(validate_raw_provider_groups_array)
        .transpose()?
        .unwrap_or(false);
    let provider_refs = wire.provider_references;
    if provider_refs.is_empty() && !has_inline_provider_groups {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one provider reference or inline provider group",
        ));
    }
    if wire.negotiated_prices.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one negotiated price",
        ));
    }

    let mut network_names = Vec::new();
    wire.network_name.append_to(&mut network_names);
    wire.network_names.append_to(&mut network_names);
    let mut price_atoms = Vec::with_capacity(wire.negotiated_prices.len());
    let mut exclusions = Vec::new();
    for (price_ordinal, price) in wire.negotiated_prices.into_iter().enumerate() {
        let price = PriceLite {
            negotiated_type: trim_optional_wire_text(price.negotiated_type),
            negotiated_rate: strict_money_number(&Value::Number(price.negotiated_rate))?,
            expiration_date: trim_optional_wire_text(price.expiration_date),
            service_code: canonical_text_list(price.service_code, false),
            billing_class: trim_optional_wire_text(price.billing_class),
            setting: trim_optional_wire_text(price.setting),
            billing_code_modifier: canonical_modifier_list(price.billing_code_modifier),
            additional_information: trim_optional_wire_text(price.additional_information),
        };
        match price_atom_from_owned_lite_with_exclusion(price, price_ordinal, coordinate, policy)? {
            ParsedPriceAtom::Retained(atom) => price_atoms.push(atom),
            ParsedPriceAtom::Excluded(observation) => exclusions.push(observation),
        }
    }
    let emptied_rate = price_atoms.is_empty();
    Ok(ParsedRateLite {
        rate: RateLite {
            provider_refs,
            provider_groups: Vec::new(),
            provider_groups_raw: wire.provider_groups,
            network_names: canonical_text_list(network_names, false),
            prices: Vec::new(),
            prepared_price_set: price_set_from_atoms(price_atoms),
        },
        exclusions,
        emptied_rate,
    })
}

#[cfg(test)]
fn read_rate_lite_bytes_streaming(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
) -> io::Result<Option<RateLite>> {
    read_rate_lite_bytes_streaming_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|parsed| Some(parsed.rate))
}

fn read_rate_lite_bytes_streaming_with_exclusion(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    std::str::from_utf8(raw).map_err(to_io_error)?;
    let mut json_reader = JsonStreamReader::new(raw);
    let rate = read_rate_lite_struson_with_exclusion(
        &mut json_reader,
        allow_empty_npi_tin_only,
        coordinate,
        policy,
    )?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;
    Ok(rate)
}

#[cfg(test)]
fn read_rate_lite_bytes_profiled_with_policy(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
) -> io::Result<(Option<RateLite>, bool)> {
    read_rate_lite_bytes_profiled_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|(parsed, typed)| (Some(parsed.rate), typed))
}

fn read_rate_lite_bytes_profiled_with_exclusion(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<(ParsedRateLite, bool)> {
    match read_rate_lite_bytes_typed_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        coordinate,
        policy,
    ) {
        Ok(rate) => Ok((rate, true)),
        Err(_) => read_rate_lite_bytes_streaming_with_exclusion(
            raw,
            allow_empty_npi_tin_only,
            coordinate,
            policy,
        )
        .map(|rate| (rate, false)),
    }
}

#[cfg(test)]
fn read_rate_lite_bytes_profiled(raw: &[u8]) -> io::Result<(Option<RateLite>, bool)> {
    read_rate_lite_bytes_profiled_with_policy(raw, false)
}

#[cfg(test)]
fn read_rate_lite_bytes(raw: &[u8]) -> io::Result<Option<RateLite>> {
    read_rate_lite_bytes_profiled(raw).map(|(rate, _typed)| rate)
}

#[cfg(test)]
fn read_rate_lite_from_reader<R: Read>(reader: R) -> io::Result<Option<RateLite>> {
    let mut json_reader = buffered_json_reader(reader);
    let rate = read_rate_lite_struson(&mut json_reader, false)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;
    Ok(rate)
}

fn read_price_lite_struson<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
) -> io::Result<Option<PriceLite>> {
    let mut negotiated_type: Option<String> = None;
    let mut negotiated_rate: Option<String> = None;
    let mut expiration_date: Option<String> = None;
    let mut service_code: Vec<String> = Vec::new();
    let mut billing_class: Option<String> = None;
    let mut setting: Option<String> = None;
    let mut billing_code_modifier: Vec<String> = Vec::new();
    let mut additional_information: Option<String> = None;

    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let field = match json_reader.next_name().map_err(to_io_error)? {
            "negotiated_type" => 1,
            "negotiated_rate" => 2,
            "expiration_date" => 3,
            "service_code" => 4,
            "billing_class" => 5,
            "setting" => 6,
            "billing_code_modifier" => 7,
            "additional_information" => 8,
            _ => 0,
        };
        match field {
            1 => {
                negotiated_type =
                    strict_nullable_string_from_reader(json_reader, "negotiated_type")?;
            }
            2 => {
                negotiated_rate = strict_money_number_from_reader(json_reader)?;
            }
            3 => {
                expiration_date =
                    strict_nullable_string_from_reader(json_reader, "expiration_date")?;
            }
            4 => {
                service_code = canonical_text_list(service_codes_from_reader(json_reader)?, false);
            }
            5 => {
                billing_class = strict_nullable_string_from_reader(json_reader, "billing_class")?;
            }
            6 => {
                setting = strict_nullable_string_from_reader(json_reader, "setting")?;
            }
            7 => {
                billing_code_modifier = canonical_modifier_list(strict_string_array_from_reader(
                    json_reader,
                    "billing_code_modifier",
                )?);
            }
            8 => {
                additional_information =
                    strict_nullable_string_from_reader(json_reader, "additional_information")?;
            }
            _ => {
                json_reader.skip_value().map_err(to_io_error)?;
            }
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    let negotiated_rate = negotiated_rate.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated price is missing required negotiated_rate",
        )
    })?;
    Ok(Some(PriceLite {
        negotiated_type,
        negotiated_rate,
        expiration_date,
        service_code,
        billing_class,
        setting,
        billing_code_modifier,
        additional_information,
    }))
}

fn strict_nullable_string_from_reader<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    field_name: &str,
) -> io::Result<Option<String>> {
    match json_reader.peek().map_err(to_io_error)? {
        ValueType::String => {
            let value = json_reader.next_string().map_err(to_io_error)?;
            let trimmed = value.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
        }
        ValueType::Null => {
            json_reader.next_null().map_err(to_io_error)?;
            Ok(None)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{field_name} must be a JSON string or null"),
        )),
    }
}

fn strict_string_or_array_from_reader<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    field_name: &str,
) -> io::Result<Vec<String>> {
    match json_reader.peek().map_err(to_io_error)? {
        ValueType::String => Ok(vec![json_reader.next_string().map_err(to_io_error)?]),
        ValueType::Array => strict_string_array_from_reader(json_reader, field_name),
        ValueType::Null => {
            json_reader.next_null().map_err(to_io_error)?;
            Ok(Vec::new())
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{field_name} must be a JSON string, an array of strings, or null"),
        )),
    }
}

fn procedure_has_queryable_code(procedure: &Map<String, Value>) -> bool {
    ["billing_code_type", "billing_code"]
        .iter()
        .all(|field_name| {
            matches!(
                procedure.get(*field_name),
                Some(Value::String(value)) if !value.trim().is_empty()
            )
        })
}

fn validate_procedure_for_rate_dispatch(procedure: &Map<String, Value>) -> io::Result<()> {
    if !procedure.contains_key("billing_code_type") || !procedure.contains_key("billing_code") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated_rates reached a dispatch boundary before billing_code_type and billing_code",
        ));
    }
    for field_name in ["billing_code_type", "billing_code"] {
        match procedure.get(field_name) {
            Some(Value::String(_)) => {}
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{field_name} must be a JSON string"),
                ));
            }
            None => unreachable!("required procedure fields were checked above"),
        }
    }
    if let Some(value) = procedure.get("negotiation_arrangement")
        && !matches!(value, Value::String(_) | Value::Null)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiation_arrangement must be a JSON string or null",
        ));
    }
    for field_name in ["billing_code_type_version", "name", "description"] {
        validate_optional_string_value(procedure.get(field_name), field_name)?;
    }
    Ok(())
}

fn reject_late_procedure_field(name: &str, rates_dispatched: bool) -> io::Result<()> {
    if !rates_dispatched {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("procedure field {name} appeared after negotiated rates were dispatched"),
    ))
}

#[derive(Clone, Copy)]
struct InNetworkEnqueueOptions {
    chunk_size: usize,
    raw_chunk_byte_limit: usize,
    parse_in_workers: bool,
    object_ordinal: u64,
}

struct InNetworkEnqueueIo<'a, W: Write> {
    tx: &'a Sender<WorkerJob>,
    event_rx: &'a Receiver<CopyFileEvent>,
    writer: &'a mut W,
    copy_file_event_gate: &'a mut CopyFileEventGate,
    cancelled: Option<&'a AtomicBool>,
    producer_blocked_micros: &'a mut u128,
    raw_chunk_stats: &'a mut RawChunkStats,
}

fn enqueue_in_network_raw_byte_scan<R: Read, W: Write>(
    reader: &mut BufferedJsonByteReader<R>,
    io_state: &mut InNetworkEnqueueIo<'_, W>,
    options: InNetworkEnqueueOptions,
) -> io::Result<u64> {
    let framing_started_at = Instant::now();
    let chunk_size = options.chunk_size;
    let raw_chunk_byte_limit = options.raw_chunk_byte_limit;
    let mut procedure = Map::new();
    let mut raw_rate_chunk = io_state.raw_chunk_stats.acquire_chunk(
        chunk_size,
        raw_chunk_byte_limit.min(READ_BUF_SIZE),
        raw_chunk_byte_limit,
    );
    let mut scratch_value = Vec::new();
    let mut name_bytes = Vec::with_capacity(32);
    let mut decoded_name = String::new();
    let mut rate_count = 0u64;
    let mut rates_dispatched = false;
    let mut capture_batch_started_at = None;
    reader.expect_byte(b'{')?;
    let mut first_field = true;
    loop {
        reader.skip_whitespace()?;
        if reader.consume_if(b'}')? {
            break;
        }
        if first_field {
            first_field = false;
        } else {
            reader.expect_byte(b',')?;
        }
        let name = reader.read_string_name(&mut name_bytes, &mut decoded_name)?;
        reader.expect_byte(b':')?;
        match name {
            "billing_code_type"
            | "billing_code_type_version"
            | "billing_code"
            | "negotiation_arrangement"
            | "name"
            | "description" => {
                reject_late_procedure_field(name, rates_dispatched)?;
                reader.capture_value_bytes_into(&mut scratch_value)?;
                let value = parse_json_value_from_raw_bytes(&scratch_value)?;
                procedure.insert(name.to_string(), value);
                clear_vec_retain_bounded_capacity(&mut scratch_value, MAX_RETAINED_CAPTURE_BYTES);
            }
            "negotiated_rates" => {
                reader.expect_byte(b'[')?;
                let mut first_rate = true;
                capture_batch_started_at = Some(Instant::now());
                loop {
                    let raw_start = raw_rate_chunk.byte_len();
                    if !reader.capture_next_array_object_bytes_append(
                        &mut raw_rate_chunk.bytes,
                        &mut first_rate,
                    )? {
                        break;
                    }
                    rate_count += 1;
                    raw_rate_chunk.push_current_value_span_at(
                        raw_start,
                        SourceWitnessCoordinate::new(
                            options.object_ordinal,
                            rate_count.saturating_sub(1),
                        ),
                    );
                    if raw_rate_chunk.len() >= chunk_size
                        || raw_rate_chunk.byte_len() >= raw_chunk_byte_limit
                    {
                        io_state
                            .raw_chunk_stats
                            .record_capture_batch(capture_batch_started_at.take());
                        validate_procedure_for_rate_dispatch(&procedure)?;
                        let raw_rates = io_state.raw_chunk_stats.take_filled_chunk(
                            &mut raw_rate_chunk,
                            chunk_size,
                            raw_chunk_byte_limit,
                        );
                        let raw_bytes = raw_rates.byte_len();
                        io_state.raw_chunk_stats.record(raw_rates.len(), raw_bytes);
                        send_worker_job(
                            io_state,
                            WorkerJob::RawRates {
                                procedure: procedure.clone(),
                                raw_rates,
                            },
                        )?;
                        rates_dispatched = true;
                        drain_copy_file_events(
                            io_state.event_rx,
                            io_state.writer,
                            io_state.copy_file_event_gate,
                        )?;
                        capture_batch_started_at = Some(Instant::now());
                    }
                }
            }
            _ => {
                reader.capture_value_bytes_into(&mut scratch_value)?;
                clear_vec_retain_bounded_capacity(&mut scratch_value, MAX_RETAINED_CAPTURE_BYTES);
            }
        }
    }
    validate_procedure_for_rate_dispatch(&procedure)?;
    if !raw_rate_chunk.is_empty() {
        io_state
            .raw_chunk_stats
            .record_capture_batch(capture_batch_started_at.take());
        validate_procedure_for_rate_dispatch(&procedure)?;
        io_state
            .raw_chunk_stats
            .record(raw_rate_chunk.len(), raw_rate_chunk.byte_len());
        send_worker_job(
            io_state,
            WorkerJob::RawRates {
                procedure,
                raw_rates: raw_rate_chunk,
            },
        )?;
        drain_copy_file_events(
            io_state.event_rx,
            io_state.writer,
            io_state.copy_file_event_gate,
        )?;
    }
    io_state.raw_chunk_stats.framing_micros = io_state
        .raw_chunk_stats
        .framing_micros
        .saturating_add(framing_started_at.elapsed().as_micros());
    Ok(rate_count)
}

fn enqueue_in_network_struson<R: Read, W: Write>(
    json_reader: &mut JsonStreamReader<R>,
    io_state: &mut InNetworkEnqueueIo<'_, W>,
    options: InNetworkEnqueueOptions,
) -> io::Result<u64> {
    let framing_started_at = Instant::now();
    let chunk_size = options.chunk_size;
    let raw_chunk_byte_limit = options.raw_chunk_byte_limit;
    let parse_in_workers = options.parse_in_workers;
    let mut procedure = Map::new();
    let mut rate_chunk: Vec<RateLite> = Vec::with_capacity(chunk_size);
    let mut raw_rate_chunk = io_state.raw_chunk_stats.acquire_chunk(
        chunk_size,
        raw_chunk_byte_limit.min(READ_BUF_SIZE),
        raw_chunk_byte_limit,
    );
    let mut rate_count = 0u64;
    let mut rates_dispatched = false;
    let mut capture_batch_started_at = None;
    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let name = json_reader.next_name_owned().map_err(to_io_error)?;
        match name.as_str() {
            "billing_code_type"
            | "billing_code_type_version"
            | "billing_code"
            | "negotiation_arrangement"
            | "name"
            | "description" => {
                reject_late_procedure_field(&name, rates_dispatched)?;
                let value: Value = json_reader.deserialize_next().map_err(to_io_error)?;
                procedure.insert(name, value);
            }
            "negotiated_rates" => {
                json_reader.begin_array().map_err(to_io_error)?;
                if parse_in_workers {
                    capture_batch_started_at = Some(Instant::now());
                }
                while json_reader.has_next().map_err(to_io_error)? {
                    rate_count += 1;
                    if parse_in_workers {
                        let raw_start = raw_rate_chunk.byte_len();
                        transfer_next_value_to_bytes_append(
                            json_reader,
                            &mut raw_rate_chunk.bytes,
                        )?;
                        raw_rate_chunk.push_current_value_span_at(
                            raw_start,
                            SourceWitnessCoordinate::new(
                                options.object_ordinal,
                                rate_count.saturating_sub(1),
                            ),
                        );
                        if raw_rate_chunk.len() >= chunk_size
                            || raw_rate_chunk.byte_len() >= raw_chunk_byte_limit
                        {
                            io_state
                                .raw_chunk_stats
                                .record_capture_batch(capture_batch_started_at.take());
                            validate_procedure_for_rate_dispatch(&procedure)?;
                            let raw_rates = io_state.raw_chunk_stats.take_filled_chunk(
                                &mut raw_rate_chunk,
                                chunk_size,
                                raw_chunk_byte_limit,
                            );
                            let raw_bytes = raw_rates.byte_len();
                            io_state.raw_chunk_stats.record(raw_rates.len(), raw_bytes);
                            send_worker_job(
                                io_state,
                                WorkerJob::RawRates {
                                    procedure: procedure.clone(),
                                    raw_rates,
                                },
                            )?;
                            rates_dispatched = true;
                            drain_copy_file_events(
                                io_state.event_rx,
                                io_state.writer,
                                io_state.copy_file_event_gate,
                            )?;
                            capture_batch_started_at = Some(Instant::now());
                        }
                    } else if let Some(rate) = read_rate_lite_struson(json_reader, false)? {
                        rate_chunk.push(rate);
                        if rate_chunk.len() >= chunk_size {
                            validate_procedure_for_rate_dispatch(&procedure)?;
                            let rates =
                                take_vec_replacing_with_capacity(&mut rate_chunk, chunk_size);
                            send_worker_job(
                                io_state,
                                WorkerJob::Rates {
                                    procedure: procedure.clone(),
                                    rates,
                                },
                            )?;
                            rates_dispatched = true;
                            drain_copy_file_events(
                                io_state.event_rx,
                                io_state.writer,
                                io_state.copy_file_event_gate,
                            )?;
                        }
                    }
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            _ => {
                json_reader.skip_value().map_err(to_io_error)?;
            }
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    validate_procedure_for_rate_dispatch(&procedure)?;
    if !raw_rate_chunk.is_empty() {
        io_state
            .raw_chunk_stats
            .record_capture_batch(capture_batch_started_at.take());
        validate_procedure_for_rate_dispatch(&procedure)?;
        io_state
            .raw_chunk_stats
            .record(raw_rate_chunk.len(), raw_rate_chunk.byte_len());
        send_worker_job(
            io_state,
            WorkerJob::RawRates {
                procedure,
                raw_rates: raw_rate_chunk,
            },
        )?;
        drain_copy_file_events(
            io_state.event_rx,
            io_state.writer,
            io_state.copy_file_event_gate,
        )?;
    } else if !rate_chunk.is_empty() {
        validate_procedure_for_rate_dispatch(&procedure)?;
        send_worker_job(
            io_state,
            WorkerJob::Rates {
                procedure,
                rates: rate_chunk,
            },
        )?;
        drain_copy_file_events(
            io_state.event_rx,
            io_state.writer,
            io_state.copy_file_event_gate,
        )?;
    }
    io_state.raw_chunk_stats.framing_micros = io_state
        .raw_chunk_stats
        .framing_micros
        .saturating_add(framing_started_at.elapsed().as_micros());
    Ok(rate_count)
}

fn finish_worker_outputs(
    compact_copy_writer: Option<CompactCopySink>,
    manifest_serving_copy_writer: Option<V3ServingRunSink>,
    dictionary_copy_sinks: DictionaryCopySinks,
) -> io::Result<(Vec<CopyFileEvent>, ServingRunMetrics)> {
    let mut events = Vec::new();
    let mut serving_run_metrics = ServingRunMetrics::default();
    if let Some(copy_writer) = compact_copy_writer
        && let Some(event) = copy_writer.finish_silent()?
    {
        events.push(event);
    }
    if let Some(copy_writer) = manifest_serving_copy_writer {
        let (serving_events, metrics) = copy_writer.finish_silent()?;
        events.extend(serving_events);
        serving_run_metrics = metrics;
    }
    events.extend(dictionary_copy_sinks.finish_silent()?);
    Ok((events, serving_run_metrics))
}

struct CompactWorkerConfig {
    event_tx: Sender<CopyFileEvent>,
    provider_map: Arc<HashMap<ProviderRefKey, ProviderEntry>>,
    provider_group_conflicts: Arc<HashSet<ProviderRefKey>>,
    dedupe: Arc<SharedDedupe>,
    manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    queue_bytes: Arc<QueueByteMetrics>,
    recycle_tx: Option<Sender<RawRateChunk>>,
    copy_paths: CopyPathConfig,
    rotate_bytes: u64,
    context: CompactContext,
    provider_graph_v4_factor_cache: Arc<V4ProviderSetFactorSharedCache>,
    provider_graph_v4_factor_mode: bool,
}

fn compact_sink_write_micros(
    compact_copy_writer: &Option<CompactCopySink>,
    manifest_serving_copy_writer: &Option<V3ServingRunSink>,
    dictionary_copy_sinks: &DictionaryCopySinks,
) -> u128 {
    compact_copy_writer
        .as_ref()
        .map_or(0, CompactCopySink::write_micros)
        .saturating_add(
            manifest_serving_copy_writer
                .as_ref()
                .map_or(0, V3ServingRunSink::write_micros),
        )
        .saturating_add(dictionary_copy_sinks.write_micros())
}

fn compact_worker_loop(
    worker_id: usize,
    rx: Receiver<WorkerJob>,
    config: CompactWorkerConfig,
) -> io::Result<CompactWorkerOutput> {
    let started_at = Instant::now();
    let _ = take_sidecar_lock_wait_micros();
    let worker_paths = config.copy_paths.for_worker(worker_id);
    let mut compact_copy_writer = worker_paths
        .compact
        .as_ref()
        .map(|path| CompactCopySink::new_file(path.clone(), config.rotate_bytes))
        .transpose()?;
    let serving_run_directory = worker_paths
        .v3_serving_run_directory
        .as_deref()
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "strict V3 worker is missing its serving-run directory",
            )
        })?;
    let coverage_scope_id = worker_paths.v3_coverage_scope_id.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 worker is missing its coverage-scope identity",
        )
    })?;
    let mut manifest_serving_copy_writer = Some(V3ServingRunSink::new(
        serving_run_directory,
        &format!("worker{worker_id:04}"),
        coverage_scope_id,
    )?);
    let mut dictionary_copy_sinks =
        DictionaryCopySinks::from_paths(&worker_paths, config.rotate_bytes)?;
    let mut sink = io::sink();
    let mut provider_set_scope_cache = ProviderSetScopeCache::configured(
        Arc::clone(&config.provider_graph_v4_factor_cache),
        config.provider_graph_v4_factor_mode,
    );
    let mut manifest_global_id_cache = ManifestGlobalIdCache::default();
    let mut worker_dedupe_cache = WorkerDedupeCache::from_env();
    let mut metrics = CompactWorkerMetrics {
        worker_id,
        ..CompactWorkerMetrics::default()
    };
    let mut invalid_price_exclusions = Vec::new();
    let mut invalid_price_emptied_rates = 0u64;
    let semantic_progress = config
        .provider_graph_v4_factor_cache
        .semantic_progress_if_enabled();

    for job in rx.iter() {
        config.queue_bytes.finish_receive(job.raw_byte_len());
        metrics.jobs = metrics.jobs.saturating_add(1);
        match job {
            WorkerJob::Rates { procedure, rates } => {
                metrics.rates_seen = metrics.rates_seen.saturating_add(rates.len() as u64);
                metrics.rates_parsed = metrics.rates_parsed.saturating_add(rates.len() as u64);
                if let Some(semantic_progress) = semantic_progress.as_ref() {
                    semantic_progress.record_negotiated_rates_parsed(rates.len() as u64);
                }
                validate_unreferenced_provider_group_conflicts(
                    &rates,
                    &config.provider_group_conflicts,
                )?;
                let procedure_value = Value::Object(procedure);
                let write_micros_before = compact_sink_write_micros(
                    &compact_copy_writer,
                    &manifest_serving_copy_writer,
                    &dictionary_copy_sinks,
                );
                let transform_started_at = Instant::now();
                let mut state = SharedCompactState {
                    writer: &mut sink,
                    compact_copy_writer: &mut compact_copy_writer,
                    manifest_serving_copy_writer: &mut manifest_serving_copy_writer,
                    dictionary_copy_sinks: &mut dictionary_copy_sinks,
                    manifest_sidecars: config.manifest_sidecars.clone(),
                    record_price_forward_sidecar: config
                        .copy_paths
                        .manifest_price_forward_sidecar
                        .is_some(),
                    suppress_legacy_row_output: config.copy_paths.manifest_only,
                    provider_map: &config.provider_map,
                    dedupe: &config.dedupe,
                    worker_dedupe_cache: &mut worker_dedupe_cache,
                    provider_set_scope_cache: &mut provider_set_scope_cache,
                    manifest_global_id_cache: &mut manifest_global_id_cache,
                    context: &config.context,
                };
                process_compact_rate_lites_worker(&mut state, &rates, &procedure_value)?;
                let transform_micros = transform_started_at.elapsed().as_micros();
                let write_micros = compact_sink_write_micros(
                    &compact_copy_writer,
                    &manifest_serving_copy_writer,
                    &dictionary_copy_sinks,
                )
                .saturating_sub(write_micros_before);
                let sidecar_lock_wait_micros = take_sidecar_lock_wait_micros();
                metrics.write_micros = metrics.write_micros.saturating_add(write_micros);
                metrics.sidecar_lock_wait_micros = metrics
                    .sidecar_lock_wait_micros
                    .saturating_add(sidecar_lock_wait_micros);
                metrics.transform_micros = metrics.transform_micros.saturating_add(
                    transform_micros
                        .saturating_sub(write_micros)
                        .saturating_sub(sidecar_lock_wait_micros),
                );
            }
            WorkerJob::RawRates {
                procedure,
                mut raw_rates,
            } => {
                metrics.rates_seen = metrics.rates_seen.saturating_add(raw_rates.len() as u64);
                metrics.raw_bytes = metrics
                    .raw_bytes
                    .saturating_add(raw_rates.byte_len() as u64);
                let parse_started_at = Instant::now();
                let mut rates = Vec::with_capacity(raw_rates.len());
                let mut source_inputs = Vec::with_capacity(raw_rates.len());
                for (coordinate, raw_rate) in raw_rates.iter_with_coordinates() {
                    let (parsed, typed) = read_rate_lite_bytes_profiled_with_exclusion(
                        raw_rate,
                        config.provider_graph_v4_factor_mode,
                        coordinate,
                        config.context.invalid_price_exclusion.as_deref(),
                    )?;
                    if let Some(semantic_progress) = semantic_progress.as_ref() {
                        semantic_progress.record_negotiated_rate_parsed();
                    }
                    if typed {
                        metrics.typed_rate_parses = metrics.typed_rate_parses.saturating_add(1);
                    } else {
                        metrics.streaming_rate_parse_fallbacks =
                            metrics.streaming_rate_parse_fallbacks.saturating_add(1);
                    }
                    invalid_price_exclusions.extend(parsed.exclusions);
                    if parsed.emptied_rate {
                        invalid_price_emptied_rates = invalid_price_emptied_rates.saturating_add(1);
                    }
                    rates.push(parsed.rate);
                    source_inputs.push(SourceRateWitnessInput {
                        coordinate,
                        raw_rate,
                    });
                }
                metrics.parse_micros = metrics
                    .parse_micros
                    .saturating_add(parse_started_at.elapsed().as_micros());
                metrics.rates_parsed = metrics.rates_parsed.saturating_add(rates.len() as u64);
                validate_unreferenced_provider_group_conflicts(
                    &rates,
                    &config.provider_group_conflicts,
                )?;
                let procedure_value = Value::Object(procedure);
                let write_micros_before = compact_sink_write_micros(
                    &compact_copy_writer,
                    &manifest_serving_copy_writer,
                    &dictionary_copy_sinks,
                );
                let transform_started_at = Instant::now();
                let mut state = SharedCompactState {
                    writer: &mut sink,
                    compact_copy_writer: &mut compact_copy_writer,
                    manifest_serving_copy_writer: &mut manifest_serving_copy_writer,
                    dictionary_copy_sinks: &mut dictionary_copy_sinks,
                    manifest_sidecars: config.manifest_sidecars.clone(),
                    record_price_forward_sidecar: config
                        .copy_paths
                        .manifest_price_forward_sidecar
                        .is_some(),
                    suppress_legacy_row_output: config.copy_paths.manifest_only,
                    provider_map: &config.provider_map,
                    dedupe: &config.dedupe,
                    worker_dedupe_cache: &mut worker_dedupe_cache,
                    provider_set_scope_cache: &mut provider_set_scope_cache,
                    manifest_global_id_cache: &mut manifest_global_id_cache,
                    context: &config.context,
                };
                process_compact_rate_lites_worker_with_source(
                    &mut state,
                    &rates,
                    &procedure_value,
                    &source_inputs,
                )?;
                let transform_micros = transform_started_at.elapsed().as_micros();
                let write_micros = compact_sink_write_micros(
                    &compact_copy_writer,
                    &manifest_serving_copy_writer,
                    &dictionary_copy_sinks,
                )
                .saturating_sub(write_micros_before);
                let sidecar_lock_wait_micros = take_sidecar_lock_wait_micros();
                metrics.write_micros = metrics.write_micros.saturating_add(write_micros);
                metrics.sidecar_lock_wait_micros = metrics
                    .sidecar_lock_wait_micros
                    .saturating_add(sidecar_lock_wait_micros);
                metrics.transform_micros = metrics.transform_micros.saturating_add(
                    transform_micros
                        .saturating_sub(write_micros)
                        .saturating_sub(sidecar_lock_wait_micros),
                );
                drop(source_inputs);
                if let Some(recycle_tx) = config.recycle_tx.as_ref() {
                    raw_rates.clear_for_recycle();
                    let _ = recycle_tx.try_send(raw_rates);
                }
            }
        }
        if let Some(semantic_progress) = semantic_progress.as_ref() {
            semantic_progress.record_rate_chunk_completed();
        }
        let write_started_at = Instant::now();
        if let Some(copy_writer) = compact_copy_writer.as_mut()
            && let Some(event) = copy_writer.maybe_rotate_silent()?
        {
            config.event_tx.send(event).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    format!("compact copy event queue closed: {err}"),
                )
            })?;
        }
        if let Some(copy_writer) = manifest_serving_copy_writer.as_mut() {
            for event in copy_writer.maybe_rotate_silent()? {
                config.event_tx.send(event).map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        format!("manifest serving copy event queue closed: {err}"),
                    )
                })?;
            }
        }
        for event in dictionary_copy_sinks.maybe_rotate_silent()? {
            config.event_tx.send(event).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    format!("dictionary copy event queue closed: {err}"),
                )
            })?;
        }
        metrics.write_micros = metrics
            .write_micros
            .saturating_add(write_started_at.elapsed().as_micros());
    }

    worker_dedupe_cache.flush_duplicate_counts(&config.dedupe);
    let write_started_at = Instant::now();
    let (events, serving_run_metrics) = finish_worker_outputs(
        compact_copy_writer,
        manifest_serving_copy_writer,
        dictionary_copy_sinks,
    )?;
    metrics.serving_run_files = serving_run_metrics.file_count;
    metrics.serving_run_rows = serving_run_metrics.row_count;
    metrics.serving_run_bytes = serving_run_metrics.bytes;
    metrics.serving_code_dictionary_files = serving_run_metrics.code_dictionary_file_count;
    metrics.serving_code_dictionary_rows = serving_run_metrics.code_dictionary_row_count;
    metrics.serving_code_dictionary_bytes = serving_run_metrics.code_dictionary_bytes;
    metrics.local_price_set_dedupe_hits = worker_dedupe_cache.price_set_hits;
    metrics.local_price_atom_dedupe_hits = worker_dedupe_cache.price_atom_hits;
    metrics.local_provider_set_dedupe_hits = worker_dedupe_cache.provider_set_hits;
    metrics.local_price_set_dedupe_resets = worker_dedupe_cache.price_set_resets;
    metrics.local_price_atom_dedupe_resets = worker_dedupe_cache.price_atom_resets;
    metrics.local_provider_set_dedupe_resets = worker_dedupe_cache.provider_set_resets;
    let factor_metrics = provider_set_scope_cache.v4_factors.metrics;
    metrics.provider_graph_v4_factor_mode = provider_set_scope_cache.v4_factor_mode();
    metrics.provider_graph_v4_reference_only_rates = factor_metrics.reference_only_rates;
    metrics.provider_graph_v4_inline_only_rates = factor_metrics.inline_only_rates;
    metrics.provider_graph_v4_mixed_rates = factor_metrics.mixed_rates;
    metrics.provider_graph_v4_factor_cache_hits = factor_metrics.cache_hits;
    metrics.provider_graph_v4_factor_cache_misses = factor_metrics.cache_misses;
    metrics.provider_graph_v4_factor_cache_resets = factor_metrics.cache_resets;
    metrics.provider_graph_v4_npi_union_attempts = factor_metrics.npi_union_attempts;
    metrics.provider_graph_v4_flat_group_union_attempts = factor_metrics.flat_group_union_attempts;
    metrics.write_micros = metrics
        .write_micros
        .saturating_add(write_started_at.elapsed().as_micros());
    metrics.sidecar_lock_wait_micros = metrics
        .sidecar_lock_wait_micros
        .saturating_add(take_sidecar_lock_wait_micros());
    metrics.elapsed_micros = started_at.elapsed().as_micros();
    Ok(CompactWorkerOutput {
        events,
        metrics,
        invalid_price_exclusions,
        invalid_price_emptied_rates,
    })
}

#[derive(Clone, Copy)]
enum CompactTopLevelArrayKey {
    ProviderReferences,
    InNetwork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TopLevelArrayRange {
    offset: u64,
    length: u64,
}

struct TemporaryRapidgzipIndex {
    _directory: tempfile::TempDir,
    path: PathBuf,
}

impl TemporaryRapidgzipIndex {
    fn new() -> io::Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("ptg2-rapidgzip-index-")
            .tempdir()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
        }
        let path = directory.path().join("input.index");
        Ok(Self {
            _directory: directory,
            path,
        })
    }

    fn byte_len(&self) -> u64 {
        self.path
            .metadata()
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    }

    fn harden_file_permissions(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o600))?;
        }
        Ok(())
    }
}

struct CompactIndexedReorder {
    index: TemporaryRapidgzipIndex,
    provider_references: TopLevelArrayRange,
    in_network_ranges: Vec<IndexedInNetworkRange>,
    indexed_range_producers_requested: usize,
    in_network_object_count: u64,
    decoder_threads: usize,
}

struct CompactPlainReorder {
    provider_references: TopLevelArrayRange,
    in_network: TopLevelArrayRange,
    in_network_object_count: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct IndexedInNetworkRange {
    offset: u64,
    length: u64,
    object_count: u64,
}

impl IndexedInNetworkRange {
    fn end(self) -> u64 {
        self.offset.saturating_add(self.length)
    }

    fn payload(self, range_id: usize, decoder_threads: usize) -> Value {
        json!({
            "range_id": range_id,
            "offset": self.offset,
            "length": self.length,
            "object_count": self.object_count,
            "decoder_threads": decoder_threads,
        })
    }
}

struct CompactByteScanOptions {
    preflight_metrics: CompactPreflightMetrics,
    rapidgzip_config: RapidgzipConfig,
    indexed_reorder: Option<CompactIndexedReorder>,
    plain_reorder: Option<CompactPlainReorder>,
}

enum IndexedReaderStage {
    Prefix,
    Range,
    Suffix,
    Complete,
}

struct WrappedIndexedRangeReader {
    prefix: Cursor<Vec<u8>>,
    range: Box<dyn Read>,
    suffix: Cursor<Vec<u8>>,
    bytes_remaining: u64,
    stage: IndexedReaderStage,
}

impl WrappedIndexedRangeReader {
    fn new(range: Box<dyn Read>, length: u64, prefix: &[u8], suffix: &[u8]) -> Self {
        Self {
            prefix: Cursor::new(prefix.to_vec()),
            range,
            suffix: Cursor::new(suffix.to_vec()),
            bytes_remaining: length,
            stage: IndexedReaderStage::Prefix,
        }
    }

    fn finish_range(&mut self) -> io::Result<()> {
        let mut trailing_byte = [0u8; 1];
        match self.range.read(&mut trailing_byte)? {
            0 => Ok(()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rapidgzip indexed range emitted extra bytes",
            )),
        }
    }
}

impl Read for WrappedIndexedRangeReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            match self.stage {
                IndexedReaderStage::Prefix => {
                    let read = self.prefix.read(buffer)?;
                    if read > 0 {
                        return Ok(read);
                    }
                    self.stage = IndexedReaderStage::Range;
                }
                IndexedReaderStage::Range => {
                    if self.bytes_remaining == 0 {
                        self.finish_range()?;
                        self.stage = IndexedReaderStage::Suffix;
                        continue;
                    }
                    let read_limit = buffer
                        .len()
                        .min(self.bytes_remaining.try_into().unwrap_or(usize::MAX));
                    let read = self.range.read(&mut buffer[..read_limit])?;
                    if read == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "rapidgzip indexed range ended early",
                        ));
                    }
                    self.bytes_remaining = self.bytes_remaining.saturating_sub(read as u64);
                    return Ok(read);
                }
                IndexedReaderStage::Suffix => {
                    let read = self.suffix.read(buffer)?;
                    if read > 0 {
                        return Ok(read);
                    }
                    self.stage = IndexedReaderStage::Complete;
                }
                IndexedReaderStage::Complete => return Ok(0),
            }
        }
    }
}

struct IndexedRangeProducerOutput {
    range_id: usize,
    range: IndexedInNetworkRange,
    decoder_threads: usize,
    elapsed_seconds: f64,
    rate_count: u64,
    blocked_micros: u128,
    compressed_bytes: u64,
    raw_chunk_stats: RawChunkStats,
}

impl IndexedRangeProducerOutput {
    fn payload(&self) -> Value {
        json!({
            "range_id": self.range_id,
            "offset": self.range.offset,
            "length": self.range.length,
            "object_count": self.range.object_count,
            "decoder_threads": self.decoder_threads,
            "elapsed_seconds": self.elapsed_seconds,
            "rate_count": self.rate_count,
            "blocked_seconds": seconds_from_micros(self.blocked_micros),
            "raw_chunk_count": self.raw_chunk_stats.chunk_count,
            "raw_chunk_total_bytes": self.raw_chunk_stats.total_bytes,
            "raw_chunk_max_bytes": self.raw_chunk_stats.max_bytes,
            "raw_chunk_max_rates": self.raw_chunk_stats.max_rates,
            "queue_high_water": self.raw_chunk_stats.queue_high_water,
            "queue_blocked_sends": self.raw_chunk_stats.queue_blocked_sends,
            "compressed_bytes": self.compressed_bytes,
        })
    }
}

struct IndexedRangeProducerConfig {
    path: PathBuf,
    rapidgzip_config: RapidgzipConfig,
    index_path: PathBuf,
    range_id: usize,
    range: IndexedInNetworkRange,
    object_ordinal_base: u64,
    tx: Sender<WorkerJob>,
    cancelled: Arc<AtomicBool>,
    queue_bytes: Arc<QueueByteMetrics>,
    recycle_rx: Receiver<RawRateChunk>,
    progress: Arc<IndexedProducerProgress>,
    enqueue_options: InNetworkEnqueueOptions,
}

#[derive(Default)]
struct IndexedProducerProgress {
    completed_objects: AtomicU64,
    completed_rates: AtomicU64,
    completed_raw_bytes: AtomicU64,
}

impl IndexedProducerProgress {
    fn record_object(&self, rate_count: u64, raw_bytes: u64) {
        self.completed_rates
            .fetch_add(rate_count, Ordering::Relaxed);
        self.completed_raw_bytes
            .fetch_add(raw_bytes, Ordering::Relaxed);
        self.completed_objects.fetch_add(1, Ordering::Release);
    }
}

fn indexed_range_decoder_thread_allocation(
    total_decoder_threads: usize,
    range_count: usize,
) -> Vec<usize> {
    if range_count == 0 {
        return Vec::new();
    }
    debug_assert!(total_decoder_threads >= range_count);
    let base = total_decoder_threads / range_count;
    let remainder = total_decoder_threads % range_count;
    (0..range_count)
        .map(|range_id| base + usize::from(range_id < remainder))
        .collect()
}

fn emit_indexed_range_progress(
    path: &Path,
    expected_objects: u64,
    progress: &IndexedProducerProgress,
    started_at: Instant,
    done: bool,
) {
    let completed_objects = progress
        .completed_objects
        .load(Ordering::Acquire)
        .min(expected_objects);
    let completed_rates = progress.completed_rates.load(Ordering::Relaxed);
    let completed_raw_bytes = progress.completed_raw_bytes.load(Ordering::Relaxed);
    let elapsed_seconds = started_at.elapsed().as_secs_f64();
    let percent = if expected_objects > 0 {
        completed_objects as f64 * 100.0 / expected_objects as f64
    } else {
        0.0
    };
    let eta_seconds = if completed_objects > 0 && completed_objects < expected_objects {
        Some(
            elapsed_seconds * (expected_objects - completed_objects) as f64
                / completed_objects as f64,
        )
    } else {
        None
    };
    eprintln!(
        "PTG2_SCANNER_PROGRESS\tpath={}\tprogress_basis=indexed_objects\tindexed_objects_completed={}\tindexed_objects_total={}\tpercent={:.2}\tindexed_rates_completed={}\tindexed_raw_bytes_completed={}\telapsed_seconds={:.1}\teta_seconds={}\tdone={}",
        path.display(),
        completed_objects,
        expected_objects,
        percent,
        completed_rates,
        completed_raw_bytes,
        elapsed_seconds,
        eta_seconds
            .map(|value| format!("{value:.1}"))
            .unwrap_or_else(|| "unknown".to_string()),
        if done { "true" } else { "false" },
    );
}

fn emit_plain_reorder_progress(
    path: &Path,
    expected_objects: u64,
    completed_objects: u64,
    completed_rates: u64,
    started_at: Instant,
    done: bool,
) {
    let completed_objects = completed_objects.min(expected_objects);
    let elapsed_seconds = started_at.elapsed().as_secs_f64();
    let percent = if expected_objects > 0 {
        completed_objects as f64 * 100.0 / expected_objects as f64
    } else {
        0.0
    };
    let eta_seconds = if completed_objects > 0 && completed_objects < expected_objects {
        Some(
            elapsed_seconds * (expected_objects - completed_objects) as f64
                / completed_objects as f64,
        )
    } else {
        None
    };
    eprintln!(
        "PTG2_SCANNER_PROGRESS\tpath={}\tprogress_basis=plain_reordered_objects\tin_network_objects_completed={}\tin_network_objects_total={}\tpercent={:.2}\tnegotiated_rates_completed={}\telapsed_seconds={:.1}\teta_seconds={}\tdone={}",
        path.display(),
        completed_objects,
        expected_objects,
        percent,
        completed_rates,
        elapsed_seconds,
        eta_seconds
            .map(|value| format!("{value:.1}"))
            .unwrap_or_else(|| "unknown".to_string()),
        if done { "true" } else { "false" },
    );
}

fn produce_indexed_in_network_range(
    config: IndexedRangeProducerConfig,
) -> io::Result<IndexedRangeProducerOutput> {
    let started_at = Instant::now();
    let compressed_bytes_read = Arc::new(AtomicU64::new(0));
    let range_spec = format!("{}@{}", config.range.length, config.range.offset);
    let range_reader = config
        .rapidgzip_config
        .open_indexed_ranges_reader_cancellable(
            &config.path,
            Arc::clone(&compressed_bytes_read),
            &config.index_path,
            &range_spec,
            Arc::clone(&config.cancelled),
        )?;
    let range_reader = strict_utf8_reader_preserving_bom(range_reader);
    let wrapped_reader =
        WrappedIndexedRangeReader::new(range_reader, config.range.length, b"[", b"]");
    let (_event_tx, event_rx) = unbounded::<CopyFileEvent>();
    let mut sink = io::sink();
    let mut copy_file_event_gate = CopyFileEventGate::passthrough();
    let mut blocked_micros = 0u128;
    let mut raw_chunk_stats = RawChunkStats {
        queue_bytes: config.queue_bytes,
        recycle_rx: Some(config.recycle_rx),
        ..RawChunkStats::default()
    };
    let mut object_count = 0u64;
    let mut rate_count = 0u64;
    let mut reported_raw_bytes = 0u64;

    if config.enqueue_options.parse_in_workers {
        let mut byte_reader = BufferedJsonByteReader::new(wrapped_reader);
        byte_reader.expect_byte(b'[')?;
        let mut first_item = true;
        while next_array_value(&mut byte_reader, &mut first_item)? {
            let mut enqueue_io = InNetworkEnqueueIo {
                tx: &config.tx,
                event_rx: &event_rx,
                writer: &mut sink,
                copy_file_event_gate: &mut copy_file_event_gate,
                cancelled: Some(&config.cancelled),
                producer_blocked_micros: &mut blocked_micros,
                raw_chunk_stats: &mut raw_chunk_stats,
            };
            let object_rate_count = enqueue_in_network_raw_byte_scan(
                &mut byte_reader,
                &mut enqueue_io,
                InNetworkEnqueueOptions {
                    object_ordinal: config.object_ordinal_base.saturating_add(object_count),
                    ..config.enqueue_options
                },
            )?;
            rate_count = rate_count.saturating_add(object_rate_count);
            object_count = object_count.saturating_add(1);
            let current_raw_bytes = raw_chunk_stats.total_bytes;
            config.progress.record_object(
                object_rate_count,
                current_raw_bytes.saturating_sub(reported_raw_bytes),
            );
            reported_raw_bytes = current_raw_bytes;
        }
        byte_reader.drain_inner_to_eof()?;
    } else {
        with_buffered_json_reader_drained(wrapped_reader, |json_reader| {
            json_reader.begin_array().map_err(to_io_error)?;
            while json_reader.has_next().map_err(to_io_error)? {
                let mut enqueue_io = InNetworkEnqueueIo {
                    tx: &config.tx,
                    event_rx: &event_rx,
                    writer: &mut sink,
                    copy_file_event_gate: &mut copy_file_event_gate,
                    cancelled: Some(&config.cancelled),
                    producer_blocked_micros: &mut blocked_micros,
                    raw_chunk_stats: &mut raw_chunk_stats,
                };
                let object_rate_count = enqueue_in_network_struson(
                    json_reader,
                    &mut enqueue_io,
                    InNetworkEnqueueOptions {
                        object_ordinal: config.object_ordinal_base.saturating_add(object_count),
                        ..config.enqueue_options
                    },
                )?;
                rate_count = rate_count.saturating_add(object_rate_count);
                object_count = object_count.saturating_add(1);
                let current_raw_bytes = raw_chunk_stats.total_bytes;
                config.progress.record_object(
                    object_rate_count,
                    current_raw_bytes.saturating_sub(reported_raw_bytes),
                );
                reported_raw_bytes = current_raw_bytes;
            }
            json_reader.end_array().map_err(to_io_error)
        })?;
    }
    if object_count != config.range.object_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "indexed range {} parsed {object_count} in-network objects, expected {}",
                config.range_id, config.range.object_count
            ),
        ));
    }

    Ok(IndexedRangeProducerOutput {
        range_id: config.range_id,
        range: config.range,
        decoder_threads: config.rapidgzip_config.decoder_threads,
        elapsed_seconds: started_at.elapsed().as_secs_f64(),
        rate_count,
        blocked_micros,
        compressed_bytes: compressed_bytes_read.load(Ordering::Relaxed),
        raw_chunk_stats,
    })
}

fn start_semantic_progress_reporter(
    path: &Path,
    total_bytes: u64,
    compressed_bytes_read: &Arc<AtomicU64>,
    semantic_progress: Option<&Arc<ScannerSemanticProgress>>,
    started_at: Instant,
) -> io::Result<Option<ScannerSemanticProgressReporter>> {
    semantic_progress
        .map(|progress| {
            ScannerSemanticProgressReporter::start(
                path,
                total_bytes,
                Arc::clone(compressed_bytes_read),
                Arc::clone(progress),
                started_at,
            )
        })
        .transpose()
}

fn validate_provider_source_capture_append(
    buffered_bytes: usize,
    capture_start: usize,
) -> io::Result<()> {
    let captured_bytes = buffered_bytes
        .checked_sub(capture_start)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider source capture byte count is invalid",
            )
        })?;
    validate_provider_source_record_size(captured_bytes)
}

fn scan_compact_byte_top_level_parallel(
    path: &Path,
    context: CompactContext,
    worker_count: usize,
    queue_size: usize,
    copy_paths: CopyPathConfig,
    compact_copy_rotate_bytes: u64,
    options: CompactByteScanOptions,
) -> io::Result<()> {
    let factor_mode = configured_v4_factor_mode(&copy_paths)?;
    let CompactByteScanOptions {
        preflight_metrics,
        rapidgzip_config,
        indexed_reorder,
        plain_reorder,
    } = options;
    let total_bytes = path.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    let compressed_bytes_read = Arc::new(AtomicU64::new(0));
    let indexed_reorder_used = indexed_reorder.is_some();
    let plain_reorder_used = plain_reorder.is_some();
    let top_level_reorder_used = indexed_reorder_used || plain_reorder_used;
    let provider_reference_order_label = if top_level_reorder_used {
        "after_in_network"
    } else {
        "before_in_network"
    };
    let indexed_reorder_bytes = indexed_reorder
        .as_ref()
        .map(|reorder| reorder.index.byte_len())
        .unwrap_or(0);
    let indexed_reorder_decoder_threads = indexed_reorder
        .as_ref()
        .map(|reorder| reorder.decoder_threads)
        .unwrap_or(0);
    let indexed_range_producers_requested = indexed_reorder
        .as_ref()
        .map(|reorder| reorder.indexed_range_producers_requested)
        .unwrap_or(0);
    let indexed_range_count = indexed_reorder
        .as_ref()
        .map(|reorder| reorder.in_network_ranges.len())
        .unwrap_or(0);
    let indexed_range_producers_selected = indexed_range_count;
    let indexed_range_decoder_threads = indexed_range_decoder_thread_allocation(
        rapidgzip_config.decoder_threads,
        indexed_range_count,
    );
    let indexed_range_decoder_threads_selected: usize = indexed_range_decoder_threads.iter().sum();
    let indexed_range_coverage_bytes: u64 = indexed_reorder
        .as_ref()
        .map(|reorder| {
            reorder
                .in_network_ranges
                .iter()
                .map(|range| range.length)
                .sum()
        })
        .unwrap_or(0);
    let indexed_range_coverage_objects = indexed_reorder
        .as_ref()
        .map(|reorder| reorder.in_network_object_count)
        .unwrap_or(0);
    let plain_provider_range_offset = plain_reorder
        .as_ref()
        .map(|reorder| reorder.provider_references.offset);
    let plain_provider_range_bytes = plain_reorder
        .as_ref()
        .map(|reorder| reorder.provider_references.length)
        .unwrap_or(0);
    let plain_in_network_range_offset = plain_reorder
        .as_ref()
        .map(|reorder| reorder.in_network.offset);
    let plain_in_network_range_bytes = plain_reorder
        .as_ref()
        .map(|reorder| reorder.in_network.length)
        .unwrap_or(0);
    let plain_in_network_object_count = plain_reorder
        .as_ref()
        .map(|reorder| reorder.in_network_object_count)
        .unwrap_or(0);
    let indexed_range_config_payload = indexed_reorder
        .as_ref()
        .map(|reorder| {
            reorder
                .in_network_ranges
                .iter()
                .copied()
                .enumerate()
                .map(|(range_id, range)| {
                    range.payload(range_id, indexed_range_decoder_threads[range_id])
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut reader: Box<dyn Read> = if let Some(reorder) = indexed_reorder.as_ref() {
        let ranges = format!(
            "{}@{}",
            reorder.provider_references.length, reorder.provider_references.offset,
        );
        let range_reader = open_indexed_ranges_reader(
            path,
            Arc::clone(&compressed_bytes_read),
            &rapidgzip_config,
            &reorder.index.path,
            &ranges,
        )?;
        let range_reader = strict_utf8_reader_preserving_bom(range_reader);
        Box::new(WrappedIndexedRangeReader::new(
            range_reader,
            reorder.provider_references.length,
            br#"{"provider_references":"#,
            br#","in_network":[]}"#,
        ))
    } else if let Some(reorder) = plain_reorder.as_ref() {
        let range_reader = open_plain_range_json_reader(
            path,
            reorder.provider_references.offset,
            reorder.provider_references.length,
            Arc::clone(&compressed_bytes_read),
        )?;
        Box::new(WrappedIndexedRangeReader::new(
            range_reader,
            reorder.provider_references.length,
            br#"{"provider_references":"#,
            br#","in_network":[]}"#,
        ))
    } else {
        open_full_scan_json_reader(path, Arc::clone(&compressed_bytes_read), &rapidgzip_config)?
    };
    let progress_bytes_interval = DEFAULT_PROGRESS_BYTES;
    let mut next_progress_bytes = progress_bytes_interval;
    let progress_objects_interval = DEFAULT_PROGRESS_OBJECTS;
    let mut next_progress_objects = progress_objects_interval;
    let mut object_counts: HashMap<String, u64> = HashMap::new();
    let started_at = Instant::now();
    let negotiated_rate_chunk_size = split_interval(
        "HLTHPRT_PTG2_RUST_SPLIT_NEGOTIATED_RATES",
        DEFAULT_SPLIT_NEGOTIATED_RATES,
    );
    let raw_chunk_byte_limit =
        env_usize("HLTHPRT_PTG2_RUST_RAW_CHUNK_BYTES", DEFAULT_RAW_CHUNK_BYTES);
    let provider_ref_worker_count =
        env_usize("HLTHPRT_PTG2_RUST_PROVIDER_REF_WORKERS", worker_count).max(1);
    if copy_paths
        .manifest_provider_group_tax_identity_sidecar
        .is_some()
        || copy_paths
            .manifest_provider_group_tax_identity_v2_sidecar
            .is_some()
    {
        let token_secret_path = env::var(TIN_TOKEN_SECRET_FILE_ENV).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "PTG TIN token secret file must be configured",
            )
        })?;
        let source_witness_scratch_path =
            env::var_os("HLTHPRT_PTG2_SOURCE_WITNESS_SCRATCH_DIR").map(PathBuf::from);
        validate_runtime_tax_identity_output_paths(
            &copy_paths,
            path,
            Path::new(&token_secret_path),
            source_witness_scratch_path.as_deref(),
            worker_count,
            provider_ref_worker_count,
        )?;
    }
    context
        .source_witness
        .configure_provider_spools(provider_ref_worker_count)?;
    context.source_witness.configure_rate_spools(worker_count)?;
    let provider_ref_queue_size = env_usize(
        "HLTHPRT_PTG2_RUST_PROVIDER_REF_QUEUE",
        provider_ref_worker_count.max(queue_size).max(1),
    )
    .max(provider_ref_worker_count)
    .max(1);
    let provider_ref_chunk_items = env_usize(
        "HLTHPRT_PTG2_RUST_PROVIDER_REF_CHUNK_ITEMS",
        DEFAULT_PROVIDER_REF_CHUNK_ITEMS,
    )
    .max(1);
    let provider_ref_raw_chunk_byte_limit = env_usize(
        "HLTHPRT_PTG2_RUST_PROVIDER_REF_RAW_CHUNK_BYTES",
        raw_chunk_byte_limit,
    )
    .max(1);
    let parse_in_workers = env_bool(
        "HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS",
        DEFAULT_PARSE_IN_WORKERS,
    );
    let bounded_queue_size = queue_size.max(worker_count).max(1);
    let event_queue_size = env_usize(
        "HLTHPRT_PTG2_RUST_EVENT_QUEUE",
        (bounded_queue_size * 4).max(worker_count),
    )
    .max(1);
    let dedupe = Arc::new(configured_shared_dedupe(
        worker_count,
        !copy_paths.manifest_only,
        factor_mode,
        copy_paths
            .manifest_provider_group_tax_identity_v2_sidecar
            .is_some(),
    )?);
    let provider_graph_v4_factor_cache = Arc::new(
        V4ProviderSetFactorSharedCache::configured_for_mode(factor_mode)?,
    );
    let semantic_progress = provider_graph_v4_factor_cache.semantic_progress_if_enabled();
    let mut semantic_progress_reporter = start_semantic_progress_reporter(
        path,
        total_bytes,
        &compressed_bytes_read,
        semantic_progress.as_ref(),
        started_at,
    )?;
    let manifest_sidecars = if copy_paths.has_manifest_sidecar_paths() {
        Some(Arc::new(Mutex::new(ManifestSidecarCollector::for_import(
            &copy_paths,
        )?)))
    } else {
        None
    };
    let (tx, rx) = bounded::<WorkerJob>(bounded_queue_size);
    let (event_tx, event_rx) = bounded::<CopyFileEvent>(event_queue_size);
    let mut copy_file_event_gate = if context.invalid_price_exclusion.is_some() {
        CopyFileEventGate::deferred_for_scan(&copy_paths, worker_count, provider_ref_worker_count)?
    } else {
        CopyFileEventGate::passthrough()
    };
    let indexed_cancelled = Arc::new(AtomicBool::new(false));
    let indexed_producer_progress = Arc::new(IndexedProducerProgress::default());
    let stdout = io::stdout();
    let mut writer = BufWriter::new(stdout.lock());
    let mut producer_blocked_micros = 0u128;
    let mut provider_ref_producer_blocked_micros = 0u128;
    let mut raw_chunk_stats = RawChunkStats::default();
    let mut provider_ref_raw_chunk_stats = RawChunkStats::default();
    let raw_recycle_tx = raw_chunk_stats.enable_recycling(
        bounded_queue_size
            .saturating_add(worker_count)
            .saturating_add(1),
    );
    let provider_ref_recycle_tx = provider_ref_raw_chunk_stats.enable_recycling(
        provider_ref_queue_size
            .saturating_add(provider_ref_worker_count)
            .saturating_add(1),
    );
    let mut provider_refs_seconds = 0.0f64;
    let mut provider_capture_seconds = 0.0f64;
    let mut provider_worker_join_seconds = 0.0f64;
    let mut provider_map_merge_seconds = 0.0f64;
    let mut provider_definition_output_seconds = 0.0f64;
    let provider_capture_compressed_bytes: u64;
    let mut in_network_enqueue_seconds = 0.0f64;
    let in_network_compressed_bytes: u64;
    let mut worker_join_seconds = 0.0f64;
    let mut sidecar_finalize_lock_wait_seconds = 0.0f64;
    let mut sidecar_merge_write_seconds = 0.0f64;
    let mut provider_worker_metrics: Vec<ProviderRefWorkerMetrics>;
    let mut compact_worker_metrics = Vec::new();
    let mut invalid_price_exclusions = Vec::new();
    let mut invalid_price_emptied_rates = 0u64;
    let mut indexed_range_metrics = Vec::new();

    emit_json_record(
        &mut writer,
        "scanner_config",
        &json!({
            "worker_count": worker_count,
            "work_queue": bounded_queue_size,
            "event_queue": event_queue_size,
            "event_queue_unbounded": false,
            "split_negotiated_rates": negotiated_rate_chunk_size,
            "raw_chunk_bytes": raw_chunk_byte_limit,
            "read_buffer_bytes": READ_BUF_SIZE,
            "parse_in_workers": parse_in_workers,
            "local_dedupe_entries_per_kind_per_worker": DEFAULT_LOCAL_DEDUPE_ENTRIES,
            "raw_rate_byte_capture": parse_in_workers,
            "provider_refs_in_workers": true,
            "provider_ref_workers": provider_ref_worker_count,
            "provider_ref_queue": provider_ref_queue_size,
            "provider_ref_chunk_items": provider_ref_chunk_items,
            "provider_ref_raw_chunk_bytes": provider_ref_raw_chunk_byte_limit,
            "provider_source_record_max_bytes": PROVIDER_SOURCE_RECORD_MAX_BYTES,
            "top_level_byte_scan": true,
            "top_level_byte_scan_requested": true,
            "top_level_byte_scan_selected": true,
            "top_level_byte_scan_fallback_reason": Value::Null,
            "execution_mode": if indexed_reorder_used {
                "parallel_top_level_bytes_indexed_reorder"
            } else if plain_reorder_used {
                "parallel_top_level_bytes_plain_range_reorder"
            } else {
                "parallel_top_level_bytes"
            },
            "decompression": if rapidgzip_config.enabled { "rapidgzip" } else { "flate2" },
            "rapidgzip_threads": if rapidgzip_config.enabled {
                Some(rapidgzip_config.decoder_threads)
            } else {
                None
            },
            "provider_reference_order": provider_reference_order_label,
            "rapidgzip_index_bytes": indexed_reorder_bytes,
            "rapidgzip_index_threads": indexed_reorder_decoder_threads,
            "indexed_range_producers_requested": indexed_range_producers_requested,
            "indexed_range_producers_selected": indexed_range_producers_selected,
            "indexed_range_decoder_threads_selected": indexed_range_decoder_threads_selected,
            "indexed_range_count": indexed_range_count,
            "indexed_ranges": indexed_range_config_payload,
            "indexed_range_coverage_bytes": indexed_range_coverage_bytes,
            "indexed_range_coverage_object_count": indexed_range_coverage_objects,
            "plain_range_reorder": plain_reorder_used,
            "plain_provider_range_offset": plain_provider_range_offset,
            "plain_provider_range_bytes": plain_provider_range_bytes,
            "plain_in_network_range_offset": plain_in_network_range_offset,
            "plain_in_network_range_bytes": plain_in_network_range_bytes,
            "plain_in_network_object_count": plain_in_network_object_count,
            "full_decompression_passes": if indexed_reorder_used { 2 } else { 1 },
            "order_probe_partial_pass": provider_reference_order_label != "missing",
            "order_detection_seconds": preflight_metrics.order_detection_seconds,
            "order_detection_compressed_bytes": preflight_metrics.order_detection_compressed_bytes,
            "order_detection_compressed_mib_s": preflight_metrics.compressed_mib_s(),
            "raw_buffer_recycling": true,
            "provider_map_merge": "ordered_pairwise_parallel",
            "scanner_metric_contract_version": 2,
            "snapshot_arch": REQUIRED_SNAPSHOT_ARCH,
            "storage_generation": REQUIRED_STORAGE_GENERATION,
            "serving_row_semantics": "source_multiset_v1",
            "group_negotiated_rate_chunks": false,
            "factor_mode": factor_mode,
            "provider_graph_v4_factor_mode": factor_mode,
            "provider_graph_v4_factor_cache_max_bytes": provider_graph_v4_factor_cache.max_estimated_bytes,
            "provider_graph_v4_inline_transform_cache_max_bytes": provider_graph_v4_factor_cache.inline_transforms.snapshot().max_estimated_bytes,
            "provider_npi_sidecar": copy_paths.manifest_provider_npi_sidecar.is_some(),
            "price_forward_sidecar": copy_paths.manifest_price_forward_sidecar.is_some(),
            "serving_run_format": SERVING_RUN_FORMAT,
            "serving_run_version": SERVING_RUN_FORMAT_VERSION,
            "serving_run_partition_count": DEFAULT_V3_SERVING_RUN_PARTITIONS,
            "serving_run_partition_buffer_bytes": DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES,
            "panic_strategy": "unwind",
        }),
    )?;
    writer.flush()?;

    let provider_ref_paths = copy_paths.for_provider_refs();
    let (provider_tx, mut provider_handles) = spawn_provider_ref_workers(
        provider_ref_worker_count,
        provider_ref_queue_size,
        ProviderRefWorkerConfig {
            dedupe: Arc::clone(&dedupe),
            source_witness: Arc::clone(&context.source_witness),
            manifest_sidecars: None,
            copy_paths: CopyPathConfig::default(),
            rotate_bytes: compact_copy_rotate_bytes,
            queue_bytes: Arc::clone(&provider_ref_raw_chunk_stats.queue_bytes),
            recycle_tx: Some(provider_ref_recycle_tx),
            allow_empty_npi_tin_only: factor_mode,
        },
    );
    let mut raw_refs = provider_ref_raw_chunk_stats.allocate_chunk(
        provider_ref_chunk_items,
        provider_ref_raw_chunk_byte_limit.min(READ_BUF_SIZE),
    );
    let provider_refs_started_at = Instant::now();
    let provider_refs_compressed_started_at = compressed_bytes_read.load(Ordering::Relaxed);

    let mut buffer = vec![0u8; READ_BUF_SIZE];
    let mut depth: usize = 0;
    let mut in_provider_refs = false;
    let mut active_array_depth: usize = 0;
    let mut capture_depth: usize = 0;
    let mut capture_start: usize = 0;
    let mut provider_capture_started_at: Option<Instant> = None;
    let mut in_string = false;
    let mut escape = false;
    let mut top_level_key_buffer = Vec::with_capacity(32);
    let mut capturing_top_level_key = false;
    let mut candidate_key: Option<CompactTopLevelArrayKey> = None;
    let mut pending_key: Option<CompactTopLevelArrayKey> = None;

    loop {
        let read = match reader.read(&mut buffer) {
            Ok(read) => read,
            Err(error) => {
                drop(provider_tx);
                match join_provider_ref_workers(&mut writer, std::mem::take(&mut provider_handles))
                {
                    Ok(joined_provider_refs) => {
                        for event in joined_provider_refs.events {
                            copy_file_event_gate.publish(&mut writer, event)?;
                        }
                    }
                    Err(cleanup_error) => {
                        eprintln!("PTG2_SCANNER_PROVIDER_CLEANUP_FAILED\terror={cleanup_error}");
                    }
                }
                drain_copy_file_events(&event_rx, &mut writer, &mut copy_file_event_gate)?;
                writer.flush()?;
                return Err(error);
            }
        };
        if read == 0 {
            break;
        }
        for (idx, &byte) in buffer[..read].iter().enumerate() {
            if capture_depth > 0 {
                validate_provider_source_capture_append(raw_refs.byte_len(), capture_start)?;
                raw_refs.bytes.push(byte);
            }

            if in_string {
                if escape {
                    if capturing_top_level_key {
                        top_level_key_buffer.push(byte);
                    }
                    escape = false;
                } else if byte == b'\\' {
                    if capturing_top_level_key {
                        top_level_key_buffer.push(byte);
                    }
                    escape = true;
                } else if byte == b'"' {
                    in_string = false;
                    if capturing_top_level_key {
                        candidate_key = match top_level_key_buffer.as_slice() {
                            b"provider_references" => {
                                Some(CompactTopLevelArrayKey::ProviderReferences)
                            }
                            b"in_network" => Some(CompactTopLevelArrayKey::InNetwork),
                            _ => None,
                        };
                        capturing_top_level_key = false;
                    }
                } else if capturing_top_level_key {
                    top_level_key_buffer.push(byte);
                }
                continue;
            }

            if byte == b'"' {
                in_string = true;
                escape = false;
                if depth == 1 && !in_provider_refs && capture_depth == 0 {
                    top_level_key_buffer.clear();
                    capturing_top_level_key = true;
                } else {
                    capturing_top_level_key = false;
                }
                continue;
            }

            if let Some(candidate) = candidate_key.take() {
                if byte.is_ascii_whitespace() {
                    candidate_key = Some(candidate);
                    continue;
                }
                if byte == b':' {
                    pending_key = Some(candidate);
                    continue;
                }
            }

            if let Some(pending) = pending_key.take() {
                if byte.is_ascii_whitespace() {
                    pending_key = Some(pending);
                    continue;
                }
                if byte == b'['
                    && depth == 1
                    && matches!(pending, CompactTopLevelArrayKey::ProviderReferences)
                {
                    depth += 1;
                    in_provider_refs = true;
                    active_array_depth = depth;
                    provider_capture_started_at = Some(Instant::now());
                    continue;
                }
                if byte == b'['
                    && depth == 1
                    && matches!(pending, CompactTopLevelArrayKey::InNetwork)
                {
                    if !raw_refs.is_empty() {
                        provider_ref_raw_chunk_stats
                            .record_capture_batch(provider_capture_started_at.take());
                        provider_ref_raw_chunk_stats.record(raw_refs.len(), raw_refs.byte_len());
                        let batch = provider_ref_raw_chunk_stats.take_filled_chunk(
                            &mut raw_refs,
                            provider_ref_chunk_items,
                            provider_ref_raw_chunk_byte_limit,
                        );
                        send_provider_ref_batch(
                            &provider_tx,
                            &event_rx,
                            &mut writer,
                            &mut provider_ref_producer_blocked_micros,
                            &mut provider_ref_raw_chunk_stats,
                            &mut copy_file_event_gate,
                            batch,
                        )?;
                    }
                    drop(provider_tx);
                    provider_capture_seconds += provider_refs_started_at.elapsed().as_secs_f64();
                    provider_capture_compressed_bytes = compressed_bytes_read
                        .load(Ordering::Relaxed)
                        .saturating_sub(provider_refs_compressed_started_at);
                    let mut joined_provider_refs = join_provider_ref_workers(
                        &mut writer,
                        std::mem::take(&mut provider_handles),
                    )?;
                    context.source_witness.seal_provider_sources()?;
                    let provider_definition_output_started_at = Instant::now();
                    let provider_definition_outputs = emit_provider_definition_outputs(
                        &joined_provider_refs.provider_map,
                        provider_ref_worker_count,
                        &provider_ref_paths,
                        compact_copy_rotate_bytes,
                        ProviderRefBatchContext {
                            dedupe: &dedupe,
                            source_witness: &context.source_witness,
                            manifest_sidecars: manifest_sidecars.as_ref(),
                            allow_empty_npi_tin_only: factor_mode,
                            defer_definition_outputs: false,
                        },
                    )?;
                    provider_definition_output_seconds += provider_definition_output_started_at
                        .elapsed()
                        .as_secs_f64();
                    provider_worker_join_seconds += joined_provider_refs.worker_join_seconds;
                    provider_map_merge_seconds += joined_provider_refs.map_merge_seconds;
                    provider_refs_seconds += provider_capture_seconds
                        + joined_provider_refs.worker_join_seconds
                        + joined_provider_refs.map_merge_seconds
                        + provider_definition_output_seconds;
                    provider_worker_metrics = joined_provider_refs.worker_metrics;
                    for output in provider_definition_outputs {
                        if let Some(metrics) = provider_worker_metrics
                            .iter_mut()
                            .find(|metrics| metrics.worker_id == output.worker_id)
                        {
                            metrics.elapsed_micros =
                                metrics.elapsed_micros.saturating_add(output.elapsed_micros);
                        }
                        joined_provider_refs.events.extend(output.events);
                    }
                    drain_copy_file_events(&event_rx, &mut writer, &mut copy_file_event_gate)?;
                    for event in joined_provider_refs.events {
                        copy_file_event_gate.publish(&mut writer, event)?;
                    }
                    writer.flush()?;

                    let provider_group_conflicts = joined_provider_refs.provider_group_conflicts;
                    let conflicting_provider_refs = Arc::new(provider_group_conflicts.keys());
                    let mut provider_map = joined_provider_refs.provider_map;
                    record_and_clear_provider_identifier_quarantine(&mut provider_map, &dedupe)?;
                    let provider_map = Arc::new(provider_map);
                    let mut handles = Vec::with_capacity(worker_count);
                    for worker_id in 0..worker_count {
                        let worker_rx = rx.clone();
                        let worker_event_tx = event_tx.clone();
                        let worker_provider_map = Arc::clone(&provider_map);
                        let worker_provider_group_conflicts =
                            Arc::clone(&conflicting_provider_refs);
                        let worker_dedupe = Arc::clone(&dedupe);
                        let worker_manifest_sidecars = manifest_sidecars.as_ref().map(Arc::clone);
                        let worker_copy_paths = copy_paths.clone();
                        let worker_context = context.clone();
                        let worker_provider_graph_v4_factor_cache =
                            Arc::clone(&provider_graph_v4_factor_cache);
                        let worker_queue_bytes = Arc::clone(&raw_chunk_stats.queue_bytes);
                        let worker_recycle_tx = raw_recycle_tx.clone();
                        let worker_cancelled = Arc::clone(&indexed_cancelled);
                        handles.push((
                            worker_id,
                            thread::spawn(move || {
                                let result = panic::catch_unwind(AssertUnwindSafe(|| {
                                    compact_worker_loop(
                                        worker_id,
                                        worker_rx,
                                        CompactWorkerConfig {
                                            event_tx: worker_event_tx,
                                            provider_map: worker_provider_map,
                                            provider_group_conflicts:
                                                worker_provider_group_conflicts,
                                            dedupe: worker_dedupe,
                                            manifest_sidecars: worker_manifest_sidecars,
                                            queue_bytes: worker_queue_bytes,
                                            recycle_tx: Some(worker_recycle_tx),
                                            copy_paths: worker_copy_paths,
                                            rotate_bytes: compact_copy_rotate_bytes,
                                            context: worker_context,
                                            provider_graph_v4_factor_cache:
                                                worker_provider_graph_v4_factor_cache,
                                            provider_graph_v4_factor_mode: factor_mode,
                                        },
                                    )
                                }));
                                match result {
                                    Ok(Ok(events)) => Ok(events),
                                    Ok(Err(err)) => {
                                        worker_cancelled.store(true, Ordering::Release);
                                        Err(err)
                                    }
                                    Err(payload) => {
                                        worker_cancelled.store(true, Ordering::Release);
                                        let message = panic_payload_message(payload.as_ref());
                                        Err(io::Error::other(format!(
                                            "compact worker {worker_id} panicked: {message}"
                                        )))
                                    }
                                }
                            }),
                        ));
                    }
                    drop(rx);

                    let mut prefix = Vec::with_capacity(read.saturating_sub(idx) + 1);
                    prefix.push(b'[');
                    prefix.extend_from_slice(&buffer[idx + 1..read]);
                    let in_network_started_at = Instant::now();
                    let in_network_compressed_started_at =
                        compressed_bytes_read.load(Ordering::Relaxed);
                    let producer_error: Option<io::Error>;
                    if let Some(reorder) = indexed_reorder.as_ref() {
                        let mut prefixed_reader = PrefixReader::new(prefix, reader);
                        drain_reader_to_eof(&mut prefixed_reader)?;
                        let mut producer_handles =
                            Vec::with_capacity(reorder.in_network_ranges.len());
                        let (producer_result_tx, producer_result_rx) =
                            unbounded::<(usize, io::Result<IndexedRangeProducerOutput>)>();
                        let mut object_ordinal_base = 0u64;
                        for (range_id, range) in
                            reorder.in_network_ranges.iter().copied().enumerate()
                        {
                            let mut range_rapidgzip_config = rapidgzip_config.clone();
                            range_rapidgzip_config.decoder_threads =
                                indexed_range_decoder_threads[range_id];
                            let producer_config = IndexedRangeProducerConfig {
                                path: path.to_path_buf(),
                                rapidgzip_config: range_rapidgzip_config,
                                index_path: reorder.index.path.clone(),
                                range_id,
                                range,
                                object_ordinal_base,
                                tx: tx.clone(),
                                cancelled: Arc::clone(&indexed_cancelled),
                                queue_bytes: Arc::clone(&raw_chunk_stats.queue_bytes),
                                recycle_rx: raw_chunk_stats
                                    .recycle_rx
                                    .as_ref()
                                    .expect("raw chunk recycling is enabled")
                                    .clone(),
                                progress: Arc::clone(&indexed_producer_progress),
                                enqueue_options: InNetworkEnqueueOptions {
                                    chunk_size: negotiated_rate_chunk_size,
                                    raw_chunk_byte_limit,
                                    parse_in_workers,
                                    object_ordinal: 0,
                                },
                            };
                            object_ordinal_base =
                                object_ordinal_base.saturating_add(range.object_count);
                            let producer_cancelled = Arc::clone(&indexed_cancelled);
                            let range_result_tx = producer_result_tx.clone();
                            producer_handles.push((
                                range_id,
                                thread::spawn(move || {
                                    let result = panic::catch_unwind(AssertUnwindSafe(|| {
                                        produce_indexed_in_network_range(producer_config)
                                    }));
                                    let result = match result {
                                        Ok(Ok(output)) => Ok(output),
                                        Ok(Err(error)) => {
                                            producer_cancelled.store(true, Ordering::Release);
                                            Err(error)
                                        }
                                        Err(payload) => {
                                            producer_cancelled.store(true, Ordering::Release);
                                            Err(io::Error::other(format!(
                                                "indexed range producer panicked: {}",
                                                panic_payload_message(payload.as_ref())
                                            )))
                                        }
                                    };
                                    let _ = range_result_tx.send((range_id, result));
                                }),
                            ));
                        }
                        drop(producer_result_tx);
                        let expected_results = producer_handles.len();
                        let mut received_results = 0usize;
                        let mut producer_failures = Vec::new();
                        let mut last_reported_objects = 0u64;
                        let mut last_progress_emitted_at = Instant::now();
                        while received_results < expected_results {
                            match producer_result_rx.recv_timeout(Duration::from_millis(250)) {
                                Ok((_range_id, Ok(output))) => {
                                    indexed_range_metrics.push(output);
                                    received_results += 1;
                                }
                                Ok((range_id, Err(error))) => {
                                    producer_failures.push((range_id, error));
                                    received_results += 1;
                                }
                                Err(RecvTimeoutError::Timeout) => {}
                                Err(RecvTimeoutError::Disconnected) => {
                                    indexed_cancelled.store(true, Ordering::Release);
                                    producer_failures.push((
                                        usize::MAX,
                                        io::Error::new(
                                            io::ErrorKind::BrokenPipe,
                                            format!(
                                                "indexed producer result channel closed after {received_results} of {expected_results} results"
                                            ),
                                        ),
                                    ));
                                    break;
                                }
                            }
                            drain_copy_file_events(
                                &event_rx,
                                &mut writer,
                                &mut copy_file_event_gate,
                            )?;
                            let completed_objects = indexed_producer_progress
                                .completed_objects
                                .load(Ordering::Acquire)
                                .min(indexed_range_coverage_objects);
                            if received_results < expected_results
                                && completed_objects < indexed_range_coverage_objects
                                && (completed_objects != last_reported_objects
                                    || last_progress_emitted_at.elapsed() >= Duration::from_secs(1))
                            {
                                emit_indexed_range_progress(
                                    path,
                                    indexed_range_coverage_objects,
                                    &indexed_producer_progress,
                                    in_network_started_at,
                                    false,
                                );
                                last_reported_objects = completed_objects;
                                last_progress_emitted_at = Instant::now();
                            }
                        }
                        for (range_id, handle) in producer_handles {
                            if let Err(payload) = handle.join() {
                                indexed_cancelled.store(true, Ordering::Release);
                                producer_failures.push((
                                    range_id,
                                    io::Error::other(format!(
                                        "indexed range producer join panicked: {}",
                                        panic_payload_message(payload.as_ref())
                                    )),
                                ));
                            }
                        }
                        drain_copy_file_events(&event_rx, &mut writer, &mut copy_file_event_gate)?;
                        producer_failures.sort_by_key(|(range_id, error)| {
                            (error.kind() == io::ErrorKind::Interrupted, *range_id)
                        });
                        producer_error =
                            producer_failures
                                .into_iter()
                                .next()
                                .map(|(range_id, error)| {
                                    if range_id == usize::MAX {
                                        error
                                    } else {
                                        io::Error::new(
                                            error.kind(),
                                            format!(
                                                "indexed range producer {range_id} failed: {error}"
                                            ),
                                        )
                                    }
                                });
                        indexed_range_metrics.sort_unstable_by_key(|metrics| metrics.range_id);
                        for metrics in &indexed_range_metrics {
                            raw_chunk_stats.merge_from(&metrics.raw_chunk_stats);
                            producer_blocked_micros =
                                producer_blocked_micros.saturating_add(metrics.blocked_micros);
                            *object_counts.entry("in_network".to_string()).or_insert(0) +=
                                metrics.range.object_count;
                            if let Some(semantic_progress) = semantic_progress.as_ref() {
                                semantic_progress.record_in_network_objects_completed(
                                    metrics.range.object_count,
                                );
                            }
                            *object_counts
                                .entry("negotiated_rates".to_string())
                                .or_insert(0) += metrics.rate_count;
                        }
                    } else {
                        let producer_result = (|| -> io::Result<()> {
                            let rate_reader: Box<dyn Read> = if let Some(reorder) =
                                plain_reorder.as_ref()
                            {
                                let mut provider_range_reader = PrefixReader::new(prefix, reader);
                                drain_reader_to_eof(&mut provider_range_reader)?;
                                let range_reader = open_plain_range_json_reader(
                                    path,
                                    reorder.in_network.offset,
                                    reorder.in_network.length,
                                    Arc::clone(&compressed_bytes_read),
                                )?;
                                Box::new(WrappedIndexedRangeReader::new(
                                    range_reader,
                                    reorder.in_network.length,
                                    br#"{"in_network":"#,
                                    b"}",
                                ))
                            } else {
                                let array_and_suffix = PrefixReader::new(prefix, reader);
                                Box::new(PrefixReader::new(
                                    br#"{"in_network":"#.to_vec(),
                                    array_and_suffix,
                                ))
                            };
                            if parse_in_workers {
                                let mut byte_reader = BufferedJsonByteReader::new(rate_reader);
                                byte_reader.expect_byte(b'{')?;
                                let mut name_bytes = Vec::with_capacity(16);
                                let mut decoded_name = String::new();
                                let name = byte_reader
                                    .read_string_name(&mut name_bytes, &mut decoded_name)?;
                                if name != "in_network" {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "synthetic rate object must start with in_network",
                                    ));
                                }
                                byte_reader.expect_byte(b':')?;
                                byte_reader.expect_byte(b'[')?;
                                let mut first_item = true;
                                while next_array_value(&mut byte_reader, &mut first_item)? {
                                    let mut enqueue_io = InNetworkEnqueueIo {
                                        tx: &tx,
                                        event_rx: &event_rx,
                                        writer: &mut writer,
                                        copy_file_event_gate: &mut copy_file_event_gate,
                                        cancelled: Some(&indexed_cancelled),
                                        producer_blocked_micros: &mut producer_blocked_micros,
                                        raw_chunk_stats: &mut raw_chunk_stats,
                                    };
                                    let rate_count = enqueue_in_network_raw_byte_scan(
                                        &mut byte_reader,
                                        &mut enqueue_io,
                                        InNetworkEnqueueOptions {
                                            chunk_size: negotiated_rate_chunk_size,
                                            raw_chunk_byte_limit,
                                            parse_in_workers,
                                            object_ordinal: *object_counts
                                                .get("in_network")
                                                .unwrap_or(&0),
                                        },
                                    )?;
                                    drain_copy_file_events(
                                        &event_rx,
                                        &mut writer,
                                        &mut copy_file_event_gate,
                                    )?;
                                    *object_counts.entry("in_network".to_string()).or_insert(0) +=
                                        1;
                                    if let Some(semantic_progress) = semantic_progress.as_ref() {
                                        semantic_progress.record_in_network_object_completed();
                                    }
                                    *object_counts
                                        .entry("negotiated_rates".to_string())
                                        .or_insert(0) += rate_count;
                                    let bytes = compressed_bytes_read.load(Ordering::Relaxed);
                                    let objects: u64 = object_counts.values().sum();
                                    if progress_bytes_interval > 0 && bytes >= next_progress_bytes {
                                        emit_progress(
                                            path,
                                            total_bytes,
                                            &compressed_bytes_read,
                                            &object_counts,
                                            started_at,
                                            false,
                                        );
                                        while bytes >= next_progress_bytes {
                                            next_progress_bytes += progress_bytes_interval;
                                        }
                                    } else if progress_objects_interval > 0
                                        && objects >= next_progress_objects
                                    {
                                        emit_progress(
                                            path,
                                            total_bytes,
                                            &compressed_bytes_read,
                                            &object_counts,
                                            started_at,
                                            false,
                                        );
                                        while objects >= next_progress_objects {
                                            next_progress_objects += progress_objects_interval;
                                        }
                                    }
                                }
                                validate_compact_rate_object_suffix(
                                    byte_reader.into_unread_reader(),
                                )?;
                            } else {
                                let mut json_reader = buffered_json_reader(rate_reader);
                                json_reader.begin_object().map_err(to_io_error)?;
                                let name = json_reader.next_name_owned().map_err(to_io_error)?;
                                if name != "in_network" {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "synthetic rate object must start with in_network",
                                    ));
                                }
                                json_reader.begin_array().map_err(to_io_error)?;
                                while json_reader.has_next().map_err(to_io_error)? {
                                    let mut enqueue_io = InNetworkEnqueueIo {
                                        tx: &tx,
                                        event_rx: &event_rx,
                                        writer: &mut writer,
                                        copy_file_event_gate: &mut copy_file_event_gate,
                                        cancelled: Some(&indexed_cancelled),
                                        producer_blocked_micros: &mut producer_blocked_micros,
                                        raw_chunk_stats: &mut raw_chunk_stats,
                                    };
                                    let rate_count = enqueue_in_network_struson(
                                        &mut json_reader,
                                        &mut enqueue_io,
                                        InNetworkEnqueueOptions {
                                            chunk_size: negotiated_rate_chunk_size,
                                            raw_chunk_byte_limit,
                                            parse_in_workers,
                                            object_ordinal: *object_counts
                                                .get("in_network")
                                                .unwrap_or(&0),
                                        },
                                    )?;
                                    drain_copy_file_events(
                                        &event_rx,
                                        &mut writer,
                                        &mut copy_file_event_gate,
                                    )?;
                                    *object_counts.entry("in_network".to_string()).or_insert(0) +=
                                        1;
                                    if let Some(semantic_progress) = semantic_progress.as_ref() {
                                        semantic_progress.record_in_network_object_completed();
                                    }
                                    *object_counts
                                        .entry("negotiated_rates".to_string())
                                        .or_insert(0) += rate_count;
                                    let bytes = compressed_bytes_read.load(Ordering::Relaxed);
                                    let objects: u64 = object_counts.values().sum();
                                    if progress_bytes_interval > 0 && bytes >= next_progress_bytes {
                                        emit_progress(
                                            path,
                                            total_bytes,
                                            &compressed_bytes_read,
                                            &object_counts,
                                            started_at,
                                            false,
                                        );
                                        while bytes >= next_progress_bytes {
                                            next_progress_bytes += progress_bytes_interval;
                                        }
                                    } else if progress_objects_interval > 0
                                        && objects >= next_progress_objects
                                    {
                                        emit_progress(
                                            path,
                                            total_bytes,
                                            &compressed_bytes_read,
                                            &object_counts,
                                            started_at,
                                            false,
                                        );
                                        while objects >= next_progress_objects {
                                            next_progress_objects += progress_objects_interval;
                                        }
                                    }
                                }
                                json_reader.end_array().map_err(to_io_error)?;
                                finish_compact_rate_object(json_reader, true, true)?;
                            }
                            Ok(())
                        })();
                        producer_error =
                            capture_producer_error(&indexed_cancelled, producer_result);
                    }
                    in_network_enqueue_seconds += in_network_started_at.elapsed().as_secs_f64();
                    in_network_compressed_bytes = if indexed_reorder_used {
                        indexed_range_metrics
                            .iter()
                            .map(|metrics| metrics.compressed_bytes)
                            .max()
                            .unwrap_or(0)
                    } else {
                        compressed_bytes_read
                            .load(Ordering::Relaxed)
                            .saturating_sub(in_network_compressed_started_at)
                    };

                    if let Some(diagnostic) = producer_error
                        .as_ref()
                        .and_then(primary_producer_failure_diagnostic)
                    {
                        eprintln!("{diagnostic}");
                    }
                    drop(tx);
                    drop(event_tx);
                    let worker_join_started_at = Instant::now();
                    drain_copy_file_events_until_workers_finish(
                        &event_rx,
                        &handles,
                        &mut writer,
                        &mut copy_file_event_gate,
                    )?;
                    let mut worker_error: Option<io::Error> = None;
                    let mut copy_file_events = Vec::new();
                    for (worker_id, handle) in handles {
                        match handle.join() {
                            Ok(Ok(mut output)) => {
                                copy_file_events.append(&mut output.events);
                                invalid_price_exclusions
                                    .append(&mut output.invalid_price_exclusions);
                                invalid_price_emptied_rates = invalid_price_emptied_rates
                                    .checked_add(output.invalid_price_emptied_rates)
                                    .ok_or_else(|| {
                                        io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            "invalid price emptied-rate count overflow",
                                        )
                                    })?;
                                compact_worker_metrics.push(output.metrics);
                            }
                            Ok(Err(err)) => {
                                let message = err.to_string();
                                emit_worker_failure(&mut writer, worker_id, "error", &message)?;
                                if worker_error.is_none() {
                                    worker_error = Some(err);
                                }
                            }
                            Err(payload) => {
                                let message = panic_payload_message(payload.as_ref());
                                emit_worker_failure(&mut writer, worker_id, "panic", &message)?;
                                if worker_error.is_none() {
                                    worker_error = Some(io::Error::other(format!(
                                        "compact worker {worker_id} panicked: {message}"
                                    )));
                                }
                            }
                        }
                    }
                    worker_join_seconds += worker_join_started_at.elapsed().as_secs_f64();
                    compact_worker_metrics.sort_unstable_by_key(|metrics| metrics.worker_id);
                    if copy_paths.manifest_only {
                        dedupe.record_unmeasured_serving_rates(
                            compact_worker_metrics
                                .iter()
                                .map(|metrics| metrics.serving_run_rows)
                                .sum(),
                        );
                    }
                    drain_copy_file_events(&event_rx, &mut writer, &mut copy_file_event_gate)?;
                    for event in copy_file_events {
                        copy_file_event_gate.publish(&mut writer, event)?;
                    }
                    writer.flush()?;
                    if let Some(err) = compact_pipeline_error(worker_error, producer_error) {
                        return Err(err);
                    }
                    let invalid_price_exclusion_evidence =
                        match context.invalid_price_exclusion.as_deref() {
                            Some(policy) => policy.validate_observed(
                                invalid_price_exclusions,
                                invalid_price_emptied_rates,
                            )?,
                            None if invalid_price_exclusions.is_empty()
                                && invalid_price_emptied_rates == 0 =>
                            {
                                Value::Null
                            }
                            None => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "invalid price exclusions require an exact expectation",
                                ));
                            }
                        };
                    copy_file_event_gate.release(&mut writer)?;
                    if plain_reorder_used {
                        let completed_objects =
                            object_counts.get("in_network").copied().unwrap_or(0);
                        if completed_objects != plain_in_network_object_count {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!(
                                    "plain reordered in-network scan completed {completed_objects} objects, expected {plain_in_network_object_count}"
                                ),
                            ));
                        }
                    }
                    emit_dedupe_summary(&dedupe, &object_counts);
                    emit_provider_group_tax_identity_sidecars(&mut writer, &copy_paths, &dedupe)?;
                    if let Some(sidecars) = manifest_sidecars.as_ref() {
                        let sidecar_finalize_started_at = Instant::now();
                        let sidecar_lock_started_at = Instant::now();
                        let mut sidecars = sidecars.lock().unwrap();
                        sidecar_finalize_lock_wait_seconds +=
                            sidecar_lock_started_at.elapsed().as_secs_f64();
                        emit_configured_manifest_sidecars(
                            &mut writer,
                            &copy_paths,
                            Some(&mut sidecars),
                            semantic_progress.as_ref().map(Arc::clone),
                        )?;
                        sidecar_merge_write_seconds +=
                            sidecar_finalize_started_at.elapsed().as_secs_f64();
                    }
                    emit_json_record(
                        &mut writer,
                        "dedupe_summary",
                        &dedupe_summary_payload(&dedupe, &object_counts),
                    )?;
                    let elapsed_seconds = started_at.elapsed().as_secs_f64();
                    let scan_compressed_bytes = compressed_bytes_read.load(Ordering::Relaxed);
                    let producer_blocked_seconds = seconds_from_micros(producer_blocked_micros);
                    let producer_nonblocked_seconds =
                        (in_network_enqueue_seconds - producer_blocked_seconds).max(0.0);
                    let producer_backpressure_pct = if in_network_enqueue_seconds > 0.0 {
                        producer_blocked_seconds * 100.0 / in_network_enqueue_seconds
                    } else {
                        0.0
                    };
                    let provider_parse_seconds: f64 = provider_worker_metrics
                        .iter()
                        .map(|metrics| seconds_from_micros(metrics.parse_micros))
                        .sum();
                    let provider_transform_seconds: f64 = provider_worker_metrics
                        .iter()
                        .map(|metrics| seconds_from_micros(metrics.transform_micros))
                        .sum();
                    let provider_write_seconds: f64 = provider_worker_metrics
                        .iter()
                        .map(|metrics| seconds_from_micros(metrics.write_micros))
                        .sum();
                    let worker_sidecar_lock_wait_seconds: f64 = compact_worker_metrics
                        .iter()
                        .map(|metrics| seconds_from_micros(metrics.sidecar_lock_wait_micros))
                        .sum();
                    emit_json_record(
                        &mut writer,
                        "scanner_summary",
                        &scanner_summary_with_v4_empty_npi_audit(
                            json!({
                                "invalid_price_exclusion": invalid_price_exclusion_evidence,
                                "provider_identifier_quarantine": provider_identifier_quarantine_payload(
                                    &provider_map,
                                    dedupe.provider_identifier_quarantine()?,
                                    &provider_group_conflicts,
                                    context.source_witness.raw_source_sha256(),
                                )?,
                                "worker_count": worker_count,
                                "work_queue": bounded_queue_size,
                                "event_queue": event_queue_size,
                                "event_queue_unbounded": false,
                                "split_negotiated_rates": negotiated_rate_chunk_size,
                                "raw_chunk_bytes": raw_chunk_byte_limit,
                                "raw_chunk_count": raw_chunk_stats.chunk_count,
                                "raw_chunk_total_bytes": raw_chunk_stats.total_bytes,
                                "raw_chunk_max_bytes": raw_chunk_stats.max_bytes,
                                "raw_chunk_max_rates": raw_chunk_stats.max_rates,
                                "raw_buffer_allocations": raw_chunk_stats.buffer_allocations,
                                "raw_buffer_reuses": raw_chunk_stats.buffer_reuses,
                                "work_queue_high_water": raw_chunk_stats.queue_high_water,
                                "work_queue_blocked_sends": raw_chunk_stats.queue_blocked_sends,
                                "peak_queued_bytes": raw_chunk_stats.queue_bytes.peak_bytes(),
                                "queued_bytes_at_finish": raw_chunk_stats.queue_bytes.current_bytes(),
                                "producer_byte_framing_seconds": seconds_from_micros(raw_chunk_stats.framing_micros),
                                "producer_byte_capture_seconds": seconds_from_micros(raw_chunk_stats.capture_micros),
                                "producer_byte_capture_bytes": raw_chunk_stats.total_bytes,
                                "producer_byte_capture_timing_granularity": "raw_chunk",
                                "provider_ref_raw_chunk_count": provider_ref_raw_chunk_stats.chunk_count,
                                "provider_ref_raw_chunk_total_bytes": provider_ref_raw_chunk_stats.total_bytes,
                                "provider_ref_raw_chunk_max_bytes": provider_ref_raw_chunk_stats.max_bytes,
                                "provider_ref_raw_chunk_max_items": provider_ref_raw_chunk_stats.max_rates,
                                "provider_ref_buffer_allocations": provider_ref_raw_chunk_stats.buffer_allocations,
                                "provider_ref_buffer_reuses": provider_ref_raw_chunk_stats.buffer_reuses,
                                "provider_ref_queue_high_water": provider_ref_raw_chunk_stats.queue_high_water,
                                "provider_ref_queue_blocked_sends": provider_ref_raw_chunk_stats.queue_blocked_sends,
                                "provider_ref_peak_queued_bytes": provider_ref_raw_chunk_stats.queue_bytes.peak_bytes(),
                                "provider_ref_queued_bytes_at_finish": provider_ref_raw_chunk_stats.queue_bytes.current_bytes(),
                                "provider_capture_bytes": provider_ref_raw_chunk_stats.total_bytes,
                                "provider_capture_seconds": provider_capture_seconds,
                                "provider_capture_compressed_bytes": provider_capture_compressed_bytes,
                                "provider_capture_compressed_mib_s": compressed_mib_per_second(provider_capture_compressed_bytes, provider_capture_seconds),
                                "provider_parse_seconds": provider_parse_seconds,
                                "provider_transform_seconds": provider_transform_seconds,
                                "provider_write_seconds": provider_write_seconds,
                                "provider_worker_join_seconds": provider_worker_join_seconds,
                                "provider_map_merge_seconds": provider_map_merge_seconds,
                                "provider_definition_output_seconds": provider_definition_output_seconds,
                                "provider_workers": provider_worker_metrics.iter().map(ProviderRefWorkerMetrics::payload).collect::<Vec<_>>(),
                                "parse_in_workers": parse_in_workers,
                                "producer_blocked_micros": producer_blocked_micros,
                                "producer_blocked_seconds": producer_blocked_seconds,
                                "producer_nonblocked_seconds": producer_nonblocked_seconds,
                                "producer_backpressure_pct": producer_backpressure_pct,
                                "producer_raw_mib_s": compressed_mib_per_second(raw_chunk_stats.total_bytes, in_network_enqueue_seconds),
                                "producer_nonblocked_raw_mib_s": compressed_mib_per_second(raw_chunk_stats.total_bytes, producer_nonblocked_seconds),
                                "producer_nonblocked_compressed_mib_s": compressed_mib_per_second(in_network_compressed_bytes, producer_nonblocked_seconds),
                                "provider_ref_producer_blocked_micros": provider_ref_producer_blocked_micros,
                                "provider_refs_seconds": provider_refs_seconds,
                                "in_network_enqueue_seconds": in_network_enqueue_seconds,
                                "in_network_compressed_bytes": in_network_compressed_bytes,
                                "in_network_compressed_mib_s": compressed_mib_per_second(in_network_compressed_bytes, in_network_enqueue_seconds),
                                "worker_join_seconds": worker_join_seconds,
                                "worker_sidecar_lock_wait_seconds": worker_sidecar_lock_wait_seconds,
                                "sidecar_finalize_lock_wait_seconds": sidecar_finalize_lock_wait_seconds,
                                "sidecar_merge_write_seconds": sidecar_merge_write_seconds,
                                "typed_rate_parses": compact_worker_metrics.iter().map(|metrics| metrics.typed_rate_parses).sum::<u64>(),
                                "streaming_rate_parse_fallbacks": compact_worker_metrics.iter().map(|metrics| metrics.streaming_rate_parse_fallbacks).sum::<u64>(),
                                "local_price_set_dedupe_hits": compact_worker_metrics.iter().map(|metrics| metrics.local_price_set_dedupe_hits).sum::<u64>(),
                                "local_price_atom_dedupe_hits": compact_worker_metrics.iter().map(|metrics| metrics.local_price_atom_dedupe_hits).sum::<u64>(),
                                "local_provider_set_dedupe_hits": compact_worker_metrics.iter().map(|metrics| metrics.local_provider_set_dedupe_hits).sum::<u64>(),
                                "local_price_set_dedupe_resets": compact_worker_metrics.iter().map(|metrics| metrics.local_price_set_dedupe_resets).sum::<u64>(),
                                "local_price_atom_dedupe_resets": compact_worker_metrics.iter().map(|metrics| metrics.local_price_atom_dedupe_resets).sum::<u64>(),
                                "local_provider_set_dedupe_resets": compact_worker_metrics.iter().map(|metrics| metrics.local_provider_set_dedupe_resets).sum::<u64>(),
                                "serving_run_files": compact_worker_metrics.iter().map(|metrics| metrics.serving_run_files).sum::<u64>(),
                                "serving_run_rows": compact_worker_metrics.iter().map(|metrics| metrics.serving_run_rows).sum::<u64>(),
                                "serving_run_bytes": compact_worker_metrics.iter().map(|metrics| metrics.serving_run_bytes).sum::<u64>(),
                                "serving_code_dictionary_files": compact_worker_metrics.iter().map(|metrics| metrics.serving_code_dictionary_files).sum::<u64>(),
                                "serving_code_dictionary_rows": compact_worker_metrics.iter().map(|metrics| metrics.serving_code_dictionary_rows).sum::<u64>(),
                                "serving_code_dictionary_bytes": compact_worker_metrics.iter().map(|metrics| metrics.serving_code_dictionary_bytes).sum::<u64>(),
                                "factor_mode": factor_mode,
                                "provider_graph_v4_factor_mode": factor_mode,
                                "provider_graph_v4_reference_only_rates": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_reference_only_rates).sum::<u64>(),
                                "provider_graph_v4_inline_only_rates": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_inline_only_rates).sum::<u64>(),
                                "provider_graph_v4_mixed_rates": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_mixed_rates).sum::<u64>(),
                                "provider_graph_v4_factor_cache_hits": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_factor_cache_hits).sum::<u64>(),
                                "provider_graph_v4_factor_cache_misses": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_factor_cache_misses).sum::<u64>(),
                                "provider_graph_v4_factor_cache_resets": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_factor_cache_resets).sum::<u64>(),
                                "provider_graph_v4_npi_union_attempts": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_npi_union_attempts).sum::<u64>(),
                                "provider_graph_v4_flat_group_union_attempts": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_flat_group_union_attempts).sum::<u64>(),
                                "provider_graph_v4_factor_cache_entries": provider_graph_v4_factor_cache.snapshot().0,
                                "provider_graph_v4_factor_cache_estimated_bytes": provider_graph_v4_factor_cache.snapshot().1,
                                "provider_graph_v4_factor_cache_max_bytes": provider_graph_v4_factor_cache.snapshot().2,
                                "provider_graph_v4_inline_transform_cache_hits": provider_graph_v4_factor_cache.inline_transforms.snapshot().hits,
                                "provider_graph_v4_inline_transform_cache_misses": provider_graph_v4_factor_cache.inline_transforms.snapshot().misses,
                                "provider_graph_v4_inline_transform_cache_transforms": provider_graph_v4_factor_cache.inline_transforms.snapshot().transforms,
                                "provider_graph_v4_inline_transform_cache_evictions": provider_graph_v4_factor_cache.inline_transforms.snapshot().evictions,
                                "provider_graph_v4_inline_transform_cache_evicted_entries": provider_graph_v4_factor_cache.inline_transforms.snapshot().evicted_entries,
                                "provider_graph_v4_inline_transform_cache_bypasses": provider_graph_v4_factor_cache.inline_transforms.snapshot().bypasses,
                                "provider_graph_v4_inline_transform_cache_entries": provider_graph_v4_factor_cache.inline_transforms.snapshot().entries,
                                "provider_graph_v4_inline_transform_cache_estimated_bytes": provider_graph_v4_factor_cache.inline_transforms.snapshot().estimated_bytes,
                                "provider_graph_v4_inline_transform_cache_peak_estimated_bytes": provider_graph_v4_factor_cache.inline_transforms.snapshot().peak_estimated_bytes,
                                "provider_graph_v4_inline_transform_cache_max_bytes": provider_graph_v4_factor_cache.inline_transforms.snapshot().max_estimated_bytes,
                                "workers": compact_worker_metrics.iter().map(CompactWorkerMetrics::payload).collect::<Vec<_>>(),
                                "top_level_byte_scan": true,
                                "top_level_byte_scan_selected": true,
                                "decompression": if rapidgzip_config.enabled { "rapidgzip" } else { "flate2" },
                                "rapidgzip_threads": if rapidgzip_config.enabled {
                                    Some(rapidgzip_config.decoder_threads)
                                } else {
                                    None
                                },
                                "provider_reference_order": provider_reference_order_label,
                                "rapidgzip_index_bytes": indexed_reorder_bytes,
                                "rapidgzip_index_threads": indexed_reorder_decoder_threads,
                            "indexed_range_producers_requested": indexed_range_producers_requested,
                            "indexed_range_producers_selected": indexed_range_producers_selected,
                                "indexed_range_decoder_threads_selected": indexed_range_decoder_threads_selected,
                                "indexed_range_count": indexed_range_count,
                                "indexed_ranges": indexed_range_metrics.iter().map(IndexedRangeProducerOutput::payload).collect::<Vec<_>>(),
                                "indexed_range_coverage_bytes": indexed_range_coverage_bytes,
                                "indexed_range_coverage_object_count": indexed_range_coverage_objects,
                                "plain_range_reorder": plain_reorder_used,
                                "plain_provider_range_offset": plain_provider_range_offset,
                                "plain_provider_range_bytes": plain_provider_range_bytes,
                                "plain_in_network_range_offset": plain_in_network_range_offset,
                                "plain_in_network_range_bytes": plain_in_network_range_bytes,
                                "plain_in_network_object_count": plain_in_network_object_count,
                                "indexed_range_completed_object_count": indexed_producer_progress.completed_objects.load(Ordering::Acquire),
                                "indexed_range_completed_rate_count": indexed_producer_progress.completed_rates.load(Ordering::Relaxed),
                                "indexed_range_completed_raw_bytes": indexed_producer_progress.completed_raw_bytes.load(Ordering::Relaxed),
                                "indexed_range_peer_cancellation_can_interrupt_external_read": if indexed_reorder_used {
                                    Some(false)
                                } else {
                                    None
                                },
                                "indexed_range_cancellation_limitation": if indexed_reorder_used {
                                    Some("peer cancellation cannot interrupt a child blocked inside external rapidgzip read")
                                } else {
                                    None
                                },
                                "full_decompression_passes": if indexed_reorder_used { 2 } else { 1 },
                                "order_probe_partial_pass": provider_reference_order_label != "missing",
                                "order_detection_seconds": preflight_metrics.order_detection_seconds,
                                "order_detection_compressed_bytes": preflight_metrics.order_detection_compressed_bytes,
                                "order_detection_compressed_mib_s": preflight_metrics.compressed_mib_s(),
                                "raw_rate_byte_capture": parse_in_workers,
                                "scan_compressed_bytes": scan_compressed_bytes,
                                "scan_compressed_mib_s": compressed_mib_per_second(scan_compressed_bytes, elapsed_seconds),
                                "elapsed_seconds": elapsed_seconds,
                            }),
                            factor_mode,
                            dedupe.empty_npi_tin_only_normalization_count(),
                        ),
                    )?;
                    writer.flush()?;
                    if indexed_reorder_used {
                        emit_indexed_range_progress(
                            path,
                            indexed_range_coverage_objects,
                            &indexed_producer_progress,
                            in_network_started_at,
                            true,
                        );
                    } else if plain_reorder_used {
                        emit_plain_reorder_progress(
                            path,
                            plain_in_network_object_count,
                            object_counts.get("in_network").copied().unwrap_or(0),
                            object_counts.get("negotiated_rates").copied().unwrap_or(0),
                            in_network_started_at,
                            true,
                        );
                    } else {
                        emit_progress(
                            path,
                            total_bytes,
                            &compressed_bytes_read,
                            &object_counts,
                            started_at,
                            true,
                        );
                    }
                    return Ok(());
                }
            }

            if in_provider_refs && capture_depth == 0 && byte == b'{' && depth == active_array_depth
            {
                capture_start = raw_refs.byte_len();
                raw_refs.bytes.push(b'{');
                capture_depth = 1;
                depth += 1;
                continue;
            }

            match byte {
                b'{' | b'[' => {
                    if capture_depth > 0 {
                        capture_depth += 1;
                    }
                    depth += 1;
                }
                b'}' | b']' => {
                    if capture_depth > 0 {
                        capture_depth -= 1;
                        if capture_depth == 0 {
                            raw_refs.push_current_value_span_at(
                                capture_start,
                                SourceWitnessCoordinate::new(
                                    *object_counts.get("provider_references").unwrap_or(&0),
                                    0,
                                ),
                            );
                            *object_counts
                                .entry("provider_references".to_string())
                                .or_insert(0) += 1;
                            if raw_refs.len() >= provider_ref_chunk_items
                                || raw_refs.byte_len() >= provider_ref_raw_chunk_byte_limit
                            {
                                provider_ref_raw_chunk_stats
                                    .record_capture_batch(provider_capture_started_at.take());
                                let batch = provider_ref_raw_chunk_stats.take_filled_chunk(
                                    &mut raw_refs,
                                    provider_ref_chunk_items,
                                    provider_ref_raw_chunk_byte_limit,
                                );
                                provider_ref_raw_chunk_stats.record(batch.len(), batch.byte_len());
                                send_provider_ref_batch(
                                    &provider_tx,
                                    &event_rx,
                                    &mut writer,
                                    &mut provider_ref_producer_blocked_micros,
                                    &mut provider_ref_raw_chunk_stats,
                                    &mut copy_file_event_gate,
                                    batch,
                                )?;
                                drain_copy_file_events(
                                    &event_rx,
                                    &mut writer,
                                    &mut copy_file_event_gate,
                                )?;
                                provider_capture_started_at = Some(Instant::now());
                            }
                            if !indexed_reorder_used {
                                let bytes = compressed_bytes_read.load(Ordering::Relaxed);
                                let objects: u64 = object_counts.values().sum();
                                if progress_bytes_interval > 0 && bytes >= next_progress_bytes {
                                    emit_progress(
                                        path,
                                        total_bytes,
                                        &compressed_bytes_read,
                                        &object_counts,
                                        started_at,
                                        false,
                                    );
                                    while bytes >= next_progress_bytes {
                                        next_progress_bytes += progress_bytes_interval;
                                    }
                                } else if progress_objects_interval > 0
                                    && objects >= next_progress_objects
                                {
                                    emit_progress(
                                        path,
                                        total_bytes,
                                        &compressed_bytes_read,
                                        &object_counts,
                                        started_at,
                                        false,
                                    );
                                    while objects >= next_progress_objects {
                                        next_progress_objects += progress_objects_interval;
                                    }
                                }
                            }
                            depth = depth.saturating_sub(1);
                            continue;
                        }
                    }
                    if in_provider_refs && byte == b']' && depth == active_array_depth {
                        in_provider_refs = false;
                        active_array_depth = 0;
                    }
                    depth = depth.saturating_sub(1);
                }
                _ => {}
            }
        }
    }

    drop(provider_tx);
    let _ = join_provider_ref_workers(&mut writer, provider_handles)?;
    if context.invalid_price_exclusion.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "observed invalid price exclusions do not match the exact expectation",
        ));
    }
    writer.flush()?;
    drop(semantic_progress_reporter.take());
    emit_progress(
        path,
        total_bytes,
        &compressed_bytes_read,
        &object_counts,
        started_at,
        true,
    );
    Ok(())
}

enum CompactProviderReferenceOrder {
    None,
    BeforeInNetwork,
    AfterInNetwork,
    AfterInNetworkIndexed(CompactIndexedReorder),
    AfterInNetworkPlain(CompactPlainReorder),
}

impl CompactProviderReferenceOrder {
    fn label(&self) -> &'static str {
        match self {
            Self::None => "missing",
            Self::BeforeInNetwork => "before_in_network",
            Self::AfterInNetwork
            | Self::AfterInNetworkIndexed(_)
            | Self::AfterInNetworkPlain(_) => "after_in_network",
        }
    }
}

#[derive(Clone, Copy)]
struct CompactPreflightMetrics {
    order_detection_seconds: f64,
    order_detection_compressed_bytes: u64,
}

impl CompactPreflightMetrics {
    fn compressed_mib_s(&self) -> f64 {
        compressed_mib_per_second(
            self.order_detection_compressed_bytes,
            self.order_detection_seconds,
        )
    }
}

struct CompactProviderReferencePreflight {
    order: CompactProviderReferenceOrder,
    metrics: CompactPreflightMetrics,
}

fn finish_provider_reference_preflight(
    order: CompactProviderReferenceOrder,
    started_at: Instant,
    compressed_bytes_read: &AtomicU64,
) -> CompactProviderReferencePreflight {
    CompactProviderReferencePreflight {
        order,
        metrics: CompactPreflightMetrics {
            order_detection_seconds: started_at.elapsed().as_secs_f64(),
            order_detection_compressed_bytes: compressed_bytes_read.load(Ordering::Relaxed),
        },
    }
}

fn set_top_level_array_range(
    key: CompactTopLevelArrayKey,
    range: TopLevelArrayRange,
    provider_references: &mut Option<TopLevelArrayRange>,
    in_network: &mut Option<TopLevelArrayRange>,
) -> io::Result<()> {
    let destination = match key {
        CompactTopLevelArrayKey::ProviderReferences => provider_references,
        CompactTopLevelArrayKey::InNetwork => in_network,
    };
    if destination.replace(range).is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "duplicate PTG top-level array",
        ));
    }
    Ok(())
}

fn indexed_range_producers_requested() -> io::Result<usize> {
    let name = "HLTHPRT_PTG2_RUST_INDEXED_RANGE_PRODUCERS";
    let Some(raw) = env::var_os(name) else {
        return Ok(DEFAULT_INDEXED_RANGE_PRODUCERS);
    };
    let value = raw.to_string_lossy().trim().parse::<usize>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be an integer from 1 through {MAX_INDEXED_RANGE_PRODUCERS}"),
        )
    })?;
    if !(1..=MAX_INDEXED_RANGE_PRODUCERS).contains(&value) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be from 1 through {MAX_INDEXED_RANGE_PRODUCERS}, got {value}"),
        ));
    }
    Ok(value)
}

fn retain_coalesced_indexed_range(
    ranges: &mut Vec<IndexedInNetworkRange>,
    span: TopLevelArrayRange,
    target_count: usize,
) {
    ranges.push(IndexedInNetworkRange {
        offset: span.offset,
        length: span.length,
        object_count: 1,
    });
    while ranges.len() > target_count {
        let merge_at = (0..ranges.len() - 1)
            .min_by_key(|index| {
                ranges[index + 1]
                    .end()
                    .saturating_sub(ranges[*index].offset)
            })
            .expect("more than one indexed range has an adjacent pair");
        let right = ranges.remove(merge_at + 1);
        let left = &mut ranges[merge_at];
        left.length = right.end().saturating_sub(left.offset);
        left.object_count = left.object_count.saturating_add(right.object_count);
    }
}

fn validate_indexed_in_network_ranges(
    ranges: &[IndexedInNetworkRange],
    in_network: TopLevelArrayRange,
    expected_object_count: u64,
) -> io::Result<()> {
    if ranges.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "indexed in-network object coverage is empty",
        ));
    }
    let array_end = in_network.offset.saturating_add(in_network.length);
    let mut previous_end = in_network.offset.saturating_add(1);
    let mut object_count = 0u64;
    for range in ranges {
        if range.length == 0 || range.object_count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "indexed in-network range must have positive length and object count",
            ));
        }
        if range.offset < previous_end || range.end() >= array_end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "indexed in-network ranges are unsorted, overlapping, or cross array brackets",
            ));
        }
        previous_end = range.end();
        object_count = object_count.saturating_add(range.object_count);
    }
    if object_count != expected_object_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "indexed in-network ranges cover {object_count} objects, expected {expected_object_count}"
            ),
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct CompactTopLevelArrayScan {
    provider_references: TopLevelArrayRange,
    in_network: TopLevelArrayRange,
    in_network_ranges: Vec<IndexedInNetworkRange>,
    in_network_object_count: u64,
}

struct CompactTopLevelArrayIndexer {
    range_producers_selected: usize,
    stream_offset: u64,
    depth: usize,
    in_string: bool,
    escape: bool,
    top_level_key_buffer: Vec<u8>,
    capturing_top_level_key: bool,
    candidate_key: Option<CompactTopLevelArrayKey>,
    pending_key: Option<CompactTopLevelArrayKey>,
    active_array: Option<(CompactTopLevelArrayKey, usize, u64)>,
    provider_references: Option<TopLevelArrayRange>,
    in_network: Option<TopLevelArrayRange>,
    in_network_ranges: Vec<IndexedInNetworkRange>,
    in_network_object_start: Option<u64>,
    in_network_object_count: u64,
    in_network_after_value: bool,
}

impl CompactTopLevelArrayIndexer {
    fn new(range_producers_selected: usize) -> io::Result<Self> {
        if range_producers_selected == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "top-level range scan requires at least one selected producer",
            ));
        }
        Ok(Self {
            range_producers_selected,
            stream_offset: 0,
            depth: 0,
            in_string: false,
            escape: false,
            top_level_key_buffer: Vec::with_capacity(32),
            capturing_top_level_key: false,
            candidate_key: None,
            pending_key: None,
            active_array: None,
            provider_references: None,
            in_network: None,
            in_network_ranges: Vec::with_capacity(range_producers_selected),
            in_network_object_start: None,
            in_network_object_count: 0,
            in_network_after_value: false,
        })
    }

    fn ingest(&mut self, bytes: &[u8]) -> io::Result<()> {
        for (idx, &byte) in bytes.iter().enumerate() {
            let absolute_offset = self.stream_offset.saturating_add(idx as u64);
            if self.in_string {
                if self.escape {
                    if self.capturing_top_level_key {
                        self.top_level_key_buffer.push(byte);
                    }
                    self.escape = false;
                } else if byte == b'\\' {
                    if self.capturing_top_level_key {
                        self.top_level_key_buffer.push(byte);
                    }
                    self.escape = true;
                } else if byte == b'"' {
                    self.in_string = false;
                    if self.capturing_top_level_key {
                        self.candidate_key = match self.top_level_key_buffer.as_slice() {
                            b"provider_references" => {
                                Some(CompactTopLevelArrayKey::ProviderReferences)
                            }
                            b"in_network" => Some(CompactTopLevelArrayKey::InNetwork),
                            _ => None,
                        };
                        self.capturing_top_level_key = false;
                    }
                } else if self.capturing_top_level_key {
                    self.top_level_key_buffer.push(byte);
                }
                continue;
            }

            if byte == b'"' {
                self.in_string = true;
                self.escape = false;
                if self.depth == 1 && self.active_array.is_none() {
                    self.top_level_key_buffer.clear();
                    self.capturing_top_level_key = true;
                } else {
                    self.capturing_top_level_key = false;
                }
                continue;
            }

            if let Some(candidate) = self.candidate_key.take() {
                if byte.is_ascii_whitespace() {
                    self.candidate_key = Some(candidate);
                    continue;
                }
                if byte == b':' {
                    self.pending_key = Some(candidate);
                    continue;
                }
            }
            if let Some(pending) = self.pending_key.take() {
                if byte.is_ascii_whitespace() {
                    self.pending_key = Some(pending);
                    continue;
                }
                if byte == b'[' && self.depth == 1 {
                    self.depth += 1;
                    self.active_array = Some((pending, self.depth, absolute_offset));
                    if matches!(pending, CompactTopLevelArrayKey::InNetwork) {
                        self.in_network_after_value = false;
                    }
                    continue;
                }
            }

            if let Some((CompactTopLevelArrayKey::InNetwork, array_depth, array_offset)) =
                self.active_array
            {
                if let Some(object_offset) = self.in_network_object_start {
                    if byte == b'}' && self.depth == array_depth.saturating_add(1) {
                        retain_coalesced_indexed_range(
                            &mut self.in_network_ranges,
                            TopLevelArrayRange {
                                offset: object_offset,
                                length: absolute_offset
                                    .saturating_sub(object_offset)
                                    .saturating_add(1),
                            },
                            self.range_producers_selected,
                        );
                        self.in_network_object_start = None;
                        self.in_network_object_count =
                            self.in_network_object_count.saturating_add(1);
                        self.in_network_after_value = true;
                        self.depth = self.depth.saturating_sub(1);
                        continue;
                    }
                } else if self.depth == array_depth {
                    if byte.is_ascii_whitespace() {
                        continue;
                    }
                    match byte {
                        b'{' if !self.in_network_after_value => {
                            self.in_network_object_start = Some(absolute_offset);
                            self.depth += 1;
                            continue;
                        }
                        b',' if self.in_network_after_value => {
                            self.in_network_after_value = false;
                            continue;
                        }
                        b']' if self.in_network_after_value
                            || self.in_network_object_count == 0 =>
                        {
                            set_top_level_array_range(
                                CompactTopLevelArrayKey::InNetwork,
                                TopLevelArrayRange {
                                    offset: array_offset,
                                    length: absolute_offset
                                        .saturating_sub(array_offset)
                                        .saturating_add(1),
                                },
                                &mut self.provider_references,
                                &mut self.in_network,
                            )?;
                            self.active_array = None;
                            self.depth = self.depth.saturating_sub(1);
                            continue;
                        }
                        _ => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "in-network array contains a non-object child or invalid separator",
                            ));
                        }
                    }
                }
            }

            match byte {
                b'{' | b'[' => self.depth += 1,
                b']' => {
                    if let Some((key, array_depth, array_offset)) = self.active_array
                        && self.depth == array_depth
                    {
                        set_top_level_array_range(
                            key,
                            TopLevelArrayRange {
                                offset: array_offset,
                                length: absolute_offset
                                    .saturating_sub(array_offset)
                                    .saturating_add(1),
                            },
                            &mut self.provider_references,
                            &mut self.in_network,
                        )?;
                        self.active_array = None;
                    }
                    self.depth = self.depth.saturating_sub(1);
                }
                b'}' => self.depth = self.depth.saturating_sub(1),
                _ => {}
            }
        }
        self.stream_offset = self.stream_offset.saturating_add(bytes.len() as u64);
        Ok(())
    }

    fn finish(&mut self) -> io::Result<Option<CompactTopLevelArrayScan>> {
        if self.in_string
            || self.active_array.is_some()
            || self.in_network_object_start.is_some()
            || self.depth != 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete JSON while indexing PTG top-level arrays",
            ));
        }
        let (Some(provider_references), Some(in_network)) =
            (self.provider_references.take(), self.in_network.take())
        else {
            return Ok(None);
        };
        if self.in_network_object_count == 0 {
            return Ok(None);
        }
        validate_indexed_in_network_ranges(
            &self.in_network_ranges,
            in_network,
            self.in_network_object_count,
        )?;
        Ok(Some(CompactTopLevelArrayScan {
            provider_references,
            in_network,
            in_network_ranges: std::mem::take(&mut self.in_network_ranges),
            in_network_object_count: self.in_network_object_count,
        }))
    }
}

struct CompactTopLevelArrayIndexingReader {
    inner: Box<dyn Read>,
    indexer: Arc<Mutex<CompactTopLevelArrayIndexer>>,
}

impl Read for CompactTopLevelArrayIndexingReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buffer)?;
        if read > 0 {
            self.indexer
                .lock()
                .map_err(|_| io::Error::other("top-level range indexer mutex is poisoned"))?
                .ingest(&buffer[..read])?;
        }
        Ok(read)
    }
}

fn scan_compact_top_level_array_ranges(
    reader: Box<dyn Read>,
    range_producers_selected: usize,
) -> io::Result<Option<CompactTopLevelArrayScan>> {
    let indexer = Arc::new(Mutex::new(CompactTopLevelArrayIndexer::new(
        range_producers_selected,
    )?));
    let indexing_reader = CompactTopLevelArrayIndexingReader {
        inner: reader,
        indexer: Arc::clone(&indexer),
    };
    // The indexer sees original bytes (including a BOM) while the strict reader strips the BOM
    // for the parser. This preserves seek offsets and validates every JSON token in one pass.
    let mut json_reader = buffered_json_reader(strict_utf8_reader(indexing_reader));
    json_reader.skip_value().map_err(to_io_error)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;

    indexer
        .lock()
        .map_err(|_| io::Error::other("top-level range indexer mutex is poisoned"))?
        .finish()
}

fn build_indexed_top_level_reorder(
    path: &Path,
    rapidgzip_config: &RapidgzipConfig,
    compressed_bytes_read: Arc<AtomicU64>,
    range_producers_requested: usize,
    range_producers_selected: usize,
) -> io::Result<Option<CompactIndexedReorder>> {
    let index = TemporaryRapidgzipIndex::new()?;
    let reader = open_full_scan_reader_exporting_index(
        path,
        compressed_bytes_read,
        rapidgzip_config,
        &index.path,
    )?;
    let reader = strict_utf8_reader_preserving_bom(reader);
    let Some(scan) = scan_compact_top_level_array_ranges(reader, range_producers_selected)? else {
        return Ok(None);
    };
    if index.byte_len() == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "rapidgzip produced an empty seek index",
        ));
    }
    index.harden_file_permissions()?;
    Ok(Some(CompactIndexedReorder {
        index,
        provider_references: scan.provider_references,
        in_network_ranges: scan.in_network_ranges,
        indexed_range_producers_requested: range_producers_requested,
        in_network_object_count: scan.in_network_object_count,
        decoder_threads: rapidgzip_config.decoder_threads,
    }))
}

fn build_plain_top_level_reorder(
    path: &Path,
    rapidgzip_config: &RapidgzipConfig,
    bytes_read: Arc<AtomicU64>,
) -> io::Result<Option<CompactPlainReorder>> {
    let reader = open_full_scan_reader(path, bytes_read, rapidgzip_config)?;
    let reader = strict_utf8_reader_preserving_bom(reader);
    let Some(scan) = scan_compact_top_level_array_ranges(reader, 1)? else {
        return Ok(None);
    };
    Ok(Some(CompactPlainReorder {
        provider_references: scan.provider_references,
        in_network: scan.in_network,
        in_network_object_count: scan.in_network_object_count,
    }))
}

fn compact_provider_reference_order(
    path: &Path,
    use_indexed_reorder: bool,
    use_plain_reorder: bool,
    rapidgzip_config: &RapidgzipConfig,
    indexed_range_producers_requested: usize,
    indexed_range_producers_selected: usize,
) -> io::Result<CompactProviderReferencePreflight> {
    let started_at = Instant::now();
    let compressed_bytes_read = Arc::new(AtomicU64::new(0));
    let reader = open_json_reader(path, Arc::clone(&compressed_bytes_read))?;
    let mut json_reader = buffered_json_reader(reader);
    let mut saw_in_network = false;
    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let name = json_reader.next_name_owned().map_err(to_io_error)?;
        match name.as_str() {
            "provider_references" if !saw_in_network => {
                return Ok(finish_provider_reference_preflight(
                    CompactProviderReferenceOrder::BeforeInNetwork,
                    started_at,
                    &compressed_bytes_read,
                ));
            }
            "provider_references" => {
                return Ok(finish_provider_reference_preflight(
                    CompactProviderReferenceOrder::AfterInNetwork,
                    started_at,
                    &compressed_bytes_read,
                ));
            }
            "in_network" => {
                saw_in_network = true;
                if use_indexed_reorder {
                    drop(json_reader);
                    let indexed_bytes_read = Arc::new(AtomicU64::new(0));
                    if let Some(indexed_reorder) = build_indexed_top_level_reorder(
                        path,
                        rapidgzip_config,
                        Arc::clone(&indexed_bytes_read),
                        indexed_range_producers_requested,
                        indexed_range_producers_selected,
                    )? {
                        return Ok(finish_provider_reference_preflight(
                            CompactProviderReferenceOrder::AfterInNetworkIndexed(indexed_reorder),
                            started_at,
                            &indexed_bytes_read,
                        ));
                    }
                    return compact_provider_reference_order(
                        path,
                        false,
                        false,
                        rapidgzip_config,
                        indexed_range_producers_requested,
                        indexed_range_producers_selected,
                    );
                }
                if use_plain_reorder {
                    drop(json_reader);
                    let plain_bytes_read = Arc::new(AtomicU64::new(0));
                    if let Some(plain_reorder) = build_plain_top_level_reorder(
                        path,
                        rapidgzip_config,
                        Arc::clone(&plain_bytes_read),
                    )? {
                        return Ok(finish_provider_reference_preflight(
                            CompactProviderReferenceOrder::AfterInNetworkPlain(plain_reorder),
                            started_at,
                            &plain_bytes_read,
                        ));
                    }
                    return compact_provider_reference_order(
                        path,
                        false,
                        false,
                        rapidgzip_config,
                        indexed_range_producers_requested,
                        indexed_range_producers_selected,
                    );
                }
                json_reader.skip_value().map_err(to_io_error)?;
            }
            _ => json_reader.skip_value().map_err(to_io_error)?,
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;
    Ok(finish_provider_reference_preflight(
        CompactProviderReferenceOrder::None,
        started_at,
        &compressed_bytes_read,
    ))
}

struct ServingRunScanGuard {
    directory: Option<PathBuf>,
    baseline_paths: HashSet<PathBuf>,
    committed: bool,
}

impl ServingRunScanGuard {
    fn from_config(copy_paths: &CopyPathConfig) -> Self {
        let directory = copy_paths
            .v3_serving_run_directory
            .as_ref()
            .map(PathBuf::from);
        let baseline_paths = directory
            .as_deref()
            .and_then(|directory| std::fs::read_dir(directory).ok())
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect();
        Self {
            directory,
            baseline_paths,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for ServingRunScanGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let Some(directory) = self.directory.as_deref() else {
            return;
        };
        let Ok(entries) = std::fs::read_dir(directory) else {
            return;
        };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            if self.baseline_paths.contains(&path)
                || !(file_name.starts_with(".ptg2-v3-serving-")
                    || file_name.starts_with("ptg2-v3-serving-")
                    || file_name.starts_with("ptg2-v3-source-witness-"))
            {
                continue;
            }
            let _ = std::fs::remove_file(path);
        }
    }
}

fn scan_compact_struson(path: &Path) -> io::Result<()> {
    let copy_paths = CopyPathConfig::from_env()?;
    let mut serving_run_guard = ServingRunScanGuard::from_config(&copy_paths);
    let source_witness_directory =
        copy_paths.v3_serving_run_directory.clone().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "strict V3 scan is missing its source-witness output directory",
            )
        })?;
    let raw_source_sha256 = env::var(V3_RAW_SOURCE_SHA256_ENV).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("strict V3 scan requires {V3_RAW_SOURCE_SHA256_ENV}"),
        )
    })?;
    let invalid_price_exclusion =
        InvalidPriceExclusionPolicy::from_env(&raw_source_sha256)?.map(Arc::new);
    let source_witness = Arc::new(SourceWitnessCollector::new(&raw_source_sha256)?);
    let result = scan_compact_struson_inner(
        path,
        copy_paths,
        Arc::clone(&source_witness),
        invalid_price_exclusion,
    )
    .and_then(|()| {
        let summary = source_witness.write_bundle(Path::new(&source_witness_directory))?;
        let stdout = io::stdout();
        let mut writer = BufWriter::new(stdout.lock());
        emit_json_record(&mut writer, "source_audit_witness_file", &summary)?;
        writer.flush()
    });
    if result.is_ok() {
        serving_run_guard.commit();
    }
    result
}

fn scan_compact_struson_inner(
    path: &Path,
    copy_paths: CopyPathConfig,
    source_witness: Arc<SourceWitnessCollector>,
    invalid_price_exclusion: Option<Arc<InvalidPriceExclusionPolicy>>,
) -> io::Result<()> {
    configured_v4_factor_mode(&copy_paths)?;
    let snapshot_id = env::var("HLTHPRT_PTG2_COMPACT_SNAPSHOT_ID").unwrap_or_default();
    let plan_id = env::var("HLTHPRT_PTG2_COMPACT_PLAN_ID").unwrap_or_default();
    let plan_month_id = env::var("HLTHPRT_PTG2_COMPACT_PLAN_MONTH_ID").unwrap_or_default();
    let source_trace_set_hash =
        env::var("HLTHPRT_PTG2_COMPACT_SOURCE_TRACE_SET_HASH").unwrap_or_default();
    let confidence_code = env::var("HLTHPRT_PTG2_COMPACT_CONFIDENCE_CODE")
        .unwrap_or_else(|_| "tic_rate_npi_tin".to_string());
    let compact_copy_rotate_bytes = progress_interval(
        "HLTHPRT_PTG2_COMPACT_SERVING_COPY_ROTATE_BYTES",
        DEFAULT_COMPACT_COPY_ROTATE_BYTES,
    );
    let rust_worker_count =
        env_usize("HLTHPRT_PTG2_RUST_WORKERS", DEFAULT_COMPACT_RUST_WORKERS).max(1);
    let rust_queue_size = env_usize(
        "HLTHPRT_PTG2_RUST_WORK_QUEUE",
        DEFAULT_COMPACT_RUST_WORK_QUEUE,
    );
    if !env_bool(
        "HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS",
        DEFAULT_PARSE_IN_WORKERS,
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 source attestation requires worker-side raw rate parsing",
        ));
    }
    if !copy_paths.has_file_paths() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 source attestation requires configured file outputs",
        ));
    }
    let top_level_byte_scan_requested = env_bool(
        "HLTHPRT_PTG2_RUST_TOP_LEVEL_BYTE_SCAN",
        DEFAULT_TOP_LEVEL_BYTE_SCAN,
    );
    let provider_refs_in_workers_requested =
        env_bool("HLTHPRT_PTG2_RUST_PROVIDER_REFS_IN_WORKERS", true);
    let rapidgzip_config = RapidgzipConfig {
        enabled: env_bool("HLTHPRT_PTG2_RUST_RAPIDGZIP_ENABLED", true),
        executable: env::var("HLTHPRT_PTG2_RUST_RAPIDGZIP_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("rapidgzip")),
        decoder_threads: env_usize("HLTHPRT_PTG2_RUST_RAPIDGZIP_THREADS", 4),
    };
    let rapidgzip_index_config = RapidgzipConfig {
        enabled: rapidgzip_config.enabled,
        executable: rapidgzip_config.executable.clone(),
        decoder_threads: env_usize(
            "HLTHPRT_PTG2_RUST_RAPIDGZIP_INDEX_THREADS",
            rapidgzip_config
                .decoder_threads
                .saturating_mul(2)
                .min(8)
                .max(rapidgzip_config.decoder_threads),
        ),
    };
    let gzip_input = is_gzip(path)?;
    let use_indexed_reorder = top_level_byte_scan_requested
        && provider_refs_in_workers_requested
        && rapidgzip_config.enabled
        && gzip_input;
    let use_plain_reorder =
        top_level_byte_scan_requested && provider_refs_in_workers_requested && !gzip_input;
    let indexed_range_producers_requested = if use_indexed_reorder {
        indexed_range_producers_requested()?
    } else {
        1
    };
    let indexed_range_producers_selected =
        indexed_range_producers_requested.min(rapidgzip_config.decoder_threads.max(1));
    let provider_reference_preflight = compact_provider_reference_order(
        path,
        use_indexed_reorder,
        use_plain_reorder,
        &rapidgzip_index_config,
        indexed_range_producers_requested,
        indexed_range_producers_selected,
    )?;
    let provider_reference_order_label = provider_reference_preflight.order.label();
    let parallel_top_level_order_supported = matches!(
        &provider_reference_preflight.order,
        CompactProviderReferenceOrder::None
            | CompactProviderReferenceOrder::BeforeInNetwork
            | CompactProviderReferenceOrder::AfterInNetworkIndexed(_)
            | CompactProviderReferenceOrder::AfterInNetworkPlain(_)
    );
    if !top_level_byte_scan_requested
        || !provider_refs_in_workers_requested
        || !parallel_top_level_order_supported
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "strict V3 source attestation requires the parallel top-level byte scanner; provider_reference_order={provider_reference_order_label}"
            ),
        ));
    }
    let (indexed_reorder, plain_reorder) = match provider_reference_preflight.order {
        CompactProviderReferenceOrder::None | CompactProviderReferenceOrder::BeforeInNetwork => {
            (None, None)
        }
        CompactProviderReferenceOrder::AfterInNetworkIndexed(indexed_reorder) => {
            (Some(indexed_reorder), None)
        }
        CompactProviderReferenceOrder::AfterInNetworkPlain(plain_reorder) => {
            (None, Some(plain_reorder))
        }
        _ => unreachable!("parallel top-level order was checked above"),
    };
    scan_compact_byte_top_level_parallel(
        path,
        CompactContext {
            snapshot_id,
            plan_id,
            plan_month_id,
            source_trace_set_hash,
            confidence_code,
            source_witness: Arc::clone(&source_witness),
            invalid_price_exclusion,
        },
        rust_worker_count,
        rust_queue_size,
        copy_paths,
        compact_copy_rotate_bytes,
        CompactByteScanOptions {
            preflight_metrics: provider_reference_preflight.metrics,
            rapidgzip_config,
            indexed_reorder,
            plain_reorder,
        },
    )
}

fn scan_compact(path: &Path) -> io::Result<()> {
    scan_compact_struson(path)
}

fn manifest_copy_key(kind: &str, line: &[u8]) -> Vec<u8> {
    match kind {
        "manifest_lean_serving" => line.strip_suffix(b"\n").unwrap_or(line).to_vec(),
        "price_set_atom" => line.strip_suffix(b"\n").unwrap_or(line).to_vec(),
        "provider_group_member" => {
            let mut tabs_seen = 0;
            for (index, byte) in line.iter().enumerate() {
                if *byte == b'\t' {
                    tabs_seen += 1;
                    if tabs_seen == 2 {
                        return line[..index].to_vec();
                    }
                }
            }
            line.strip_suffix(b"\n").unwrap_or(line).to_vec()
        }
        _ => {
            let end = line
                .iter()
                .position(|byte| *byte == b'\t' || *byte == b'\n')
                .unwrap_or(line.len());
            line[..end].to_vec()
        }
    }
}

fn manifest_serving_trace_is_null(line: &[u8]) -> bool {
    let mut column = 0usize;
    let mut start = 0usize;
    for (index, byte) in line.iter().enumerate() {
        if *byte == b'\t' || *byte == b'\n' {
            if column == 8 {
                return &line[start..index] == b"\\N";
            }
            column += 1;
            start = index + 1;
        }
    }
    column <= 8
}

fn manifest_prefer_row(kind: &str, current: Vec<u8>, candidate: Vec<u8>) -> Vec<u8> {
    if kind == "manifest_serving"
        && manifest_serving_trace_is_null(&current)
        && !manifest_serving_trace_is_null(&candidate)
    {
        return candidate;
    }
    current
}

struct ManifestChunkRow {
    key: Vec<u8>,
    line: Vec<u8>,
}

fn manifest_sort_chunk(
    kind: &str,
    rows: Vec<Vec<u8>>,
    chunk_index: usize,
    temp_dir: &Path,
) -> io::Result<PathBuf> {
    let mut keyed_rows: Vec<ManifestChunkRow> = rows
        .into_iter()
        .map(|line| ManifestChunkRow {
            key: manifest_copy_key(kind, &line),
            line,
        })
        .collect();
    keyed_rows.sort_unstable_by(|left, right| {
        left.key
            .cmp(&right.key)
            .then_with(|| left.line.cmp(&right.line))
    });
    let path = temp_dir.join(format!(
        "ptg2_manifest_merge_{}_{}_{}.chunk",
        kind,
        std::process::id(),
        chunk_index
    ));
    let mut writer = BufWriter::new(File::create(&path)?);
    for row in keyed_rows {
        writer.write_all(&row.line)?;
    }
    writer.flush()?;
    Ok(path)
}

fn manifest_spawn_sort_chunk(
    kind: &str,
    rows: Vec<Vec<u8>>,
    chunk_index: usize,
    temp_dir: &Path,
) -> thread::JoinHandle<io::Result<(usize, PathBuf)>> {
    let kind = kind.to_string();
    let temp_dir = temp_dir.to_path_buf();
    thread::spawn(move || {
        manifest_sort_chunk(&kind, rows, chunk_index, &temp_dir).map(|path| (chunk_index, path))
    })
}

fn manifest_join_sort_chunk(
    handle: thread::JoinHandle<io::Result<(usize, PathBuf)>>,
) -> io::Result<(usize, PathBuf)> {
    match handle.join() {
        Ok(result) => result,
        Err(payload) => Err(io::Error::other(format!(
            "manifest copy merge sort worker panicked: {}",
            panic_payload_message(payload.as_ref())
        ))),
    }
}

fn manifest_flush_sort_handles(
    handles: &mut Vec<thread::JoinHandle<io::Result<(usize, PathBuf)>>>,
    sorted_chunks: &mut Vec<(usize, PathBuf)>,
    max_pending: usize,
) -> io::Result<()> {
    while handles.len() >= max_pending {
        let handle = handles.remove(0);
        sorted_chunks.push(manifest_join_sort_chunk(handle)?);
    }
    Ok(())
}

#[derive(Eq)]
struct ManifestMergeItem {
    key: Vec<u8>,
    line: Vec<u8>,
    reader_index: usize,
}

impl Ord for ManifestMergeItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.line.cmp(&self.line))
            .then_with(|| other.reader_index.cmp(&self.reader_index))
    }
}

impl PartialOrd for ManifestMergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ManifestMergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.line == other.line && self.reader_index == other.reader_index
    }
}

fn manifest_merge_read_next(
    kind: &str,
    reader_index: usize,
    readers: &mut [BufReader<File>],
    heap: &mut BinaryHeap<ManifestMergeItem>,
) -> io::Result<()> {
    let mut line = Vec::new();
    let bytes = readers[reader_index].read_until(b'\n', &mut line)?;
    if bytes > 0 {
        heap.push(ManifestMergeItem {
            key: manifest_copy_key(kind, &line),
            line,
            reader_index,
        });
    }
    Ok(())
}

const PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND: &str = "by_code_provider_shard_v1";
const PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND: &str = "by_code_price_dictionary";
const PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND: &str = "provider_set_count_dictionary";
const PTG2_SERVING_BINARY_V3_FORMAT: &str = "postgres_binary_v3";
const PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND: &str = "by_code_price_page_v4";
const PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND: &str = "provider_set_page_v3_s2";
const PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND: &str = "provider_set_codes_v3";
const PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND: &str =
    "price_set_atom_memberships_v3";
const PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND: &str = "price_atoms_v3";
const PTG2_SERVING_BINARY_BY_CODE_ASSIGNED_V3_ENCODER_KIND: &str = "by_code_assigned_v3";
const PTG2_SERVING_BINARY_PRICE_DICTIONARY_V3_ENCODER_KIND: &str = "by_code_price_dictionary_v3";
const PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN: i64 = 1024;
// Keep the existing writer span until manifest-driven readers are deployed.
const PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN: i64 = 8192;
const PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_BLOCK_SPAN: i64 = 1;
const PTG2_SERVING_BINARY_PRICE_MEMBERSHIPS_V3_BLOCK_SPAN: i64 = 512;
const PTG2_SERVING_BINARY_PRICE_ATOMS_V3_BLOCK_SPAN: i64 = 512;
const PTG2_SERVING_BINARY_V3_PAGE_ROWS: usize = 64;
const PTG2_SERVING_BINARY_PAGE_FORMAT_VERSION: u8 = 4;
const PTG2_SERVING_BINARY_V3_GROUPED_FORMAT_VERSION: u8 = 2;
const PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT: usize = 7;
#[cfg(test)]
const PTG2_SERVING_BINARY_V3_ATOM_COUNT_ENV: &str = "HLTHPRT_PTG2_SERVING_BINARY_V3_ATOM_COUNT";
#[cfg(test)]
const PTG2_SERVING_BINARY_V3_ATOM_KEY_BITS_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_V3_ATOM_KEY_BITS";
const PTG2_SERVING_BINARY_BLOCK_BYTES_ENV: &str = "HLTHPRT_PTG2_SERVING_BINARY_BLOCK_BYTES";
const PTG2_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES";
const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION";
const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_LEVEL_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_LEVEL";
const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_BYTES_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_BYTES";
const PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_SAVINGS_PCT_ENV: &str =
    "HLTHPRT_PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_SAVINGS_PCT";
const DEFAULT_SERVING_BINARY_BLOCK_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_SERVING_BINARY_COMPRESSION_MIN_BYTES: usize = 128;
const DEFAULT_SERVING_BINARY_COMPRESSION_MIN_SAVINGS_PCT: f64 = 2.0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ServingBinaryTargetCopyFormat {
    SharedBinary,
}

impl ServingBinaryTargetCopyFormat {
    fn label(self) -> &'static str {
        "postgres_binary_shared_blocks"
    }
}

fn serving_parse_global_id_binary(field: &[u8]) -> io::Result<[u8; GLOBAL_ID_BYTES]> {
    if field.len() != GLOBAL_ID_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY 128-bit id must contain {GLOBAL_ID_BYTES} bytes, got {}",
                field.len()
            ),
        ));
    }
    let mut out = [0u8; GLOBAL_ID_BYTES];
    out.copy_from_slice(field);
    Ok(out)
}

fn read_exact_optional<R: Read>(reader: &mut R, buffer: &mut [u8]) -> io::Result<bool> {
    let mut offset = 0usize;
    while offset < buffer.len() {
        match reader.read(&mut buffer[offset..])? {
            0 if offset == 0 => return Ok(false),
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF inside PostgreSQL binary COPY stream",
                ));
            }
            read_bytes => offset += read_bytes,
        }
    }
    Ok(true)
}

fn read_i16_be<R: Read>(reader: &mut R) -> io::Result<Option<i16>> {
    let mut buffer = [0u8; 2];
    if !read_exact_optional(reader, &mut buffer)? {
        return Ok(None);
    }
    Ok(Some(i16::from_be_bytes(buffer)))
}

fn read_i32_be<R: Read>(reader: &mut R) -> io::Result<i32> {
    let mut buffer = [0u8; 4];
    reader.read_exact(&mut buffer)?;
    Ok(i32::from_be_bytes(buffer))
}

fn read_pg_binary_copy_header<R: Read>(reader: &mut R) -> io::Result<()> {
    let mut signature = [0u8; 11];
    reader.read_exact(&mut signature)?;
    if &signature != b"PGCOPY\n\xff\r\n\0" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary COPY stream has an invalid header",
        ));
    }
    let _flags = read_i32_be(reader)?;
    let extension_length = read_i32_be(reader)?;
    if extension_length < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary COPY stream has a negative extension length",
        ));
    }
    if extension_length > 0 {
        let mut extension = vec![0u8; extension_length as usize];
        reader.read_exact(&mut extension)?;
    }
    Ok(())
}

#[cfg(test)]
fn pg_binary_i32(field: &[u8], name: &str) -> io::Result<i32> {
    if field.len() != 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY field {name} must be int4, got {} bytes",
                field.len()
            ),
        ));
    }
    let mut buffer = [0u8; 4];
    buffer.copy_from_slice(field);
    Ok(i32::from_be_bytes(buffer))
}

fn pg_binary_u64(field: &[u8], name: &str) -> io::Result<u64> {
    match field.len() {
        4 => {
            let mut buffer = [0u8; 4];
            buffer.copy_from_slice(field);
            let value = i32::from_be_bytes(buffer);
            if value < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("PostgreSQL binary COPY field {name} cannot be negative"),
                ));
            }
            Ok(value as u64)
        }
        8 => {
            let mut buffer = [0u8; 8];
            buffer.copy_from_slice(field);
            let value = i64::from_be_bytes(buffer);
            if value < 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("PostgreSQL binary COPY field {name} cannot be negative"),
                ));
            }
            Ok(value as u64)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY field {name} must be int4 or int8, got {} bytes",
                field.len()
            ),
        )),
    }
}

fn read_pg_binary_nullable_field<R: Read>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let field_length = read_i32_be(reader)?;
    if field_length == -1 {
        return Ok(None);
    }
    if field_length < -1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field has invalid length {field_length}"),
        ));
    }
    let mut field = vec![0u8; field_length as usize];
    reader.read_exact(&mut field)?;
    Ok(Some(field))
}

fn read_pg_binary_copy_row<R: Read>(
    reader: &mut R,
    expected_field_count: i16,
    label: &str,
) -> io::Result<Option<Vec<Option<Vec<u8>>>>> {
    let field_count = read_i16_be(reader)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("{label} PostgreSQL binary COPY stream is missing its trailer"),
        )
    })?;
    if field_count == -1 {
        return Ok(None);
    }
    if field_count != expected_field_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{label} PostgreSQL binary COPY row must have {expected_field_count} fields, got {field_count}"
            ),
        ));
    }
    (0..field_count)
        .map(|_| read_pg_binary_nullable_field(reader))
        .collect::<io::Result<Vec<_>>>()
        .map(Some)
}

fn required_pg_binary_field<'a>(
    fields: &'a [Option<Vec<u8>>],
    index: usize,
    name: &str,
) -> io::Result<&'a [u8]> {
    fields.get(index).and_then(Option::as_deref).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} cannot be NULL"),
        )
    })
}

fn pg_binary_nonnegative_i64(field: &[u8], name: &str) -> io::Result<i64> {
    let value = pg_binary_u64(field, name)?;
    i64::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} exceeds i64"),
        )
    })
}

fn pg_binary_nonnegative_int8(field: &[u8], name: &str) -> io::Result<u64> {
    if field.len() != 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PostgreSQL binary COPY field {name} must be int8, got {} bytes",
                field.len()
            ),
        ));
    }
    let value = i64::from_be_bytes(field.try_into().map_err(to_io_error)?);
    if value < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} cannot be negative"),
        ));
    }
    Ok(value as u64)
}

#[cfg(test)]
fn pg_binary_nonnegative_i32(field: &[u8], name: &str) -> io::Result<i32> {
    let value = pg_binary_nonnegative_i64(field, name)?;
    i32::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary COPY field {name} exceeds i32"),
        )
    })
}

fn pg_binary_optional_nonnegative_i64(field: Option<&[u8]>, name: &str) -> io::Result<Option<i64>> {
    field
        .map(|value| pg_binary_nonnegative_i64(value, name))
        .transpose()
}

fn decimal_text_field(field: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(field).ok()?;
    let unsigned = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if unsigned.is_empty() {
        return None;
    }
    let mut decimal_points = 0usize;
    let mut digit_count = 0usize;
    for byte in unsigned.bytes() {
        if byte == b'.' {
            decimal_points += 1;
        } else if byte.is_ascii_digit() {
            digit_count += 1;
        } else {
            return None;
        }
    }
    (decimal_points <= 1 && digit_count > 0).then_some(text)
}

fn pg_binary_numeric_text(field: &[u8]) -> io::Result<String> {
    const NUMERIC_POS: u16 = 0x0000;
    const NUMERIC_NEG: u16 = 0x4000;

    if field.len() < 8 || !field.len().is_multiple_of(2) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric field has an invalid byte count",
        ));
    }
    let read_i16 = |offset: usize| i16::from_be_bytes([field[offset], field[offset + 1]]);
    let digit_count = read_i16(0);
    let weight = read_i16(2);
    let sign = u16::from_be_bytes([field[4], field[5]]);
    let display_scale = read_i16(6);
    if digit_count < 0 || display_scale < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric field has negative metadata",
        ));
    }
    let digit_count = digit_count as usize;
    let expected_bytes = digit_count
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(8))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PostgreSQL binary numeric field length overflows usize",
            )
        })?;
    if field.len() != expected_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric digit count does not match its byte count",
        ));
    }
    if !matches!(sign, NUMERIC_POS | NUMERIC_NEG) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary negotiated_rate must be a finite numeric value",
        ));
    }
    let mut digits = Vec::with_capacity(digit_count);
    for digit_bytes in field[8..].as_chunks::<2>().0 {
        let digit = u16::from_be_bytes(*digit_bytes);
        if digit > 9999 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PostgreSQL binary numeric digit exceeds base 10000",
            ));
        }
        digits.push(digit);
    }
    if digits
        .first()
        .is_some_and(|digit| *digit == 0 && digit_count > 0)
        || digits
            .last()
            .is_some_and(|digit| *digit == 0 && digit_count > 0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary numeric field has non-canonical zero groups",
        ));
    }

    let nonzero = digits.iter().any(|digit| *digit != 0);
    let mut text = String::new();
    if sign == NUMERIC_NEG && nonzero {
        text.push('-');
    }
    if weight < 0 {
        text.push('0');
    } else {
        for group_power in (0..=i32::from(weight)).rev() {
            let digit_index = i32::from(weight) - group_power;
            let digit = usize::try_from(digit_index)
                .ok()
                .and_then(|index| digits.get(index))
                .copied()
                .unwrap_or(0);
            if group_power == i32::from(weight) {
                text.push_str(&digit.to_string());
            } else {
                text.push_str(&format!("{digit:04}"));
            }
        }
    }

    let display_scale = display_scale as usize;
    if display_scale > 0 {
        text.push('.');
        let fractional_groups = display_scale.div_ceil(4);
        let mut fractional = String::with_capacity(fractional_groups.saturating_mul(4));
        for group_offset in 1..=fractional_groups {
            let digit_index = i32::from(weight) + group_offset as i32;
            let digit = usize::try_from(digit_index)
                .ok()
                .and_then(|index| digits.get(index))
                .copied()
                .unwrap_or(0);
            fractional.push_str(&format!("{digit:04}"));
        }
        text.push_str(&fractional[..display_scale]);
    }
    Ok(text)
}

fn pg_binary_negotiated_rate(field: &[u8]) -> io::Result<String> {
    if let Some(text) = decimal_text_field(field) {
        return Ok(text.to_owned());
    }
    pg_binary_numeric_text(field)
}

fn global_id_from_hex_bytes(value: &[u8]) -> io::Result<GlobalId128> {
    if value.len() != GLOBAL_ID_BYTES * 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider group global id must contain 32 hex characters",
        ));
    }
    let mut decoded = [0u8; GLOBAL_ID_BYTES];
    for (index, pair) in value.as_chunks::<2>().0.iter().enumerate() {
        let high = (pair[0] as char).to_digit(16).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid provider group global id",
            )
        })? as u8;
        let low = (pair[1] as char).to_digit(16).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid provider group global id",
            )
        })? as u8;
        decoded[index] = (high << 4) | low;
    }
    Ok(GlobalId128(decoded))
}

fn write_provider_npi_scope_from_dense_sidecar(
    npi_group_path: &Path,
    npi_scope_copy_path: &Path,
    expected_owner_count: u64,
    expected_member_count: u64,
    expected_member_global_count: u64,
) -> io::Result<()> {
    let mut input = BufReader::new(File::open(npi_group_path)?);
    let mut header = [0u8; 28];
    input.read_exact(&mut header)?;
    if &header[..8] != b"PTG2MNDS"
        || u32::from_le_bytes(header[8..12].try_into().expect("version width")) != 1
        || u64::from_le_bytes(header[12..20].try_into().expect("owner width"))
            != expected_owner_count
        || u64::from_le_bytes(header[20..28].try_into().expect("member-global width"))
            != expected_member_global_count
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider NPI scope source has an invalid dense header",
        ));
    }
    let scope_parent = npi_scope_copy_path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider NPI scope output has no parent directory",
        )
    })?;
    let scope_file = tempfile::NamedTempFile::new_in(scope_parent)?;
    let mut output = BufWriter::new(scope_file);
    write_pg_binary_copy_header(&mut output)?;
    let mut expected_offset = 0u64;
    let mut previous_npi = 0i64;
    for _owner_index in 0..expected_owner_count {
        let mut owner = [0u8; GLOBAL_ID_BYTES];
        let mut offset = [0u8; 8];
        let mut count = [0u8; 4];
        input.read_exact(&mut owner)?;
        input.read_exact(&mut offset)?;
        input.read_exact(&mut count)?;
        let owner_offset = u64::from_le_bytes(offset);
        let owner_count = u32::from_le_bytes(count);
        let npi = i64::try_from(u64::from_be_bytes(
            owner[8..].try_into().expect("NPI global id width"),
        ))
        .map_err(to_io_error)?;
        if owner[..8] != [0; 8]
            || !(1_000_000_000..=9_999_999_999).contains(&npi)
            || npi <= previous_npi
            || owner_offset != expected_offset
            || owner_count == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider NPI scope source index is inconsistent",
            ));
        }
        output.write_all(&1i16.to_be_bytes())?;
        write_pg_binary_copy_i64_field(&mut output, npi)?;
        expected_offset = expected_offset.saturating_add(u64::from(owner_count));
        previous_npi = npi;
    }
    if expected_offset != expected_member_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider NPI scope source member count changed",
        ));
    }
    write_pg_binary_copy_trailer(&mut output)?;
    output.flush()?;
    output.get_ref().as_file().sync_all()?;
    let scope_file = output.into_inner().map_err(|error| error.into_error())?;
    scope_file
        .persist_noclobber(npi_scope_copy_path)
        .map_err(|error| error.error)?;
    Ok(())
}

fn parse_provider_membership_npi(value: &[u8]) -> io::Result<Option<i64>> {
    if value == b"0" {
        return Ok(None);
    }
    if value.len() != 10 || !value.iter().all(u8::is_ascii_digit) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider membership NPI must be the exact zero sentinel or ten ASCII digits",
        ));
    }
    let npi = value.iter().try_fold(0i64, |result, digit| {
        result
            .checked_mul(10)
            .and_then(|current| current.checked_add(i64::from(digit - b'0')))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider membership NPI exceeds int64",
                )
            })
    })?;
    if !(1_000_000_000..=9_999_999_999).contains(&npi) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider membership NPI must contain exactly ten digits",
        ));
    }
    Ok(Some(npi))
}

fn write_provider_membership_sidecars(
    group_npi_path: &Path,
    npi_group_path: &Path,
    npi_scope_copy_path: &Path,
    input_paths: &[String],
) -> io::Result<()> {
    let mut group_npi_pairs = ManifestPairSpool::new("provider_group_npi")?;
    let mut npi_group_pairs = ManifestPairSpool::new("provider_npi_group")?;
    let mut input_rows = 0u64;
    for input_path in input_paths {
        let file = match File::open(input_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        while reader.read_until(b'\n', &mut line)? > 0 {
            while matches!(line.last().copied(), Some(b'\n' | b'\r')) {
                line.pop();
            }
            let mut fields = line.splitn(3, |byte| *byte == b'\t');
            let group_value = fields.next().unwrap_or_default();
            let npi_value = fields.next().unwrap_or_default();
            if group_value.is_empty() || npi_value.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider membership COPY row must contain group id and NPI",
                ));
            }
            let provider_group_id = global_id_from_hex_bytes(group_value)?;
            if let Some(npi) = parse_provider_membership_npi(npi_value)? {
                let provider_npi_id = npi_member_id(npi);
                group_npi_pairs.push(provider_group_id, provider_npi_id)?;
                npi_group_pairs.push(provider_npi_id, provider_group_id)?;
            }
            input_rows = input_rows.saturating_add(1);
            line.clear();
        }
    }

    let group_npi_text = group_npi_path.to_string_lossy();
    let npi_group_text = npi_group_path.to_string_lossy();
    let (group_count, membership_count) =
        group_npi_pairs.write_dense_sidecar(group_npi_text.as_ref())?;
    let (npi_count, reverse_membership_count) =
        npi_group_pairs.write_dense_sidecar(npi_group_text.as_ref())?;
    if membership_count != reverse_membership_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider membership sidecars contain different edge counts",
        ));
    }

    write_provider_npi_scope_from_dense_sidecar(
        npi_group_path,
        npi_scope_copy_path,
        npi_count,
        reverse_membership_count,
        group_count,
    )?;

    emit_json_record(
        &mut io::stdout().lock(),
        "provider_membership_sidecars",
        &json!({
            "input_files": input_paths.len(),
            "input_rows": input_rows,
            "membership_count": membership_count,
            "provider_group_count": group_count,
            "provider_npi_count": npi_count,
            "npi_scope_count": npi_count,
            "provider_group_npi_path": group_npi_path.display().to_string(),
            "provider_group_npi_bytes": group_npi_path.metadata()?.len(),
            "provider_npi_group_path": npi_group_path.display().to_string(),
            "provider_npi_group_bytes": npi_group_path.metadata()?.len(),
            "provider_npi_scope_copy_path": npi_scope_copy_path.display().to_string(),
            "provider_npi_scope_copy_format":
                "ptg2_provider_npi_scope_pg_binary_int8_v1",
            "provider_npi_scope_copy_bytes": npi_scope_copy_path.metadata()?.len(),
            "provider_npi_scope_copy_rows": npi_count,
        }),
    )
}

#[cfg(test)]
fn merge_manifest_copy_files(
    kind: &str,
    output_path: &Path,
    input_paths: &[String],
) -> io::Result<()> {
    merge_manifest_copy_files_with_options(
        kind,
        output_path,
        input_paths,
        DEFAULT_MANIFEST_MERGE_CHUNK_BYTES,
        DEFAULT_MANIFEST_MERGE_SORT_WORKERS,
    )
}

fn merge_manifest_copy_files_with_options(
    kind: &str,
    output_path: &Path,
    input_paths: &[String],
    chunk_max_bytes: usize,
    sort_workers: usize,
) -> io::Result<()> {
    let temp_dir = env::var_os("HLTHPRT_PTG2_MANIFEST_MERGE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir);
    std::fs::create_dir_all(&temp_dir)?;
    let chunk_max_bytes = chunk_max_bytes.max(1024 * 1024);
    let sort_workers = sort_workers.max(1);
    let mut sort_handles: Vec<thread::JoinHandle<io::Result<(usize, PathBuf)>>> = Vec::new();
    let mut sorted_chunks: Vec<(usize, PathBuf)> = Vec::new();
    let mut chunk_rows: Vec<Vec<u8>> = Vec::new();
    let mut chunk_bytes = 0usize;
    let mut input_rows = 0u64;
    let mut chunk_count = 0usize;
    for raw_path in input_paths {
        let file = match File::open(raw_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let mut reader = BufReader::new(file);
        loop {
            let mut line = Vec::new();
            let bytes = reader.read_until(b'\n', &mut line)?;
            if bytes == 0 {
                break;
            }
            chunk_bytes = chunk_bytes.saturating_add(bytes);
            input_rows = input_rows.saturating_add(1);
            chunk_rows.push(line);
            if chunk_bytes >= chunk_max_bytes {
                let rows = std::mem::take(&mut chunk_rows);
                sort_handles.push(manifest_spawn_sort_chunk(
                    kind,
                    rows,
                    chunk_count,
                    &temp_dir,
                ));
                chunk_count += 1;
                chunk_bytes = 0;
                manifest_flush_sort_handles(&mut sort_handles, &mut sorted_chunks, sort_workers)?;
            }
        }
    }
    if !chunk_rows.is_empty() {
        let rows = std::mem::take(&mut chunk_rows);
        sort_handles.push(manifest_spawn_sort_chunk(
            kind,
            rows,
            chunk_count,
            &temp_dir,
        ));
    }
    for handle in sort_handles {
        sorted_chunks.push(manifest_join_sort_chunk(handle)?);
    }
    sorted_chunks.sort_unstable_by_key(|(index, _)| *index);
    let chunk_paths: Vec<PathBuf> = sorted_chunks.into_iter().map(|(_, path)| path).collect();
    let mut output = BufWriter::new(File::create(output_path)?);
    let mut output_rows = 0u64;
    if !chunk_paths.is_empty() {
        let mut readers = Vec::with_capacity(chunk_paths.len());
        for chunk_path in &chunk_paths {
            readers.push(BufReader::new(File::open(chunk_path)?));
        }
        let mut heap = BinaryHeap::new();
        for reader_index in 0..readers.len() {
            manifest_merge_read_next(kind, reader_index, &mut readers, &mut heap)?;
        }
        let mut current_key: Option<Vec<u8>> = None;
        let mut selected_line: Option<Vec<u8>> = None;
        while let Some(item) = heap.pop() {
            if current_key.as_ref() != Some(&item.key) {
                if let Some(line) = selected_line.take() {
                    output.write_all(&line)?;
                    output_rows = output_rows.saturating_add(1);
                }
                current_key = Some(item.key.clone());
                selected_line = Some(item.line);
            } else if let Some(line) = selected_line.take() {
                selected_line = Some(manifest_prefer_row(kind, line, item.line));
            }
            manifest_merge_read_next(kind, item.reader_index, &mut readers, &mut heap)?;
        }
        if let Some(line) = selected_line.take() {
            output.write_all(&line)?;
            output_rows = output_rows.saturating_add(1);
        }
    }
    output.flush()?;
    for chunk_path in &chunk_paths {
        let _ = std::fs::remove_file(chunk_path);
    }
    emit_json_record(
        &mut io::stdout().lock(),
        "manifest_copy_merge_summary",
        &json!({
            "kind": kind,
            "input_files": input_paths.len(),
            "input_rows": input_rows,
            "output_rows": output_rows,
            "dropped_rows": input_rows.saturating_sub(output_rows),
            "chunk_count": chunk_paths.len(),
            "chunk_max_bytes": chunk_max_bytes,
            "sort_workers": sort_workers,
            "output_path": output_path.display().to_string(),
        }),
    )?;
    Ok(())
}

#[cfg(test)]
fn queue_pressure_incremented(before: u64, after: u64) -> bool {
    after == before + 1
}

#[cfg(test)]
#[path = "../tests/unit/bounded_queue_pressure.rs"]
mod bounded_queue_pressure;

fn shared_graph_manifest_error(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn shared_graph_required_object<'a>(
    value: &'a Value,
    label: &str,
) -> io::Result<&'a Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| shared_graph_manifest_error(format!("{label} must be an object")))
}

fn shared_graph_required_string(
    object: &Map<String, Value>,
    field_name: &str,
    label: &str,
) -> io::Result<String> {
    let value = object
        .get(field_name)
        .and_then(Value::as_str)
        .ok_or_else(|| {
            shared_graph_manifest_error(format!("{label}.{field_name} must be a string"))
        })?;
    if value.is_empty() {
        return Err(shared_graph_manifest_error(format!(
            "{label}.{field_name} must not be empty"
        )));
    }
    Ok(value.to_owned())
}

fn shared_graph_required_u64(
    object: &Map<String, Value>,
    field_name: &str,
    label: &str,
) -> io::Result<u64> {
    object
        .get(field_name)
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            shared_graph_manifest_error(format!(
                "{label}.{field_name} must be a non-negative integer"
            ))
        })
}

fn shared_graph_optional_u64(
    object: &Map<String, Value>,
    field_name: &str,
    label: &str,
) -> io::Result<Option<u64>> {
    match object.get(field_name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or_else(|| {
            shared_graph_manifest_error(format!(
                "{label}.{field_name} must be a non-negative integer or null"
            ))
        }),
    }
}

fn shared_graph_optional_string(
    object: &Map<String, Value>,
    field_name: &str,
    label: &str,
) -> io::Result<Option<String>> {
    match object.get(field_name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|text| Some(text.to_owned()))
            .ok_or_else(|| {
                shared_graph_manifest_error(format!(
                    "{label}.{field_name} must be a string or null"
                ))
            }),
    }
}

fn shared_graph_artifact_from_json(
    value: &Value,
    label: &str,
) -> io::Result<MembershipArtifactDescriptor> {
    let artifact = shared_graph_required_object(value, label)?;
    let metadata_label = format!("{label}.metadata");
    let metadata = shared_graph_required_object(
        artifact
            .get("metadata")
            .ok_or_else(|| shared_graph_manifest_error(format!("{metadata_label} is required")))?,
        &metadata_label,
    )?;
    Ok(MembershipArtifactDescriptor {
        path: PathBuf::from(shared_graph_required_string(artifact, "path", label)?),
        metadata: MembershipMetadata {
            record_format: shared_graph_required_string(
                metadata,
                "record_format",
                &metadata_label,
            )?,
            sha256: shared_graph_required_string(metadata, "sha256", &metadata_label)?,
            byte_count: shared_graph_required_u64(metadata, "byte_count", &metadata_label)?,
            owner_count: shared_graph_required_u64(metadata, "owner_count", &metadata_label)?,
            member_count: shared_graph_required_u64(metadata, "member_count", &metadata_label)?,
            member_global_count: shared_graph_optional_u64(
                metadata,
                "member_global_count",
                &metadata_label,
            )?,
            name: shared_graph_optional_string(metadata, "name", &metadata_label)?,
            source_shard_id: shared_graph_optional_string(
                metadata,
                "source_shard_id",
                &metadata_label,
            )?,
            shard_id: shared_graph_optional_string(metadata, "shard_id", &metadata_label)?,
        },
    })
}

fn shared_graph_shard_from_json(
    value: &Value,
    index: usize,
) -> io::Result<SharedGraphShardDescriptor> {
    let label = format!("shards[{index}]");
    let shard = shared_graph_required_object(value, &label)?;
    let artifact = |field_name: &str| {
        shared_graph_artifact_from_json(
            shard.get(field_name).ok_or_else(|| {
                shared_graph_manifest_error(format!("{label}.{field_name} is required"))
            })?,
            &format!("{label}.{field_name}"),
        )
    };
    Ok(SharedGraphShardDescriptor {
        shard_id: shared_graph_required_string(shard, "shard_id", &label)?,
        group_npi: artifact("group_npi")?,
        npi_group: artifact("npi_group")?,
        group_provider_set: artifact("group_provider_set")?,
        provider_set_group: artifact("provider_set_group")?,
    })
}

fn shared_graph_summary_path(path: &Path, label: &str) -> io::Result<String> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        shared_graph_manifest_error(format!("shared graph {label} path is not UTF-8"))
    })
}

fn run_shared_graph_converter(arguments: &[String]) -> io::Result<()> {
    if arguments.len() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: ptg2_scanner --convert-shared-graph <manifest_path>",
        ));
    }
    let manifest_path = Path::new(&arguments[0]);
    let manifest_bytes = std::fs::read(manifest_path)?;
    let manifest: Value = serde_json::from_slice(&manifest_bytes).map_err(|error| {
        shared_graph_manifest_error(format!("shared graph manifest is invalid JSON: {error}"))
    })?;
    let manifest = shared_graph_required_object(&manifest, "manifest")?;
    let provider_set_key_map_path = PathBuf::from(shared_graph_required_string(
        manifest,
        "provider_set_key_map_path",
        "manifest",
    )?);
    let output_directory = PathBuf::from(shared_graph_required_string(
        manifest,
        "output_directory",
        "manifest",
    )?);
    let shard_values = manifest
        .get("shards")
        .and_then(Value::as_array)
        .ok_or_else(|| shared_graph_manifest_error("manifest.shards must be an array"))?;
    if shard_values.is_empty() {
        return Err(shared_graph_manifest_error(
            "manifest.shards must contain at least one shard",
        ));
    }
    let shards = shard_values
        .iter()
        .enumerate()
        .map(|(index, value)| shared_graph_shard_from_json(value, index))
        .collect::<io::Result<Vec<_>>>()?;
    let summary =
        convert_shared_provider_graph(&shards, &provider_set_key_map_path, &output_directory)
            .map_err(|error| shared_graph_manifest_error(error.to_string()))?;
    let direction_metrics = summary
        .direction_metrics
        .iter()
        .map(|metric| {
            json!({
                "direction": metric.direction,
                "object_kind": metric.object_kind,
                "member_width": metric.member_width,
                "owner_count": metric.owner_count,
                "member_count": metric.member_count,
                "empty_owner_count": metric.empty_owner_count,
                "block_count": metric.block_count,
                "raw_byte_count": metric.raw_byte_count,
            })
        })
        .collect::<Vec<_>>();
    let edge_metrics = summary
        .edge_metrics
        .iter()
        .map(|metric| {
            json!({
                "edge_kind": metric.edge_kind,
                "input_edge_count": metric.input_edge_count,
                "unique_edge_count": metric.unique_edge_count,
                "duplicate_edge_count": metric.duplicate_edge_count,
            })
        })
        .collect::<Vec<_>>();
    let payload = json!({
        "format": "ptg2_v3_shared_graph_summary_v1",
        "scratch_directory": shared_graph_summary_path(&summary.scratch_directory, "scratch directory")?,
        "output_directory": shared_graph_summary_path(&summary.output_directory, "output directory")?,
        "block_copy_path": shared_graph_summary_path(&summary.block_copy_path, "block COPY")?,
        "owner_copy_path": shared_graph_summary_path(&summary.owner_copy_path, "owner COPY")?,
        "group_copy_path": shared_graph_summary_path(&summary.group_copy_path, "group COPY")?,
        "npi_copy_path": shared_graph_summary_path(&summary.npi_copy_path, "NPI COPY")?,
        "block_spool_path": shared_graph_summary_path(&summary.block_spool_path, "block spool")?,
        "owner_spool_path": shared_graph_summary_path(&summary.owner_spool_path, "owner spool")?,
        "group_map_path": shared_graph_summary_path(&summary.group_map_path, "group map")?,
        "reference_path": shared_graph_summary_path(&summary.reference_path, "reference")?,
        "block_count": summary.block_count,
        "owner_count": summary.owner_count,
        "provider_group_count": summary.provider_group_count,
        "npi_count": summary.npi_count,
        "support_digest": sha256_hex(&summary.support_digest),
        "direction_metrics": direction_metrics,
        "edge_metrics": edge_metrics,
        "input_byte_count": summary.input_byte_count,
        "raw_block_byte_count": summary.raw_block_byte_count,
        "stored_block_byte_count": summary.stored_block_byte_count,
        "integrity": {
            "shard_count": summary.integrity.shard_count,
            "artifact_count": summary.integrity.artifact_count,
            "checksum_byte_count": summary.integrity.checksum_byte_count,
            "reciprocal_pair_count": summary.integrity.reciprocal_pair_count,
            "reciprocal_edge_count": summary.integrity.reciprocal_edge_count,
            "input_edge_count": summary.integrity.input_edge_count,
            "unique_edge_count": summary.integrity.unique_edge_count,
            "duplicate_edge_count": summary.integrity.duplicate_edge_count,
        },
    });
    let payload = serde_json::to_vec(&payload)
        .map_err(|error| shared_graph_manifest_error(error.to_string()))?;
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "v3_shared_graph_summary\t{}", payload.len())?;
    stdout.write_all(&payload)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}

fn run_cli() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let first_arg = args.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: ptg2_scanner [--compact-serving] <path> <top_level_array>...",
        )
    })?;
    if first_arg == "--canon-version" {
        if args.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --canon-version",
            ));
        }
        println!("{}", canon_version_json());
        return Ok(());
    }
    if first_arg == "--address-evidence-alias-version" {
        if args.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --address-evidence-alias-version",
            ));
        }
        println!("{ADDRESS_EVIDENCE_ALIAS_NATIVE_CONTRACT}");
        return Ok(());
    }
    if first_arg == "--compact-serving" {
        let compact_args: Vec<String> = args.collect();
        return ptg2_scanner::compact_request::run_compact_serving_cli(&compact_args, scan_compact);
    }
    if first_arg == "--hospital-mrf-copy" {
        return run_hospital_mrf_cli(&args.collect::<Vec<_>>());
    }
    if first_arg == "--uhc-retain" {
        return run_uhc_retain_cli(&args.collect::<Vec<_>>());
    }
    if let Some(run_directory_mode) = provider_directory_cli(&first_arg) {
        return run_directory_mode(&args.collect::<Vec<_>>());
    }
    if first_arg == "--finalize-v3-runs" {
        return run_v3_finalizer(&args.collect::<Vec<_>>());
    }
    if first_arg == "--pack-v4-finalizer-copies" {
        return run_v4_finalizer_pack(&args.collect::<Vec<_>>());
    }
    if first_arg == "--convert-shared-graph" {
        return run_shared_graph_converter(&args.collect::<Vec<_>>());
    }
    if first_arg == "--serving-binary-copy-from-key-copy-stdio" {
        let kind = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                strict_v3_price_copy_stdio_usage(),
            )
        })?;
        return write_strict_v3_price_copy_from_pg_binary_stdio(&kind, &args.collect::<Vec<_>>());
    }
    if first_arg == "--merge-manifest-copy" {
        let parsed = parse_merge_manifest_copy_args(args)?;
        return merge_manifest_copy_files_with_options(
            &parsed.kind,
            Path::new(&parsed.output_path),
            &parsed.input_paths,
            parsed.chunk_max_bytes,
            parsed.sort_workers,
        );
    }
    if first_arg == "--provider-membership-sidecars" {
        let group_npi_path = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --provider-membership-sidecars <group_npi_path> <npi_group_path> <npi_scope_copy_path> <member_copy_path>...",
            )
        })?;
        let npi_group_path = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --provider-membership-sidecars <group_npi_path> <npi_group_path> <npi_scope_copy_path> <member_copy_path>...",
            )
        })?;
        let npi_scope_copy_path = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --provider-membership-sidecars <group_npi_path> <npi_group_path> <npi_scope_copy_path> <member_copy_path>...",
            )
        })?;
        let input_paths: Vec<String> = args.collect();
        return write_provider_membership_sidecars(
            Path::new(&group_npi_path),
            Path::new(&npi_group_path),
            Path::new(&npi_scope_copy_path),
            &input_paths,
        );
    }
    if first_arg == "--address-canonicalize-copy" {
        let input_path = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --address-canonicalize-copy <input_path> <output_path>",
            )
        })?;
        let output_path = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --address-canonicalize-copy <input_path> <output_path>",
            )
        })?;
        if args.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --address-canonicalize-copy <input_path> <output_path>",
            ));
        }
        return canonicalize_copy_file(Path::new(&input_path), Path::new(&output_path));
    }
    if first_arg == "--address-evidence-alias-copy" {
        let values: Vec<String> = args.collect();
        if values.len() != 6 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ptg2_scanner --address-evidence-alias-copy <archive_path> <membership_path> <aliases_path> <config_path> <output_path> <summary_path>",
            ));
        }
        return derive_evidence_alias_candidates(
            Path::new(&values[0]),
            Path::new(&values[1]),
            Path::new(&values[2]),
            Path::new(&values[3]),
            Path::new(&values[4]),
            Path::new(&values[5]),
        );
    }
    let arrays: Vec<String> = args.collect();
    if arrays.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "at least one top-level array name is required",
        ));
    }
    scan(Path::new(&first_arg), &arrays)
}

fn scanner_failure_code(error: &io::Error) -> &'static str {
    let message = error.to_string();
    if source_witness::is_capacity_failure(&message) {
        "witness_payload_limit"
    } else {
        "scanner_failure"
    }
}

fn main() {
    if let Err(error) = run_cli() {
        let payload = json!({
            "code": scanner_failure_code(&error),
            "kind": format!("{:?}", error.kind()),
            "message": error.to_string(),
        });
        eprintln!("PTG2_SCANNER_ERROR\t{payload}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod main_test_suite;
