// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming binary PGCOPY and shard-proof validator for Provider Directory admission.

mod capture;

use crate::provider_directory_rows::is_sha256_hex;
use crate::retained_fhir_capture::hash::{sha256_bytes_hex, write_string};
use capture::{
    read_captured_value, require_captured_ascii, skip_captured_value, write_captured_json,
    CaptureBudget, CapturedValue,
};
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use flate2::Compression;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use struson::reader::{
    DuplicateNameDetection, JsonReader, JsonStreamReader, ReaderSettings, ValueType,
};

const COPY_SIGNATURE: &[u8; 19] = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00";
const RAW_METADATA_MAX_BYTES: i32 = 256 * 1024 * 1024;
const ADMISSION_METADATA_SUMMARY_MAX_BYTES: usize = 1_048_576;
const RESOURCE_TYPE_MAX_COUNT: usize = 64;
const RESOURCE_TYPE_MAX_BYTES: usize = 64;
const RESERVED_SUMMARY_KEY: &str = "provider_directory_content_proof_admission_summary_v1";
const GENERIC_PROOF_KEY: &str = "provider_directory_content_proof_v1";
const UHC_PROOF_KEY: &str = "uhc_canonical_content_proof_v1";

const SEMANTIC_PROOF_FIELDS: [&str; 21] = [
    "acquisition_root_run_id",
    "complete",
    "contract_id",
    "dataset_hash",
    "dataset_id",
    "endpoint_id",
    "npi_set_sha256",
    "proof_resource_scope",
    "proof_sha256",
    "resource_count",
    "resource_counts",
    "resource_hash_contract",
    "resource_hashes",
    "selected_resources",
    "semantic_projection_as_of",
    "semantic_union",
    "shard_count",
    "shard_set_sha256",
    "shards",
    "source_ids",
    "source_metrics",
];

const DESCRIPTOR_FIELDS: [&str; 12] = [
    "acquisition_root_run_id",
    "artifact_byte_count",
    "artifact_sha256",
    "dataset_id",
    "endpoint_id",
    "first_identity",
    "input_sha256",
    "last_identity",
    "resource_count",
    "resource_counts",
    "shard_id",
    "source_ids",
];

pub struct AdmissionCopySummary {
    pub seen_root_keys: Vec<String>,
    pub root_entries_json: Vec<(String, String)>,
    pub proof_header_json: String,
    pub shard_count: usize,
    pub shard_set_sha256: String,
    pub proof_sha256: String,
    pub resource_count: u64,
    pub resource_counts: Vec<(String, u64)>,
    pub shard_source_ids: Option<Vec<String>>,
    pub first_shard_error: Option<String>,
}

fn find_field<'a>(
    entries: &'a [(String, CapturedValue)],
    target: &str,
) -> Option<&'a CapturedValue> {
    entries.iter().find(|(k, _)| k == target).map(|(_, v)| v)
}

fn as_str(val: Option<&CapturedValue>) -> Option<&str> {
    match val {
        Some(CapturedValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn as_u64_positive(val: Option<&CapturedValue>) -> Option<u64> {
    match val {
        Some(CapturedValue::Int(digits)) => {
            let parsed = digits.parse::<u64>().ok()?;
            (parsed > 0).then_some(parsed)
        }
        _ => None,
    }
}

fn compute_expected_shard_id(
    dataset_id: &str,
    endpoint_id: &str,
    root_run_id: &str,
    source_ids: &[String],
    input_sha256: &str,
) -> String {
    let mut buf = Vec::with_capacity(256);
    buf.push(b'[');
    write_string(dataset_id, true, &mut buf);
    buf.push(b',');
    write_string(endpoint_id, true, &mut buf);
    buf.push(b',');
    write_string(root_run_id, true, &mut buf);
    buf.push(b',');
    buf.push(b'[');
    for (idx, src) in source_ids.iter().enumerate() {
        if idx > 0 {
            buf.push(b',');
        }
        write_string(src, true, &mut buf);
    }
    buf.push(b']');
    buf.push(b',');
    write_string(input_sha256, true, &mut buf);
    buf.push(b']');
    sha256_bytes_hex(&buf)
}

fn check_shard_proof_store_contract(
    entries: &[(String, CapturedValue)],
    expected_dataset_id: &str,
    expected_endpoint_id: &str,
    expected_root_run_id: &str,
    common_source_ids: &mut Option<Vec<String>>,
) -> Result<(), String> {
    let input_sha256 = as_str(find_field(entries, "input_sha256"))
        .filter(|h| is_sha256_hex(h))
        .ok_or_else(|| "provider directory proof shard input hash is invalid".to_owned())?;
    let _artifact_sha256 = as_str(find_field(entries, "artifact_sha256"))
        .filter(|h| is_sha256_hex(h))
        .ok_or_else(|| "provider directory proof shard artifact hash is invalid".to_owned())?;
    let shard_id = as_str(find_field(entries, "shard_id"))
        .filter(|h| is_sha256_hex(h))
        .ok_or_else(|| "provider directory proof shard ID is invalid".to_owned())?;
    let source_ids: Vec<String> = match find_field(entries, "source_ids") {
        Some(CapturedValue::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let CapturedValue::Str(s) = item else {
                    return Err("provider directory proof shard lineage is invalid".to_owned());
                };
                out.push(s.clone());
            }
            out
        }
        _ => return Err("provider directory proof shard lineage is invalid".to_owned()),
    };
    let expected_shard_id = compute_expected_shard_id(
        expected_dataset_id,
        expected_endpoint_id,
        expected_root_run_id,
        &source_ids,
        input_sha256,
    );
    if shard_id != expected_shard_id
        || as_str(find_field(entries, "dataset_id")) != Some(expected_dataset_id)
        || as_str(find_field(entries, "endpoint_id")) != Some(expected_endpoint_id)
        || as_str(find_field(entries, "acquisition_root_run_id")) != Some(expected_root_run_id)
    {
        return Err("provider directory proof shard lineage is invalid".to_owned());
    }
    match common_source_ids {
        Some(prev) if prev != &source_ids => {
            return Err("provider directory proof shard lineage is invalid".to_owned());
        }
        None => *common_source_ids = Some(source_ids),
        Some(_) => {}
    }
    if as_u64_positive(find_field(entries, "artifact_byte_count")).is_none() {
        return Err("provider directory proof shard artifact byte count is invalid".to_owned());
    }
    let parse_identity = |name: &str| -> Result<[&str; 3], String> {
        let Some(CapturedValue::Array(parts)) = find_field(entries, name) else {
            return Err("provider directory proof shard identity is invalid".to_owned());
        };
        if parts.len() != 3 {
            return Err("provider directory proof shard identity is invalid".to_owned());
        }
        let mut triple = ["", "", ""];
        for (idx, part) in parts.iter().enumerate() {
            let CapturedValue::Str(text) = part else {
                return Err("provider directory proof shard identity is invalid".to_owned());
            };
            if text.is_empty() {
                return Err("provider directory proof shard identity is invalid".to_owned());
            }
            triple[idx] = text.as_str();
        }
        if !is_sha256_hex(triple[2]) {
            return Err("provider directory proof shard payload hash is invalid".to_owned());
        }
        Ok(triple)
    };
    let first_id = parse_identity("first_identity")?;
    let last_id = parse_identity("last_identity")?;
    if (first_id[0], first_id[1]) > (last_id[0], last_id[1]) {
        return Err("provider directory proof shard identity range is invalid".to_owned());
    }
    Ok(())
}

struct ShardStreamState {
    shard_count: usize,
    shard_set_hasher: Sha256,
    compressed_shards: DeflateEncoder<BufWriter<File>>,
    resource_count: u64,
    resource_counts: BTreeMap<String, u64>,
    previous_shard_id: Option<String>,
    common_source_ids: Option<Vec<String>>,
    first_shard_error: Option<String>,
}

impl ShardStreamState {
    fn new(scratch_directory: Option<&Path>) -> Result<Self, &'static str> {
        let spool_file = match scratch_directory {
            Some(dir) => tempfile::tempfile_in(dir),
            None => tempfile::tempfile(),
        }
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        Ok(Self {
            shard_count: 0,
            shard_set_hasher: Sha256::new(),
            compressed_shards: DeflateEncoder::new(
                BufWriter::with_capacity(64 * 1024, spool_file),
                Compression::fast(),
            ),
            resource_count: 0,
            resource_counts: BTreeMap::new(),
            previous_shard_id: None,
            common_source_ids: None,
            first_shard_error: None,
        })
    }

    fn accept_shard(
        &mut self,
        captured: CapturedValue,
        expected_ids: (&str, &str, &str),
    ) -> Result<(), &'static str> {
        let CapturedValue::Object(entries) = captured else {
            return Err("provider_directory_admission_shard_shape_invalid");
        };
        if entries.len() != DESCRIPTOR_FIELDS.len()
            || !DESCRIPTOR_FIELDS
                .iter()
                .all(|req| entries.iter().any(|(k, _)| k == req))
        {
            return Err("provider_directory_admission_shard_shape_invalid");
        }
        let wrapped = CapturedValue::Object(entries);
        require_captured_ascii(&wrapped)?;
        let CapturedValue::Object(entries) = wrapped else {
            unreachable!()
        };
        let Some(res_count) = as_u64_positive(find_field(&entries, "resource_count")) else {
            return Err("provider_directory_admission_shard_count_invalid");
        };
        let Some(CapturedValue::Object(rc_entries)) = find_field(&entries, "resource_counts")
        else {
            return Err("provider_directory_admission_shard_count_invalid");
        };
        if rc_entries.is_empty() {
            return Err("provider_directory_admission_shard_count_invalid");
        }
        let mut rc_sum = 0u64;
        for (rt, count_val) in rc_entries {
            if rt.is_empty() {
                return Err("provider_directory_admission_shard_count_invalid");
            }
            let Some(c) = as_u64_positive(Some(count_val)) else {
                return Err("provider_directory_admission_shard_count_invalid");
            };
            rc_sum = rc_sum
                .checked_add(c)
                .ok_or("provider_directory_admission_shard_count_invalid")?;
        }
        if rc_sum != res_count {
            return Err("provider_directory_admission_shard_count_invalid");
        }
        if rc_entries.len() > RESOURCE_TYPE_MAX_COUNT
            || rc_entries
                .iter()
                .any(|(rt, _)| rt.len() > RESOURCE_TYPE_MAX_BYTES)
        {
            return Err("provider_directory_admission_resource_types_invalid");
        }
        let mut combined_types: BTreeSet<&str> =
            self.resource_counts.keys().map(String::as_str).collect();
        for (rt, _) in rc_entries {
            combined_types.insert(rt.as_str());
        }
        if combined_types.len() > RESOURCE_TYPE_MAX_COUNT {
            return Err("provider_directory_admission_resource_types_invalid");
        }
        let mut stable_bytes = Vec::with_capacity(512);
        let wrapped = CapturedValue::Object(entries);
        write_captured_json(&wrapped, true, &mut stable_bytes);
        let CapturedValue::Object(entries) = wrapped else {
            unreachable!()
        };

        if self.shard_count > 0 {
            self.shard_set_hasher.update(b"\n");
            self.compressed_shards
                .write_all(b",")
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        }
        self.shard_set_hasher.update(&stable_bytes);
        self.compressed_shards
            .write_all(&stable_bytes)
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;

        let Some(shard_id) = as_str(find_field(&entries, "shard_id")).filter(|s| is_sha256_hex(s))
        else {
            return Err("provider_directory_admission_shard_order_invalid");
        };
        if let Some(prev) = &self.previous_shard_id
            && shard_id <= prev.as_str()
        {
            return Err("provider_directory_admission_shard_order_invalid");
        }
        let next_resource_count = self
            .resource_count
            .checked_add(res_count)
            .ok_or("provider_directory_admission_shard_count_invalid")?;
        let mut updated_counts = Vec::new();
        if let Some(CapturedValue::Object(rc_entries)) = find_field(&entries, "resource_counts") {
            updated_counts.reserve(rc_entries.len());
            for (rt, count_val) in rc_entries {
                let Some(c) = as_u64_positive(Some(count_val)) else {
                    return Err("provider_directory_admission_shard_count_invalid");
                };
                let current = self.resource_counts.get(rt).copied().unwrap_or(0);
                let next_type_count = current
                    .checked_add(c)
                    .ok_or("provider_directory_admission_shard_count_invalid")?;
                updated_counts.push((rt.clone(), next_type_count));
            }
        }
        self.previous_shard_id = Some(shard_id.to_owned());
        self.resource_count = next_resource_count;
        for (rt, next_type_count) in updated_counts {
            self.resource_counts.insert(rt, next_type_count);
        }
        if self.first_shard_error.is_none()
            && let Err(msg) = check_shard_proof_store_contract(
                &entries,
                expected_ids.0,
                expected_ids.1,
                expected_ids.2,
                &mut self.common_source_ids,
            )
        {
            self.first_shard_error = Some(msg);
        }
        self.shard_count += 1;
        Ok(())
    }
}

fn compute_proof_digest<R: Read>(
    proof_header: &BTreeMap<String, CapturedValue>,
    compressed_shards_reader: R,
) -> Result<String, &'static str> {
    let mut hasher = Sha256::new();
    hasher.update(b"{");
    let mut all_keys: BTreeSet<&str> = proof_header
        .keys()
        .map(String::as_str)
        .filter(|&k| k != "proof_sha256")
        .collect();
    all_keys.insert("shards");
    let mut key_buf = Vec::with_capacity(64);
    let mut shard_reader = Some(compressed_shards_reader);
    for (idx, key) in all_keys.into_iter().enumerate() {
        if idx > 0 {
            hasher.update(b",");
        }
        key_buf.clear();
        write_string(key, true, &mut key_buf);
        key_buf.push(b':');
        hasher.update(&key_buf);
        if key != "shards" {
            let mut val_buf = Vec::new();
            write_captured_json(&proof_header[key], true, &mut val_buf);
            hasher.update(&val_buf);
            continue;
        }
        hasher.update(b"[");
        let reader = shard_reader
            .take()
            .ok_or("provider_directory_admission_copy_parse_invalid")?;
        let mut decoder = DeflateDecoder::new(reader);
        let mut chunk = [0u8; 32 * 1024];
        loop {
            let n = decoder
                .read(&mut chunk)
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            if n == 0 {
                break;
            }
            hasher.update(&chunk[..n]);
        }
        hasher.update(b"]");
    }
    hasher.update(b"}");
    Ok(format_digest(hasher))
}

fn format_digest(hasher: Sha256) -> String {
    let bytes = hasher.finalize();
    let mut out = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 15)]));
    }
    out
}

fn record_root_metadata_entry(
    root_entries_json: &mut Vec<(String, String)>,
    root_summary_bytes: &mut usize,
    root_key: String,
    captured: &CapturedValue,
) -> Result<(), &'static str> {
    let mut key_bytes = Vec::new();
    write_captured_json(&CapturedValue::Str(root_key.clone()), false, &mut key_bytes);
    let mut val_bytes = Vec::new();
    write_captured_json(captured, false, &mut val_bytes);
    let separator = usize::from(!root_entries_json.is_empty());
    let entry_size = key_bytes
        .len()
        .saturating_add(1)
        .saturating_add(val_bytes.len())
        .saturating_add(separator);
    *root_summary_bytes = root_summary_bytes.saturating_add(entry_size);
    if *root_summary_bytes > ADMISSION_METADATA_SUMMARY_MAX_BYTES {
        return Err("provider_directory_admission_metadata_summary_unbounded");
    }
    let val_json = String::from_utf8(val_bytes)
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    root_entries_json.push((root_key, val_json));
    Ok(())
}

pub fn parse_admission_copy_file(
    copy_path: &Path,
    expected_dataset_id: &str,
    expected_endpoint_id: &str,
    expected_root_run_id: &str,
    scratch_directory: Option<&Path>,
) -> Result<AdmissionCopySummary, &'static str> {
    parse_admission_copy_file_with_options(
        copy_path,
        expected_dataset_id,
        expected_endpoint_id,
        expected_root_run_id,
        scratch_directory,
        &[],
    )
}

pub fn parse_admission_copy_file_with_options(
    copy_path: &Path,
    expected_dataset_id: &str,
    expected_endpoint_id: &str,
    expected_root_run_id: &str,
    scratch_directory: Option<&Path>,
    skip_root_keys: &[&str],
) -> Result<AdmissionCopySummary, &'static str> {
    let file =
        File::open(copy_path).map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    let mut reader = BufReader::with_capacity(256 * 1024, file);
    let mut header = [0u8; 19];
    if reader.read_exact(&mut header).is_err() || &header != COPY_SIGNATURE {
        return Err("provider_directory_admission_copy_header_invalid");
    }
    let mut field_count_raw = [0u8; 2];
    if reader.read_exact(&mut field_count_raw).is_err() || i16::from_be_bytes(field_count_raw) != 1
    {
        return Err("provider_directory_admission_copy_shape_invalid");
    }
    let mut field_len_raw = [0u8; 4];
    if reader.read_exact(&mut field_len_raw).is_err() {
        return Err("provider_directory_admission_copy_shape_invalid");
    }
    let field_len = i32::from_be_bytes(field_len_raw);
    if !(0..=RAW_METADATA_MAX_BYTES).contains(&field_len) {
        return Err("provider_directory_admission_copy_size_invalid");
    }

    let mut seen_root_keys_set = HashSet::new();
    let mut seen_root_keys = Vec::new();
    let mut root_entries_json = Vec::new();
    let mut root_summary_bytes: usize = 2;
    let mut seen_proof_keys = HashSet::new();
    let mut proof_header = BTreeMap::new();
    let mut shard_state = ShardStreamState::new(scratch_directory)?;

    {
        let mut limited = (&mut reader).take(field_len as u64);
        let settings = ReaderSettings {
            allow_empty_document: false,
            allow_comments: false,
            allow_trailing_comma: false,
            allow_multi_top_level_values: false,
            track_path: false,
            max_nesting_depth: Some(1024),
            restrict_number_values: false,
            duplicate_name_detection: DuplicateNameDetection::Disabled,
        };
        let mut json_reader = JsonStreamReader::new_custom(&mut limited, settings);
        let root_type = json_reader
            .peek()
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        if root_type != ValueType::Object {
            return Err("provider_directory_admission_metadata_invalid");
        }
        json_reader
            .begin_object()
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        while json_reader
            .has_next()
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
        {
            let root_key = json_reader
                .next_name_owned()
                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            if !seen_root_keys_set.insert(root_key.clone()) {
                return Err("provider_directory_admission_metadata_duplicate");
            }
            seen_root_keys.push(root_key.clone());
            if root_key == RESERVED_SUMMARY_KEY {
                return Err("provider_directory_admission_reserved_metadata_key");
            }
            if skip_root_keys.contains(&root_key.as_str()) {
                let mut skip_budget = CaptureBudget::new(true);
                skip_captured_value(&mut json_reader, &mut skip_budget)?;
            } else if root_key == UHC_PROOF_KEY {
                let mut budget = CaptureBudget::new(false);
                let captured = read_captured_value(&mut json_reader, &mut budget)?;
                record_root_metadata_entry(
                    &mut root_entries_json,
                    &mut root_summary_bytes,
                    root_key,
                    &captured,
                )?;
            } else if root_key == GENERIC_PROOF_KEY {
                let next_kind = json_reader
                    .peek()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                if next_kind != ValueType::Object {
                    return Err("provider_directory_admission_proof_invalid");
                }
                json_reader
                    .begin_object()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                while json_reader
                    .has_next()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
                {
                    let pkey = json_reader
                        .next_name_owned()
                        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                    if !seen_proof_keys.insert(pkey.clone()) {
                        return Err("provider_directory_admission_proof_duplicate");
                    }
                    if SEMANTIC_PROOF_FIELDS.binary_search(&pkey.as_str()).is_err() {
                        return Err("provider_directory_admission_proof_keyset_invalid");
                    }
                    if pkey == "shards" {
                        let skind = json_reader
                            .peek()
                            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                        if skind != ValueType::Array {
                            return Err("provider_directory_admission_shards_invalid");
                        }
                        json_reader
                            .begin_array()
                            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                        while json_reader
                            .has_next()
                            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
                        {
                            let item_kind = json_reader
                                .peek()
                                .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                            if item_kind != ValueType::Object {
                                return Err("provider_directory_admission_shard_shape_invalid");
                            }
                            let mut sbudget = CaptureBudget::new(false);
                            let shard_val = read_captured_value(&mut json_reader, &mut sbudget)?;
                            shard_state.accept_shard(
                                shard_val,
                                (
                                    expected_dataset_id,
                                    expected_endpoint_id,
                                    expected_root_run_id,
                                ),
                            )?;
                        }
                        json_reader
                            .end_array()
                            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
                    } else {
                        let mut pbudget = CaptureBudget::new(false);
                        let pval = read_captured_value(&mut json_reader, &mut pbudget)?;
                        require_captured_ascii(&pval)?;
                        proof_header.insert(pkey, pval);
                    }
                }
                json_reader
                    .end_object()
                    .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
            } else {
                let mut rbudget = CaptureBudget::new(true);
                let rval = read_captured_value(&mut json_reader, &mut rbudget)?;
                record_root_metadata_entry(
                    &mut root_entries_json,
                    &mut root_summary_bytes,
                    root_key,
                    &rval,
                )?;
            }
        }
        json_reader
            .end_object()
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        json_reader
            .consume_trailing_whitespace()
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        if limited.limit() != 0 {
            return Err("provider_directory_admission_copy_trailer_invalid");
        }
    }

    let mut trailer = [0u8; 2];
    if reader.read_exact(&mut trailer).is_err() || trailer != [0xFF, 0xFF] {
        return Err("provider_directory_admission_copy_trailer_invalid");
    }
    let mut extra = [0u8; 1];
    if reader
        .read(&mut extra)
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?
        != 0
    {
        return Err("provider_directory_admission_copy_trailer_invalid");
    }

    let mut spool_writer = shard_state
        .compressed_shards
        .finish()
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    spool_writer
        .flush()
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    let mut spool_file = spool_writer
        .into_inner()
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
    let proof_sha256 = if seen_root_keys_set.contains(GENERIC_PROOF_KEY) {
        spool_file
            .seek(SeekFrom::Start(0))
            .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;
        compute_proof_digest(
            &proof_header,
            BufReader::with_capacity(64 * 1024, spool_file),
        )?
    } else {
        String::new()
    };
    let shard_set_sha256 = format_digest(shard_state.shard_set_hasher);

    let header_obj = CapturedValue::Object(
        proof_header
            .into_iter()
            .collect::<Vec<(String, CapturedValue)>>(),
    );
    let mut header_bytes = Vec::new();
    write_captured_json(&header_obj, true, &mut header_bytes);
    let proof_header_json = String::from_utf8(header_bytes)
        .map_err(|_| "provider_directory_admission_copy_parse_invalid")?;

    Ok(AdmissionCopySummary {
        seen_root_keys,
        root_entries_json,
        proof_header_json,
        shard_count: shard_state.shard_count,
        shard_set_sha256,
        proof_sha256,
        resource_count: shard_state.resource_count,
        resource_counts: shard_state.resource_counts.into_iter().collect(),
        shard_source_ids: shard_state.common_source_ids,
        first_shard_error: shard_state.first_shard_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn write_binary_copy(path: &Path, json_bytes: &[u8]) {
        let mut out = Vec::with_capacity(COPY_SIGNATURE.len() + 8 + json_bytes.len());
        out.extend_from_slice(COPY_SIGNATURE);
        out.extend_from_slice(&1i16.to_be_bytes());
        out.extend_from_slice(&(json_bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(json_bytes);
        out.extend_from_slice(&[0xFF, 0xFF]);
        std::fs::write(path, out).unwrap();
    }

    #[test]
    fn rejects_extreme_decimal_exponent_and_oversized_string_before_unbounded_capture() {
        let dir = tempdir().unwrap();

        let exp_copy = dir.path().join("extreme_exp.copy");
        write_binary_copy(
            &exp_copy,
            b"{\"num\":1.0e-170141183460469231731687303715884105728}",
        );
        let exp_err = parse_admission_copy_file(&exp_copy, "ds", "ep", "run", Some(dir.path()))
            .err()
            .unwrap();
        assert_eq!(exp_err, "provider_directory_admission_number_invalid");

        let huge_str_copy = dir.path().join("huge_str.copy");
        let mut huge_payload = b"{\"blob\":\"".to_vec();
        huge_payload.resize(huge_payload.len() + 1_200_000, b'a');
        huge_payload.extend_from_slice(b"\"}");
        write_binary_copy(&huge_str_copy, &huge_payload);
        let huge_err =
            parse_admission_copy_file(&huge_str_copy, "ds", "ep", "run", Some(dir.path()))
                .err()
                .unwrap();
        assert_eq!(huge_err, "provider_directory_admission_capture_unbounded");
    }

    #[test]
    fn rejects_aggregate_resource_count_overflow() {
        let dir = tempdir().unwrap();
        let mut state = ShardStreamState::new(Some(dir.path())).unwrap();
        let make_shard = |shard_id: &str, count: &str| {
            let text = format!(
                "{{\"acquisition_root_run_id\":\"run\",\"artifact_byte_count\":10,\"artifact_sha256\":\"{}\",\"dataset_id\":\"ds\",\"endpoint_id\":\"ep\",\"first_identity\":[\"Practitioner\",\"a\",\"{}\"],\"input_sha256\":\"{}\",\"last_identity\":[\"Practitioner\",\"z\",\"{}\"],\"resource_count\":{},\"resource_counts\":{{\"Practitioner\":{}}},\"shard_id\":\"{}\",\"source_ids\":[\"s1\"]}}",
                "a".repeat(64),
                "b".repeat(64),
                "d".repeat(64),
                "c".repeat(64),
                count,
                count,
                shard_id,
            );
            let mut reader = JsonStreamReader::new(text.as_bytes());
            let mut budget = CaptureBudget::new(false);
            read_captured_value(&mut reader, &mut budget).unwrap()
        };
        state
            .accept_shard(
                make_shard(&"1".repeat(64), "18446744073709551615"),
                ("ds", "ep", "run"),
            )
            .unwrap();
        let err = state
            .accept_shard(make_shard(&"2".repeat(64), "1"), ("ds", "ep", "run"))
            .unwrap_err();
        assert_eq!(err, "provider_directory_admission_shard_count_invalid");
        assert_eq!(state.resource_count, u64::MAX);
        assert_eq!(state.resource_counts.get("Practitioner"), Some(&u64::MAX));
    }

    #[test]
    fn skipped_root_keys_enforce_scalar_numeric_and_duplicate_guards_without_aggregate_cap() {
        let dir = tempdir().unwrap();

        // Oversized skipped field (> 1 MiB aggregate, each scalar < 1 MiB) passes when skipped, fails otherwise.
        let mut oversized = br#"{"resource_diagnostics":{"entries":["#.to_vec();
        for idx in 0..1100 {
            if idx > 0 {
                oversized.push(b',');
            }
            oversized.push(b'"');
            oversized.resize(oversized.len() + 1024, b'x');
            oversized.push(b'"');
        }
        oversized.extend_from_slice(br#"]},"following":true}"#);
        let copy_path = dir.path().join("skipped_ok.copy");
        write_binary_copy(&copy_path, &oversized);
        assert_eq!(
            parse_admission_copy_file(&copy_path, "ds", "ep", "run", Some(dir.path()))
                .err()
                .unwrap(),
            "provider_directory_admission_capture_unbounded"
        );
        let parsed = parse_admission_copy_file_with_options(
            &copy_path,
            "ds",
            "ep",
            "run",
            Some(dir.path()),
            &["resource_diagnostics"],
        )
        .unwrap();
        assert_eq!(
            parsed.seen_root_keys,
            vec!["resource_diagnostics".to_owned(), "following".to_owned()]
        );
        assert_eq!(
            parsed.root_entries_json,
            vec![("following".to_owned(), "true".to_owned())]
        );

        // Deep nesting (256 arrays) works without stack overflow.
        let mut nested = br#"{"resource_diagnostics":"#.to_vec();
        nested.resize(nested.len() + 256, b'[');
        nested.push(b'0');
        nested.resize(nested.len() + 256, b']');
        nested.extend_from_slice(br#","ok":1}"#);
        let nested_path = dir.path().join("nested.copy");
        write_binary_copy(&nested_path, &nested);
        let nested_parsed = parse_admission_copy_file_with_options(
            &nested_path,
            "ds",
            "ep",
            "run",
            Some(dir.path()),
            &["resource_diagnostics"],
        )
        .unwrap();
        assert_eq!(
            nested_parsed.root_entries_json,
            vec![("ok".to_owned(), "1".to_owned())]
        );

        // Invalid number inside skipped field is still rejected.
        let bad_num_path = dir.path().join("bad_num.copy");
        write_binary_copy(&bad_num_path, br#"{"resource_diagnostics":1e4096}"#);
        assert_eq!(
            parse_admission_copy_file_with_options(
                &bad_num_path,
                "ds",
                "ep",
                "run",
                Some(dir.path()),
                &["resource_diagnostics"],
            )
            .err()
            .unwrap(),
            "provider_directory_admission_number_invalid"
        );

        // Single >1 MiB scalar string inside skipped field is still rejected.
        let mut huge_scalar = br#"{"resource_diagnostics":""#.to_vec();
        huge_scalar.resize(huge_scalar.len() + 1_048_577, b'a');
        huge_scalar.extend_from_slice(br#""}"#);
        let huge_scalar_path = dir.path().join("huge_scalar.copy");
        write_binary_copy(&huge_scalar_path, &huge_scalar);
        assert_eq!(
            parse_admission_copy_file_with_options(
                &huge_scalar_path,
                "ds",
                "ep",
                "run",
                Some(dir.path()),
                &["resource_diagnostics"],
            )
            .err()
            .unwrap(),
            "provider_directory_admission_capture_unbounded"
        );

        // Duplicate skipped root key is still rejected.
        let dup_path = dir.path().join("dup.copy");
        write_binary_copy(
            &dup_path,
            br#"{"resource_diagnostics":{},"resource_diagnostics":{}}"#,
        );
        assert_eq!(
            parse_admission_copy_file_with_options(
                &dup_path,
                "ds",
                "ep",
                "run",
                Some(dir.path()),
                &["resource_diagnostics"],
            )
            .err()
            .unwrap(),
            "provider_directory_admission_metadata_duplicate"
        );

        // UHC canonical proof key enforces allow_payload_numbers = false.
        let uhc_float_path = dir.path().join("uhc_float.copy");
        write_binary_copy(
            &uhc_float_path,
            br#"{"uhc_canonical_content_proof_v1":{"bad":1.5}}"#,
        );
        assert_eq!(
            parse_admission_copy_file(&uhc_float_path, "ds", "ep", "run", Some(dir.path()))
                .err()
                .unwrap(),
            "provider_directory_admission_proof_shape_invalid"
        );
    }
}
