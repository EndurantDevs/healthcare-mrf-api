use crate::*;

#[cfg(test)]
pub(crate) const V3_FINALIZER_DEFAULT_IDENTITY_MAP_MAX_BYTES: usize = 48 * 1024 * 1024 * 1024;
pub(crate) const V3_FINALIZER_MAX_WORKERS: usize = 64;
pub(crate) const V3_FINALIZER_RESOURCE_CONTRACT: &str = "ptg2_v3_finalizer_resources_v1";
pub(crate) const V3_FINALIZER_SORT_MEMORY_SCOPE: &str = "process_total_across_workers_v1";
pub(crate) const V3_FINALIZER_SORT_OVERHEAD_BYTES_PER_ACTIVE_WORKER: usize = 4 * 1024 * 1024;
pub(crate) const V3_FINALIZER_HOT_BLOCK_BYTES: usize = 64 * 1024;
pub(crate) const V3_FINALIZER_ASSIGNED_BYTES: usize = 20;
#[cfg(test)]
pub(crate) const V3_FINALIZER_PRICE_KEY_MAP_RECORD_BYTES: usize = GLOBAL_ID_BYTES + 4;
pub(crate) const V3_FINALIZER_PROVIDER_PROJECTION_MAX_BYTES_PER_ENTRY: usize = 1024;
pub(crate) const V3_FINALIZER_PROVIDER_CODE_BITMAP_MAX_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const V3_FINALIZER_ENCODER_BLOCK_BUFFER_MULTIPLIER: usize = 10;
pub(crate) const V3_FINALIZER_ENCODER_PROVIDER_CODE_BYTES_PER_CODE: usize = 64;
pub(crate) const V3_FINALIZER_ENCODER_FIXED_WORKSPACE_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const V3_FINALIZER_SHARED_BLOCK_COMPRESSION_WORKSPACE_BYTES_PER_WORKER: usize =
    512 * 1024;
pub(crate) const V3_FINALIZER_CODE_DICTIONARY_MEMORY_BYTES_PER_SOURCE_ROW: usize = 512;
pub(crate) const V3_FINALIZER_CODE_DICTIONARY_FILE_MEMORY_MULTIPLIER: usize = 2;
pub(crate) const V3_FINALIZER_SUPPORT_HASH_DOMAIN: &[u8] = b"PTG2V3SUPPORT\x01";
pub(crate) const V3_FINALIZER_CODE_ROW_HASH_DOMAIN: &[u8] = b"PTG2V3CODEDICT\x01";
pub(crate) const V3_FINALIZER_PROVIDER_ROW_HASH_DOMAIN: &[u8] = b"PTG2V3PROVIDERDICT\x01";
pub(crate) const V3_FINALIZER_PRICE_KEY_MAP_HASH_DOMAIN: &[u8] = b"PTG2V3PRICEKEYMAP\x01";
pub(crate) const V3_PROVIDER_SET_METADATA_FORMAT: &str = "ptg2_v3_provider_set_metadata_copy";
pub(crate) const V3_PROVIDER_SET_METADATA_VERSION: u64 = 1;

pub(crate) fn v3_finalizer_provider_projection_max_bytes(
    provider_set_count: usize,
) -> io::Result<usize> {
    provider_set_count
        .checked_mul(V3_FINALIZER_PROVIDER_PROJECTION_MAX_BYTES_PER_ENTRY)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider projection memory estimate overflow",
            )
        })
}

pub(crate) fn v3_finalizer_encoder_workspace_max_bytes(
    grouped_payload_bytes: usize,
    code_count: usize,
    active_workers: usize,
) -> io::Result<usize> {
    grouped_payload_bytes
        .checked_mul(V3_FINALIZER_ENCODER_BLOCK_BUFFER_MULTIPLIER)
        .and_then(|value| {
            code_count
                .checked_mul(V3_FINALIZER_ENCODER_PROVIDER_CODE_BYTES_PER_CODE)
                .and_then(|code_bytes| value.checked_add(code_bytes))
        })
        .and_then(|value| value.checked_add(V3_FINALIZER_ENCODER_FIXED_WORKSPACE_BYTES))
        .and_then(|value| {
            V3_FINALIZER_SHARED_BLOCK_BATCH_MAX_RAW_BYTES
                .checked_mul(V3_FINALIZER_SHARED_BLOCK_BATCH_MEMORY_MULTIPLIER)
                .and_then(|batch_bytes| value.checked_add(batch_bytes))
        })
        .and_then(|value| {
            active_workers
                .checked_mul(V3_FINALIZER_SHARED_BLOCK_COMPRESSION_WORKSPACE_BYTES_PER_WORKER)
                .and_then(|worker_bytes| value.checked_add(worker_bytes))
        })
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "finalizer encoder workspace estimate overflows usize",
            )
        })
}

#[cfg(test)]
pub(crate) fn v3_finalizer_test_sort_memory_bytes(
    active_workers: usize,
    assigned_records_per_worker: usize,
) -> usize {
    active_workers.saturating_mul(
        V3_FINALIZER_SORT_OVERHEAD_BYTES_PER_ACTIVE_WORKER.saturating_add(
            assigned_records_per_worker.saturating_mul(V3_FINALIZER_ASSIGNED_BYTES),
        ),
    )
}

#[derive(Clone, Debug)]
pub(crate) struct V3FinalizerPartitionInput {
    pub(crate) path: PathBuf,
    pub(crate) partition: usize,
    pub(crate) source_key: u32,
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
    pub(crate) sha256: [u8; 32],
}

#[derive(Clone, Debug)]
pub(crate) struct V3FinalizerCodeDictionaryInput {
    pub(crate) path: PathBuf,
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
    pub(crate) sha256: [u8; 32],
}

#[derive(Clone, Debug)]
pub(crate) struct V3FinalizerProviderMetadataInput {
    pub(crate) path: PathBuf,
    pub(crate) source_key: u32,
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
    pub(crate) sha256: [u8; 32],
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct V3CodeDictionaryFileDescriptor {
    pub(crate) sha256: [u8; 32],
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct V3SourceRunFileDescriptor {
    pub(crate) partition: usize,
    pub(crate) sha256: [u8; 32],
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct V3SourceIdentity {
    pub(crate) source_type: String,
    pub(crate) identity_kind: String,
    pub(crate) identity_sha256: [u8; 32],
}

#[derive(Clone, Debug)]
pub(crate) struct V3SourceRunContract {
    pub(crate) source_identity: V3SourceIdentity,
    pub(crate) partition_count: usize,
    pub(crate) partition_rows: Vec<u64>,
    pub(crate) file_count: u64,
    pub(crate) row_count: u64,
    pub(crate) byte_count: u64,
    pub(crate) files: Vec<V3SourceRunFileDescriptor>,
}

#[derive(Clone, Debug)]
pub(crate) struct V3CodeDictionarySourceContract {
    pub(crate) source_identity: V3SourceIdentity,
    pub(crate) source_run_contract_sha256: [u8; 32],
    pub(crate) file_count: u64,
    pub(crate) row_count: u64,
    pub(crate) byte_count: u64,
    pub(crate) files: Vec<V3CodeDictionaryFileDescriptor>,
}

#[derive(Clone, Debug)]
pub(crate) struct V3FinalizerInputs {
    pub(crate) partitions: Vec<V3FinalizerPartitionInput>,
    pub(crate) code_dictionaries: Vec<V3FinalizerCodeDictionaryInput>,
    pub(crate) provider_metadata: Vec<V3FinalizerProviderMetadataInput>,
    pub(crate) manifest_bytes: u64,
    pub(crate) partition_count: usize,
    pub(crate) source_count: u64,
    pub(crate) source_key_bits: u8,
    pub(crate) source_key_bytes: u8,
    pub(crate) tagged_record_bytes: usize,
    pub(crate) tagged_codec: TaggedServingRunCodec,
}

#[derive(Clone, Debug)]
pub(crate) struct V3FinalizerOptions {
    pub(crate) output_directory: PathBuf,
    pub(crate) manifest_paths: Vec<PathBuf>,
    pub(crate) consume_serving_inputs: bool,
    pub(crate) scratch_durability: ScratchDurability,
    pub(crate) total_sort_memory_bytes: usize,
    pub(crate) workers: usize,
    pub(crate) identity_map_max_bytes: usize,
    pub(crate) price_key_map_input: PathBuf,
    pub(crate) price_key_map_row_count: u64,
    pub(crate) price_membership_inputs: Vec<PathBuf>,
    pub(crate) price_atom_inputs: Vec<PathBuf>,
}

pub(crate) fn v3_finalizer_usage() -> &'static str {
    "usage: ptg2_scanner --finalize-v3-runs <output_directory> --price-key-map-input PATH --price-key-map-row-count N --workers N --identity-map-max-bytes N --total-sort-memory-bytes N [--scratch-durability durable|ephemeral] [--consume-serving-inputs] [--price-membership-input PATH]... [--price-atom-input PATH]... <scanner_summary.json>..."
}

pub(crate) fn parse_v3_finalizer_options(arguments: &[String]) -> io::Result<V3FinalizerOptions> {
    let Some(output_directory) = arguments.first() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            v3_finalizer_usage(),
        ));
    };
    if output_directory.starts_with("--") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            v3_finalizer_usage(),
        ));
    }
    let mut total_sort_memory_bytes = None;
    let mut workers = None;
    let mut identity_map_max_bytes = None;
    let mut price_key_map_input = None;
    let mut price_key_map_row_count = None;
    let mut scratch_durability = None;
    let mut consume_serving_inputs = false;
    let mut price_membership_inputs = Vec::new();
    let mut price_atom_inputs = Vec::new();
    let mut manifest_paths = Vec::new();
    let mut index = 1usize;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--workers" => {
                index += 1;
                let value = arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?;
                let parsed = value.parse::<usize>().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid --workers value: {error}"),
                    )
                })?;
                if parsed == 0 || parsed > V3_FINALIZER_MAX_WORKERS {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("--workers must be between 1 and {V3_FINALIZER_MAX_WORKERS}"),
                    ));
                }
                if workers.replace(parsed).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--workers may be specified only once",
                    ));
                }
            }
            "--memory-records" => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--memory-records is unsupported; use the process-wide --total-sort-memory-bytes budget",
                ));
            }
            "--total-sort-memory-bytes" => {
                index += 1;
                let value = arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?;
                let parsed = value.parse::<usize>().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid --total-sort-memory-bytes value: {error}"),
                    )
                })?;
                if parsed == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--total-sort-memory-bytes must be positive",
                    ));
                }
                if total_sort_memory_bytes.replace(parsed).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--total-sort-memory-bytes may be specified only once",
                    ));
                }
            }
            "--identity-map-max-bytes" => {
                index += 1;
                let value = arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?;
                let parsed = value.parse::<usize>().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid --identity-map-max-bytes value: {error}"),
                    )
                })?;
                if parsed == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--identity-map-max-bytes must be positive",
                    ));
                }
                if identity_map_max_bytes.replace(parsed).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--identity-map-max-bytes may be specified only once",
                    ));
                }
            }
            "--price-key-map-input" => {
                index += 1;
                let path = PathBuf::from(arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?);
                if price_key_map_input.replace(path).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--price-key-map-input may be specified only once",
                    ));
                }
            }
            "--price-key-map-row-count" => {
                index += 1;
                let value = arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?;
                let parsed = value.parse::<u64>().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid --price-key-map-row-count value: {error}"),
                    )
                })?;
                if parsed == 0 || parsed > u64::from(u32::MAX) + 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--price-key-map-row-count must be between 1 and 4294967296",
                    ));
                }
                if price_key_map_row_count.replace(parsed).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--price-key-map-row-count may be specified only once",
                    ));
                }
            }
            "--consume-serving-inputs" => {
                if consume_serving_inputs {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--consume-serving-inputs may be specified only once",
                    ));
                }
                consume_serving_inputs = true;
            }
            "--scratch-durability" => {
                index += 1;
                let value = arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?;
                let parsed = ScratchDurability::parse(value)?;
                if scratch_durability.replace(parsed).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--scratch-durability may be specified only once",
                    ));
                }
            }
            "--price-membership-input" => {
                index += 1;
                price_membership_inputs.push(PathBuf::from(arguments.get(index).ok_or_else(
                    || io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage()),
                )?));
            }
            "--price-atom-input" => {
                index += 1;
                price_atom_inputs.push(PathBuf::from(arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v3_finalizer_usage())
                })?));
            }
            value if value.starts_with("--") => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown v3 finalizer option {value:?}"),
                ));
            }
            value => manifest_paths.push(PathBuf::from(value)),
        }
        index += 1;
    }
    if manifest_paths.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer requires at least one scanner summary manifest",
        ));
    }
    let price_key_map_input = price_key_map_input.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer requires --price-key-map-input PATH",
        )
    })?;
    let price_key_map_row_count = price_key_map_row_count.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer requires --price-key-map-row-count N",
        )
    })?;
    let workers = workers.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer requires --workers N",
        )
    })?;
    let identity_map_max_bytes = identity_map_max_bytes.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer requires --identity-map-max-bytes N",
        )
    })?;
    let total_sort_memory_bytes = total_sort_memory_bytes.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer requires --total-sort-memory-bytes N",
        )
    })?;
    if !price_key_map_input.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "v3 price-key map input does not exist: {}",
                price_key_map_input.display()
            ),
        ));
    }
    for path in price_membership_inputs.iter().chain(&price_atom_inputs) {
        if !path.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("deferred v3 atom input does not exist: {}", path.display()),
            ));
        }
    }
    Ok(V3FinalizerOptions {
        output_directory: PathBuf::from(output_directory),
        manifest_paths,
        consume_serving_inputs,
        scratch_durability: scratch_durability.unwrap_or_default(),
        total_sort_memory_bytes,
        workers,
        identity_map_max_bytes,
        price_key_map_input,
        price_key_map_row_count,
        price_membership_inputs,
        price_atom_inputs,
    })
}

pub(crate) fn find_v3_manifest_array<'a>(value: &'a Value, name: &str) -> Option<&'a Vec<Value>> {
    if let Some(array) = value.get(name).and_then(Value::as_array) {
        return Some(array);
    }
    let object = value.as_object()?;
    for nested_name in ["scanner", "summary", "manifest"] {
        let Some(nested) = object.get(nested_name) else {
            continue;
        };
        if let Some(array) = find_v3_manifest_array(nested, name) {
            return Some(array);
        }
    }
    None
}

pub(crate) fn v3_manifest_required_text<'a>(entry: &'a Value, name: &str) -> io::Result<&'a str> {
    entry
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("v3 finalizer manifest field {name} is required"),
            )
        })
}

pub(crate) fn v3_manifest_required_u64(entry: &Value, name: &str) -> io::Result<u64> {
    entry.get(name).and_then(Value::as_u64).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("v3 finalizer manifest field {name} must be a non-negative integer"),
        )
    })
}

pub(crate) fn v3_manifest_required_sha256(entry: &Value, name: &str) -> io::Result<[u8; 32]> {
    let value = v3_manifest_required_text(entry, name)?;
    if value.len() != 64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("v3 finalizer manifest field {name} must be lowercase sha256 hex"),
        ));
    }
    let mut digest = [0u8; 32];
    for (index, destination) in digest.iter_mut().enumerate() {
        let decode = |byte: u8| match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("v3 finalizer manifest field {name} must be lowercase sha256 hex"),
            )),
        };
        *destination =
            (decode(value.as_bytes()[index * 2])? << 4) | decode(value.as_bytes()[index * 2 + 1])?;
    }
    Ok(digest)
}

pub(crate) fn v3_manifest_source_contract_sha256(entry: &Value) -> io::Result<[u8; 32]> {
    let mut contract = entry.as_object().cloned().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 finalizer source-run contract must be an object",
        )
    })?;
    contract.remove("source_key");
    contract.remove("contract_sha256");
    let encoded = serde_json::to_vec(&Value::Object(contract)).map_err(to_io_error)?;
    Ok(Sha256::digest(encoded).into())
}

pub(crate) fn v3_manifest_code_dictionary_contract_sha256(entry: &Value) -> io::Result<[u8; 32]> {
    let mut contract = entry.as_object().cloned().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 finalizer code-dictionary source contract must be an object",
        )
    })?;
    contract.remove("source_key");
    contract.remove("contract_sha256");
    let encoded = serde_json::to_vec(&Value::Object(contract)).map_err(to_io_error)?;
    Ok(Sha256::digest(encoded).into())
}

pub(crate) fn v3_manifest_value_sha256(value: &Value) -> io::Result<[u8; 32]> {
    let encoded = serde_json::to_vec(value).map_err(to_io_error)?;
    Ok(Sha256::digest(encoded).into())
}

pub(crate) fn v3_manifest_source_identity(entry: &Value) -> io::Result<V3SourceIdentity> {
    let source_identity = entry
        .get("source_identity")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract source_identity must be an object",
            )
        })?;
    if source_identity.len() != 3
        || ["source_type", "identity_kind", "identity_sha256"]
            .iter()
            .any(|field| !source_identity.contains_key(*field))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source-run contract source_identity fields are incompatible",
        ));
    }
    let source_identity = Value::Object(source_identity.clone());
    let source_type = v3_manifest_required_text(&source_identity, "source_type")?;
    let mut source_type_bytes = source_type.bytes();
    if source_type.len() > 64
        || !source_type_bytes
            .next()
            .is_some_and(|value| value.is_ascii_lowercase() || value.is_ascii_digit())
        || source_type_bytes.any(|value| {
            !(value.is_ascii_lowercase()
                || value.is_ascii_digit()
                || matches!(value, b'.' | b'_' | b'-'))
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source identity source_type must be a lowercase ASCII token of at most 64 bytes",
        ));
    }
    let identity_kind = v3_manifest_required_text(&source_identity, "identity_kind")?;
    if !matches!(
        identity_kind,
        "logical_json_sha256_v1" | "raw_container_sha256_v1"
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source identity identity_kind is unsupported",
        ));
    }
    Ok(V3SourceIdentity {
        source_type: source_type.to_owned(),
        identity_kind: identity_kind.to_owned(),
        identity_sha256: v3_manifest_required_sha256(&source_identity, "identity_sha256")?,
    })
}

pub(crate) fn v3_manifest_source_contract(entry: &Value) -> io::Result<V3SourceRunContract> {
    const CONTRACT_FIELDS: [&str; 10] = [
        "source_key",
        "contract_sha256",
        "version",
        "source_identity",
        "partition_count",
        "partition_rows",
        "file_count",
        "row_count",
        "byte_count",
        "files",
    ];
    let contract_object = entry.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source-run contract must be an object",
        )
    })?;
    if contract_object.len() != CONTRACT_FIELDS.len()
        || CONTRACT_FIELDS
            .iter()
            .any(|field| !contract_object.contains_key(*field))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source-run contract fields are incompatible",
        ));
    }
    if v3_manifest_required_u64(entry, "version")? != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported v3 source-run contract version",
        ));
    }
    let source_identity = v3_manifest_source_identity(entry)?;
    let partition_count = usize::try_from(v3_manifest_required_u64(entry, "partition_count")?)
        .map_err(to_io_error)?;
    ptg2_scanner::v3_runs::validate_partition_count(partition_count)?;
    let partition_rows = entry
        .get("partition_rows")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract partition_rows must be an array",
            )
        })?
        .iter()
        .map(|value| {
            value.as_u64().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "v3 source-run contract partition row count must be non-negative",
                )
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    if partition_rows.len() != partition_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source-run contract has incomplete partition coverage",
        ));
    }
    let raw_files = entry
        .get("files")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract files must be an array",
            )
        })?;
    let mut files = Vec::with_capacity(raw_files.len());
    for raw_file in raw_files {
        let file_object = raw_file.as_object().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract file descriptor must be an object",
            )
        })?;
        if file_object.len() != 4
            || ["partition", "row_count", "bytes", "sha256"]
                .iter()
                .any(|field| !file_object.contains_key(*field))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract file descriptor fields are incompatible",
            ));
        }
        let partition = usize::try_from(v3_manifest_required_u64(raw_file, "partition")?)
            .map_err(to_io_error)?;
        if partition >= partition_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract file partition is outside partition_count",
            ));
        }
        files.push(V3SourceRunFileDescriptor {
            partition,
            sha256: v3_manifest_required_sha256(raw_file, "sha256")?,
            row_count: v3_manifest_required_u64(raw_file, "row_count")?,
            bytes: v3_manifest_required_u64(raw_file, "bytes")?,
        });
    }
    files.sort_unstable();
    let contract = V3SourceRunContract {
        source_identity,
        partition_count,
        partition_rows,
        file_count: v3_manifest_required_u64(entry, "file_count")?,
        row_count: v3_manifest_required_u64(entry, "row_count")?,
        byte_count: v3_manifest_required_u64(entry, "byte_count")?,
        files,
    };
    let mut declared_partition_rows = vec![0u64; partition_count];
    for file in &contract.files {
        declared_partition_rows[file.partition] = declared_partition_rows[file.partition]
            .checked_add(file.row_count)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "v3 source-run contract partition row count overflows u64",
                )
            })?;
    }
    let declared_rows = contract.files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.row_count).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract row count overflows u64",
            )
        })
    })?;
    let declared_bytes = contract.files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.bytes).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 source-run contract byte count overflows u64",
            )
        })
    })?;
    if contract.file_count != contract.files.len() as u64
        || contract.row_count != declared_rows
        || contract.byte_count != declared_bytes
        || contract.partition_rows != declared_partition_rows
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 source-run contract aggregates do not match its declared files",
        ));
    }
    Ok(contract)
}

pub(crate) fn v3_manifest_code_dictionary_source_contract(
    entry: &Value,
) -> io::Result<V3CodeDictionarySourceContract> {
    const CONTRACT_FIELDS: [&str; 9] = [
        "source_key",
        "contract_sha256",
        "version",
        "source_identity",
        "source_run_contract_sha256",
        "file_count",
        "row_count",
        "byte_count",
        "files",
    ];
    let contract_object = entry.as_object().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 code-dictionary source contract must be an object",
        )
    })?;
    if contract_object.len() != CONTRACT_FIELDS.len()
        || CONTRACT_FIELDS
            .iter()
            .any(|field| !contract_object.contains_key(*field))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 code-dictionary source contract fields are incompatible",
        ));
    }
    if v3_manifest_required_u64(entry, "version")? != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported v3 code-dictionary source contract version",
        ));
    }
    let raw_files = entry
        .get("files")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 code-dictionary source contract files must be an array",
            )
        })?;
    let mut files = Vec::with_capacity(raw_files.len());
    for raw_file in raw_files {
        let file_object = raw_file.as_object().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 code-dictionary source contract file descriptor must be an object",
            )
        })?;
        if file_object.len() != 3
            || ["row_count", "bytes", "sha256"]
                .iter()
                .any(|field| !file_object.contains_key(*field))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 code-dictionary source contract file descriptor fields are incompatible",
            ));
        }
        files.push(V3CodeDictionaryFileDescriptor {
            sha256: v3_manifest_required_sha256(raw_file, "sha256")?,
            row_count: v3_manifest_required_u64(raw_file, "row_count")?,
            bytes: v3_manifest_required_u64(raw_file, "bytes")?,
        });
    }
    files.sort_unstable();
    let contract = V3CodeDictionarySourceContract {
        source_identity: v3_manifest_source_identity(entry)?,
        source_run_contract_sha256: v3_manifest_required_sha256(
            entry,
            "source_run_contract_sha256",
        )?,
        file_count: v3_manifest_required_u64(entry, "file_count")?,
        row_count: v3_manifest_required_u64(entry, "row_count")?,
        byte_count: v3_manifest_required_u64(entry, "byte_count")?,
        files,
    };
    let declared_rows = contract.files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.row_count).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 code-dictionary source contract row count overflows u64",
            )
        })
    })?;
    let declared_bytes = contract.files.iter().try_fold(0u64, |total, file| {
        total.checked_add(file.bytes).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 code-dictionary source contract byte count overflows u64",
            )
        })
    })?;
    if contract.file_count != contract.files.len() as u64
        || contract.row_count != declared_rows
        || contract.byte_count != declared_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 code-dictionary source contract aggregates do not match its declared files",
        ));
    }
    Ok(contract)
}

pub(crate) fn resolve_v3_manifest_path(manifest_path: &Path, value: &str) -> PathBuf {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        path
    } else {
        manifest_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(path)
    }
}

pub(crate) fn load_v3_finalizer_inputs(
    manifest_paths: &[PathBuf],
) -> io::Result<V3FinalizerInputs> {
    let mut partitions = Vec::new();
    let mut code_dictionaries = Vec::new();
    let mut provider_metadata = Vec::new();
    let mut manifest_bytes = 0u64;
    let mut seen_partition_paths = HashSet::new();
    let mut seen_code_paths = HashSet::new();
    let mut seen_provider_metadata_paths = HashSet::new();
    let mut common_partition_count = None;
    let mut common_source_count = None;
    let mut seen_source_keys = HashSet::new();
    let mut seen_code_source_keys = HashSet::new();
    let mut seen_provider_metadata_source_keys = HashSet::new();
    let mut source_contract_sha_by_key = HashMap::new();
    let mut source_identity_by_key = HashMap::new();
    let mut code_dictionary_contract_sha_by_key = HashMap::new();
    for manifest_path in manifest_paths {
        manifest_bytes = manifest_bytes.saturating_add(manifest_path.metadata()?.len());
        let reader = BufReader::new(File::open(manifest_path)?);
        let manifest: Value = serde_json::from_reader(reader).map_err(to_io_error)?;
        let manifest_source_count = v3_manifest_required_u64(&manifest, "source_count")?;
        source_key_bits(manifest_source_count).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid manifest source_count: {error}"),
            )
        })?;
        if common_source_count.is_some_and(|value| value != manifest_source_count) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 finalizer manifests use inconsistent source_count values",
            ));
        }
        common_source_count = Some(manifest_source_count);
        let source_contract_entries = find_v3_manifest_array(&manifest, "source_run_contracts")
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "v3 finalizer manifest {} lacks source_run_contracts",
                        manifest_path.display()
                    ),
                )
            })?;
        let expected_source_contract_set_sha256 =
            v3_manifest_required_sha256(&manifest, "source_run_contract_set_sha256")?;
        let actual_source_contract_set_sha256 = v3_manifest_value_sha256(&json!({
            "source_run_contracts": source_contract_entries,
        }))?;
        if actual_source_contract_set_sha256 != expected_source_contract_set_sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 finalizer source-run contract set digest mismatch",
            ));
        }
        let expected_serving_run_files =
            v3_manifest_required_u64(&manifest, "expected_serving_run_files")?;
        let expected_serving_run_rows =
            v3_manifest_required_u64(&manifest, "expected_serving_run_rows")?;
        let expected_serving_run_bytes =
            v3_manifest_required_u64(&manifest, "expected_serving_run_bytes")?;
        let expected_code_dictionary_files =
            v3_manifest_required_u64(&manifest, "expected_code_dictionary_files")?;
        let expected_code_dictionary_rows =
            v3_manifest_required_u64(&manifest, "expected_code_dictionary_rows")?;
        let expected_code_dictionary_bytes =
            v3_manifest_required_u64(&manifest, "expected_code_dictionary_bytes")?;
        let expected_provider_metadata_files =
            v3_manifest_required_u64(&manifest, "expected_provider_set_metadata_files")?;
        let expected_provider_metadata_rows =
            v3_manifest_required_u64(&manifest, "expected_provider_set_metadata_rows")?;
        let expected_provider_metadata_bytes =
            v3_manifest_required_u64(&manifest, "expected_provider_set_metadata_bytes")?;
        let expected_provider_metadata_contract_set_sha256 =
            v3_manifest_required_sha256(&manifest, "provider_set_metadata_contract_set_sha256")?;
        let expected_code_contract_set_sha256 =
            v3_manifest_required_sha256(&manifest, "code_dictionary_contract_set_sha256")?;
        let mut manifest_source_contracts = HashMap::new();
        for entry in source_contract_entries {
            let source_key = u32::try_from(v3_manifest_required_u64(entry, "source_key")?)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "source-run contract source_key exceeds u32",
                    )
                })?;
            if u64::from(source_key) >= manifest_source_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "source-run contract source_key {source_key} is outside source_count {manifest_source_count}"
                    ),
                ));
            }
            let declared_sha256 = v3_manifest_required_sha256(entry, "contract_sha256")?;
            let actual_sha256 = v3_manifest_source_contract_sha256(entry)?;
            if actual_sha256 != declared_sha256 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "source-run contract digest mismatch for source_key {source_key}: expected {}, got {}",
                        sha256_hex(&declared_sha256),
                        sha256_hex(&actual_sha256),
                    ),
                ));
            }
            if source_contract_sha_by_key
                .insert(source_key, declared_sha256)
                .is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("duplicate source-run contract for source_key {source_key}"),
                ));
            }
            let contract = v3_manifest_source_contract(entry)?;
            source_identity_by_key.insert(source_key, contract.source_identity.clone());
            manifest_source_contracts.insert(source_key, contract);
        }
        let code_dictionary_source_contract_entries =
            find_v3_manifest_array(&manifest, "code_dictionary_source_contracts").ok_or_else(
                || {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "v3 finalizer manifest {} lacks code_dictionary_source_contracts",
                            manifest_path.display()
                        ),
                    )
                },
            )?;
        let expected_code_dictionary_source_contract_set_sha256 =
            v3_manifest_required_sha256(&manifest, "code_dictionary_source_contract_set_sha256")?;
        let actual_code_dictionary_source_contract_set_sha256 = v3_manifest_value_sha256(&json!({
            "code_dictionary_source_contracts": code_dictionary_source_contract_entries,
        }))?;
        if actual_code_dictionary_source_contract_set_sha256
            != expected_code_dictionary_source_contract_set_sha256
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 finalizer code-dictionary source contract set digest mismatch",
            ));
        }
        let mut manifest_code_dictionary_source_contracts = HashMap::new();
        for entry in code_dictionary_source_contract_entries {
            let source_key = u32::try_from(v3_manifest_required_u64(entry, "source_key")?)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "code-dictionary source contract source_key exceeds u32",
                    )
                })?;
            if u64::from(source_key) >= manifest_source_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "code-dictionary source contract source_key is outside source_count",
                ));
            }
            let source_contract = manifest_source_contracts.get(&source_key).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code-dictionary source contract has no source-run contract for source_key {source_key}"
                    ),
                )
            })?;
            let declared_sha256 = v3_manifest_required_sha256(entry, "contract_sha256")?;
            let actual_sha256 = v3_manifest_code_dictionary_contract_sha256(entry)?;
            if declared_sha256 != actual_sha256 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code-dictionary source contract digest mismatch for source_key {source_key}"
                    ),
                ));
            }
            let contract = v3_manifest_code_dictionary_source_contract(entry)?;
            if contract.source_identity != source_contract.source_identity
                || source_contract_sha_by_key.get(&source_key)
                    != Some(&contract.source_run_contract_sha256)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code-dictionary source contract is bound to another physical source for source_key {source_key}"
                    ),
                ));
            }
            if code_dictionary_contract_sha_by_key
                .insert(source_key, declared_sha256)
                .is_some()
                || manifest_code_dictionary_source_contracts
                    .insert(source_key, contract)
                    .is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "duplicate code-dictionary source contract for source_key {source_key}"
                    ),
                ));
            }
        }
        let partition_entries = find_v3_manifest_array(&manifest, "serving_run_partition_files")
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "v3 finalizer manifest {} lacks serving_run_partition_files",
                        manifest_path.display()
                    ),
                )
            })?;
        let code_entries = find_v3_manifest_array(&manifest, "serving_run_code_dictionary_files")
            .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "v3 finalizer manifest {} lacks serving_run_code_dictionary_files",
                    manifest_path.display()
                ),
            )
        })?;
        let provider_metadata_entries =
            find_v3_manifest_array(&manifest, "provider_set_metadata_files").ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "v3 finalizer manifest {} lacks provider_set_metadata_files",
                        manifest_path.display()
                    ),
                )
            })?;
        let mut manifest_serving_descriptors: HashMap<u32, Vec<V3SourceRunFileDescriptor>> =
            HashMap::new();
        let mut manifest_code_contracts = Vec::with_capacity(code_entries.len());
        let mut manifest_code_descriptors: HashMap<u32, Vec<V3CodeDictionaryFileDescriptor>> =
            HashMap::new();
        let mut manifest_serving_rows = 0u64;
        let mut manifest_serving_bytes = 0u64;
        let mut manifest_code_rows = 0u64;
        let mut manifest_code_bytes = 0u64;
        let mut manifest_provider_metadata_rows = 0u64;
        let mut manifest_provider_metadata_bytes = 0u64;
        let mut manifest_provider_metadata_contracts =
            Vec::with_capacity(provider_metadata_entries.len());
        for entry in partition_entries {
            let format = v3_manifest_required_text(entry, "format")?;
            let version = v3_manifest_required_u64(entry, "version")?;
            if format != SERVING_RUN_FORMAT || version != u64::from(SERVING_RUN_FORMAT_VERSION) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported serving run format/version {format}/{version}"),
                ));
            }
            let partition = usize::try_from(v3_manifest_required_u64(entry, "partition")?)
                .map_err(to_io_error)?;
            let partition_count =
                usize::try_from(v3_manifest_required_u64(entry, "partition_count")?)
                    .map_err(to_io_error)?;
            ptg2_scanner::v3_runs::validate_partition_count(partition_count)?;
            if partition >= partition_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run manifest partition is outside partition_count",
                ));
            }
            if common_partition_count.is_some_and(|value| value != partition_count) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run manifests use inconsistent partition counts",
                ));
            }
            common_partition_count = Some(partition_count);
            let source_count = v3_manifest_required_u64(entry, "source_count")?;
            source_key_bits(source_count).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid serving run source_count: {error}"),
                )
            })?;
            if common_source_count.is_some_and(|value| value != source_count) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run manifests use inconsistent source_count values",
                ));
            }
            common_source_count = Some(source_count);
            if source_count != manifest_source_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run source_count differs from manifest source_count",
                ));
            }
            let source_key_value = v3_manifest_required_u64(entry, "source_key")?;
            if source_key_value >= source_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run source_key {source_key_value} is outside source_count {source_count}"
                    ),
                ));
            }
            let source_key = u32::try_from(source_key_value).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run source_key exceeds u32",
                )
            })?;
            let source_contract = manifest_source_contracts.get(&source_key).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("serving run source_key {source_key} has no contract in its manifest"),
                )
            })?;
            if source_contract.partition_count != partition_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run partition_count does not match source contract for source_key {source_key}"
                    ),
                ));
            }
            seen_source_keys.insert(source_key);
            let path =
                resolve_v3_manifest_path(manifest_path, v3_manifest_required_text(entry, "path")?);
            if !seen_partition_paths.insert(path.clone()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("duplicate serving run path: {}", path.display()),
                ));
            }
            let row_count = v3_manifest_required_u64(entry, "row_count")?;
            let bytes = v3_manifest_required_u64(entry, "bytes")?;
            let sha256 = v3_manifest_required_sha256(entry, "sha256")?;
            let actual_bytes = path.metadata()?.len();
            if actual_bytes != bytes
                || bytes % SERVING_RUN_RECORD_BYTES as u64 != 0
                || row_count.saturating_mul(SERVING_RUN_RECORD_BYTES as u64) != bytes
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run metadata/alignment mismatch for {}",
                        path.display()
                    ),
                ));
            }
            if !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".ready"))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("serving run file is not ready: {}", path.display()),
                ));
            }
            manifest_serving_rows =
                manifest_serving_rows
                    .checked_add(row_count)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "serving run manifest row count overflows u64",
                        )
                    })?;
            manifest_serving_bytes =
                manifest_serving_bytes.checked_add(bytes).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "serving run manifest byte count overflows u64",
                    )
                })?;
            manifest_serving_descriptors
                .entry(source_key)
                .or_default()
                .push(V3SourceRunFileDescriptor {
                    partition,
                    sha256,
                    row_count,
                    bytes,
                });
            partitions.push(V3FinalizerPartitionInput {
                path,
                partition,
                source_key,
                row_count,
                bytes,
                sha256,
            });
        }
        for entry in code_entries {
            let format = v3_manifest_required_text(entry, "format")?;
            let version = v3_manifest_required_u64(entry, "version")?;
            if format != CODE_DICTIONARY_FORMAT
                || version != u64::from(CODE_DICTIONARY_FORMAT_VERSION)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported code dictionary format/version {format}/{version}"),
                ));
            }
            let path =
                resolve_v3_manifest_path(manifest_path, v3_manifest_required_text(entry, "path")?);
            if !seen_code_paths.insert(path.clone()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("duplicate code dictionary path: {}", path.display()),
                ));
            }
            let row_count = v3_manifest_required_u64(entry, "row_count")?;
            let bytes = v3_manifest_required_u64(entry, "bytes")?;
            let source_count = v3_manifest_required_u64(entry, "source_count")?;
            if common_source_count.is_some_and(|value| value != source_count) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "code dictionary source_count differs from serving-run source_count",
                ));
            }
            if source_count != manifest_source_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "code dictionary source_count differs from manifest source_count",
                ));
            }
            let source_key = u32::try_from(v3_manifest_required_u64(entry, "source_key")?)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "code dictionary source_key exceeds u32",
                    )
                })?;
            if u64::from(source_key) >= source_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "code dictionary source_key must be inside source_count",
                ));
            }
            if !manifest_source_contracts.contains_key(&source_key) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code dictionary source_key {source_key} has no contract in its manifest"
                    ),
                ));
            }
            seen_code_source_keys.insert(source_key);
            let source_run_contract_sha256 =
                v3_manifest_required_sha256(entry, "source_run_contract_sha256")?;
            if source_contract_sha_by_key.get(&source_key) != Some(&source_run_contract_sha256) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code dictionary source contract does not match source_key {source_key}"
                    ),
                ));
            }
            let code_dictionary_contract_sha256 =
                v3_manifest_required_sha256(entry, "code_dictionary_contract_sha256")?;
            if code_dictionary_contract_sha_by_key.get(&source_key)
                != Some(&code_dictionary_contract_sha256)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code dictionary file does not match complete source contract for source_key {source_key}"
                    ),
                ));
            }
            let sha256 = v3_manifest_required_sha256(entry, "sha256")?;
            if path.metadata()?.len() != bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("code dictionary byte count mismatch for {}", path.display()),
                ));
            }
            manifest_code_rows = manifest_code_rows.checked_add(row_count).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "code dictionary manifest row count overflows u64",
                )
            })?;
            manifest_code_bytes = manifest_code_bytes.checked_add(bytes).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "code dictionary manifest byte count overflows u64",
                )
            })?;
            manifest_code_contracts.push(json!({
                "source_key": source_key,
                "row_count": row_count,
                "bytes": bytes,
                "sha256": sha256_hex(&sha256),
                "source_run_contract_sha256": sha256_hex(&source_run_contract_sha256),
                "code_dictionary_contract_sha256": sha256_hex(&code_dictionary_contract_sha256),
            }));
            manifest_code_descriptors
                .entry(source_key)
                .or_default()
                .push(V3CodeDictionaryFileDescriptor {
                    sha256,
                    row_count,
                    bytes,
                });
            code_dictionaries.push(V3FinalizerCodeDictionaryInput {
                path,
                row_count,
                bytes,
                sha256,
            });
        }
        for entry in provider_metadata_entries {
            let format = v3_manifest_required_text(entry, "format")?;
            let version = v3_manifest_required_u64(entry, "version")?;
            if format != V3_PROVIDER_SET_METADATA_FORMAT
                || version != V3_PROVIDER_SET_METADATA_VERSION
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported provider-set metadata format/version {format}/{version}"),
                ));
            }
            let path =
                resolve_v3_manifest_path(manifest_path, v3_manifest_required_text(entry, "path")?);
            if !seen_provider_metadata_paths.insert(path.clone()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("duplicate provider-set metadata path: {}", path.display()),
                ));
            }
            let row_count = v3_manifest_required_u64(entry, "row_count")?;
            let bytes = v3_manifest_required_u64(entry, "bytes")?;
            let source_count = v3_manifest_required_u64(entry, "source_count")?;
            if source_count != manifest_source_count
                || common_source_count.is_some_and(|value| value != source_count)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata source_count differs from manifest source_count",
                ));
            }
            let source_key = u32::try_from(v3_manifest_required_u64(entry, "source_key")?)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider-set metadata source_key exceeds u32",
                    )
                })?;
            if u64::from(source_key) >= source_count
                || !manifest_source_contracts.contains_key(&source_key)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata source_key is outside the complete source set",
                ));
            }
            let source_run_contract_sha256 =
                v3_manifest_required_sha256(entry, "source_run_contract_sha256")?;
            if source_contract_sha_by_key.get(&source_key) != Some(&source_run_contract_sha256) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata is bound to another source-run contract",
                ));
            }
            let sha256 = v3_manifest_required_sha256(entry, "sha256")?;
            if row_count == 0 || bytes == 0 || path.metadata()?.len() != bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "provider-set metadata counts do not match {}",
                        path.display()
                    ),
                ));
            }
            manifest_provider_metadata_rows = manifest_provider_metadata_rows
                .checked_add(row_count)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider-set metadata row count overflows u64",
                    )
                })?;
            manifest_provider_metadata_bytes = manifest_provider_metadata_bytes
                .checked_add(bytes)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider-set metadata byte count overflows u64",
                    )
                })?;
            seen_provider_metadata_source_keys.insert(source_key);
            manifest_provider_metadata_contracts.push(json!({
                "source_key": source_key,
                "row_count": row_count,
                "bytes": bytes,
                "sha256": sha256_hex(&sha256),
                "source_run_contract_sha256": sha256_hex(&source_run_contract_sha256),
            }));
            provider_metadata.push(V3FinalizerProviderMetadataInput {
                path,
                source_key,
                row_count,
                bytes,
                sha256,
            });
        }
        for (source_key, contract) in &manifest_source_contracts {
            let mut observed = manifest_serving_descriptors
                .remove(source_key)
                .unwrap_or_default();
            observed.sort_unstable();
            if observed != contract.files {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run files do not match complete source contract for source_key {source_key}"
                    ),
                ));
            }
            let mut partition_rows = vec![0u64; contract.partition_count];
            for file in &observed {
                partition_rows[file.partition] = partition_rows[file.partition]
                    .checked_add(file.row_count)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "serving run partition row count overflows u64",
                        )
                    })?;
            }
            if partition_rows != contract.partition_rows
                || observed.len() as u64 != contract.file_count
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run aggregates do not match source contract for source_key {source_key}"
                    ),
                ));
            }
        }
        if !manifest_serving_descriptors.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "serving run files include undeclared source contracts",
            ));
        }
        for (source_key, contract) in &manifest_code_dictionary_source_contracts {
            let mut observed = manifest_code_descriptors
                .remove(source_key)
                .unwrap_or_default();
            observed.sort_unstable();
            if observed != contract.files
                || observed.len() as u64 != contract.file_count
                || observed.iter().map(|file| file.row_count).sum::<u64>() != contract.row_count
                || observed.iter().map(|file| file.bytes).sum::<u64>() != contract.byte_count
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "code dictionary files do not match complete source contract for source_key {source_key}"
                    ),
                ));
            }
        }
        if !manifest_code_descriptors.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary files include undeclared source contracts",
            ));
        }
        if partition_entries.len() as u64 != expected_serving_run_files
            || manifest_serving_rows != expected_serving_run_rows
            || manifest_serving_bytes != expected_serving_run_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "serving run manifest totals do not match declared expectations",
            ));
        }
        if code_entries.len() as u64 != expected_code_dictionary_files
            || manifest_code_rows != expected_code_dictionary_rows
            || manifest_code_bytes != expected_code_dictionary_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary manifest totals do not match declared expectations",
            ));
        }
        if provider_metadata_entries.len() as u64 != expected_provider_metadata_files
            || manifest_provider_metadata_rows != expected_provider_metadata_rows
            || manifest_provider_metadata_bytes != expected_provider_metadata_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-set metadata totals do not match declared expectations",
            ));
        }
        let actual_code_contract_set_sha256 = v3_manifest_value_sha256(&json!({
            "code_dictionary_contracts": manifest_code_contracts,
        }))?;
        if actual_code_contract_set_sha256 != expected_code_contract_set_sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary contract set digest mismatch",
            ));
        }
        let actual_provider_metadata_contract_set_sha256 = v3_manifest_value_sha256(&json!({
            "provider_set_metadata_contracts": manifest_provider_metadata_contracts,
        }))?;
        if actual_provider_metadata_contract_set_sha256
            != expected_provider_metadata_contract_set_sha256
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-set metadata contract set digest mismatch",
            ));
        }
    }
    let partition_count = common_partition_count.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 finalizer received no serving run partitions",
        )
    })?;
    let source_count = common_source_count.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 finalizer received no source_count metadata",
        )
    })?;
    if seen_source_keys.len() as u64 != source_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("serving run source keys are not dense in 0..{source_count}"),
        ));
    }
    if seen_code_source_keys != seen_source_keys {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "code dictionaries do not cover the complete dense physical source set",
        ));
    }
    if seen_provider_metadata_source_keys != seen_source_keys {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider-set metadata does not cover the complete dense physical source set",
        ));
    }
    if source_contract_sha_by_key
        .keys()
        .copied()
        .collect::<HashSet<_>>()
        != seen_source_keys
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source-run contracts do not cover the complete dense physical source set",
        ));
    }
    if source_identity_by_key.len() as u64 != source_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source identities do not cover the complete dense physical source set",
        ));
    }
    if code_dictionary_contract_sha_by_key
        .keys()
        .copied()
        .collect::<HashSet<_>>()
        != seen_source_keys
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "code-dictionary source contracts do not cover the complete dense physical source set",
        ));
    }
    let mut unique_source_identities = HashSet::with_capacity(source_identity_by_key.len());
    let mut ordered_source_identities = Vec::with_capacity(source_identity_by_key.len());
    for (source_key, source_identity) in source_identity_by_key {
        if !unique_source_identities.insert(source_identity.clone()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 finalizer source identities must be unique",
            ));
        }
        ordered_source_identities.push((source_identity, source_key));
    }
    ordered_source_identities.sort_unstable();
    for (expected_source_key, (_, source_key)) in ordered_source_identities.iter().enumerate() {
        if usize::try_from(*source_key).map_err(to_io_error)? != expected_source_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "v3 finalizer source keys do not match deterministic identity ordering",
            ));
        }
    }
    if code_dictionaries.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v3 finalizer requires code dictionary sidecars",
        ));
    }
    partitions.sort_by(|left, right| {
        left.partition
            .cmp(&right.partition)
            .then_with(|| left.path.cmp(&right.path))
    });
    code_dictionaries.sort_by(|left, right| left.path.cmp(&right.path));
    provider_metadata.sort_by(|left, right| {
        left.source_key
            .cmp(&right.source_key)
            .then_with(|| left.path.cmp(&right.path))
    });
    let source_key_bits = source_key_bits(source_count).map_err(to_io_error)?;
    let source_key_bytes = source_key_bytes(source_count).map_err(to_io_error)?;
    let tagged_codec =
        TaggedServingRunCodec::new(source_count, source_key_bytes).map_err(to_io_error)?;
    let tagged_record_bytes = tagged_codec.record_bytes();
    Ok(V3FinalizerInputs {
        partitions,
        code_dictionaries,
        provider_metadata,
        manifest_bytes,
        partition_count,
        source_count,
        source_key_bits,
        source_key_bytes,
        tagged_record_bytes,
        tagged_codec,
    })
}

pub(crate) struct AtomicFinalizerDirectory {
    pub(crate) staged_path: PathBuf,
    pub(crate) final_path: PathBuf,
    pub(crate) renamed: bool,
    pub(crate) committed: bool,
}

impl AtomicFinalizerDirectory {
    pub(crate) fn new(final_path: &Path) -> io::Result<Self> {
        if final_path.exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "v3 finalizer output already exists: {}",
                    final_path.display()
                ),
            ));
        }
        let parent = final_path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)?;
        let name = final_path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("v3-finalizer");
        for attempt in 0..1000u32 {
            let staged_path = parent.join(format!(
                ".{name}.ptg2-finalizer-{}-{attempt:04}.tmp",
                std::process::id()
            ));
            match std::fs::create_dir(&staged_path) {
                Ok(()) => {
                    return Ok(Self {
                        staged_path,
                        final_path: final_path.to_path_buf(),
                        renamed: false,
                        committed: false,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "unable to allocate v3 finalizer staging directory",
        ))
    }

    pub(crate) fn path(&self, name: &str) -> PathBuf {
        self.staged_path.join(name)
    }

    pub(crate) fn commit(mut self) -> io::Result<PathBuf> {
        File::open(&self.staged_path)?.sync_all()?;
        std::fs::rename(&self.staged_path, &self.final_path)?;
        self.renamed = true;
        File::open(self.final_path.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()?;
        self.committed = true;
        Ok(self.final_path.clone())
    }
}

impl Drop for AtomicFinalizerDirectory {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_dir_all(&self.staged_path);
            if self.renamed {
                let _ = std::fs::remove_dir_all(&self.final_path);
            }
        }
    }
}

pub(crate) fn sha256_file(path: &Path) -> io::Result<[u8; 32]> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 1024 * 1024];
    loop {
        let byte_count = reader.read(&mut buffer)?;
        if byte_count == 0 {
            break;
        }
        digest.update(&buffer[..byte_count]);
    }
    Ok(digest.finalize().into())
}
