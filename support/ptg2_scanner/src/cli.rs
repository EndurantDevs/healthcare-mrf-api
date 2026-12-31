use crate::compact_scan::scan_compact;
use crate::manifest_merge::merge_manifest_copy_files_with_options;
use crate::manifest_merge::write_provider_membership_sidecars;
use crate::runtime_env as env;
use crate::serving_v3_copy::strict_v3_price_copy_stdio_usage;
use crate::serving_v3_copy::write_strict_v3_price_copy_from_pg_binary_stdio;
use crate::v3_finalizer::run_v3_finalizer;
use crate::v3_finalizer::run_v4_finalizer_pack;
use crate::v3_finalizer::sha256_hex;
use ptg2_scanner::address_canon::canon_version_json;
use ptg2_scanner::address_canon::canonicalize_copy_file;
use ptg2_scanner::address_evidence_alias::derive_evidence_alias_candidates;
use ptg2_scanner::address_evidence_alias::ADDRESS_EVIDENCE_ALIAS_NATIVE_CONTRACT;
use ptg2_scanner::config::parse_merge_manifest_copy_args;
use ptg2_scanner::config::DEFAULT_PROGRESS_BYTES;
use ptg2_scanner::config::DEFAULT_PROGRESS_OBJECTS;
use ptg2_scanner::config::READ_BUF_SIZE;
use ptg2_scanner::hospital_mrf::run_hospital_mrf_cli;
use ptg2_scanner::input::open_json_reader;
use ptg2_scanner::output::emit_object;
use ptg2_scanner::progress::emit_progress;
use ptg2_scanner::provider_directory_projection::provider_directory_cli;
use ptg2_scanner::shared_graph::convert_shared_provider_graph;
use ptg2_scanner::shared_graph::MembershipArtifactDescriptor;
use ptg2_scanner::shared_graph::MembershipMetadata;
use ptg2_scanner::shared_graph::SharedGraphShardDescriptor;
use serde_json::json;
use serde_json::Map;
use serde_json::Value;
use std::collections::HashMap;
use std::io;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

pub(crate) fn scan(path: &Path, requested: &[String]) -> io::Result<()> {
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

fn shared_graph_manifest_error(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(crate) fn shared_graph_required_object<'a>(
    value: &'a Value,
    label: &str,
) -> io::Result<&'a Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| shared_graph_manifest_error(format!("{label} must be an object")))
}

pub(crate) fn shared_graph_required_string(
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

pub(crate) fn shared_graph_required_u64(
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

pub(crate) fn shared_graph_optional_u64(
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

pub(crate) fn shared_graph_optional_string(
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

pub(crate) fn shared_graph_artifact_from_json(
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

pub(crate) fn shared_graph_shard_from_json(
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

pub(crate) fn shared_graph_summary_path(path: &Path, label: &str) -> io::Result<String> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        shared_graph_manifest_error(format!("shared graph {label} path is not UTF-8"))
    })
}

pub(crate) fn run_shared_graph_converter(arguments: &[String]) -> io::Result<()> {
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

pub(crate) fn run_cli() -> io::Result<()> {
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
