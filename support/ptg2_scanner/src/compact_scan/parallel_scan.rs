use super::drain_copy_file_events;
use super::emit_parallel_scanner_config;
use super::join_provider_ref_workers;
use super::run_parallel_in_network_stage;
use super::send_provider_ref_batch;
use super::spawn_provider_ref_workers;
use super::start_semantic_progress_reporter;
use super::validate_provider_source_capture_append;
use super::CompactByteScanOptions;
use super::CompactContext;
use super::CompactIndexedReorder;
use super::CompactPlainReorder;
use super::CompactTopLevelArrayKey;
use super::CopyFileEvent;
use super::CopyFileEventGate;
use super::InNetworkByteStream;
use super::IndexedProducerProgress;
use super::ParallelInNetworkInput;
use super::ParallelProgressTracker;
use super::ParallelReorderMetadata;
use super::ParallelScanRuntimeConfig;
use super::ProviderRefWorkerConfig;
use super::RawChunkStats;
use super::WorkerJob;
use super::WrappedIndexedRangeReader;
use crate::compact_model::DEFAULT_PROVIDER_REF_CHUNK_ITEMS;
use crate::copy_paths::configured_shared_dedupe;
use crate::copy_paths::configured_v4_factor_mode;
use crate::copy_paths::CopyPathConfig;
use crate::env_bool;
use crate::env_usize;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::runtime_env as env;
use crate::split_interval;
use crate::tax_identity_sidecars::validate_runtime_tax_identity_output_paths;
use crate::v4_factor_cache::V4ProviderSetFactorSharedCache;
use crate::SourceWitnessCoordinate;
use crossbeam_channel::bounded;
use ptg2_scanner::config::DEFAULT_PARSE_IN_WORKERS;
use ptg2_scanner::config::DEFAULT_RAW_CHUNK_BYTES;
use ptg2_scanner::config::DEFAULT_SPLIT_NEGOTIATED_RATES;
use ptg2_scanner::config::READ_BUF_SIZE;
use ptg2_scanner::input::open_full_scan_json_reader;
use ptg2_scanner::input::open_indexed_ranges_reader;
use ptg2_scanner::input::open_plain_range_json_reader;
use ptg2_scanner::input::strict_utf8_reader_preserving_bom;
use ptg2_scanner::input::RapidgzipConfig;
use ptg2_scanner::progress::emit_progress;
use ptg2_scanner::tax_identity::TIN_TOKEN_SECRET_FILE_ENV;
use std::collections::HashMap;
use std::io;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

fn open_parallel_scan_reader(
    path: &Path,
    compressed_bytes_read: &Arc<AtomicU64>,
    rapidgzip_config: &RapidgzipConfig,
    indexed_reorder: Option<&CompactIndexedReorder>,
    plain_reorder: Option<&CompactPlainReorder>,
) -> io::Result<Box<dyn Read>> {
    if let Some(reorder) = indexed_reorder {
        let ranges = format!(
            "{}@{}",
            reorder.provider_references.length, reorder.provider_references.offset,
        );
        let range_reader = open_indexed_ranges_reader(
            path,
            Arc::clone(compressed_bytes_read),
            rapidgzip_config,
            &reorder.index.path,
            &ranges,
        )?;
        let range_reader = strict_utf8_reader_preserving_bom(range_reader);
        Ok(Box::new(WrappedIndexedRangeReader::new(
            range_reader,
            reorder.provider_references.length,
            br#"{"provider_references":"#,
            br#","in_network":[]}"#,
        )))
    } else if let Some(reorder) = plain_reorder {
        let range_reader = open_plain_range_json_reader(
            path,
            reorder.provider_references.offset,
            reorder.provider_references.length,
            Arc::clone(compressed_bytes_read),
        )?;
        Ok(Box::new(WrappedIndexedRangeReader::new(
            range_reader,
            reorder.provider_references.length,
            br#"{"provider_references":"#,
            br#","in_network":[]}"#,
        )))
    } else {
        open_full_scan_json_reader(path, Arc::clone(compressed_bytes_read), rapidgzip_config)
    }
}

pub(crate) fn scan_compact_byte_top_level_parallel(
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
    let reorder_meta = ParallelReorderMetadata::new(
        &rapidgzip_config,
        indexed_reorder.as_ref(),
        plain_reorder.as_ref(),
    );
    let mut reader = open_parallel_scan_reader(
        path,
        &compressed_bytes_read,
        &rapidgzip_config,
        indexed_reorder.as_ref(),
        plain_reorder.as_ref(),
    )?;
    let mut progress_tracker = ParallelProgressTracker::new();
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
    let runtime = ParallelScanRuntimeConfig {
        factor_mode,
        total_bytes,
        started_at,
        worker_count,
        bounded_queue_size,
        event_queue_size,
        negotiated_rate_chunk_size,
        raw_chunk_byte_limit,
        provider_ref_worker_count,
        provider_ref_queue_size,
        provider_ref_chunk_items,
        provider_ref_raw_chunk_byte_limit,
        parse_in_workers,
        compact_copy_rotate_bytes,
        preflight_metrics,
        rapidgzip_config,
    };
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

    emit_parallel_scanner_config(
        &mut writer,
        &runtime,
        &reorder_meta,
        &copy_paths,
        &provider_graph_v4_factor_cache,
    )?;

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
                    return run_parallel_in_network_stage(
                        ParallelInNetworkInput {
                            path,
                            context,
                            copy_paths,
                            provider_ref_paths,
                            runtime,
                            reorder_meta,
                            indexed_reorder,
                            plain_reorder,
                            compressed_bytes_read,
                            progress_tracker,
                            object_counts,
                            dedupe,
                            provider_graph_v4_factor_cache,
                            semantic_progress,
                            semantic_progress_reporter,
                            manifest_sidecars,
                            tx,
                            event_tx,
                            event_rx,
                            copy_file_event_gate,
                            indexed_cancelled,
                            indexed_producer_progress,
                            writer: &mut writer,
                            provider_handles,
                            raw_refs,
                            raw_chunk_stats,
                            raw_recycle_tx,
                            provider_ref_raw_chunk_stats,
                            provider_ref_producer_blocked_micros,
                            provider_capture_started_at,
                            provider_refs_started_at,
                            provider_refs_compressed_started_at,
                        },
                        InNetworkByteStream {
                            unread_in_network: &buffer[idx + 1..read],
                            reader,
                            provider_tx,
                            rx,
                        },
                    );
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
                            if !reorder_meta.indexed_reorder_used {
                                progress_tracker.maybe_emit(
                                    path,
                                    total_bytes,
                                    &compressed_bytes_read,
                                    &object_counts,
                                    started_at,
                                );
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
