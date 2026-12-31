use super::drain_copy_file_events;
use super::drain_copy_file_events_until_workers_finish;
use super::emit_indexed_range_progress;
use super::emit_plain_reorder_progress;
use super::emit_worker_failure;
use super::panic_payload_message;
use super::CompactContext;
use super::CompactWorkerMetrics;
use super::CompactWorkerOutput;
use super::CopyFileEvent;
use super::CopyFileEventGate;
use super::IndexedProducerProgress;
use super::IndexedRangeProducerOutput;
use super::ParallelReorderMetadata;
use super::ParallelScanRuntimeConfig;
use super::ProviderRefWorkerMetrics;
use super::RawChunkStats;
use crate::compact_model::compact_pipeline_error;
use crate::compact_model::provider_identifier_quarantine_payload;
use crate::compact_model::scanner_summary_with_v4_empty_npi_audit;
use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderGroupDefinitionConflicts;
use crate::compact_model::ProviderRefKey;
use crate::copy_paths::CopyPathConfig;
use crate::manifest_sidecars::emit_configured_manifest_sidecars;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::tax_identity_sidecars::emit_provider_group_tax_identity_sidecars;
use crate::v4_factor_cache::V4ProviderSetFactorSharedCache;
use crossbeam_channel::Receiver;
use ptg2_scanner::dedupe::dedupe_summary_payload;
use ptg2_scanner::dedupe::emit_dedupe_summary;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::output::emit_json_record;
use ptg2_scanner::progress::compressed_mib_per_second;
use ptg2_scanner::progress::emit_progress;
use ptg2_scanner::progress::seconds_from_micros;
use ptg2_scanner::progress::ScannerSemanticProgress;
use ptg2_scanner::progress::ScannerSemanticProgressReporter;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Instant;

pub(super) struct ParallelFinalizeInput<'a, W: Write> {
    pub(super) path: &'a Path,
    pub(super) context: CompactContext,
    pub(super) copy_paths: CopyPathConfig,
    pub(super) runtime: ParallelScanRuntimeConfig,
    pub(super) reorder_meta: ParallelReorderMetadata,
    pub(super) compressed_bytes_read: Arc<AtomicU64>,
    pub(super) object_counts: HashMap<String, u64>,
    pub(super) dedupe: Arc<SharedDedupe>,
    pub(super) provider_map: Arc<HashMap<ProviderRefKey, ProviderEntry>>,
    pub(super) provider_group_conflicts: ProviderGroupDefinitionConflicts,
    pub(super) provider_graph_v4_factor_cache: Arc<V4ProviderSetFactorSharedCache>,
    pub(super) semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    pub(super) semantic_progress_reporter: Option<ScannerSemanticProgressReporter>,
    pub(super) manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    pub(super) event_rx: Receiver<CopyFileEvent>,
    pub(super) copy_file_event_gate: CopyFileEventGate,
    pub(super) indexed_producer_progress: Arc<IndexedProducerProgress>,
    pub(super) writer: &'a mut W,
    pub(super) handles: Vec<(usize, thread::JoinHandle<io::Result<CompactWorkerOutput>>)>,
    pub(super) producer_error: Option<io::Error>,
    pub(super) raw_chunk_stats: RawChunkStats,
    pub(super) provider_ref_raw_chunk_stats: RawChunkStats,
    pub(super) producer_blocked_micros: u128,
    pub(super) provider_ref_producer_blocked_micros: u128,
    pub(super) provider_refs_seconds: f64,
    pub(super) provider_capture_seconds: f64,
    pub(super) provider_worker_join_seconds: f64,
    pub(super) provider_map_merge_seconds: f64,
    pub(super) provider_definition_output_seconds: f64,
    pub(super) provider_capture_compressed_bytes: u64,
    pub(super) in_network_started_at: Instant,
    pub(super) in_network_enqueue_seconds: f64,
    pub(super) in_network_compressed_bytes: u64,
    pub(super) provider_worker_metrics: Vec<ProviderRefWorkerMetrics>,
    pub(super) indexed_range_metrics: Vec<IndexedRangeProducerOutput>,
}

pub(super) fn finalize_parallel_in_network_stage<W: Write>(
    mut input: ParallelFinalizeInput<'_, W>,
) -> io::Result<()> {
    let worker_join_started_at = Instant::now();
    drain_copy_file_events_until_workers_finish(
        &input.event_rx,
        &input.handles,
        input.writer,
        &mut input.copy_file_event_gate,
    )?;
    let mut worker_error: Option<io::Error> = None;
    let mut copy_file_events = Vec::new();
    let mut compact_worker_metrics = Vec::new();
    let mut invalid_price_exclusions = Vec::new();
    let mut invalid_price_emptied_rates = 0u64;
    for (worker_id, handle) in input.handles {
        match handle.join() {
            Ok(Ok(mut output)) => {
                copy_file_events.append(&mut output.events);
                invalid_price_exclusions.append(&mut output.invalid_price_exclusions);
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
                emit_worker_failure(input.writer, worker_id, "error", &message)?;
                if worker_error.is_none() {
                    worker_error = Some(err);
                }
            }
            Err(payload) => {
                let message = panic_payload_message(payload.as_ref());
                emit_worker_failure(input.writer, worker_id, "panic", &message)?;
                if worker_error.is_none() {
                    worker_error = Some(io::Error::other(format!(
                        "compact worker {worker_id} panicked: {message}"
                    )));
                }
            }
        }
    }
    let worker_join_seconds = worker_join_started_at.elapsed().as_secs_f64();
    compact_worker_metrics.sort_unstable_by_key(|metrics| metrics.worker_id);
    if input.copy_paths.manifest_only {
        input.dedupe.record_unmeasured_serving_rates(
            compact_worker_metrics
                .iter()
                .map(|metrics| metrics.serving_run_rows)
                .sum(),
        );
    }
    drain_copy_file_events(
        &input.event_rx,
        input.writer,
        &mut input.copy_file_event_gate,
    )?;
    for event in copy_file_events {
        input.copy_file_event_gate.publish(input.writer, event)?;
    }
    input.writer.flush()?;
    if let Some(err) = compact_pipeline_error(worker_error, input.producer_error) {
        return Err(err);
    }
    let invalid_price_exclusion_evidence = match input.context.invalid_price_exclusion.as_deref() {
        Some(policy) => {
            policy.validate_observed(invalid_price_exclusions, invalid_price_emptied_rates)?
        }
        None if invalid_price_exclusions.is_empty() && invalid_price_emptied_rates == 0 => {
            Value::Null
        }
        None => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid price exclusions require an exact expectation",
            ));
        }
    };
    input.copy_file_event_gate.release(input.writer)?;
    if input.reorder_meta.plain_reorder_used {
        let completed_objects = input.object_counts.get("in_network").copied().unwrap_or(0);
        let expected_objects = input.reorder_meta.plain_in_network_object_count;
        if completed_objects != expected_objects {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "plain reordered in-network scan completed {completed_objects} objects, expected {expected_objects}"
                ),
            ));
        }
    }
    emit_dedupe_summary(&input.dedupe, &input.object_counts);
    emit_provider_group_tax_identity_sidecars(input.writer, &input.copy_paths, &input.dedupe)?;
    let mut sidecar_finalize_lock_wait_seconds = 0.0f64;
    let mut sidecar_merge_write_seconds = 0.0f64;
    if let Some(sidecars) = input.manifest_sidecars.as_ref() {
        let sidecar_finalize_started_at = Instant::now();
        let sidecar_lock_started_at = Instant::now();
        let mut sidecars = crate::lock_mutex(sidecars, "manifest sidecar")?;
        sidecar_finalize_lock_wait_seconds += sidecar_lock_started_at.elapsed().as_secs_f64();
        emit_configured_manifest_sidecars(
            input.writer,
            &input.copy_paths,
            Some(&mut sidecars),
            input.semantic_progress.as_ref().map(Arc::clone),
        )?;
        sidecar_merge_write_seconds += sidecar_finalize_started_at.elapsed().as_secs_f64();
    }
    emit_json_record(
        input.writer,
        "dedupe_summary",
        &dedupe_summary_payload(&input.dedupe, &input.object_counts),
    )?;
    let elapsed_seconds = input.runtime.started_at.elapsed().as_secs_f64();
    let scan_compressed_bytes = input.compressed_bytes_read.load(Ordering::Relaxed);
    let producer_blocked_seconds = seconds_from_micros(input.producer_blocked_micros);
    let producer_nonblocked_seconds =
        (input.in_network_enqueue_seconds - producer_blocked_seconds).max(0.0);
    let producer_backpressure_pct = if input.in_network_enqueue_seconds > 0.0 {
        producer_blocked_seconds * 100.0 / input.in_network_enqueue_seconds
    } else {
        0.0
    };
    let provider_parse_seconds: f64 = input
        .provider_worker_metrics
        .iter()
        .map(|metrics| seconds_from_micros(metrics.parse_micros))
        .sum();
    let provider_transform_seconds: f64 = input
        .provider_worker_metrics
        .iter()
        .map(|metrics| seconds_from_micros(metrics.transform_micros))
        .sum();
    let provider_write_seconds: f64 = input
        .provider_worker_metrics
        .iter()
        .map(|metrics| seconds_from_micros(metrics.write_micros))
        .sum();
    let worker_sidecar_lock_wait_seconds: f64 = compact_worker_metrics
        .iter()
        .map(|metrics| seconds_from_micros(metrics.sidecar_lock_wait_micros))
        .sum();
    let factor_snapshot = input.provider_graph_v4_factor_cache.snapshot();
    let inline_snapshot = input
        .provider_graph_v4_factor_cache
        .inline_transforms
        .snapshot();
    emit_json_record(
        input.writer,
        "scanner_summary",
        &scanner_summary_with_v4_empty_npi_audit(
            json!({
                "invalid_price_exclusion": invalid_price_exclusion_evidence,
                "provider_identifier_quarantine": provider_identifier_quarantine_payload(
                    &input.provider_map,
                    input.dedupe.provider_identifier_quarantine()?,
                    &input.provider_group_conflicts,
                    input.context.source_witness.raw_source_sha256(),
                )?,
                "worker_count": input.runtime.worker_count,
                "work_queue": input.runtime.bounded_queue_size,
                "event_queue": input.runtime.event_queue_size,
                "event_queue_unbounded": false,
                "split_negotiated_rates": input.runtime.negotiated_rate_chunk_size,
                "raw_chunk_bytes": input.runtime.raw_chunk_byte_limit,
                "raw_chunk_count": input.raw_chunk_stats.chunk_count,
                "raw_chunk_total_bytes": input.raw_chunk_stats.total_bytes,
                "raw_chunk_max_bytes": input.raw_chunk_stats.max_bytes,
                "raw_chunk_max_rates": input.raw_chunk_stats.max_rates,
                "raw_buffer_allocations": input.raw_chunk_stats.buffer_allocations,
                "raw_buffer_reuses": input.raw_chunk_stats.buffer_reuses,
                "work_queue_high_water": input.raw_chunk_stats.queue_high_water,
                "work_queue_blocked_sends": input.raw_chunk_stats.queue_blocked_sends,
                "peak_queued_bytes": input.raw_chunk_stats.queue_bytes.peak_bytes(),
                "queued_bytes_at_finish": input.raw_chunk_stats.queue_bytes.current_bytes(),
                "producer_byte_framing_seconds": seconds_from_micros(input.raw_chunk_stats.framing_micros),
                "producer_byte_capture_seconds": seconds_from_micros(input.raw_chunk_stats.capture_micros),
                "producer_byte_capture_bytes": input.raw_chunk_stats.total_bytes,
                "producer_byte_capture_timing_granularity": "raw_chunk",
                "provider_ref_raw_chunk_count": input.provider_ref_raw_chunk_stats.chunk_count,
                "provider_ref_raw_chunk_total_bytes": input.provider_ref_raw_chunk_stats.total_bytes,
                "provider_ref_raw_chunk_max_bytes": input.provider_ref_raw_chunk_stats.max_bytes,
                "provider_ref_raw_chunk_max_items": input.provider_ref_raw_chunk_stats.max_rates,
                "provider_ref_buffer_allocations": input.provider_ref_raw_chunk_stats.buffer_allocations,
                "provider_ref_buffer_reuses": input.provider_ref_raw_chunk_stats.buffer_reuses,
                "provider_ref_queue_high_water": input.provider_ref_raw_chunk_stats.queue_high_water,
                "provider_ref_queue_blocked_sends": input.provider_ref_raw_chunk_stats.queue_blocked_sends,
                "provider_ref_peak_queued_bytes": input.provider_ref_raw_chunk_stats.queue_bytes.peak_bytes(),
                "provider_ref_queued_bytes_at_finish": input.provider_ref_raw_chunk_stats.queue_bytes.current_bytes(),
                "provider_capture_bytes": input.provider_ref_raw_chunk_stats.total_bytes,
                "provider_capture_seconds": input.provider_capture_seconds,
                "provider_capture_compressed_bytes": input.provider_capture_compressed_bytes,
                "provider_capture_compressed_mib_s": compressed_mib_per_second(input.provider_capture_compressed_bytes, input.provider_capture_seconds),
                "provider_parse_seconds": provider_parse_seconds,
                "provider_transform_seconds": provider_transform_seconds,
                "provider_write_seconds": provider_write_seconds,
                "provider_worker_join_seconds": input.provider_worker_join_seconds,
                "provider_map_merge_seconds": input.provider_map_merge_seconds,
                "provider_definition_output_seconds": input.provider_definition_output_seconds,
                "provider_workers": input.provider_worker_metrics.iter().map(ProviderRefWorkerMetrics::payload).collect::<Vec<_>>(),
                "parse_in_workers": input.runtime.parse_in_workers,
                "producer_blocked_micros": input.producer_blocked_micros,
                "producer_blocked_seconds": producer_blocked_seconds,
                "producer_nonblocked_seconds": producer_nonblocked_seconds,
                "producer_backpressure_pct": producer_backpressure_pct,
                "producer_raw_mib_s": compressed_mib_per_second(input.raw_chunk_stats.total_bytes, input.in_network_enqueue_seconds),
                "producer_nonblocked_raw_mib_s": compressed_mib_per_second(input.raw_chunk_stats.total_bytes, producer_nonblocked_seconds),
                "producer_nonblocked_compressed_mib_s": compressed_mib_per_second(input.in_network_compressed_bytes, producer_nonblocked_seconds),
                "provider_ref_producer_blocked_micros": input.provider_ref_producer_blocked_micros,
                "provider_refs_seconds": input.provider_refs_seconds,
                "in_network_enqueue_seconds": input.in_network_enqueue_seconds,
                "in_network_compressed_bytes": input.in_network_compressed_bytes,
                "in_network_compressed_mib_s": compressed_mib_per_second(input.in_network_compressed_bytes, input.in_network_enqueue_seconds),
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
                "factor_mode": input.runtime.factor_mode,
                "provider_graph_v4_factor_mode": input.runtime.factor_mode,
                "provider_graph_v4_reference_only_rates": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_reference_only_rates).sum::<u64>(),
                "provider_graph_v4_inline_only_rates": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_inline_only_rates).sum::<u64>(),
                "provider_graph_v4_mixed_rates": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_mixed_rates).sum::<u64>(),
                "provider_graph_v4_factor_cache_hits": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_factor_cache_hits).sum::<u64>(),
                "provider_graph_v4_factor_cache_misses": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_factor_cache_misses).sum::<u64>(),
                "provider_graph_v4_factor_cache_resets": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_factor_cache_resets).sum::<u64>(),
                "provider_graph_v4_npi_union_attempts": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_npi_union_attempts).sum::<u64>(),
                "provider_graph_v4_flat_group_union_attempts": compact_worker_metrics.iter().map(|metrics| metrics.provider_graph_v4_flat_group_union_attempts).sum::<u64>(),
                "provider_graph_v4_factor_cache_entries": factor_snapshot.0,
                "provider_graph_v4_factor_cache_estimated_bytes": factor_snapshot.1,
                "provider_graph_v4_factor_cache_max_bytes": factor_snapshot.2,
                "provider_graph_v4_inline_transform_cache_hits": inline_snapshot.hits,
                "provider_graph_v4_inline_transform_cache_misses": inline_snapshot.misses,
                "provider_graph_v4_inline_transform_cache_transforms": inline_snapshot.transforms,
                "provider_graph_v4_inline_transform_cache_evictions": inline_snapshot.evictions,
                "provider_graph_v4_inline_transform_cache_evicted_entries": inline_snapshot.evicted_entries,
                "provider_graph_v4_inline_transform_cache_bypasses": inline_snapshot.bypasses,
                "provider_graph_v4_inline_transform_cache_entries": inline_snapshot.entries,
                "provider_graph_v4_inline_transform_cache_estimated_bytes": inline_snapshot.estimated_bytes,
                "provider_graph_v4_inline_transform_cache_peak_estimated_bytes": inline_snapshot.peak_estimated_bytes,
                "provider_graph_v4_inline_transform_cache_max_bytes": inline_snapshot.max_estimated_bytes,
                "workers": compact_worker_metrics.iter().map(CompactWorkerMetrics::payload).collect::<Vec<_>>(),
                "top_level_byte_scan": true,
                "top_level_byte_scan_selected": true,
                "decompression": if input.runtime.rapidgzip_config.enabled { "rapidgzip" } else { "flate2" },
                "rapidgzip_threads": if input.runtime.rapidgzip_config.enabled {
                    Some(input.runtime.rapidgzip_config.decoder_threads)
                } else {
                    None
                },
                "provider_reference_order": input.reorder_meta.provider_reference_order_label,
                "rapidgzip_index_bytes": input.reorder_meta.indexed_reorder_bytes,
                "rapidgzip_index_threads": input.reorder_meta.indexed_reorder_decoder_threads,
                "indexed_range_producers_requested": input.reorder_meta.indexed_range_producers_requested,
                "indexed_range_producers_selected": input.reorder_meta.indexed_range_producers_selected,
                "indexed_range_decoder_threads_selected": input.reorder_meta.indexed_range_decoder_threads_selected,
                "indexed_range_count": input.reorder_meta.indexed_range_count,
                "indexed_ranges": input.indexed_range_metrics.iter().map(IndexedRangeProducerOutput::payload).collect::<Vec<_>>(),
                "indexed_range_coverage_bytes": input.reorder_meta.indexed_range_coverage_bytes,
                "indexed_range_coverage_object_count": input.reorder_meta.indexed_range_coverage_objects,
                "plain_range_reorder": input.reorder_meta.plain_reorder_used,
                "plain_provider_range_offset": input.reorder_meta.plain_provider_range_offset,
                "plain_provider_range_bytes": input.reorder_meta.plain_provider_range_bytes,
                "plain_in_network_range_offset": input.reorder_meta.plain_in_network_range_offset,
                "plain_in_network_range_bytes": input.reorder_meta.plain_in_network_range_bytes,
                "plain_in_network_object_count": input.reorder_meta.plain_in_network_object_count,
                "indexed_range_completed_object_count": input.indexed_producer_progress.completed_objects.load(Ordering::Acquire),
                "indexed_range_completed_rate_count": input.indexed_producer_progress.completed_rates.load(Ordering::Relaxed),
                "indexed_range_completed_raw_bytes": input.indexed_producer_progress.completed_raw_bytes.load(Ordering::Relaxed),
                "indexed_range_peer_cancellation_can_interrupt_external_read": if input.reorder_meta.indexed_reorder_used {
                    Some(false)
                } else {
                    None
                },
                "indexed_range_cancellation_limitation": if input.reorder_meta.indexed_reorder_used {
                    Some("peer cancellation cannot interrupt a child blocked inside external rapidgzip read")
                } else {
                    None
                },
                "full_decompression_passes": if input.reorder_meta.indexed_reorder_used { 2 } else { 1 },
                "order_probe_partial_pass": input.reorder_meta.provider_reference_order_label != "missing",
                "order_detection_seconds": input.runtime.preflight_metrics.order_detection_seconds,
                "order_detection_compressed_bytes": input.runtime.preflight_metrics.order_detection_compressed_bytes,
                "order_detection_compressed_mib_s": input.runtime.preflight_metrics.compressed_mib_s(),
                "raw_rate_byte_capture": input.runtime.parse_in_workers,
                "scan_compressed_bytes": scan_compressed_bytes,
                "scan_compressed_mib_s": compressed_mib_per_second(scan_compressed_bytes, elapsed_seconds),
                "elapsed_seconds": elapsed_seconds,
            }),
            input.runtime.factor_mode,
            input.dedupe.empty_npi_tin_only_normalization_count(),
        ),
    )?;
    input.writer.flush()?;
    drop(input.semantic_progress_reporter.take());
    if input.reorder_meta.indexed_reorder_used {
        emit_indexed_range_progress(
            input.path,
            input.reorder_meta.indexed_range_coverage_objects,
            &input.indexed_producer_progress,
            input.in_network_started_at,
            true,
        );
    } else if input.reorder_meta.plain_reorder_used {
        emit_plain_reorder_progress(
            input.path,
            input.reorder_meta.plain_in_network_object_count,
            input.object_counts.get("in_network").copied().unwrap_or(0),
            input
                .object_counts
                .get("negotiated_rates")
                .copied()
                .unwrap_or(0),
            input.in_network_started_at,
            true,
        );
    } else {
        emit_progress(
            input.path,
            input.runtime.total_bytes,
            &input.compressed_bytes_read,
            &input.object_counts,
            input.runtime.started_at,
            true,
        );
    }
    Ok(())
}
