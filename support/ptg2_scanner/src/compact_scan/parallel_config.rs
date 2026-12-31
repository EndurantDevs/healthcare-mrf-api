use super::indexed_range_decoder_thread_allocation;
use super::CompactIndexedReorder;
use super::CompactPlainReorder;
use super::CompactPreflightMetrics;
use crate::compact_model::DEFAULT_LOCAL_DEDUPE_ENTRIES;
use crate::compact_model::DEFAULT_V3_SERVING_RUN_PARTITIONS;
use crate::compact_model::DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES;
use crate::compact_model::REQUIRED_SNAPSHOT_ARCH;
use crate::compact_model::REQUIRED_STORAGE_GENERATION;
use crate::copy_paths::CopyPathConfig;
use crate::v4_factor_cache::V4ProviderSetFactorSharedCache;
use crate::PROVIDER_SOURCE_RECORD_MAX_BYTES;
use ptg2_scanner::config::DEFAULT_PROGRESS_BYTES;
use ptg2_scanner::config::DEFAULT_PROGRESS_OBJECTS;
use ptg2_scanner::config::READ_BUF_SIZE;
use ptg2_scanner::input::RapidgzipConfig;
use ptg2_scanner::output::emit_json_record;
use ptg2_scanner::progress::emit_progress;
use ptg2_scanner::v3_runs::SERVING_RUN_FORMAT;
use ptg2_scanner::v3_runs::SERVING_RUN_FORMAT_VERSION;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

pub(super) struct ParallelReorderMetadata {
    pub(super) indexed_reorder_used: bool,
    pub(super) plain_reorder_used: bool,
    pub(super) provider_reference_order_label: &'static str,
    pub(super) indexed_reorder_bytes: u64,
    pub(super) indexed_reorder_decoder_threads: usize,
    pub(super) indexed_range_producers_requested: usize,
    pub(super) indexed_range_count: usize,
    pub(super) indexed_range_producers_selected: usize,
    pub(super) indexed_range_decoder_threads: Vec<usize>,
    pub(super) indexed_range_decoder_threads_selected: usize,
    pub(super) indexed_range_coverage_bytes: u64,
    pub(super) indexed_range_coverage_objects: u64,
    pub(super) plain_provider_range_offset: Option<u64>,
    pub(super) plain_provider_range_bytes: u64,
    pub(super) plain_in_network_range_offset: Option<u64>,
    pub(super) plain_in_network_range_bytes: u64,
    pub(super) plain_in_network_object_count: u64,
    pub(super) indexed_range_config_payload: Vec<Value>,
}

impl ParallelReorderMetadata {
    pub(super) fn new(
        rapidgzip_config: &RapidgzipConfig,
        indexed_reorder: Option<&CompactIndexedReorder>,
        plain_reorder: Option<&CompactPlainReorder>,
    ) -> Self {
        let indexed_reorder_used = indexed_reorder.is_some();
        let plain_reorder_used = plain_reorder.is_some();
        let top_level_reorder_used = indexed_reorder_used || plain_reorder_used;
        let provider_reference_order_label = if top_level_reorder_used {
            "after_in_network"
        } else {
            "before_in_network"
        };
        let indexed_reorder_bytes = indexed_reorder
            .map(|reorder| reorder.index.byte_len())
            .unwrap_or(0);
        let indexed_reorder_decoder_threads = indexed_reorder
            .map(|reorder| reorder.decoder_threads)
            .unwrap_or(0);
        let indexed_range_producers_requested = indexed_reorder
            .map(|reorder| reorder.indexed_range_producers_requested)
            .unwrap_or(0);
        let indexed_range_count = indexed_reorder
            .map(|reorder| reorder.in_network_ranges.len())
            .unwrap_or(0);
        let indexed_range_producers_selected = indexed_range_count;
        let indexed_range_decoder_threads = indexed_range_decoder_thread_allocation(
            rapidgzip_config.decoder_threads,
            indexed_range_count,
        );
        let indexed_range_decoder_threads_selected: usize =
            indexed_range_decoder_threads.iter().sum();
        let indexed_range_coverage_bytes: u64 = indexed_reorder
            .map(|reorder| {
                reorder
                    .in_network_ranges
                    .iter()
                    .map(|range| range.length)
                    .sum()
            })
            .unwrap_or(0);
        let indexed_range_coverage_objects = indexed_reorder
            .map(|reorder| reorder.in_network_object_count)
            .unwrap_or(0);
        let plain_provider_range_offset =
            plain_reorder.map(|reorder| reorder.provider_references.offset);
        let plain_provider_range_bytes = plain_reorder
            .map(|reorder| reorder.provider_references.length)
            .unwrap_or(0);
        let plain_in_network_range_offset = plain_reorder.map(|reorder| reorder.in_network.offset);
        let plain_in_network_range_bytes = plain_reorder
            .map(|reorder| reorder.in_network.length)
            .unwrap_or(0);
        let plain_in_network_object_count = plain_reorder
            .map(|reorder| reorder.in_network_object_count)
            .unwrap_or(0);
        let indexed_range_config_payload = indexed_reorder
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
        Self {
            indexed_reorder_used,
            plain_reorder_used,
            provider_reference_order_label,
            indexed_reorder_bytes,
            indexed_reorder_decoder_threads,
            indexed_range_producers_requested,
            indexed_range_count,
            indexed_range_producers_selected,
            indexed_range_decoder_threads,
            indexed_range_decoder_threads_selected,
            indexed_range_coverage_bytes,
            indexed_range_coverage_objects,
            plain_provider_range_offset,
            plain_provider_range_bytes,
            plain_in_network_range_offset,
            plain_in_network_range_bytes,
            plain_in_network_object_count,
            indexed_range_config_payload,
        }
    }
}

pub(super) struct ParallelScanRuntimeConfig {
    pub(super) factor_mode: bool,
    pub(super) total_bytes: u64,
    pub(super) started_at: Instant,
    pub(super) worker_count: usize,
    pub(super) bounded_queue_size: usize,
    pub(super) event_queue_size: usize,
    pub(super) negotiated_rate_chunk_size: usize,
    pub(super) raw_chunk_byte_limit: usize,
    pub(super) provider_ref_worker_count: usize,
    pub(super) provider_ref_queue_size: usize,
    pub(super) provider_ref_chunk_items: usize,
    pub(super) provider_ref_raw_chunk_byte_limit: usize,
    pub(super) parse_in_workers: bool,
    pub(super) compact_copy_rotate_bytes: u64,
    pub(super) preflight_metrics: CompactPreflightMetrics,
    pub(super) rapidgzip_config: RapidgzipConfig,
}

pub(super) struct ParallelProgressTracker {
    bytes_interval: u64,
    next_bytes: u64,
    objects_interval: u64,
    next_objects: u64,
}

impl ParallelProgressTracker {
    pub(super) fn new() -> Self {
        Self {
            bytes_interval: DEFAULT_PROGRESS_BYTES,
            next_bytes: DEFAULT_PROGRESS_BYTES,
            objects_interval: DEFAULT_PROGRESS_OBJECTS,
            next_objects: DEFAULT_PROGRESS_OBJECTS,
        }
    }

    pub(super) fn maybe_emit(
        &mut self,
        path: &Path,
        total_bytes: u64,
        compressed_bytes_read: &Arc<AtomicU64>,
        object_counts: &HashMap<String, u64>,
        started_at: Instant,
    ) {
        let bytes = compressed_bytes_read.load(Ordering::Relaxed);
        let objects: u64 = object_counts.values().sum();
        if self.bytes_interval > 0 && bytes >= self.next_bytes {
            emit_progress(
                path,
                total_bytes,
                compressed_bytes_read,
                object_counts,
                started_at,
                false,
            );
            while bytes >= self.next_bytes {
                self.next_bytes += self.bytes_interval;
            }
        } else if self.objects_interval > 0 && objects >= self.next_objects {
            emit_progress(
                path,
                total_bytes,
                compressed_bytes_read,
                object_counts,
                started_at,
                false,
            );
            while objects >= self.next_objects {
                self.next_objects += self.objects_interval;
            }
        }
    }
}

pub(super) fn emit_parallel_scanner_config<W: Write>(
    writer: &mut W,
    runtime: &ParallelScanRuntimeConfig,
    reorder: &ParallelReorderMetadata,
    copy_paths: &CopyPathConfig,
    provider_graph_v4_factor_cache: &V4ProviderSetFactorSharedCache,
) -> io::Result<()> {
    emit_json_record(
        writer,
        "scanner_config",
        &json!({
            "worker_count": runtime.worker_count,
            "work_queue": runtime.bounded_queue_size,
            "event_queue": runtime.event_queue_size,
            "event_queue_unbounded": false,
            "split_negotiated_rates": runtime.negotiated_rate_chunk_size,
            "raw_chunk_bytes": runtime.raw_chunk_byte_limit,
            "read_buffer_bytes": READ_BUF_SIZE,
            "parse_in_workers": runtime.parse_in_workers,
            "local_dedupe_entries_per_kind_per_worker": DEFAULT_LOCAL_DEDUPE_ENTRIES,
            "raw_rate_byte_capture": runtime.parse_in_workers,
            "provider_refs_in_workers": true,
            "provider_ref_workers": runtime.provider_ref_worker_count,
            "provider_ref_queue": runtime.provider_ref_queue_size,
            "provider_ref_chunk_items": runtime.provider_ref_chunk_items,
            "provider_ref_raw_chunk_bytes": runtime.provider_ref_raw_chunk_byte_limit,
            "provider_source_record_max_bytes": PROVIDER_SOURCE_RECORD_MAX_BYTES,
            "top_level_byte_scan": true,
            "top_level_byte_scan_requested": true,
            "top_level_byte_scan_selected": true,
            "top_level_byte_scan_fallback_reason": Value::Null,
            "execution_mode": if reorder.indexed_reorder_used {
                "parallel_top_level_bytes_indexed_reorder"
            } else if reorder.plain_reorder_used {
                "parallel_top_level_bytes_plain_range_reorder"
            } else {
                "parallel_top_level_bytes"
            },
            "decompression": if runtime.rapidgzip_config.enabled { "rapidgzip" } else { "flate2" },
            "rapidgzip_threads": if runtime.rapidgzip_config.enabled {
                Some(runtime.rapidgzip_config.decoder_threads)
            } else {
                None
            },
            "provider_reference_order": reorder.provider_reference_order_label,
            "rapidgzip_index_bytes": reorder.indexed_reorder_bytes,
            "rapidgzip_index_threads": reorder.indexed_reorder_decoder_threads,
            "indexed_range_producers_requested": reorder.indexed_range_producers_requested,
            "indexed_range_producers_selected": reorder.indexed_range_producers_selected,
            "indexed_range_decoder_threads_selected": reorder.indexed_range_decoder_threads_selected,
            "indexed_range_count": reorder.indexed_range_count,
            "indexed_ranges": reorder.indexed_range_config_payload,
            "indexed_range_coverage_bytes": reorder.indexed_range_coverage_bytes,
            "indexed_range_coverage_object_count": reorder.indexed_range_coverage_objects,
            "plain_range_reorder": reorder.plain_reorder_used,
            "plain_provider_range_offset": reorder.plain_provider_range_offset,
            "plain_provider_range_bytes": reorder.plain_provider_range_bytes,
            "plain_in_network_range_offset": reorder.plain_in_network_range_offset,
            "plain_in_network_range_bytes": reorder.plain_in_network_range_bytes,
            "plain_in_network_object_count": reorder.plain_in_network_object_count,
            "full_decompression_passes": if reorder.indexed_reorder_used { 2 } else { 1 },
            "order_probe_partial_pass": reorder.provider_reference_order_label != "missing",
            "order_detection_seconds": runtime.preflight_metrics.order_detection_seconds,
            "order_detection_compressed_bytes": runtime.preflight_metrics.order_detection_compressed_bytes,
            "order_detection_compressed_mib_s": runtime.preflight_metrics.compressed_mib_s(),
            "raw_buffer_recycling": true,
            "provider_map_merge": "ordered_pairwise_parallel",
            "scanner_metric_contract_version": 2,
            "snapshot_arch": REQUIRED_SNAPSHOT_ARCH,
            "storage_generation": REQUIRED_STORAGE_GENERATION,
            "serving_row_semantics": "source_multiset_v1",
            "group_negotiated_rate_chunks": false,
            "factor_mode": runtime.factor_mode,
            "provider_graph_v4_factor_mode": runtime.factor_mode,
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
    writer.flush()
}
