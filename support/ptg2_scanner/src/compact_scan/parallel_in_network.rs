use super::compact_worker_loop;
use super::drain_copy_file_events;
use super::emit_indexed_range_progress;
use super::emit_provider_definition_outputs;
use super::enqueue_in_network_raw_byte_scan;
use super::enqueue_in_network_struson;
use super::finalize_parallel_in_network_stage;
use super::join_provider_ref_workers;
use super::panic_payload_message;
use super::produce_indexed_in_network_range;
use super::send_provider_ref_batch;
use super::CompactContext;
use super::CompactIndexedReorder;
use super::CompactPlainReorder;
use super::CompactWorkerConfig;
use super::CompactWorkerOutput;
use super::CopyFileEvent;
use super::CopyFileEventGate;
use super::InNetworkEnqueueIo;
use super::InNetworkEnqueueOptions;
use super::IndexedProducerProgress;
use super::IndexedRangeProducerConfig;
use super::IndexedRangeProducerOutput;
use super::ParallelFinalizeInput;
use super::ParallelProgressTracker;
use super::ParallelReorderMetadata;
use super::ParallelScanRuntimeConfig;
use super::ProviderRefBatchContext;
use super::ProviderRefWorkerHandles;
use super::ProviderRefWorkerSender;
use super::RawChunkStats;
use super::RawRateChunk;
use super::WorkerJob;
use super::WrappedIndexedRangeReader;
use crate::compact_model::capture_producer_error;
use crate::compact_model::primary_producer_failure_diagnostic;
use crate::compact_model::record_and_clear_provider_identifier_quarantine;
use crate::compact_model::to_io_error;
use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderRefKey;
use crate::copy_paths::CopyPathConfig;
use crate::json_stream::drain_reader_to_eof;
use crate::json_stream::finish_compact_rate_object;
use crate::json_stream::next_array_value;
use crate::json_stream::validate_compact_rate_object_suffix;
use crate::json_stream::BufferedJsonByteReader;
use crate::json_stream::PrefixReader;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::v4_factor_cache::V4ProviderSetFactorSharedCache;
use crossbeam_channel::unbounded;
use crossbeam_channel::Receiver;
use crossbeam_channel::RecvTimeoutError;
use crossbeam_channel::Sender;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::input::buffered_json_reader;
use ptg2_scanner::input::open_plain_range_json_reader;
use ptg2_scanner::progress::ScannerSemanticProgress;
use ptg2_scanner::progress::ScannerSemanticProgressReporter;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::io::Read;
use std::io::Write;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;
use struson::reader::JsonReader;

pub(super) struct InNetworkByteStream<'a> {
    pub(super) unread_in_network: &'a [u8],
    pub(super) reader: Box<dyn Read>,
    pub(super) provider_tx: ProviderRefWorkerSender,
    pub(super) rx: Receiver<WorkerJob>,
}

pub(super) struct ParallelInNetworkInput<'a, W: Write> {
    pub(super) path: &'a Path,
    pub(super) context: CompactContext,
    pub(super) copy_paths: CopyPathConfig,
    pub(super) provider_ref_paths: CopyPathConfig,
    pub(super) runtime: ParallelScanRuntimeConfig,
    pub(super) reorder_meta: ParallelReorderMetadata,
    pub(super) indexed_reorder: Option<CompactIndexedReorder>,
    pub(super) plain_reorder: Option<CompactPlainReorder>,
    pub(super) compressed_bytes_read: Arc<AtomicU64>,
    pub(super) progress_tracker: ParallelProgressTracker,
    pub(super) object_counts: HashMap<String, u64>,
    pub(super) dedupe: Arc<SharedDedupe>,
    pub(super) provider_graph_v4_factor_cache: Arc<V4ProviderSetFactorSharedCache>,
    pub(super) semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    pub(super) semantic_progress_reporter: Option<ScannerSemanticProgressReporter>,
    pub(super) manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    pub(super) tx: Sender<WorkerJob>,
    pub(super) event_tx: Sender<CopyFileEvent>,
    pub(super) event_rx: Receiver<CopyFileEvent>,
    pub(super) copy_file_event_gate: CopyFileEventGate,
    pub(super) indexed_cancelled: Arc<AtomicBool>,
    pub(super) indexed_producer_progress: Arc<IndexedProducerProgress>,
    pub(super) writer: &'a mut W,
    pub(super) provider_handles: ProviderRefWorkerHandles,
    pub(super) raw_refs: RawRateChunk,
    pub(super) raw_chunk_stats: RawChunkStats,
    pub(super) raw_recycle_tx: Sender<RawRateChunk>,
    pub(super) provider_ref_raw_chunk_stats: RawChunkStats,
    pub(super) provider_ref_producer_blocked_micros: u128,
    pub(super) provider_capture_started_at: Option<Instant>,
    pub(super) provider_refs_started_at: Instant,
    pub(super) provider_refs_compressed_started_at: u64,
}

fn spawn_compact_workers<W: Write>(
    input: &ParallelInNetworkInput<'_, W>,
    rx: &Receiver<WorkerJob>,
    provider_map: &Arc<HashMap<ProviderRefKey, ProviderEntry>>,
    conflicting_provider_refs: &Arc<HashSet<ProviderRefKey>>,
) -> Vec<(usize, thread::JoinHandle<io::Result<CompactWorkerOutput>>)> {
    let mut handles = Vec::with_capacity(input.runtime.worker_count);
    for worker_id in 0..input.runtime.worker_count {
        let worker_rx = rx.clone();
        let worker_event_tx = input.event_tx.clone();
        let worker_provider_map = Arc::clone(provider_map);
        let worker_provider_group_conflicts = Arc::clone(conflicting_provider_refs);
        let worker_dedupe = Arc::clone(&input.dedupe);
        let worker_manifest_sidecars = input.manifest_sidecars.as_ref().map(Arc::clone);
        let worker_copy_paths = input.copy_paths.clone();
        let worker_context = input.context.clone();
        let worker_provider_graph_v4_factor_cache =
            Arc::clone(&input.provider_graph_v4_factor_cache);
        let worker_queue_bytes = Arc::clone(&input.raw_chunk_stats.queue_bytes);
        let worker_recycle_tx = input.raw_recycle_tx.clone();
        let worker_cancelled = Arc::clone(&input.indexed_cancelled);
        let compact_copy_rotate_bytes = input.runtime.compact_copy_rotate_bytes;
        let factor_mode = input.runtime.factor_mode;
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
                            provider_group_conflicts: worker_provider_group_conflicts,
                            dedupe: worker_dedupe,
                            manifest_sidecars: worker_manifest_sidecars,
                            queue_bytes: worker_queue_bytes,
                            recycle_tx: Some(worker_recycle_tx),
                            copy_paths: worker_copy_paths,
                            rotate_bytes: compact_copy_rotate_bytes,
                            context: worker_context,
                            provider_graph_v4_factor_cache: worker_provider_graph_v4_factor_cache,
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
    handles
}

fn enqueue_indexed_in_network_ranges<W: Write>(
    input: &mut ParallelInNetworkInput<'_, W>,
    reorder: &CompactIndexedReorder,
    prefix: Vec<u8>,
    reader: Box<dyn Read>,
    in_network_started_at: Instant,
    producer_blocked_micros: &mut u128,
    indexed_range_metrics: &mut Vec<IndexedRangeProducerOutput>,
) -> io::Result<Option<io::Error>> {
    let mut prefixed_reader = PrefixReader::new(prefix, reader);
    drain_reader_to_eof(&mut prefixed_reader)?;
    let mut producer_handles = Vec::with_capacity(reorder.in_network_ranges.len());
    let (producer_result_tx, producer_result_rx) =
        unbounded::<(usize, io::Result<IndexedRangeProducerOutput>)>();
    let mut object_ordinal_base = 0u64;
    for (range_id, range) in reorder.in_network_ranges.iter().copied().enumerate() {
        let mut range_rapidgzip_config = input.runtime.rapidgzip_config.clone();
        range_rapidgzip_config.decoder_threads =
            input.reorder_meta.indexed_range_decoder_threads[range_id];
        let producer_config = IndexedRangeProducerConfig {
            path: input.path.to_path_buf(),
            rapidgzip_config: range_rapidgzip_config,
            index_path: reorder.index.path.clone(),
            range_id,
            range,
            object_ordinal_base,
            tx: input.tx.clone(),
            cancelled: Arc::clone(&input.indexed_cancelled),
            queue_bytes: Arc::clone(&input.raw_chunk_stats.queue_bytes),
            recycle_rx: input
                .raw_chunk_stats
                .recycle_rx
                .as_ref()
                .expect("raw chunk recycling is enabled")
                .clone(),
            progress: Arc::clone(&input.indexed_producer_progress),
            enqueue_options: InNetworkEnqueueOptions {
                chunk_size: input.runtime.negotiated_rate_chunk_size,
                raw_chunk_byte_limit: input.runtime.raw_chunk_byte_limit,
                parse_in_workers: input.runtime.parse_in_workers,
                object_ordinal: 0,
            },
        };
        object_ordinal_base = object_ordinal_base.saturating_add(range.object_count);
        let producer_cancelled = Arc::clone(&input.indexed_cancelled);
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
                input.indexed_cancelled.store(true, Ordering::Release);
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
            &input.event_rx,
            input.writer,
            &mut input.copy_file_event_gate,
        )?;
        let completed_objects = input
            .indexed_producer_progress
            .completed_objects
            .load(Ordering::Acquire)
            .min(input.reorder_meta.indexed_range_coverage_objects);
        if received_results < expected_results
            && completed_objects < input.reorder_meta.indexed_range_coverage_objects
            && (completed_objects != last_reported_objects
                || last_progress_emitted_at.elapsed() >= Duration::from_secs(1))
        {
            emit_indexed_range_progress(
                input.path,
                input.reorder_meta.indexed_range_coverage_objects,
                &input.indexed_producer_progress,
                in_network_started_at,
                false,
            );
            last_reported_objects = completed_objects;
            last_progress_emitted_at = Instant::now();
        }
    }
    for (range_id, handle) in producer_handles {
        if let Err(payload) = handle.join() {
            input.indexed_cancelled.store(true, Ordering::Release);
            producer_failures.push((
                range_id,
                io::Error::other(format!(
                    "indexed range producer join panicked: {}",
                    panic_payload_message(payload.as_ref())
                )),
            ));
        }
    }
    drain_copy_file_events(
        &input.event_rx,
        input.writer,
        &mut input.copy_file_event_gate,
    )?;
    producer_failures
        .sort_by_key(|(range_id, error)| (error.kind() == io::ErrorKind::Interrupted, *range_id));
    let producer_error = producer_failures
        .into_iter()
        .next()
        .map(|(range_id, error)| {
            if range_id == usize::MAX {
                error
            } else {
                io::Error::new(
                    error.kind(),
                    format!("indexed range producer {range_id} failed: {error}"),
                )
            }
        });
    indexed_range_metrics.sort_unstable_by_key(|metrics| metrics.range_id);
    for metrics in indexed_range_metrics.iter() {
        input.raw_chunk_stats.merge_from(&metrics.raw_chunk_stats);
        *producer_blocked_micros = producer_blocked_micros.saturating_add(metrics.blocked_micros);
        *input
            .object_counts
            .entry("in_network".to_string())
            .or_insert(0) += metrics.range.object_count;
        if let Some(semantic_progress) = input.semantic_progress.as_ref() {
            semantic_progress.record_in_network_objects_completed(metrics.range.object_count);
        }
        *input
            .object_counts
            .entry("negotiated_rates".to_string())
            .or_insert(0) += metrics.rate_count;
    }
    Ok(producer_error)
}

fn enqueue_direct_in_network_stream<W: Write>(
    input: &mut ParallelInNetworkInput<'_, W>,
    plain_reorder: Option<&CompactPlainReorder>,
    prefix: Vec<u8>,
    reader: Box<dyn Read>,
    producer_blocked_micros: &mut u128,
) -> Option<io::Error> {
    let producer_result = (|| -> io::Result<()> {
        let rate_reader: Box<dyn Read> = if let Some(reorder) = plain_reorder {
            let mut provider_range_reader = PrefixReader::new(prefix, reader);
            drain_reader_to_eof(&mut provider_range_reader)?;
            let range_reader = open_plain_range_json_reader(
                input.path,
                reorder.in_network.offset,
                reorder.in_network.length,
                Arc::clone(&input.compressed_bytes_read),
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
        if input.runtime.parse_in_workers {
            let mut byte_reader = BufferedJsonByteReader::new(rate_reader);
            byte_reader.expect_byte(b'{')?;
            let mut name_bytes = Vec::with_capacity(16);
            let mut decoded_name = String::new();
            let name = byte_reader.read_string_name(&mut name_bytes, &mut decoded_name)?;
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
                    tx: &input.tx,
                    event_rx: &input.event_rx,
                    writer: input.writer,
                    copy_file_event_gate: &mut input.copy_file_event_gate,
                    cancelled: Some(&input.indexed_cancelled),
                    producer_blocked_micros,
                    raw_chunk_stats: &mut input.raw_chunk_stats,
                };
                let rate_count = enqueue_in_network_raw_byte_scan(
                    &mut byte_reader,
                    &mut enqueue_io,
                    InNetworkEnqueueOptions {
                        chunk_size: input.runtime.negotiated_rate_chunk_size,
                        raw_chunk_byte_limit: input.runtime.raw_chunk_byte_limit,
                        parse_in_workers: input.runtime.parse_in_workers,
                        object_ordinal: *input.object_counts.get("in_network").unwrap_or(&0),
                    },
                )?;
                drain_copy_file_events(
                    &input.event_rx,
                    input.writer,
                    &mut input.copy_file_event_gate,
                )?;
                *input
                    .object_counts
                    .entry("in_network".to_string())
                    .or_insert(0) += 1;
                if let Some(semantic_progress) = input.semantic_progress.as_ref() {
                    semantic_progress.record_in_network_object_completed();
                }
                *input
                    .object_counts
                    .entry("negotiated_rates".to_string())
                    .or_insert(0) += rate_count;
                input.progress_tracker.maybe_emit(
                    input.path,
                    input.runtime.total_bytes,
                    &input.compressed_bytes_read,
                    &input.object_counts,
                    input.runtime.started_at,
                );
            }
            validate_compact_rate_object_suffix(byte_reader.into_unread_reader())?;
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
                    tx: &input.tx,
                    event_rx: &input.event_rx,
                    writer: input.writer,
                    copy_file_event_gate: &mut input.copy_file_event_gate,
                    cancelled: Some(&input.indexed_cancelled),
                    producer_blocked_micros,
                    raw_chunk_stats: &mut input.raw_chunk_stats,
                };
                let rate_count = enqueue_in_network_struson(
                    &mut json_reader,
                    &mut enqueue_io,
                    InNetworkEnqueueOptions {
                        chunk_size: input.runtime.negotiated_rate_chunk_size,
                        raw_chunk_byte_limit: input.runtime.raw_chunk_byte_limit,
                        parse_in_workers: input.runtime.parse_in_workers,
                        object_ordinal: *input.object_counts.get("in_network").unwrap_or(&0),
                    },
                )?;
                drain_copy_file_events(
                    &input.event_rx,
                    input.writer,
                    &mut input.copy_file_event_gate,
                )?;
                *input
                    .object_counts
                    .entry("in_network".to_string())
                    .or_insert(0) += 1;
                if let Some(semantic_progress) = input.semantic_progress.as_ref() {
                    semantic_progress.record_in_network_object_completed();
                }
                *input
                    .object_counts
                    .entry("negotiated_rates".to_string())
                    .or_insert(0) += rate_count;
                input.progress_tracker.maybe_emit(
                    input.path,
                    input.runtime.total_bytes,
                    &input.compressed_bytes_read,
                    &input.object_counts,
                    input.runtime.started_at,
                );
            }
            json_reader.end_array().map_err(to_io_error)?;
            finish_compact_rate_object(json_reader, true, true)?;
        }
        Ok(())
    })();
    capture_producer_error(&input.indexed_cancelled, producer_result)
}

pub(super) fn run_parallel_in_network_stage<W: Write>(
    mut input: ParallelInNetworkInput<'_, W>,
    stream: InNetworkByteStream<'_>,
) -> io::Result<()> {
    let InNetworkByteStream {
        unread_in_network,
        reader,
        provider_tx,
        rx,
    } = stream;
    if !input.raw_refs.is_empty() {
        input
            .provider_ref_raw_chunk_stats
            .record_capture_batch(input.provider_capture_started_at.take());
        input
            .provider_ref_raw_chunk_stats
            .record(input.raw_refs.len(), input.raw_refs.byte_len());
        let batch = input.provider_ref_raw_chunk_stats.take_filled_chunk(
            &mut input.raw_refs,
            input.runtime.provider_ref_chunk_items,
            input.runtime.provider_ref_raw_chunk_byte_limit,
        );
        send_provider_ref_batch(
            &provider_tx,
            &input.event_rx,
            input.writer,
            &mut input.provider_ref_producer_blocked_micros,
            &mut input.provider_ref_raw_chunk_stats,
            &mut input.copy_file_event_gate,
            batch,
        )?;
    }
    drop(provider_tx);
    let provider_capture_seconds = input.provider_refs_started_at.elapsed().as_secs_f64();
    let provider_capture_compressed_bytes = input
        .compressed_bytes_read
        .load(Ordering::Relaxed)
        .saturating_sub(input.provider_refs_compressed_started_at);
    let mut joined_provider_refs =
        join_provider_ref_workers(input.writer, std::mem::take(&mut input.provider_handles))?;
    input.context.source_witness.seal_provider_sources()?;
    let provider_definition_output_started_at = Instant::now();
    let provider_definition_outputs = emit_provider_definition_outputs(
        &joined_provider_refs.provider_map,
        input.runtime.provider_ref_worker_count,
        &input.provider_ref_paths,
        input.runtime.compact_copy_rotate_bytes,
        ProviderRefBatchContext {
            dedupe: &input.dedupe,
            source_witness: &input.context.source_witness,
            manifest_sidecars: input.manifest_sidecars.as_ref(),
            allow_empty_npi_tin_only: input.runtime.factor_mode,
            defer_definition_outputs: false,
        },
    )?;
    let provider_definition_output_seconds = provider_definition_output_started_at
        .elapsed()
        .as_secs_f64();
    let provider_worker_join_seconds = joined_provider_refs.worker_join_seconds;
    let provider_map_merge_seconds = joined_provider_refs.map_merge_seconds;
    let provider_refs_seconds = provider_capture_seconds
        + provider_worker_join_seconds
        + provider_map_merge_seconds
        + provider_definition_output_seconds;
    let mut provider_worker_metrics = joined_provider_refs.worker_metrics;
    for output in provider_definition_outputs {
        if let Some(metrics) = provider_worker_metrics
            .iter_mut()
            .find(|metrics| metrics.worker_id == output.worker_id)
        {
            metrics.elapsed_micros = metrics.elapsed_micros.saturating_add(output.elapsed_micros);
        }
        joined_provider_refs.events.extend(output.events);
    }
    drain_copy_file_events(
        &input.event_rx,
        input.writer,
        &mut input.copy_file_event_gate,
    )?;
    for event in joined_provider_refs.events {
        input.copy_file_event_gate.publish(input.writer, event)?;
    }
    input.writer.flush()?;

    let provider_group_conflicts = joined_provider_refs.provider_group_conflicts;
    let conflicting_provider_refs = Arc::new(provider_group_conflicts.keys());
    let mut provider_map = joined_provider_refs.provider_map;
    record_and_clear_provider_identifier_quarantine(&mut provider_map, &input.dedupe)?;
    let provider_map = Arc::new(provider_map);
    let handles = spawn_compact_workers(&input, &rx, &provider_map, &conflicting_provider_refs);
    drop(rx);

    let mut prefix = Vec::with_capacity(unread_in_network.len() + 1);
    prefix.push(b'[');
    prefix.extend_from_slice(unread_in_network);
    let in_network_started_at = Instant::now();
    let in_network_compressed_started_at = input.compressed_bytes_read.load(Ordering::Relaxed);
    let mut producer_blocked_micros = 0u128;
    let mut indexed_range_metrics = Vec::new();
    let indexed_reorder = input.indexed_reorder.take();
    let plain_reorder = input.plain_reorder.take();
    let producer_error = if let Some(reorder) = indexed_reorder.as_ref() {
        enqueue_indexed_in_network_ranges(
            &mut input,
            reorder,
            prefix,
            reader,
            in_network_started_at,
            &mut producer_blocked_micros,
            &mut indexed_range_metrics,
        )?
    } else {
        enqueue_direct_in_network_stream(
            &mut input,
            plain_reorder.as_ref(),
            prefix,
            reader,
            &mut producer_blocked_micros,
        )
    };
    let in_network_enqueue_seconds = in_network_started_at.elapsed().as_secs_f64();
    let in_network_compressed_bytes = if input.reorder_meta.indexed_reorder_used {
        indexed_range_metrics
            .iter()
            .map(|metrics| metrics.compressed_bytes)
            .max()
            .unwrap_or(0)
    } else {
        input
            .compressed_bytes_read
            .load(Ordering::Relaxed)
            .saturating_sub(in_network_compressed_started_at)
    };
    if let Some(diagnostic) = producer_error
        .as_ref()
        .and_then(primary_producer_failure_diagnostic)
    {
        eprintln!("{diagnostic}");
    }
    drop(input.tx);
    drop(input.event_tx);

    finalize_parallel_in_network_stage(ParallelFinalizeInput {
        path: input.path,
        context: input.context,
        copy_paths: input.copy_paths,
        runtime: input.runtime,
        reorder_meta: input.reorder_meta,
        compressed_bytes_read: input.compressed_bytes_read,
        object_counts: input.object_counts,
        dedupe: input.dedupe,
        provider_map,
        provider_group_conflicts,
        provider_graph_v4_factor_cache: input.provider_graph_v4_factor_cache,
        semantic_progress: input.semantic_progress,
        semantic_progress_reporter: input.semantic_progress_reporter,
        manifest_sidecars: input.manifest_sidecars,
        event_rx: input.event_rx,
        copy_file_event_gate: input.copy_file_event_gate,
        indexed_producer_progress: input.indexed_producer_progress,
        writer: input.writer,
        handles,
        producer_error,
        raw_chunk_stats: input.raw_chunk_stats,
        provider_ref_raw_chunk_stats: input.provider_ref_raw_chunk_stats,
        producer_blocked_micros,
        provider_ref_producer_blocked_micros: input.provider_ref_producer_blocked_micros,
        provider_refs_seconds,
        provider_capture_seconds,
        provider_worker_join_seconds,
        provider_map_merge_seconds,
        provider_definition_output_seconds,
        provider_capture_compressed_bytes,
        in_network_started_at,
        in_network_enqueue_seconds,
        in_network_compressed_bytes,
        provider_worker_metrics,
        indexed_range_metrics,
    })
}
