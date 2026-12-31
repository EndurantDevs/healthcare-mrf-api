use super::clear_vec_retain_bounded_capacity;
use super::drain_copy_file_events;
use super::process_compact_rate_lites_worker;
use super::process_compact_rate_lites_worker_with_source;
use super::send_worker_job;
use super::take_vec_replacing_with_capacity;
use super::validate_unreferenced_provider_group_conflicts;
use super::CompactContext;
use super::CompactWorkerMetrics;
use super::CompactWorkerOutput;
use super::CopyFileEvent;
use super::CopyFileEventGate;
use super::QueueByteMetrics;
use super::RawChunkStats;
use super::RawRateChunk;
use super::SharedCompactState;
use super::SourceRateWitnessInput;
use super::WorkerDedupeCache;
use super::WorkerJob;
use crate::compact_model::take_sidecar_lock_wait_micros;
use crate::compact_model::to_io_error;
use crate::compact_model::ManifestGlobalIdCache;
use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderRefKey;
use crate::compact_model::RateLite;
use crate::compact_model::MAX_RETAINED_CAPTURE_BYTES;
use crate::copy_paths::CopyPathConfig;
use crate::copy_sinks::CompactCopySink;
use crate::copy_sinks::DictionaryCopySinks;
use crate::copy_sinks::ServingRunMetrics;
use crate::copy_sinks::V3ServingRunSink;
use crate::json_stream::BufferedJsonByteReader;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::rate_wire::parse_json_value_from_raw_bytes;
use crate::rate_wire::read_rate_lite_bytes_profiled_with_exclusion;
use crate::rate_wire::read_rate_lite_struson;
use crate::rate_wire::reject_late_procedure_field;
use crate::rate_wire::transfer_next_value_to_bytes_append;
use crate::rate_wire::validate_procedure_for_rate_dispatch;
use crate::v4_factor_cache::ProviderSetScopeCache;
use crate::v4_factor_cache::V4ProviderSetFactorSharedCache;
use crate::SourceWitnessCoordinate;
use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;
use ptg2_scanner::config::READ_BUF_SIZE;
use ptg2_scanner::dedupe::SharedDedupe;
use serde_json::Map;
use serde_json::Value;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::io::Read;
use std::io::Write;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;
use struson::reader::JsonReader;
use struson::reader::JsonStreamReader;

#[derive(Clone, Copy)]
pub(crate) struct InNetworkEnqueueOptions {
    pub(crate) chunk_size: usize,
    pub(crate) raw_chunk_byte_limit: usize,
    pub(crate) parse_in_workers: bool,
    pub(crate) object_ordinal: u64,
}

pub(crate) struct InNetworkEnqueueIo<'a, W: Write> {
    pub(crate) tx: &'a Sender<WorkerJob>,
    pub(crate) event_rx: &'a Receiver<CopyFileEvent>,
    pub(crate) writer: &'a mut W,
    pub(crate) copy_file_event_gate: &'a mut CopyFileEventGate,
    pub(crate) cancelled: Option<&'a AtomicBool>,
    pub(crate) producer_blocked_micros: &'a mut u128,
    pub(crate) raw_chunk_stats: &'a mut RawChunkStats,
}

pub(crate) fn enqueue_in_network_raw_byte_scan<R: Read, W: Write>(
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

pub(crate) fn enqueue_in_network_struson<R: Read, W: Write>(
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

pub(crate) struct CompactWorkerConfig {
    pub(crate) event_tx: Sender<CopyFileEvent>,
    pub(crate) provider_map: Arc<HashMap<ProviderRefKey, ProviderEntry>>,
    pub(crate) provider_group_conflicts: Arc<HashSet<ProviderRefKey>>,
    pub(crate) dedupe: Arc<SharedDedupe>,
    pub(crate) manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    pub(crate) queue_bytes: Arc<QueueByteMetrics>,
    pub(crate) recycle_tx: Option<Sender<RawRateChunk>>,
    pub(crate) copy_paths: CopyPathConfig,
    pub(crate) rotate_bytes: u64,
    pub(crate) context: CompactContext,
    pub(crate) provider_graph_v4_factor_cache: Arc<V4ProviderSetFactorSharedCache>,
    pub(crate) provider_graph_v4_factor_mode: bool,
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

pub(crate) fn compact_worker_loop(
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
