use super::emit_worker_failure;
use super::log_worker_failure;
use super::panic_payload_message;
use super::source_provider_witness_expected;
use super::CopyFileEvent;
use super::ProviderRefWorkerHandles;
use super::ProviderRefWorkerMetrics;
use super::ProviderRefWorkerOutput;
use super::ProviderRefWorkerSender;
use super::QueueByteMetrics;
use super::RawRateChunk;
use crate::compact_model::combine_provider_entries;
use crate::compact_model::lock_manifest_sidecars;
use crate::compact_model::provider_ref_definition_audited;
use crate::compact_model::ProviderDefinitions;
use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderGroupDefinitionConflicts;
use crate::compact_model::ProviderRefKey;
use crate::copy_paths::CopyPathConfig;
use crate::copy_sinks::DictionaryCopySinks;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::rate_wire::parse_json_value_from_raw_bytes;
use crate::SourceWitnessCollector;
use crossbeam_channel::bounded;
use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;
use ptg2_scanner::dedupe::SharedDedupe;
use rayon::prelude::*;
use serde_json::Value;
use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Instant;

#[derive(Clone, Copy)]
pub(crate) struct ProviderRefBatchContext<'a> {
    pub(crate) dedupe: &'a SharedDedupe,
    pub(crate) source_witness: &'a SourceWitnessCollector,
    pub(crate) manifest_sidecars: Option<&'a Arc<Mutex<ManifestSidecarCollector>>>,
    pub(crate) allow_empty_npi_tin_only: bool,
    pub(crate) defer_definition_outputs: bool,
}

fn write_provider_definition_outputs(
    value: &Value,
    entry: &ProviderEntry,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    context: &ProviderRefBatchContext<'_>,
) -> io::Result<()> {
    if let Some(sidecars) = context.manifest_sidecars {
        lock_manifest_sidecars(sidecars)?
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
pub(crate) fn process_provider_ref_raw_batch(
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
pub(crate) struct ProviderRefWorkerConfig {
    pub(crate) dedupe: Arc<SharedDedupe>,
    pub(crate) source_witness: Arc<SourceWitnessCollector>,
    pub(crate) manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    pub(crate) copy_paths: CopyPathConfig,
    pub(crate) rotate_bytes: u64,
    pub(crate) queue_bytes: Arc<QueueByteMetrics>,
    pub(crate) recycle_tx: Option<Sender<RawRateChunk>>,
    pub(crate) allow_empty_npi_tin_only: bool,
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

pub(crate) struct JoinedProviderRefs {
    pub(crate) provider_map: HashMap<ProviderRefKey, ProviderEntry>,
    pub(crate) provider_group_conflicts: ProviderGroupDefinitionConflicts,
    pub(crate) events: Vec<CopyFileEvent>,
    pub(crate) worker_metrics: Vec<ProviderRefWorkerMetrics>,
    pub(crate) worker_join_seconds: f64,
    pub(crate) map_merge_seconds: f64,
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

pub(crate) fn merge_provider_definitions_pairwise(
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
pub(crate) fn merge_provider_maps_pairwise(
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

pub(crate) fn join_provider_ref_workers<W: Write>(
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

pub(crate) struct ProviderDefinitionOutput {
    pub(crate) worker_id: usize,
    pub(crate) events: Vec<CopyFileEvent>,
    pub(crate) elapsed_micros: u128,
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

pub(crate) fn emit_provider_definition_outputs(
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
                    lock_manifest_sidecars(sidecars)?.record_provider_component(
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

pub(crate) fn spawn_provider_ref_workers(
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
