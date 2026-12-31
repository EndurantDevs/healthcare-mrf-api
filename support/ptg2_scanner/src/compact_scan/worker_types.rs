use super::CopyFileEvent;
use crate::compact_model::ProviderDefinitions;
use crate::compact_model::RateLite;
use crate::rate_wire::InvalidPriceExclusionObservation;
use crate::SourceWitnessCoordinate;
use crossbeam_channel::bounded;
use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;
use ptg2_scanner::progress::compressed_mib_per_second;
use ptg2_scanner::progress::seconds_from_micros;
use serde_json::json;
use serde_json::Map;
use serde_json::Value;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

pub(crate) enum WorkerJob {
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
pub(crate) struct RawRateSpan {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) coordinate: SourceWitnessCoordinate,
}

#[derive(Clone, Copy)]
pub(crate) struct SourceRateWitnessInput<'a> {
    pub(crate) coordinate: SourceWitnessCoordinate,
    pub(crate) raw_rate: &'a [u8],
}

pub(crate) struct RawRateChunk {
    pub(crate) bytes: Vec<u8>,
    pub(crate) spans: Vec<RawRateSpan>,
}

impl RawRateChunk {
    pub(crate) fn with_capacity(rate_capacity: usize, byte_capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(byte_capacity),
            spans: Vec::with_capacity(rate_capacity),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.spans.len()
    }

    pub(crate) fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    #[cfg(test)]
    pub(crate) fn push_current_value_span(&mut self, start: usize) {
        let item_ordinal = self.spans.len() as u64;
        self.push_current_value_span_at(start, SourceWitnessCoordinate::new(0, item_ordinal));
    }

    pub(crate) fn push_current_value_span_at(
        &mut self,
        start: usize,
        coordinate: SourceWitnessCoordinate,
    ) {
        self.spans.push(RawRateSpan {
            start,
            end: self.bytes.len(),
            coordinate,
        });
    }

    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.spans
            .iter()
            .map(|span| &self.bytes[span.start..span.end])
    }

    pub(crate) fn iter_with_coordinates(
        &self,
    ) -> impl Iterator<Item = (SourceWitnessCoordinate, &[u8])> {
        self.spans
            .iter()
            .map(|span| (span.coordinate, &self.bytes[span.start..span.end]))
    }

    pub(crate) fn clear_for_recycle(&mut self) {
        self.bytes.clear();
        self.spans.clear();
    }
}

#[derive(Default)]
pub(crate) struct QueueByteMetrics {
    pub(crate) queued_bytes: AtomicU64,
    pub(crate) peak_queued_bytes: AtomicU64,
}

impl QueueByteMetrics {
    pub(crate) fn begin_send(&self, byte_count: usize) {
        let byte_count = byte_count as u64;
        let queued = self
            .queued_bytes
            .fetch_add(byte_count, Ordering::Relaxed)
            .saturating_add(byte_count);
        self.peak_queued_bytes.fetch_max(queued, Ordering::Relaxed);
    }

    pub(crate) fn finish_receive(&self, byte_count: usize) {
        let byte_count = byte_count as u64;
        let _ = self
            .queued_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                Some(queued.saturating_sub(byte_count))
            });
    }

    pub(crate) fn peak_bytes(&self) -> u64 {
        self.peak_queued_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn current_bytes(&self) -> u64 {
        self.queued_bytes.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
pub(crate) struct RawChunkStats {
    pub(crate) chunk_count: u64,
    pub(crate) total_bytes: u64,
    pub(crate) max_bytes: usize,
    pub(crate) max_rates: usize,
    pub(crate) queue_high_water: usize,
    pub(crate) queue_blocked_sends: u64,
    pub(crate) capture_micros: u128,
    pub(crate) framing_micros: u128,
    pub(crate) buffer_allocations: u64,
    pub(crate) buffer_reuses: u64,
    pub(crate) queue_bytes: Arc<QueueByteMetrics>,
    pub(crate) recycle_rx: Option<Receiver<RawRateChunk>>,
}

impl RawChunkStats {
    pub(crate) fn merge_from(&mut self, other: &Self) {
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

    pub(crate) fn record(&mut self, rate_count: usize, byte_count: usize) {
        self.chunk_count = self.chunk_count.saturating_add(1);
        self.total_bytes = self.total_bytes.saturating_add(byte_count as u64);
        self.max_bytes = self.max_bytes.max(byte_count);
        self.max_rates = self.max_rates.max(rate_count);
    }

    pub(crate) fn enable_recycling(&mut self, capacity: usize) -> Sender<RawRateChunk> {
        let (recycle_tx, recycle_rx) = bounded(capacity.max(1));
        self.recycle_rx = Some(recycle_rx);
        recycle_tx
    }

    pub(crate) fn allocate_chunk(
        &mut self,
        rate_capacity: usize,
        byte_capacity: usize,
    ) -> RawRateChunk {
        self.buffer_allocations = self.buffer_allocations.saturating_add(1);
        RawRateChunk::with_capacity(rate_capacity, byte_capacity)
    }

    pub(crate) fn acquire_chunk(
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

    pub(crate) fn take_filled_chunk(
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

    pub(crate) fn record_queue_depth(&mut self, depth: usize) {
        self.queue_high_water = self.queue_high_water.max(depth);
    }

    pub(crate) fn record_queue_blocked(&mut self) {
        self.queue_blocked_sends = self.queue_blocked_sends.saturating_add(1);
    }

    pub(crate) fn record_capture_batch(&mut self, started_at: Option<Instant>) {
        if let Some(started_at) = started_at {
            self.capture_micros = self
                .capture_micros
                .saturating_add(started_at.elapsed().as_micros());
        }
    }
}

pub(crate) fn take_vec_replacing_with_capacity<T>(values: &mut Vec<T>, capacity: usize) -> Vec<T> {
    let mut replacement = Vec::with_capacity(capacity);
    std::mem::swap(values, &mut replacement);
    replacement
}

pub(crate) fn clear_vec_retain_bounded_capacity<T>(
    values: &mut Vec<T>,
    max_retain_capacity: usize,
) {
    if values.capacity() > max_retain_capacity {
        *values = Vec::with_capacity(max_retain_capacity);
    } else {
        values.clear();
    }
}

#[derive(Default)]
pub(crate) struct ProviderRefWorkerMetrics {
    pub(crate) worker_id: usize,
    pub(crate) jobs: u64,
    pub(crate) provider_refs: u64,
    pub(crate) raw_bytes: u64,
    pub(crate) parse_micros: u128,
    pub(crate) transform_micros: u128,
    pub(crate) write_micros: u128,
    pub(crate) elapsed_micros: u128,
}

impl ProviderRefWorkerMetrics {
    pub(crate) fn payload(&self) -> Value {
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
pub(crate) struct CompactWorkerMetrics {
    pub(crate) worker_id: usize,
    pub(crate) jobs: u64,
    pub(crate) rates_seen: u64,
    pub(crate) rates_parsed: u64,
    pub(crate) typed_rate_parses: u64,
    pub(crate) streaming_rate_parse_fallbacks: u64,
    pub(crate) raw_bytes: u64,
    pub(crate) parse_micros: u128,
    pub(crate) transform_micros: u128,
    pub(crate) write_micros: u128,
    pub(crate) sidecar_lock_wait_micros: u128,
    pub(crate) elapsed_micros: u128,
    pub(crate) serving_run_files: u64,
    pub(crate) serving_run_rows: u64,
    pub(crate) serving_run_bytes: u64,
    pub(crate) serving_code_dictionary_files: u64,
    pub(crate) serving_code_dictionary_rows: u64,
    pub(crate) serving_code_dictionary_bytes: u64,
    pub(crate) local_price_set_dedupe_hits: u64,
    pub(crate) local_price_atom_dedupe_hits: u64,
    pub(crate) local_provider_set_dedupe_hits: u64,
    pub(crate) local_price_set_dedupe_resets: u64,
    pub(crate) local_price_atom_dedupe_resets: u64,
    pub(crate) local_provider_set_dedupe_resets: u64,
    pub(crate) provider_graph_v4_factor_mode: bool,
    pub(crate) provider_graph_v4_reference_only_rates: u64,
    pub(crate) provider_graph_v4_inline_only_rates: u64,
    pub(crate) provider_graph_v4_mixed_rates: u64,
    pub(crate) provider_graph_v4_factor_cache_hits: u64,
    pub(crate) provider_graph_v4_factor_cache_misses: u64,
    pub(crate) provider_graph_v4_factor_cache_resets: u64,
    pub(crate) provider_graph_v4_npi_union_attempts: u64,
    pub(crate) provider_graph_v4_flat_group_union_attempts: u64,
}

impl CompactWorkerMetrics {
    pub(crate) fn payload(&self) -> Value {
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

pub(crate) struct ProviderRefWorkerOutput {
    pub(crate) provider_definitions: ProviderDefinitions,
    pub(crate) events: Vec<CopyFileEvent>,
    pub(crate) metrics: ProviderRefWorkerMetrics,
}

pub(crate) struct CompactWorkerOutput {
    pub(crate) events: Vec<CopyFileEvent>,
    pub(crate) metrics: CompactWorkerMetrics,
    pub(crate) invalid_price_exclusions: Vec<InvalidPriceExclusionObservation>,
    pub(crate) invalid_price_emptied_rates: u64,
}

pub(crate) type ProviderRefWorkerSender = Sender<RawRateChunk>;
type ProviderRefWorkerHandle = thread::JoinHandle<io::Result<ProviderRefWorkerOutput>>;
pub(crate) type ProviderRefWorkerHandles = Vec<(usize, ProviderRefWorkerHandle)>;

impl WorkerJob {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            WorkerJob::Rates { .. } => "rates",
            WorkerJob::RawRates { .. } => "raw rates",
        }
    }

    pub(crate) fn raw_byte_len(&self) -> usize {
        match self {
            WorkerJob::Rates { .. } => 0,
            WorkerJob::RawRates { raw_rates, .. } => raw_rates.byte_len(),
        }
    }
}
