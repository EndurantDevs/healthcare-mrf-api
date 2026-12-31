use super::enqueue_in_network_raw_byte_scan;
use super::enqueue_in_network_struson;
use super::CompactPreflightMetrics;
use super::CopyFileEvent;
use super::CopyFileEventGate;
use super::InNetworkEnqueueIo;
use super::InNetworkEnqueueOptions;
use super::QueueByteMetrics;
use super::RawChunkStats;
use super::RawRateChunk;
use super::WorkerJob;
use crate::compact_model::to_io_error;
use crate::json_stream::next_array_value;
use crate::json_stream::BufferedJsonByteReader;
use crate::validate_provider_source_record_size;
use crossbeam_channel::unbounded;
use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;
use ptg2_scanner::input::strict_utf8_reader_preserving_bom;
use ptg2_scanner::input::with_buffered_json_reader_drained;
use ptg2_scanner::input::RapidgzipConfig;
use ptg2_scanner::progress::seconds_from_micros;
use ptg2_scanner::progress::ScannerSemanticProgress;
use ptg2_scanner::progress::ScannerSemanticProgressReporter;
use serde_json::json;
use serde_json::Value;
use std::io;
use std::io::Cursor;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use struson::reader::JsonReader;

#[derive(Clone, Copy)]
pub(crate) enum CompactTopLevelArrayKey {
    ProviderReferences,
    InNetwork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TopLevelArrayRange {
    pub(crate) offset: u64,
    pub(crate) length: u64,
}

pub(crate) struct TemporaryRapidgzipIndex {
    pub(crate) _directory: tempfile::TempDir,
    pub(crate) path: PathBuf,
}

impl TemporaryRapidgzipIndex {
    pub(crate) fn new() -> io::Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("ptg2-rapidgzip-index-")
            .tempdir()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
        }
        let path = directory.path().join("input.index");
        Ok(Self {
            _directory: directory,
            path,
        })
    }

    pub(crate) fn byte_len(&self) -> u64 {
        self.path
            .metadata()
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    }

    pub(crate) fn harden_file_permissions(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o600))?;
        }
        Ok(())
    }
}

pub(crate) struct CompactIndexedReorder {
    pub(crate) index: TemporaryRapidgzipIndex,
    pub(crate) provider_references: TopLevelArrayRange,
    pub(crate) in_network_ranges: Vec<IndexedInNetworkRange>,
    pub(crate) indexed_range_producers_requested: usize,
    pub(crate) in_network_object_count: u64,
    pub(crate) decoder_threads: usize,
}

pub(crate) struct CompactPlainReorder {
    pub(crate) provider_references: TopLevelArrayRange,
    pub(crate) in_network: TopLevelArrayRange,
    pub(crate) in_network_object_count: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct IndexedInNetworkRange {
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) object_count: u64,
}

impl IndexedInNetworkRange {
    pub(crate) fn end(self) -> u64 {
        self.offset.saturating_add(self.length)
    }

    pub(crate) fn payload(self, range_id: usize, decoder_threads: usize) -> Value {
        json!({
            "range_id": range_id,
            "offset": self.offset,
            "length": self.length,
            "object_count": self.object_count,
            "decoder_threads": decoder_threads,
        })
    }
}

pub(crate) struct CompactByteScanOptions {
    pub(crate) preflight_metrics: CompactPreflightMetrics,
    pub(crate) rapidgzip_config: RapidgzipConfig,
    pub(crate) indexed_reorder: Option<CompactIndexedReorder>,
    pub(crate) plain_reorder: Option<CompactPlainReorder>,
}

pub(crate) enum IndexedReaderStage {
    Prefix,
    Range,
    Suffix,
    Complete,
}

pub(crate) struct WrappedIndexedRangeReader {
    pub(crate) prefix: Cursor<Vec<u8>>,
    pub(crate) range: Box<dyn Read>,
    pub(crate) suffix: Cursor<Vec<u8>>,
    pub(crate) bytes_remaining: u64,
    pub(crate) stage: IndexedReaderStage,
}

impl WrappedIndexedRangeReader {
    pub(crate) fn new(range: Box<dyn Read>, length: u64, prefix: &[u8], suffix: &[u8]) -> Self {
        Self {
            prefix: Cursor::new(prefix.to_vec()),
            range,
            suffix: Cursor::new(suffix.to_vec()),
            bytes_remaining: length,
            stage: IndexedReaderStage::Prefix,
        }
    }

    pub(crate) fn finish_range(&mut self) -> io::Result<()> {
        let mut trailing_byte = [0u8; 1];
        match self.range.read(&mut trailing_byte)? {
            0 => Ok(()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rapidgzip indexed range emitted extra bytes",
            )),
        }
    }
}

impl Read for WrappedIndexedRangeReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            match self.stage {
                IndexedReaderStage::Prefix => {
                    let read = self.prefix.read(buffer)?;
                    if read > 0 {
                        return Ok(read);
                    }
                    self.stage = IndexedReaderStage::Range;
                }
                IndexedReaderStage::Range => {
                    if self.bytes_remaining == 0 {
                        self.finish_range()?;
                        self.stage = IndexedReaderStage::Suffix;
                        continue;
                    }
                    let read_limit = buffer
                        .len()
                        .min(self.bytes_remaining.try_into().unwrap_or(usize::MAX));
                    let read = self.range.read(&mut buffer[..read_limit])?;
                    if read == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "rapidgzip indexed range ended early",
                        ));
                    }
                    self.bytes_remaining = self.bytes_remaining.saturating_sub(read as u64);
                    return Ok(read);
                }
                IndexedReaderStage::Suffix => {
                    let read = self.suffix.read(buffer)?;
                    if read > 0 {
                        return Ok(read);
                    }
                    self.stage = IndexedReaderStage::Complete;
                }
                IndexedReaderStage::Complete => return Ok(0),
            }
        }
    }
}

pub(crate) struct IndexedRangeProducerOutput {
    pub(crate) range_id: usize,
    pub(crate) range: IndexedInNetworkRange,
    pub(crate) decoder_threads: usize,
    pub(crate) elapsed_seconds: f64,
    pub(crate) rate_count: u64,
    pub(crate) blocked_micros: u128,
    pub(crate) compressed_bytes: u64,
    pub(crate) raw_chunk_stats: RawChunkStats,
}

impl IndexedRangeProducerOutput {
    pub(crate) fn payload(&self) -> Value {
        json!({
            "range_id": self.range_id,
            "offset": self.range.offset,
            "length": self.range.length,
            "object_count": self.range.object_count,
            "decoder_threads": self.decoder_threads,
            "elapsed_seconds": self.elapsed_seconds,
            "rate_count": self.rate_count,
            "blocked_seconds": seconds_from_micros(self.blocked_micros),
            "raw_chunk_count": self.raw_chunk_stats.chunk_count,
            "raw_chunk_total_bytes": self.raw_chunk_stats.total_bytes,
            "raw_chunk_max_bytes": self.raw_chunk_stats.max_bytes,
            "raw_chunk_max_rates": self.raw_chunk_stats.max_rates,
            "queue_high_water": self.raw_chunk_stats.queue_high_water,
            "queue_blocked_sends": self.raw_chunk_stats.queue_blocked_sends,
            "compressed_bytes": self.compressed_bytes,
        })
    }
}

pub(crate) struct IndexedRangeProducerConfig {
    pub(crate) path: PathBuf,
    pub(crate) rapidgzip_config: RapidgzipConfig,
    pub(crate) index_path: PathBuf,
    pub(crate) range_id: usize,
    pub(crate) range: IndexedInNetworkRange,
    pub(crate) object_ordinal_base: u64,
    pub(crate) tx: Sender<WorkerJob>,
    pub(crate) cancelled: Arc<AtomicBool>,
    pub(crate) queue_bytes: Arc<QueueByteMetrics>,
    pub(crate) recycle_rx: Receiver<RawRateChunk>,
    pub(crate) progress: Arc<IndexedProducerProgress>,
    pub(crate) enqueue_options: InNetworkEnqueueOptions,
}

#[derive(Default)]
pub(crate) struct IndexedProducerProgress {
    pub(crate) completed_objects: AtomicU64,
    pub(crate) completed_rates: AtomicU64,
    pub(crate) completed_raw_bytes: AtomicU64,
}

impl IndexedProducerProgress {
    pub(crate) fn record_object(&self, rate_count: u64, raw_bytes: u64) {
        self.completed_rates
            .fetch_add(rate_count, Ordering::Relaxed);
        self.completed_raw_bytes
            .fetch_add(raw_bytes, Ordering::Relaxed);
        self.completed_objects.fetch_add(1, Ordering::Release);
    }
}

pub(crate) fn indexed_range_decoder_thread_allocation(
    total_decoder_threads: usize,
    range_count: usize,
) -> Vec<usize> {
    if range_count == 0 {
        return Vec::new();
    }
    debug_assert!(total_decoder_threads >= range_count);
    let base = total_decoder_threads / range_count;
    let remainder = total_decoder_threads % range_count;
    (0..range_count)
        .map(|range_id| base + usize::from(range_id < remainder))
        .collect()
}

pub(crate) fn emit_indexed_range_progress(
    path: &Path,
    expected_objects: u64,
    progress: &IndexedProducerProgress,
    started_at: Instant,
    done: bool,
) {
    let completed_objects = progress
        .completed_objects
        .load(Ordering::Acquire)
        .min(expected_objects);
    let completed_rates = progress.completed_rates.load(Ordering::Relaxed);
    let completed_raw_bytes = progress.completed_raw_bytes.load(Ordering::Relaxed);
    let elapsed_seconds = started_at.elapsed().as_secs_f64();
    let percent = if expected_objects > 0 {
        completed_objects as f64 * 100.0 / expected_objects as f64
    } else {
        0.0
    };
    let eta_seconds = if completed_objects > 0 && completed_objects < expected_objects {
        Some(
            elapsed_seconds * (expected_objects - completed_objects) as f64
                / completed_objects as f64,
        )
    } else {
        None
    };
    eprintln!(
        "PTG2_SCANNER_PROGRESS\tpath={}\tprogress_basis=indexed_objects\tindexed_objects_completed={}\tindexed_objects_total={}\tpercent={:.2}\tindexed_rates_completed={}\tindexed_raw_bytes_completed={}\telapsed_seconds={:.1}\teta_seconds={}\tdone={}",
        path.display(),
        completed_objects,
        expected_objects,
        percent,
        completed_rates,
        completed_raw_bytes,
        elapsed_seconds,
        eta_seconds
            .map(|value| format!("{value:.1}"))
            .unwrap_or_else(|| "unknown".to_string()),
        if done { "true" } else { "false" },
    );
}

pub(crate) fn emit_plain_reorder_progress(
    path: &Path,
    expected_objects: u64,
    completed_objects: u64,
    completed_rates: u64,
    started_at: Instant,
    done: bool,
) {
    let completed_objects = completed_objects.min(expected_objects);
    let elapsed_seconds = started_at.elapsed().as_secs_f64();
    let percent = if expected_objects > 0 {
        completed_objects as f64 * 100.0 / expected_objects as f64
    } else {
        0.0
    };
    let eta_seconds = if completed_objects > 0 && completed_objects < expected_objects {
        Some(
            elapsed_seconds * (expected_objects - completed_objects) as f64
                / completed_objects as f64,
        )
    } else {
        None
    };
    eprintln!(
        "PTG2_SCANNER_PROGRESS\tpath={}\tprogress_basis=plain_reordered_objects\tin_network_objects_completed={}\tin_network_objects_total={}\tpercent={:.2}\tnegotiated_rates_completed={}\telapsed_seconds={:.1}\teta_seconds={}\tdone={}",
        path.display(),
        completed_objects,
        expected_objects,
        percent,
        completed_rates,
        elapsed_seconds,
        eta_seconds
            .map(|value| format!("{value:.1}"))
            .unwrap_or_else(|| "unknown".to_string()),
        if done { "true" } else { "false" },
    );
}

pub(crate) fn produce_indexed_in_network_range(
    config: IndexedRangeProducerConfig,
) -> io::Result<IndexedRangeProducerOutput> {
    let started_at = Instant::now();
    let compressed_bytes_read = Arc::new(AtomicU64::new(0));
    let range_spec = format!("{}@{}", config.range.length, config.range.offset);
    let range_reader = config
        .rapidgzip_config
        .open_indexed_ranges_reader_cancellable(
            &config.path,
            Arc::clone(&compressed_bytes_read),
            &config.index_path,
            &range_spec,
            Arc::clone(&config.cancelled),
        )?;
    let range_reader = strict_utf8_reader_preserving_bom(range_reader);
    let wrapped_reader =
        WrappedIndexedRangeReader::new(range_reader, config.range.length, b"[", b"]");
    let (_event_tx, event_rx) = unbounded::<CopyFileEvent>();
    let mut sink = io::sink();
    let mut copy_file_event_gate = CopyFileEventGate::passthrough();
    let mut blocked_micros = 0u128;
    let mut raw_chunk_stats = RawChunkStats {
        queue_bytes: config.queue_bytes,
        recycle_rx: Some(config.recycle_rx),
        ..RawChunkStats::default()
    };
    let mut object_count = 0u64;
    let mut rate_count = 0u64;
    let mut reported_raw_bytes = 0u64;

    if config.enqueue_options.parse_in_workers {
        let mut byte_reader = BufferedJsonByteReader::new(wrapped_reader);
        byte_reader.expect_byte(b'[')?;
        let mut first_item = true;
        while next_array_value(&mut byte_reader, &mut first_item)? {
            let mut enqueue_io = InNetworkEnqueueIo {
                tx: &config.tx,
                event_rx: &event_rx,
                writer: &mut sink,
                copy_file_event_gate: &mut copy_file_event_gate,
                cancelled: Some(&config.cancelled),
                producer_blocked_micros: &mut blocked_micros,
                raw_chunk_stats: &mut raw_chunk_stats,
            };
            let object_rate_count = enqueue_in_network_raw_byte_scan(
                &mut byte_reader,
                &mut enqueue_io,
                InNetworkEnqueueOptions {
                    object_ordinal: config.object_ordinal_base.saturating_add(object_count),
                    ..config.enqueue_options
                },
            )?;
            rate_count = rate_count.saturating_add(object_rate_count);
            object_count = object_count.saturating_add(1);
            let current_raw_bytes = raw_chunk_stats.total_bytes;
            config.progress.record_object(
                object_rate_count,
                current_raw_bytes.saturating_sub(reported_raw_bytes),
            );
            reported_raw_bytes = current_raw_bytes;
        }
        byte_reader.drain_inner_to_eof()?;
    } else {
        with_buffered_json_reader_drained(wrapped_reader, |json_reader| {
            json_reader.begin_array().map_err(to_io_error)?;
            while json_reader.has_next().map_err(to_io_error)? {
                let mut enqueue_io = InNetworkEnqueueIo {
                    tx: &config.tx,
                    event_rx: &event_rx,
                    writer: &mut sink,
                    copy_file_event_gate: &mut copy_file_event_gate,
                    cancelled: Some(&config.cancelled),
                    producer_blocked_micros: &mut blocked_micros,
                    raw_chunk_stats: &mut raw_chunk_stats,
                };
                let object_rate_count = enqueue_in_network_struson(
                    json_reader,
                    &mut enqueue_io,
                    InNetworkEnqueueOptions {
                        object_ordinal: config.object_ordinal_base.saturating_add(object_count),
                        ..config.enqueue_options
                    },
                )?;
                rate_count = rate_count.saturating_add(object_rate_count);
                object_count = object_count.saturating_add(1);
                let current_raw_bytes = raw_chunk_stats.total_bytes;
                config.progress.record_object(
                    object_rate_count,
                    current_raw_bytes.saturating_sub(reported_raw_bytes),
                );
                reported_raw_bytes = current_raw_bytes;
            }
            json_reader.end_array().map_err(to_io_error)
        })?;
    }
    if object_count != config.range.object_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "indexed range {} parsed {object_count} in-network objects, expected {}",
                config.range_id, config.range.object_count
            ),
        ));
    }

    Ok(IndexedRangeProducerOutput {
        range_id: config.range_id,
        range: config.range,
        decoder_threads: config.rapidgzip_config.decoder_threads,
        elapsed_seconds: started_at.elapsed().as_secs_f64(),
        rate_count,
        blocked_micros,
        compressed_bytes: compressed_bytes_read.load(Ordering::Relaxed),
        raw_chunk_stats,
    })
}

pub(crate) fn start_semantic_progress_reporter(
    path: &Path,
    total_bytes: u64,
    compressed_bytes_read: &Arc<AtomicU64>,
    semantic_progress: Option<&Arc<ScannerSemanticProgress>>,
    started_at: Instant,
) -> io::Result<Option<ScannerSemanticProgressReporter>> {
    semantic_progress
        .map(|progress| {
            ScannerSemanticProgressReporter::start(
                path,
                total_bytes,
                Arc::clone(compressed_bytes_read),
                Arc::clone(progress),
                started_at,
            )
        })
        .transpose()
}

pub(crate) fn validate_provider_source_capture_append(
    buffered_bytes: usize,
    capture_start: usize,
) -> io::Result<()> {
    let captured_bytes = buffered_bytes
        .checked_sub(capture_start)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider source capture byte count is invalid",
            )
        })?;
    validate_provider_source_record_size(captured_bytes)
}
