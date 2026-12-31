use super::CompactIndexedReorder;
use super::CompactPlainReorder;
use super::CompactTopLevelArrayKey;
use super::IndexedInNetworkRange;
use super::TemporaryRapidgzipIndex;
use super::TopLevelArrayRange;
use crate::compact_model::to_io_error;
use crate::compact_model::DEFAULT_INDEXED_RANGE_PRODUCERS;
use crate::compact_model::MAX_INDEXED_RANGE_PRODUCERS;
use crate::runtime_env as env;
use ptg2_scanner::input::buffered_json_reader;
use ptg2_scanner::input::open_full_scan_reader;
use ptg2_scanner::input::open_full_scan_reader_exporting_index;
use ptg2_scanner::input::open_json_reader;
use ptg2_scanner::input::strict_utf8_reader;
use ptg2_scanner::input::strict_utf8_reader_preserving_bom;
use ptg2_scanner::input::RapidgzipConfig;
use ptg2_scanner::progress::compressed_mib_per_second;
use std::io;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;
use struson::reader::JsonReader;

pub(crate) enum CompactProviderReferenceOrder {
    None,
    BeforeInNetwork,
    AfterInNetwork,
    AfterInNetworkIndexed(CompactIndexedReorder),
    AfterInNetworkPlain(CompactPlainReorder),
}

impl CompactProviderReferenceOrder {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::None => "missing",
            Self::BeforeInNetwork => "before_in_network",
            Self::AfterInNetwork
            | Self::AfterInNetworkIndexed(_)
            | Self::AfterInNetworkPlain(_) => "after_in_network",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CompactPreflightMetrics {
    pub(crate) order_detection_seconds: f64,
    pub(crate) order_detection_compressed_bytes: u64,
}

impl CompactPreflightMetrics {
    pub(crate) fn compressed_mib_s(&self) -> f64 {
        compressed_mib_per_second(
            self.order_detection_compressed_bytes,
            self.order_detection_seconds,
        )
    }
}

pub(crate) struct CompactProviderReferencePreflight {
    pub(crate) order: CompactProviderReferenceOrder,
    pub(crate) metrics: CompactPreflightMetrics,
}

fn finish_provider_reference_preflight(
    order: CompactProviderReferenceOrder,
    started_at: Instant,
    compressed_bytes_read: &AtomicU64,
) -> CompactProviderReferencePreflight {
    CompactProviderReferencePreflight {
        order,
        metrics: CompactPreflightMetrics {
            order_detection_seconds: started_at.elapsed().as_secs_f64(),
            order_detection_compressed_bytes: compressed_bytes_read.load(Ordering::Relaxed),
        },
    }
}

fn set_top_level_array_range(
    key: CompactTopLevelArrayKey,
    range: TopLevelArrayRange,
    provider_references: &mut Option<TopLevelArrayRange>,
    in_network: &mut Option<TopLevelArrayRange>,
) -> io::Result<()> {
    let destination = match key {
        CompactTopLevelArrayKey::ProviderReferences => provider_references,
        CompactTopLevelArrayKey::InNetwork => in_network,
    };
    if destination.replace(range).is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "duplicate PTG top-level array",
        ));
    }
    Ok(())
}

pub(crate) fn indexed_range_producers_requested() -> io::Result<usize> {
    let name = "HLTHPRT_PTG2_RUST_INDEXED_RANGE_PRODUCERS";
    let Some(raw) = env::var_os(name) else {
        return Ok(DEFAULT_INDEXED_RANGE_PRODUCERS);
    };
    let value = raw.to_string_lossy().trim().parse::<usize>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be an integer from 1 through {MAX_INDEXED_RANGE_PRODUCERS}"),
        )
    })?;
    if !(1..=MAX_INDEXED_RANGE_PRODUCERS).contains(&value) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be from 1 through {MAX_INDEXED_RANGE_PRODUCERS}, got {value}"),
        ));
    }
    Ok(value)
}

pub(crate) fn retain_coalesced_indexed_range(
    ranges: &mut Vec<IndexedInNetworkRange>,
    span: TopLevelArrayRange,
    target_count: usize,
) {
    ranges.push(IndexedInNetworkRange {
        offset: span.offset,
        length: span.length,
        object_count: 1,
    });
    while ranges.len() > target_count {
        let merge_at = (0..ranges.len() - 1)
            .min_by_key(|index| {
                ranges[index + 1]
                    .end()
                    .saturating_sub(ranges[*index].offset)
            })
            .expect("more than one indexed range has an adjacent pair");
        let right = ranges.remove(merge_at + 1);
        let left = &mut ranges[merge_at];
        left.length = right.end().saturating_sub(left.offset);
        left.object_count = left.object_count.saturating_add(right.object_count);
    }
}

pub(crate) fn validate_indexed_in_network_ranges(
    ranges: &[IndexedInNetworkRange],
    in_network: TopLevelArrayRange,
    expected_object_count: u64,
) -> io::Result<()> {
    if ranges.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "indexed in-network object coverage is empty",
        ));
    }
    let array_end = in_network.offset.saturating_add(in_network.length);
    let mut previous_end = in_network.offset.saturating_add(1);
    let mut object_count = 0u64;
    for range in ranges {
        if range.length == 0 || range.object_count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "indexed in-network range must have positive length and object count",
            ));
        }
        if range.offset < previous_end || range.end() >= array_end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "indexed in-network ranges are unsorted, overlapping, or cross array brackets",
            ));
        }
        previous_end = range.end();
        object_count = object_count.saturating_add(range.object_count);
    }
    if object_count != expected_object_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "indexed in-network ranges cover {object_count} objects, expected {expected_object_count}"
            ),
        ));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct CompactTopLevelArrayScan {
    pub(crate) provider_references: TopLevelArrayRange,
    pub(crate) in_network: TopLevelArrayRange,
    pub(crate) in_network_ranges: Vec<IndexedInNetworkRange>,
    pub(crate) in_network_object_count: u64,
}

struct CompactTopLevelArrayIndexer {
    pub(crate) range_producers_selected: usize,
    pub(crate) stream_offset: u64,
    pub(crate) depth: usize,
    pub(crate) in_string: bool,
    pub(crate) escape: bool,
    pub(crate) top_level_key_buffer: Vec<u8>,
    pub(crate) capturing_top_level_key: bool,
    pub(crate) candidate_key: Option<CompactTopLevelArrayKey>,
    pub(crate) pending_key: Option<CompactTopLevelArrayKey>,
    pub(crate) active_array: Option<(CompactTopLevelArrayKey, usize, u64)>,
    pub(crate) provider_references: Option<TopLevelArrayRange>,
    pub(crate) in_network: Option<TopLevelArrayRange>,
    pub(crate) in_network_ranges: Vec<IndexedInNetworkRange>,
    pub(crate) in_network_object_start: Option<u64>,
    pub(crate) in_network_object_count: u64,
    pub(crate) in_network_after_value: bool,
}

impl CompactTopLevelArrayIndexer {
    pub(crate) fn new(range_producers_selected: usize) -> io::Result<Self> {
        if range_producers_selected == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "top-level range scan requires at least one selected producer",
            ));
        }
        Ok(Self {
            range_producers_selected,
            stream_offset: 0,
            depth: 0,
            in_string: false,
            escape: false,
            top_level_key_buffer: Vec::with_capacity(32),
            capturing_top_level_key: false,
            candidate_key: None,
            pending_key: None,
            active_array: None,
            provider_references: None,
            in_network: None,
            in_network_ranges: Vec::with_capacity(range_producers_selected),
            in_network_object_start: None,
            in_network_object_count: 0,
            in_network_after_value: false,
        })
    }

    pub(crate) fn ingest(&mut self, bytes: &[u8]) -> io::Result<()> {
        for (idx, &byte) in bytes.iter().enumerate() {
            let absolute_offset = self.stream_offset.saturating_add(idx as u64);
            if self.in_string {
                if self.escape {
                    if self.capturing_top_level_key {
                        self.top_level_key_buffer.push(byte);
                    }
                    self.escape = false;
                } else if byte == b'\\' {
                    if self.capturing_top_level_key {
                        self.top_level_key_buffer.push(byte);
                    }
                    self.escape = true;
                } else if byte == b'"' {
                    self.in_string = false;
                    if self.capturing_top_level_key {
                        self.candidate_key = match self.top_level_key_buffer.as_slice() {
                            b"provider_references" => {
                                Some(CompactTopLevelArrayKey::ProviderReferences)
                            }
                            b"in_network" => Some(CompactTopLevelArrayKey::InNetwork),
                            _ => None,
                        };
                        self.capturing_top_level_key = false;
                    }
                } else if self.capturing_top_level_key {
                    self.top_level_key_buffer.push(byte);
                }
                continue;
            }

            if byte == b'"' {
                self.in_string = true;
                self.escape = false;
                if self.depth == 1 && self.active_array.is_none() {
                    self.top_level_key_buffer.clear();
                    self.capturing_top_level_key = true;
                } else {
                    self.capturing_top_level_key = false;
                }
                continue;
            }

            if let Some(candidate) = self.candidate_key.take() {
                if byte.is_ascii_whitespace() {
                    self.candidate_key = Some(candidate);
                    continue;
                }
                if byte == b':' {
                    self.pending_key = Some(candidate);
                    continue;
                }
            }
            if let Some(pending) = self.pending_key.take() {
                if byte.is_ascii_whitespace() {
                    self.pending_key = Some(pending);
                    continue;
                }
                if byte == b'[' && self.depth == 1 {
                    self.depth += 1;
                    self.active_array = Some((pending, self.depth, absolute_offset));
                    if matches!(pending, CompactTopLevelArrayKey::InNetwork) {
                        self.in_network_after_value = false;
                    }
                    continue;
                }
            }

            if let Some((CompactTopLevelArrayKey::InNetwork, array_depth, array_offset)) =
                self.active_array
            {
                if let Some(object_offset) = self.in_network_object_start {
                    if byte == b'}' && self.depth == array_depth.saturating_add(1) {
                        retain_coalesced_indexed_range(
                            &mut self.in_network_ranges,
                            TopLevelArrayRange {
                                offset: object_offset,
                                length: absolute_offset
                                    .saturating_sub(object_offset)
                                    .saturating_add(1),
                            },
                            self.range_producers_selected,
                        );
                        self.in_network_object_start = None;
                        self.in_network_object_count =
                            self.in_network_object_count.saturating_add(1);
                        self.in_network_after_value = true;
                        self.depth = self.depth.saturating_sub(1);
                        continue;
                    }
                } else if self.depth == array_depth {
                    if byte.is_ascii_whitespace() {
                        continue;
                    }
                    match byte {
                        b'{' if !self.in_network_after_value => {
                            self.in_network_object_start = Some(absolute_offset);
                            self.depth += 1;
                            continue;
                        }
                        b',' if self.in_network_after_value => {
                            self.in_network_after_value = false;
                            continue;
                        }
                        b']' if self.in_network_after_value
                            || self.in_network_object_count == 0 =>
                        {
                            set_top_level_array_range(
                                CompactTopLevelArrayKey::InNetwork,
                                TopLevelArrayRange {
                                    offset: array_offset,
                                    length: absolute_offset
                                        .saturating_sub(array_offset)
                                        .saturating_add(1),
                                },
                                &mut self.provider_references,
                                &mut self.in_network,
                            )?;
                            self.active_array = None;
                            self.depth = self.depth.saturating_sub(1);
                            continue;
                        }
                        _ => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "in-network array contains a non-object child or invalid separator",
                            ));
                        }
                    }
                }
            }

            match byte {
                b'{' | b'[' => self.depth += 1,
                b']' => {
                    if let Some((key, array_depth, array_offset)) = self.active_array
                        && self.depth == array_depth
                    {
                        set_top_level_array_range(
                            key,
                            TopLevelArrayRange {
                                offset: array_offset,
                                length: absolute_offset
                                    .saturating_sub(array_offset)
                                    .saturating_add(1),
                            },
                            &mut self.provider_references,
                            &mut self.in_network,
                        )?;
                        self.active_array = None;
                    }
                    self.depth = self.depth.saturating_sub(1);
                }
                b'}' => self.depth = self.depth.saturating_sub(1),
                _ => {}
            }
        }
        self.stream_offset = self.stream_offset.saturating_add(bytes.len() as u64);
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> io::Result<Option<CompactTopLevelArrayScan>> {
        if self.in_string
            || self.active_array.is_some()
            || self.in_network_object_start.is_some()
            || self.depth != 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete JSON while indexing PTG top-level arrays",
            ));
        }
        let (Some(provider_references), Some(in_network)) =
            (self.provider_references.take(), self.in_network.take())
        else {
            return Ok(None);
        };
        if self.in_network_object_count == 0 {
            return Ok(None);
        }
        validate_indexed_in_network_ranges(
            &self.in_network_ranges,
            in_network,
            self.in_network_object_count,
        )?;
        Ok(Some(CompactTopLevelArrayScan {
            provider_references,
            in_network,
            in_network_ranges: std::mem::take(&mut self.in_network_ranges),
            in_network_object_count: self.in_network_object_count,
        }))
    }
}

struct CompactTopLevelArrayIndexingReader {
    pub(crate) inner: Box<dyn Read>,
    pub(crate) indexer: Arc<Mutex<CompactTopLevelArrayIndexer>>,
}

impl Read for CompactTopLevelArrayIndexingReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buffer)?;
        if read > 0 {
            self.indexer
                .lock()
                .map_err(|_| io::Error::other("top-level range indexer mutex is poisoned"))?
                .ingest(&buffer[..read])?;
        }
        Ok(read)
    }
}

pub(crate) fn scan_compact_top_level_array_ranges(
    reader: Box<dyn Read>,
    range_producers_selected: usize,
) -> io::Result<Option<CompactTopLevelArrayScan>> {
    let indexer = Arc::new(Mutex::new(CompactTopLevelArrayIndexer::new(
        range_producers_selected,
    )?));
    let indexing_reader = CompactTopLevelArrayIndexingReader {
        inner: reader,
        indexer: Arc::clone(&indexer),
    };
    // The indexer sees original bytes (including a BOM) while the strict reader strips the BOM
    // for the parser. This preserves seek offsets and validates every JSON token in one pass.
    let mut json_reader = buffered_json_reader(strict_utf8_reader(indexing_reader));
    json_reader.skip_value().map_err(to_io_error)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;

    indexer
        .lock()
        .map_err(|_| io::Error::other("top-level range indexer mutex is poisoned"))?
        .finish()
}

pub(crate) fn build_indexed_top_level_reorder(
    path: &Path,
    rapidgzip_config: &RapidgzipConfig,
    compressed_bytes_read: Arc<AtomicU64>,
    range_producers_requested: usize,
    range_producers_selected: usize,
) -> io::Result<Option<CompactIndexedReorder>> {
    let index = TemporaryRapidgzipIndex::new()?;
    let reader = open_full_scan_reader_exporting_index(
        path,
        compressed_bytes_read,
        rapidgzip_config,
        &index.path,
    )?;
    let reader = strict_utf8_reader_preserving_bom(reader);
    let Some(scan) = scan_compact_top_level_array_ranges(reader, range_producers_selected)? else {
        return Ok(None);
    };
    if index.byte_len() == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "rapidgzip produced an empty seek index",
        ));
    }
    index.harden_file_permissions()?;
    Ok(Some(CompactIndexedReorder {
        index,
        provider_references: scan.provider_references,
        in_network_ranges: scan.in_network_ranges,
        indexed_range_producers_requested: range_producers_requested,
        in_network_object_count: scan.in_network_object_count,
        decoder_threads: rapidgzip_config.decoder_threads,
    }))
}

fn build_plain_top_level_reorder(
    path: &Path,
    rapidgzip_config: &RapidgzipConfig,
    bytes_read: Arc<AtomicU64>,
) -> io::Result<Option<CompactPlainReorder>> {
    let reader = open_full_scan_reader(path, bytes_read, rapidgzip_config)?;
    let reader = strict_utf8_reader_preserving_bom(reader);
    let Some(scan) = scan_compact_top_level_array_ranges(reader, 1)? else {
        return Ok(None);
    };
    Ok(Some(CompactPlainReorder {
        provider_references: scan.provider_references,
        in_network: scan.in_network,
        in_network_object_count: scan.in_network_object_count,
    }))
}

pub(crate) fn compact_provider_reference_order(
    path: &Path,
    use_indexed_reorder: bool,
    use_plain_reorder: bool,
    rapidgzip_config: &RapidgzipConfig,
    indexed_range_producers_requested: usize,
    indexed_range_producers_selected: usize,
) -> io::Result<CompactProviderReferencePreflight> {
    let started_at = Instant::now();
    let compressed_bytes_read = Arc::new(AtomicU64::new(0));
    let reader = open_json_reader(path, Arc::clone(&compressed_bytes_read))?;
    let mut json_reader = buffered_json_reader(reader);
    let mut saw_in_network = false;
    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let name = json_reader.next_name_owned().map_err(to_io_error)?;
        match name.as_str() {
            "provider_references" if !saw_in_network => {
                return Ok(finish_provider_reference_preflight(
                    CompactProviderReferenceOrder::BeforeInNetwork,
                    started_at,
                    &compressed_bytes_read,
                ));
            }
            "provider_references" => {
                return Ok(finish_provider_reference_preflight(
                    CompactProviderReferenceOrder::AfterInNetwork,
                    started_at,
                    &compressed_bytes_read,
                ));
            }
            "in_network" => {
                saw_in_network = true;
                if use_indexed_reorder {
                    drop(json_reader);
                    let indexed_bytes_read = Arc::new(AtomicU64::new(0));
                    if let Some(indexed_reorder) = build_indexed_top_level_reorder(
                        path,
                        rapidgzip_config,
                        Arc::clone(&indexed_bytes_read),
                        indexed_range_producers_requested,
                        indexed_range_producers_selected,
                    )? {
                        return Ok(finish_provider_reference_preflight(
                            CompactProviderReferenceOrder::AfterInNetworkIndexed(indexed_reorder),
                            started_at,
                            &indexed_bytes_read,
                        ));
                    }
                    return compact_provider_reference_order(
                        path,
                        false,
                        false,
                        rapidgzip_config,
                        indexed_range_producers_requested,
                        indexed_range_producers_selected,
                    );
                }
                if use_plain_reorder {
                    drop(json_reader);
                    let plain_bytes_read = Arc::new(AtomicU64::new(0));
                    if let Some(plain_reorder) = build_plain_top_level_reorder(
                        path,
                        rapidgzip_config,
                        Arc::clone(&plain_bytes_read),
                    )? {
                        return Ok(finish_provider_reference_preflight(
                            CompactProviderReferenceOrder::AfterInNetworkPlain(plain_reorder),
                            started_at,
                            &plain_bytes_read,
                        ));
                    }
                    return compact_provider_reference_order(
                        path,
                        false,
                        false,
                        rapidgzip_config,
                        indexed_range_producers_requested,
                        indexed_range_producers_selected,
                    );
                }
                json_reader.skip_value().map_err(to_io_error)?;
            }
            _ => json_reader.skip_value().map_err(to_io_error)?,
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;
    Ok(finish_provider_reference_preflight(
        CompactProviderReferenceOrder::None,
        started_at,
        &compressed_bytes_read,
    ))
}
