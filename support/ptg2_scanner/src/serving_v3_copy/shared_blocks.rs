use crate::*;

pub(crate) fn write_uvarint_to_vec(out: &mut Vec<u8>, value: u64) {
    let mut encoded = value;
    loop {
        let byte = (encoded & 0x7f) as u8;
        encoded >>= 7;
        if encoded == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

pub(crate) fn uvarint_encoded_len(value: u64) -> usize {
    let significant_bits = 64usize.saturating_sub(value.leading_zeros() as usize);
    significant_bits.max(1).div_ceil(7)
}

pub(crate) fn serving_binary_block_bytes() -> usize {
    env_usize(
        PTG2_SERVING_BINARY_BLOCK_BYTES_ENV,
        DEFAULT_SERVING_BINARY_BLOCK_BYTES,
    )
    .max(64 * 1024)
}

pub(crate) fn serving_binary_v3_provider_code_sort_chunk_bytes() -> usize {
    env_usize(
        PTG2_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES_ENV,
        DEFAULT_SERVING_BINARY_V3_PROVIDER_CODE_SORT_CHUNK_BYTES,
    )
    .max(8)
}

pub(crate) fn serving_binary_payload_compression() -> String {
    let value = env::var(PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_ENV)
        .unwrap_or_else(|_| "zlib".to_string())
        .trim()
        .to_ascii_lowercase();
    if value == "none" || value == "zlib" {
        value
    } else {
        "zlib".to_string()
    }
}

pub(crate) fn serving_binary_payload_compression_level() -> u32 {
    env::var(PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_LEVEL_ENV)
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(6)
        .min(9)
}

pub(crate) fn serving_binary_payload_compression_min_bytes() -> usize {
    env_usize(
        PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_BYTES_ENV,
        DEFAULT_SERVING_BINARY_COMPRESSION_MIN_BYTES,
    )
}

pub(crate) fn serving_binary_payload_compression_min_savings_pct() -> f64 {
    env::var(PTG2_SERVING_BINARY_PAYLOAD_COMPRESSION_MIN_SAVINGS_PCT_ENV)
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .unwrap_or(DEFAULT_SERVING_BINARY_COMPRESSION_MIN_SAVINGS_PCT)
        .clamp(0.0, 100.0)
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ServingBinaryCompressionOptions {
    pub(crate) enabled: bool,
    pub(crate) level: u32,
    pub(crate) minimum_bytes: usize,
    pub(crate) minimum_savings_pct: f64,
}

impl ServingBinaryCompressionOptions {
    pub(crate) fn configured() -> Self {
        Self {
            enabled: serving_binary_payload_compression() == "zlib",
            level: serving_binary_payload_compression_level(),
            minimum_bytes: serving_binary_payload_compression_min_bytes(),
            minimum_savings_pct: serving_binary_payload_compression_min_savings_pct(),
        }
    }
}

pub(crate) fn serving_binary_compression_is_worthwhile(
    raw_bytes: usize,
    compressed_bytes: usize,
    minimum_savings_pct: f64,
) -> bool {
    if compressed_bytes >= raw_bytes || raw_bytes == 0 {
        return false;
    }
    let saved_bytes = raw_bytes - compressed_bytes;
    (saved_bytes as f64 * 100.0) >= (raw_bytes as f64 * minimum_savings_pct)
}

pub(crate) fn serving_binary_i32_count(value: usize, name: &str) -> io::Result<i32> {
    i32::try_from(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PTG2 serving binary {name} exceeds PostgreSQL integer range"),
        )
    })
}

pub(crate) fn write_pg_binary_copy_header<W: Write>(writer: &mut W) -> io::Result<()> {
    writer.write_all(b"PGCOPY\n\xff\r\n\0")?;
    writer.write_all(&0i32.to_be_bytes())?;
    writer.write_all(&0i32.to_be_bytes())
}

pub(crate) fn write_pg_binary_copy_trailer<W: Write>(writer: &mut W) -> io::Result<()> {
    writer.write_all(&(-1i16).to_be_bytes())
}

pub(crate) fn write_pg_binary_copy_field<W: Write>(writer: &mut W, field: &[u8]) -> io::Result<()> {
    let field_len = i32::try_from(field.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "PostgreSQL binary COPY field exceeds int32 length",
        )
    })?;
    writer.write_all(&field_len.to_be_bytes())?;
    writer.write_all(field)
}

pub(crate) fn write_pg_binary_copy_i32_field<W: Write>(
    writer: &mut W,
    value: i32,
) -> io::Result<()> {
    write_pg_binary_copy_field(writer, &value.to_be_bytes())
}

pub(crate) fn write_pg_binary_copy_i16_field<W: Write>(
    writer: &mut W,
    value: i16,
) -> io::Result<()> {
    write_pg_binary_copy_field(writer, &value.to_be_bytes())
}

pub(crate) fn write_pg_binary_copy_i64_field<W: Write>(
    writer: &mut W,
    value: i64,
) -> io::Result<()> {
    write_pg_binary_copy_field(writer, &value.to_be_bytes())
}

pub(crate) fn write_serving_binary_copy_header<W: Write>(
    writer: &mut W,
    _target_format: ServingBinaryTargetCopyFormat,
) -> io::Result<()> {
    write_pg_binary_copy_header(writer)
}

pub(crate) fn write_serving_binary_copy_trailer<W: SharedBlockCopyWriter>(
    writer: &mut W,
    _target_format: ServingBinaryTargetCopyFormat,
) -> io::Result<()> {
    writer.flush_shared_block_preparation()?;
    write_pg_binary_copy_trailer(writer)
}

pub(crate) struct CountingWriter<W: Write> {
    pub(crate) inner: W,
    pub(crate) byte_count: u64,
    pub(crate) sha256: Sha256,
    pub(crate) shared_blocks: SharedBlockCopySummary,
    pub(crate) shared_block_compression: ServingBinaryCompressionOptions,
    pub(crate) shared_block_batch_limits: Option<SharedBlockPreparationBatchLimits>,
    pub(crate) pending_shared_blocks: Vec<PendingSharedBlockCopyRecord>,
    pub(crate) pending_shared_block_raw_bytes: usize,
    pub(crate) recycled_shared_block_payloads: Vec<Vec<u8>>,
    pub(crate) recycled_shared_block_capacity_bytes: usize,
    pub(crate) shared_block_preparation_metrics: SharedBlockPreparationMetrics,
}

impl<W: Write> CountingWriter<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            inner,
            byte_count: 0,
            sha256: Sha256::new(),
            shared_blocks: SharedBlockCopySummary::default(),
            shared_block_compression: ServingBinaryCompressionOptions::configured(),
            shared_block_batch_limits: None,
            pending_shared_blocks: Vec::new(),
            pending_shared_block_raw_bytes: 0,
            recycled_shared_block_payloads: Vec::new(),
            recycled_shared_block_capacity_bytes: 0,
            shared_block_preparation_metrics: SharedBlockPreparationMetrics::default(),
        }
    }

    pub(crate) fn with_shared_block_preparation_batch(
        inner: W,
        limits: SharedBlockPreparationBatchLimits,
    ) -> io::Result<Self> {
        limits.validate()?;
        let mut writer = Self::new(inner);
        writer.shared_block_batch_limits = Some(limits);
        writer.pending_shared_blocks = Vec::with_capacity(limits.maximum_records);
        writer
            .shared_block_preparation_metrics
            .configured_maximum_records = Some(limits.maximum_records);
        writer
            .shared_block_preparation_metrics
            .configured_maximum_raw_bytes = Some(limits.maximum_raw_bytes);
        Ok(writer)
    }

    pub(crate) fn byte_count(&self) -> u64 {
        self.byte_count
    }

    pub(crate) fn shared_block_summary(&self, path: &Path) -> Value {
        self.shared_blocks.to_json(
            path,
            self.byte_count,
            sha256_hex(&self.sha256.clone().finalize()),
        )
    }

    pub(crate) fn shared_block_preparation_summary(&self) -> Value {
        self.shared_block_preparation_metrics.to_json()
    }

    pub(crate) fn hydrate_shared_block_stats(
        &self,
        artifact_kind: &str,
        stats: &mut ServingBinaryV3BlockStats,
    ) -> io::Result<()> {
        stats.hydrate_storage(
            artifact_kind,
            self.shared_blocks
                .artifact_storage
                .get(artifact_kind)
                .copied()
                .unwrap_or_default(),
        )
    }
}

impl<W: Write> Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.byte_count = self.byte_count.saturating_add(written as u64);
        self.sha256.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub(crate) struct SharedBlockCopyRecord<'a> {
    pub(crate) block_hash: &'a [u8; 32],
    pub(crate) object_kind: &'a str,
    pub(crate) block_key: i64,
    pub(crate) fragment_no: i32,
    pub(crate) entry_count: u64,
    pub(crate) raw_payload_bytes: u64,
    pub(crate) stored_payload_bytes: u64,
    pub(crate) compressed: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SharedBlockArtifactStorage {
    pub(crate) record_count: u64,
    pub(crate) raw_payload_bytes: u64,
    pub(crate) stored_payload_bytes: u64,
    pub(crate) compressed_records: u64,
}

pub(crate) struct SharedBlockCopySummary {
    pub(crate) row_count: u64,
    pub(crate) entry_count: u64,
    pub(crate) raw_payload_bytes: u64,
    pub(crate) stored_payload_bytes: u64,
    pub(crate) artifact_record_counts: BTreeMap<String, u64>,
    pub(crate) artifact_storage: BTreeMap<String, SharedBlockArtifactStorage>,
    pub(crate) block_hash_digest: Sha256,
}

impl Default for SharedBlockCopySummary {
    fn default() -> Self {
        let mut block_hash_digest = Sha256::new();
        block_hash_digest.update(b"PTG2V3FINALBLOCKS\x01");
        Self {
            row_count: 0,
            entry_count: 0,
            raw_payload_bytes: 0,
            stored_payload_bytes: 0,
            artifact_record_counts: BTreeMap::new(),
            artifact_storage: BTreeMap::new(),
            block_hash_digest,
        }
    }
}

impl SharedBlockCopySummary {
    pub(crate) fn record(&mut self, record: SharedBlockCopyRecord<'_>) -> io::Result<()> {
        self.block_hash_digest.update(record.block_hash);
        update_sha256_length_prefixed(&mut self.block_hash_digest, record.object_kind.as_bytes())?;
        self.block_hash_digest
            .update(record.block_key.to_be_bytes());
        self.block_hash_digest
            .update(record.fragment_no.to_be_bytes());
        self.block_hash_digest
            .update(record.entry_count.to_be_bytes());
        *self
            .artifact_record_counts
            .entry(record.object_kind.to_owned())
            .or_insert(0) += 1;
        let artifact_storage = self
            .artifact_storage
            .entry(record.object_kind.to_owned())
            .or_default();
        artifact_storage.record_count = artifact_storage.record_count.saturating_add(1);
        artifact_storage.raw_payload_bytes = artifact_storage
            .raw_payload_bytes
            .saturating_add(record.raw_payload_bytes);
        artifact_storage.stored_payload_bytes = artifact_storage
            .stored_payload_bytes
            .saturating_add(record.stored_payload_bytes);
        artifact_storage.compressed_records = artifact_storage
            .compressed_records
            .saturating_add(u64::from(record.compressed));
        self.row_count = self.row_count.saturating_add(1);
        self.entry_count = self.entry_count.saturating_add(record.entry_count);
        self.raw_payload_bytes = self
            .raw_payload_bytes
            .saturating_add(record.raw_payload_bytes);
        self.stored_payload_bytes = self
            .stored_payload_bytes
            .saturating_add(record.stored_payload_bytes);
        Ok(())
    }

    pub(crate) fn to_json(&self, path: &Path, copy_bytes: u64, copy_sha256: String) -> Value {
        json!({
            "path": path.file_name().and_then(|value| value.to_str()).unwrap_or_default(),
            "copy_format": "postgresql_binary_copy",
            "field_count": 10,
            "fields": ["block_hash", "format_version", "object_kind", "block_key", "fragment_no", "entry_count", "codec", "raw_byte_count", "stored_byte_count", "payload"],
            "mapping_identity_fields": ["object_kind", "block_key", "fragment_no", "entry_count", "block_hash"],
            "snapshot_key_included": false,
            "copy_bytes": copy_bytes,
            "copy_sha256": copy_sha256,
            "row_count": self.row_count,
            "entry_count": self.entry_count,
            "raw_payload_bytes": self.raw_payload_bytes,
            "stored_payload_bytes": self.stored_payload_bytes,
            "block_hash_digest": sha256_hex(&self.block_hash_digest.clone().finalize()),
            "artifact_record_counts": self.artifact_record_counts,
        })
    }
}

pub(crate) const V3_FINALIZER_SHARED_BLOCK_BATCH_MAX_RAW_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const V3_FINALIZER_SHARED_BLOCK_BATCH_MAX_RECORDS: usize = 4096;
pub(crate) const V3_FINALIZER_SHARED_BLOCK_BATCH_MEMORY_MULTIPLIER: usize = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SharedBlockPreparationBatchLimits {
    pub(crate) maximum_raw_bytes: usize,
    pub(crate) maximum_records: usize,
}

impl SharedBlockPreparationBatchLimits {
    pub(crate) const fn finalizer_default() -> Self {
        Self {
            maximum_raw_bytes: V3_FINALIZER_SHARED_BLOCK_BATCH_MAX_RAW_BYTES,
            maximum_records: V3_FINALIZER_SHARED_BLOCK_BATCH_MAX_RECORDS,
        }
    }

    pub(crate) fn validate(self) -> io::Result<()> {
        if self.maximum_raw_bytes == 0 || self.maximum_records == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shared-block preparation batch limits must be positive",
            ));
        }
        Ok(())
    }
}

pub(crate) struct PendingSharedBlockCopyRecord {
    pub(crate) object_kind: &'static str,
    pub(crate) block_key: i64,
    pub(crate) fragment_no: i32,
    pub(crate) entry_count: i64,
    pub(crate) raw_payload_bytes: i64,
    pub(crate) payload: Vec<u8>,
}

impl PendingSharedBlockCopyRecord {
    pub(crate) fn new(
        object_kind: &'static str,
        block_key: i64,
        fragment_no: usize,
        entry_count: usize,
        payload: Vec<u8>,
    ) -> io::Result<Self> {
        if block_key < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shared block key cannot be negative",
            ));
        }
        if object_kind.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shared block kind is required",
            ));
        }
        Ok(Self {
            object_kind,
            block_key,
            fragment_no: serving_binary_i32_count(fragment_no, "block_no")?,
            entry_count: i64::from(serving_binary_i32_count(entry_count, "entry_count")?),
            raw_payload_bytes: i64::try_from(payload.len()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared block raw payload exceeds i64",
                )
            })?,
            payload,
        })
    }
}

pub(crate) struct PreparedSharedBlockCopyRecord {
    pub(crate) object_kind: &'static str,
    pub(crate) block_key: i64,
    pub(crate) fragment_no: i32,
    pub(crate) entry_count: i64,
    pub(crate) raw_payload_bytes: i64,
    pub(crate) stored_payload_bytes: i64,
    pub(crate) payload_compression: &'static str,
    pub(crate) stored_payload: Vec<u8>,
    pub(crate) recycled_payload: Option<Vec<u8>>,
    pub(crate) block_hash: [u8; 32],
    pub(crate) preparation_seconds: f64,
}

pub(crate) fn prepare_shared_block_copy_record(
    pending: PendingSharedBlockCopyRecord,
    compression: ServingBinaryCompressionOptions,
) -> io::Result<PreparedSharedBlockCopyRecord> {
    let started_at = Instant::now();
    let raw_payload_bytes = pending.payload.len();
    let (stored_payload, recycled_payload, payload_compression) =
        if compression.enabled && raw_payload_bytes >= compression.minimum_bytes {
            let mut encoder = ZlibEncoder::new(
                Vec::with_capacity(raw_payload_bytes),
                Compression::new(compression.level),
            );
            encoder.write_all(&pending.payload)?;
            let compressed = encoder.finish()?;
            if serving_binary_compression_is_worthwhile(
                raw_payload_bytes,
                compressed.len(),
                compression.minimum_savings_pct,
            ) {
                (compressed, Some(pending.payload), "zlib")
            } else {
                drop(compressed);
                (pending.payload, None, "none")
            }
        } else {
            (pending.payload, None, "none")
        };
    let stored_payload_bytes = i64::try_from(stored_payload.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "shared block stored payload exceeds i64",
        )
    })?;
    let block_hash = shared_v3_block_hash(
        PTG2_V3_SHARED_BLOCK_FORMAT_VERSION,
        pending.object_kind,
        payload_compression,
        &stored_payload,
    )?;
    Ok(PreparedSharedBlockCopyRecord {
        object_kind: pending.object_kind,
        block_key: pending.block_key,
        fragment_no: pending.fragment_no,
        entry_count: pending.entry_count,
        raw_payload_bytes: pending.raw_payload_bytes,
        stored_payload_bytes,
        payload_compression,
        stored_payload,
        recycled_payload,
        block_hash,
        preparation_seconds: started_at.elapsed().as_secs_f64(),
    })
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct SharedBlockArtifactPreparationMetrics {
    pub(crate) record_count: u64,
    pub(crate) raw_payload_bytes: u64,
    pub(crate) worker_seconds: f64,
}

#[derive(Debug, Default)]
pub(crate) struct SharedBlockPreparationMetrics {
    pub(crate) batch_count: u64,
    pub(crate) parallel_batch_count: u64,
    pub(crate) record_count: u64,
    pub(crate) raw_payload_bytes: u64,
    pub(crate) wall_seconds: f64,
    pub(crate) peak_batch_records: usize,
    pub(crate) peak_batch_raw_bytes: usize,
    pub(crate) maximum_record_raw_bytes: usize,
    pub(crate) configured_maximum_records: Option<usize>,
    pub(crate) configured_maximum_raw_bytes: Option<usize>,
    pub(crate) artifacts: BTreeMap<String, SharedBlockArtifactPreparationMetrics>,
}

impl SharedBlockPreparationMetrics {
    pub(crate) fn to_json(&self) -> Value {
        let artifacts = self
            .artifacts
            .iter()
            .map(|(kind, metrics)| {
                (
                    kind.clone(),
                    json!({
                        "record_count": metrics.record_count,
                        "raw_payload_bytes": metrics.raw_payload_bytes,
                        "worker_seconds": metrics.worker_seconds,
                    }),
                )
            })
            .collect::<serde_json::Map<String, Value>>();
        json!({
            "batch_count": self.batch_count,
            "parallel_batch_count": self.parallel_batch_count,
            "record_count": self.record_count,
            "raw_payload_bytes": self.raw_payload_bytes,
            "wall_seconds": self.wall_seconds,
            "peak_batch_records": self.peak_batch_records,
            "peak_batch_raw_bytes": self.peak_batch_raw_bytes,
            "maximum_record_raw_bytes": self.maximum_record_raw_bytes,
            "batching_enabled": self.configured_maximum_records.is_some(),
            "configured_maximum_records": self.configured_maximum_records,
            "configured_maximum_raw_bytes": self.configured_maximum_raw_bytes,
            "artifacts": artifacts,
        })
    }
}

pub(crate) trait SharedBlockCopyWriter: Write {
    fn record_shared_block(&mut self, record: SharedBlockCopyRecord<'_>) -> io::Result<()>;
    fn enqueue_shared_block(
        &mut self,
        object_kind: &'static str,
        block_key: i64,
        fragment_no: usize,
        entry_count: usize,
        payload: &[u8],
    ) -> io::Result<()>;
    fn flush_shared_block_preparation(&mut self) -> io::Result<()>;
}

impl<W: Write> SharedBlockCopyWriter for CountingWriter<W> {
    fn record_shared_block(&mut self, record: SharedBlockCopyRecord<'_>) -> io::Result<()> {
        self.shared_blocks.record(record)
    }

    fn enqueue_shared_block(
        &mut self,
        object_kind: &'static str,
        block_key: i64,
        fragment_no: usize,
        entry_count: usize,
        payload: &[u8],
    ) -> io::Result<()> {
        self.enqueue_shared_block_copy_record(
            object_kind,
            block_key,
            fragment_no,
            entry_count,
            payload,
        )
    }

    fn flush_shared_block_preparation(&mut self) -> io::Result<()> {
        self.flush_pending_shared_block_copy_records()
    }
}

impl<W: Write> CountingWriter<W> {
    pub(crate) fn take_shared_block_payload_buffer(&mut self, payload_bytes: usize) -> Vec<u8> {
        let mut buffer = self
            .recycled_shared_block_payloads
            .pop()
            .unwrap_or_default();
        self.recycled_shared_block_capacity_bytes = self
            .recycled_shared_block_capacity_bytes
            .saturating_sub(buffer.capacity());
        buffer.clear();
        if buffer.capacity() < payload_bytes {
            buffer.reserve(payload_bytes);
        }
        buffer
    }

    pub(crate) fn recycle_shared_block_payload_buffer(&mut self, mut buffer: Vec<u8>) {
        let Some(limits) = self.shared_block_batch_limits else {
            return;
        };
        let maximum_pool_capacity = limits.maximum_raw_bytes;
        let maximum_pool_records = limits.maximum_records;
        buffer.clear();
        if self.recycled_shared_block_payloads.len() >= maximum_pool_records
            || self
                .recycled_shared_block_capacity_bytes
                .saturating_add(buffer.capacity())
                > maximum_pool_capacity
        {
            return;
        }
        self.recycled_shared_block_capacity_bytes = self
            .recycled_shared_block_capacity_bytes
            .saturating_add(buffer.capacity());
        self.recycled_shared_block_payloads.push(buffer);
    }

    pub(crate) fn enqueue_shared_block_copy_record(
        &mut self,
        object_kind: &'static str,
        block_key: i64,
        fragment_no: usize,
        entry_count: usize,
        payload: &[u8],
    ) -> io::Result<()> {
        let Some(limits) = self.shared_block_batch_limits else {
            let pending = PendingSharedBlockCopyRecord::new(
                object_kind,
                block_key,
                fragment_no,
                entry_count,
                payload.to_vec(),
            )?;
            self.shared_block_preparation_metrics.peak_batch_records = self
                .shared_block_preparation_metrics
                .peak_batch_records
                .max(1);
            self.shared_block_preparation_metrics.peak_batch_raw_bytes = self
                .shared_block_preparation_metrics
                .peak_batch_raw_bytes
                .max(payload.len());
            self.shared_block_preparation_metrics
                .maximum_record_raw_bytes = self
                .shared_block_preparation_metrics
                .maximum_record_raw_bytes
                .max(payload.len());
            let prepared =
                prepare_shared_block_copy_record(pending, self.shared_block_compression)?;
            self.shared_block_preparation_metrics.batch_count = self
                .shared_block_preparation_metrics
                .batch_count
                .saturating_add(1);
            self.write_prepared_shared_block_copy_record(prepared)?;
            return Ok(());
        };

        let next_raw_bytes = self
            .pending_shared_block_raw_bytes
            .checked_add(payload.len())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared-block preparation batch byte count overflows usize",
                )
            })?;
        if !self.pending_shared_blocks.is_empty()
            && (self.pending_shared_blocks.len() >= limits.maximum_records
                || next_raw_bytes > limits.maximum_raw_bytes)
        {
            self.flush_pending_shared_block_copy_records()?;
        }

        let mut owned_payload = self.take_shared_block_payload_buffer(payload.len());
        owned_payload.extend_from_slice(payload);
        let pending = PendingSharedBlockCopyRecord::new(
            object_kind,
            block_key,
            fragment_no,
            entry_count,
            owned_payload,
        )?;
        self.pending_shared_block_raw_bytes = self
            .pending_shared_block_raw_bytes
            .checked_add(payload.len())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared-block preparation batch byte count overflows usize",
                )
            })?;
        self.pending_shared_blocks.push(pending);
        self.shared_block_preparation_metrics.peak_batch_records = self
            .shared_block_preparation_metrics
            .peak_batch_records
            .max(self.pending_shared_blocks.len());
        self.shared_block_preparation_metrics.peak_batch_raw_bytes = self
            .shared_block_preparation_metrics
            .peak_batch_raw_bytes
            .max(self.pending_shared_block_raw_bytes);
        self.shared_block_preparation_metrics
            .maximum_record_raw_bytes = self
            .shared_block_preparation_metrics
            .maximum_record_raw_bytes
            .max(payload.len());
        if self.pending_shared_blocks.len() >= limits.maximum_records
            || self.pending_shared_block_raw_bytes >= limits.maximum_raw_bytes
        {
            self.flush_pending_shared_block_copy_records()?;
        }
        Ok(())
    }

    pub(crate) fn flush_pending_shared_block_copy_records(&mut self) -> io::Result<()> {
        if self.pending_shared_blocks.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending_shared_blocks);
        let batch_raw_bytes = std::mem::take(&mut self.pending_shared_block_raw_bytes);
        self.recycled_shared_block_payloads.clear();
        self.recycled_shared_block_capacity_bytes = 0;
        let parallel = pending.len() > 1 && rayon::current_num_threads() > 1;
        let compression = self.shared_block_compression;
        let started_at = Instant::now();
        let prepared = if parallel {
            pending
                .into_par_iter()
                .map(|record| prepare_shared_block_copy_record(record, compression))
                .collect::<io::Result<Vec<_>>>()
        } else {
            pending
                .into_iter()
                .map(|record| prepare_shared_block_copy_record(record, compression))
                .collect::<io::Result<Vec<_>>>()
        }?;
        self.shared_block_preparation_metrics.batch_count = self
            .shared_block_preparation_metrics
            .batch_count
            .saturating_add(1);
        self.shared_block_preparation_metrics.parallel_batch_count = self
            .shared_block_preparation_metrics
            .parallel_batch_count
            .saturating_add(u64::from(parallel));
        self.shared_block_preparation_metrics.wall_seconds += started_at.elapsed().as_secs_f64();
        debug_assert_eq!(
            prepared
                .iter()
                .map(|record| record.raw_payload_bytes as usize)
                .sum::<usize>(),
            batch_raw_bytes,
        );
        for record in prepared {
            self.write_prepared_shared_block_copy_record(record)?;
        }
        Ok(())
    }

    pub(crate) fn write_prepared_shared_block_copy_record(
        &mut self,
        prepared: PreparedSharedBlockCopyRecord,
    ) -> io::Result<()> {
        let PreparedSharedBlockCopyRecord {
            object_kind,
            block_key,
            fragment_no,
            entry_count,
            raw_payload_bytes,
            stored_payload_bytes,
            payload_compression,
            stored_payload,
            recycled_payload,
            block_hash,
            preparation_seconds,
        } = prepared;
        self.write_all(&10i16.to_be_bytes())?;
        write_pg_binary_copy_field(self, &block_hash)?;
        write_pg_binary_copy_i16_field(self, PTG2_V3_SHARED_BLOCK_FORMAT_VERSION)?;
        write_pg_binary_copy_field(self, object_kind.as_bytes())?;
        write_pg_binary_copy_i64_field(self, block_key)?;
        write_pg_binary_copy_i32_field(self, fragment_no)?;
        write_pg_binary_copy_i64_field(self, entry_count)?;
        write_pg_binary_copy_field(self, payload_compression.as_bytes())?;
        write_pg_binary_copy_i64_field(self, raw_payload_bytes)?;
        write_pg_binary_copy_i64_field(self, stored_payload_bytes)?;
        write_pg_binary_copy_field(self, &stored_payload)?;
        self.record_shared_block(SharedBlockCopyRecord {
            block_hash: &block_hash,
            object_kind,
            block_key,
            fragment_no,
            entry_count: u64::try_from(entry_count).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared block entry count cannot be negative",
                )
            })?,
            raw_payload_bytes: u64::try_from(raw_payload_bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared block raw payload cannot be negative",
                )
            })?,
            stored_payload_bytes: u64::try_from(stored_payload_bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared block stored payload cannot be negative",
                )
            })?,
            compressed: payload_compression != "none",
        })?;
        self.shared_block_preparation_metrics.record_count = self
            .shared_block_preparation_metrics
            .record_count
            .saturating_add(1);
        self.shared_block_preparation_metrics.raw_payload_bytes = self
            .shared_block_preparation_metrics
            .raw_payload_bytes
            .saturating_add(raw_payload_bytes as u64);
        let artifact_metrics = self
            .shared_block_preparation_metrics
            .artifacts
            .entry(object_kind.to_owned())
            .or_default();
        artifact_metrics.record_count = artifact_metrics.record_count.saturating_add(1);
        artifact_metrics.raw_payload_bytes = artifact_metrics
            .raw_payload_bytes
            .saturating_add(raw_payload_bytes as u64);
        artifact_metrics.worker_seconds += preparation_seconds;
        if let Some(payload) = recycled_payload {
            self.recycle_shared_block_payload_buffer(payload);
        } else {
            self.recycle_shared_block_payload_buffer(stored_payload);
        }
        Ok(())
    }
}

pub(crate) const PTG2_V3_SHARED_BLOCK_FORMAT_VERSION: i16 = 2;
pub(crate) const PTG2_V3_SHARED_BLOCK_HASH_DOMAIN: &[u8] = b"PTG2V3BLOCK\x01";

pub(crate) fn update_sha256_length_prefixed(hasher: &mut Sha256, value: &[u8]) -> io::Result<()> {
    let length = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "shared block hash field exceeds u32 length",
        )
    })?;
    hasher.update(length.to_be_bytes());
    hasher.update(value);
    Ok(())
}

pub(crate) fn shared_v3_block_hash(
    format_version: i16,
    object_kind: &str,
    codec: &str,
    payload: &[u8],
) -> io::Result<[u8; 32]> {
    if !(1..=i16::MAX).contains(&format_version) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "shared block format version is out of range",
        ));
    }
    let object_kind = object_kind.trim();
    let codec = codec.trim().to_ascii_lowercase();
    if object_kind.is_empty() || codec.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "shared block kind and codec are required",
        ));
    }
    let mut hasher = Sha256::new();
    hasher.update(PTG2_V3_SHARED_BLOCK_HASH_DOMAIN);
    hasher.update(format_version.to_be_bytes());
    update_sha256_length_prefixed(&mut hasher, object_kind.as_bytes())?;
    update_sha256_length_prefixed(&mut hasher, codec.as_bytes())?;
    update_sha256_length_prefixed(&mut hasher, payload)?;
    Ok(hasher.finalize().into())
}

pub(crate) fn write_serving_binary_copy_record_with_stats<W: SharedBlockCopyWriter>(
    writer: &mut W,
    target_format: ServingBinaryTargetCopyFormat,
    kind: &'static str,
    block_key: i32,
    block_no: usize,
    entry_count: usize,
    payload: &[u8],
) -> io::Result<()> {
    write_serving_binary_copy_record_with_i64_key_and_stats(
        writer,
        target_format,
        kind,
        i64::from(block_key),
        block_no,
        entry_count,
        payload,
    )
}

pub(crate) fn write_serving_binary_copy_record_with_i64_key_and_stats<W: SharedBlockCopyWriter>(
    writer: &mut W,
    _target_format: ServingBinaryTargetCopyFormat,
    kind: &'static str,
    block_key: i64,
    block_no: usize,
    entry_count: usize,
    payload: &[u8],
) -> io::Result<()> {
    writer.enqueue_shared_block(kind, block_key, block_no, entry_count, payload)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ServingBinaryV3BlockStats {
    pub(crate) logical_block_count: u64,
    pub(crate) copy_record_count: u64,
    pub(crate) entry_count: u64,
    pub(crate) stored_payload_bytes: u64,
    pub(crate) raw_payload_bytes: u64,
    pub(crate) compressed_records: u64,
}

impl ServingBinaryV3BlockStats {
    pub(crate) fn record_queued_payload(&mut self, raw_payload_bytes: usize) {
        self.copy_record_count = self.copy_record_count.saturating_add(1);
        self.raw_payload_bytes = self
            .raw_payload_bytes
            .saturating_add(raw_payload_bytes as u64);
    }

    pub(crate) fn hydrate_storage(
        &mut self,
        artifact_kind: &str,
        storage: SharedBlockArtifactStorage,
    ) -> io::Result<()> {
        if self.copy_record_count != storage.record_count
            || self.raw_payload_bytes != storage.raw_payload_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "PTG2 v3 {artifact_kind} deferred block accounting mismatch: expected {} records/{} raw bytes, prepared {} records/{} raw bytes",
                    self.copy_record_count,
                    self.raw_payload_bytes,
                    storage.record_count,
                    storage.raw_payload_bytes,
                ),
            ));
        }
        self.stored_payload_bytes = storage.stored_payload_bytes;
        self.compressed_records = storage.compressed_records;
        Ok(())
    }

    pub(crate) fn storage_summary(&self) -> Value {
        json!({
            "record_count": self.copy_record_count,
            "entry_count": self.entry_count,
            "stored_payload_bytes": self.stored_payload_bytes,
            "raw_payload_bytes": self.raw_payload_bytes,
            "compressed_records": self.compressed_records,
            "compressed_saved_bytes": self.raw_payload_bytes.saturating_sub(self.stored_payload_bytes),
        })
    }
}

pub(crate) struct ServingBinaryV3LogicalBlock<'a> {
    pub(crate) artifact_kind: &'static str,
    pub(crate) block_key: i32,
    pub(crate) entry_count: usize,
    pub(crate) payload: &'a [u8],
}

pub(crate) fn write_serving_binary_v3_logical_block<W: SharedBlockCopyWriter>(
    writer: &mut W,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    logical_block: ServingBinaryV3LogicalBlock<'_>,
    stats: &mut ServingBinaryV3BlockStats,
) -> io::Result<()> {
    if max_payload_bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PTG2 v3 block byte limit must be positive",
        ));
    }
    if logical_block.payload.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PTG2 v3 {} cannot emit an empty logical block",
                logical_block.artifact_kind
            ),
        ));
    }
    for (block_no, payload_fragment) in logical_block.payload.chunks(max_payload_bytes).enumerate()
    {
        write_serving_binary_copy_record_with_stats(
            writer,
            target_format,
            logical_block.artifact_kind,
            logical_block.block_key,
            block_no,
            if block_no == 0 {
                logical_block.entry_count
            } else {
                0
            },
            payload_fragment,
        )?;
        stats.record_queued_payload(payload_fragment.len());
    }
    stats.logical_block_count = stats.logical_block_count.saturating_add(1);
    stats.entry_count = stats
        .entry_count
        .saturating_add(logical_block.entry_count as u64);
    Ok(())
}

pub(crate) struct ServingBinaryV3SpoolBlock<'a> {
    pub(crate) artifact_kind: &'static str,
    pub(crate) block_key: i32,
    pub(crate) entry_count: usize,
    pub(crate) prefix: &'a [u8],
    pub(crate) spool_bytes: u64,
}

pub(crate) fn write_serving_binary_v3_spooled_logical_block<
    W: SharedBlockCopyWriter,
    R: Read + Seek,
>(
    writer: &mut W,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    logical_block: ServingBinaryV3SpoolBlock<'_>,
    spool: &mut R,
    stats: &mut ServingBinaryV3BlockStats,
) -> io::Result<u64> {
    if max_payload_bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PTG2 v3 block byte limit must be positive",
        ));
    }
    let total_payload_bytes = u64::try_from(logical_block.prefix.len())
        .ok()
        .and_then(|prefix_bytes| prefix_bytes.checked_add(logical_block.spool_bytes))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 spooled logical block byte count overflows u64",
            )
        })?;
    if total_payload_bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PTG2 v3 {} cannot emit an empty logical block",
                logical_block.artifact_kind
            ),
        ));
    }
    spool.seek(SeekFrom::Start(0))?;
    let mut prefix_offset = 0usize;
    let mut remaining_spool_bytes = logical_block.spool_bytes;
    let mut fragment = Vec::with_capacity(max_payload_bytes.min(1024 * 1024));
    let mut block_no = 0usize;
    while prefix_offset < logical_block.prefix.len() || remaining_spool_bytes > 0 {
        fragment.clear();
        let prefix_bytes = (logical_block.prefix.len() - prefix_offset).min(max_payload_bytes);
        fragment
            .extend_from_slice(&logical_block.prefix[prefix_offset..prefix_offset + prefix_bytes]);
        prefix_offset += prefix_bytes;
        let available = max_payload_bytes - fragment.len();
        let spool_fragment_bytes = usize::try_from(remaining_spool_bytes.min(available as u64))
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PTG2 v3 spool fragment byte count exceeds usize",
                )
            })?;
        if spool_fragment_bytes > 0 {
            let prior_length = fragment.len();
            fragment.resize(prior_length + spool_fragment_bytes, 0);
            spool.read_exact(&mut fragment[prior_length..])?;
            remaining_spool_bytes -= spool_fragment_bytes as u64;
        }
        write_serving_binary_copy_record_with_stats(
            writer,
            target_format,
            logical_block.artifact_kind,
            logical_block.block_key,
            block_no,
            if block_no == 0 {
                logical_block.entry_count
            } else {
                0
            },
            &fragment,
        )?;
        stats.record_queued_payload(fragment.len());
        block_no = block_no.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 spool fragment number overflows usize",
            )
        })?;
    }
    stats.logical_block_count = stats.logical_block_count.saturating_add(1);
    stats.entry_count = stats
        .entry_count
        .saturating_add(logical_block.entry_count as u64);
    Ok(logical_block.spool_bytes)
}

pub(crate) fn serving_binary_v3_block_key(
    source_key: i64,
    block_span: i64,
    name: &str,
) -> io::Result<i32> {
    if source_key < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PTG2 v3 {name} cannot be negative"),
        ));
    }
    i32::try_from(source_key / block_span).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PTG2 v3 {name} block key exceeds PostgreSQL integer range"),
        )
    })
}

pub(crate) fn serving_binary_v3_atom_key_bits(value: &str) -> io::Result<u8> {
    match value {
        "24" => Ok(ptg2_serving_binary_v3::ATOM_KEY_24_BITS),
        "32" => Ok(ptg2_serving_binary_v3::ATOM_KEY_32_BITS),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PTG2 v3 atom key width must be 24 or 32 bits",
        )),
    }
}

#[cfg(test)]
pub(crate) fn serving_binary_v3_configured_atom_key_bits(options: &[String]) -> io::Result<u8> {
    if options.len() > 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PTG2 v3 accepts at most one positional atom key width",
        ));
    }
    if let Some(value) = options.first() {
        return serving_binary_v3_atom_key_bits(value);
    }
    if let Ok(value) = env::var(PTG2_SERVING_BINARY_V3_ATOM_KEY_BITS_ENV) {
        return serving_binary_v3_atom_key_bits(value.trim());
    }
    if let Ok(value) = env::var(PTG2_SERVING_BINARY_V3_ATOM_COUNT_ENV) {
        let atom_count = value.trim().parse::<i64>().map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid PTG2 v3 atom count: {error}"),
            )
        })?;
        return ptg2_serving_binary_v3::select_atom_key_bits(atom_count);
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "PTG2 v3 atom key width requires <24|32>, {PTG2_SERVING_BINARY_V3_ATOM_KEY_BITS_ENV}, or {PTG2_SERVING_BINARY_V3_ATOM_COUNT_ENV}"
        ),
    ))
}

pub(crate) fn serving_binary_v3_validate_atom_key(
    atom_key: i64,
    atom_key_bits: u8,
) -> io::Result<()> {
    if !matches!(
        atom_key_bits,
        ptg2_serving_binary_v3::ATOM_KEY_24_BITS | ptg2_serving_binary_v3::ATOM_KEY_32_BITS
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PTG2 v3 atom key width must be 24 or 32 bits",
        ));
    }
    let maximum_key = (1_u64 << atom_key_bits) - 1;
    let normalized_key = u64::try_from(atom_key).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "PTG2 v3 atom_key cannot be negative",
        )
    })?;
    if normalized_key > maximum_key {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PTG2 v3 atom_key {atom_key} does not fit in {atom_key_bits} bits"),
        ));
    }
    Ok(())
}

pub(crate) fn serving_binary_v3_spill_directory() -> io::Result<PathBuf> {
    let base_directory = env::var_os("HLTHPRT_PTG2_MANIFEST_SPILL_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir);
    std::fs::create_dir_all(&base_directory)?;
    Ok(base_directory)
}

pub(crate) struct ServingBinaryV3ProviderCodeState {
    pub(crate) max_payload_bytes: usize,
    pub(crate) maximum_code_keys: Option<usize>,
    pub(crate) previous_pair: Option<(i64, i64)>,
    pub(crate) current_provider_key: Option<i64>,
    pub(crate) current_code_keys: Vec<i64>,
    pub(crate) current_block_key: Option<i32>,
    pub(crate) block_spool: File,
    pub(crate) block_spool_bytes: u64,
    pub(crate) block_provider_count: usize,
    pub(crate) block_stats: ServingBinaryV3BlockStats,
    pub(crate) row_count: u64,
    pub(crate) duplicate_pair_count: u64,
    pub(crate) code_count: u64,
    pub(crate) provider_set_count: u64,
    pub(crate) container_count: u64,
    pub(crate) sparse_container_count: u64,
    pub(crate) run_container_count: u64,
    pub(crate) bitmap_container_count: u64,
    pub(crate) maximum_code_keys_buffered: usize,
    pub(crate) scratch_bytes_read: u64,
    pub(crate) scratch_bytes_written: u64,
}

impl ServingBinaryV3ProviderCodeState {
    pub(crate) fn new(
        max_payload_bytes: usize,
        maximum_code_keys: Option<usize>,
    ) -> io::Result<Self> {
        if max_payload_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "provider-code payload limit must be positive",
            ));
        }
        Ok(Self {
            max_payload_bytes,
            maximum_code_keys,
            previous_pair: None,
            current_provider_key: None,
            current_code_keys: Vec::new(),
            current_block_key: None,
            block_spool: tempfile::tempfile_in(serving_binary_v3_spill_directory()?)?,
            block_spool_bytes: 0,
            block_provider_count: 0,
            block_stats: ServingBinaryV3BlockStats::default(),
            row_count: 0,
            duplicate_pair_count: 0,
            code_count: 0,
            provider_set_count: 0,
            container_count: 0,
            sparse_container_count: 0,
            run_container_count: 0,
            bitmap_container_count: 0,
            maximum_code_keys_buffered: 0,
            scratch_bytes_read: 0,
            scratch_bytes_written: 0,
        })
    }

    pub(crate) fn push<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        provider_set_key: i64,
        code_key: i64,
    ) -> io::Result<()> {
        self.row_count = self.row_count.saturating_add(1);
        if provider_set_key < 0 || code_key < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider_set_key and code_key cannot be negative",
            ));
        }
        if code_key > i64::from(i32::MAX) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 code_key must fit in a signed PostgreSQL integer",
            ));
        }
        let pair = (provider_set_key, code_key);
        if self.previous_pair.is_some_and(|previous| pair < previous) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider/code rows must be ordered by provider_set_key, code_key",
            ));
        }
        if self.previous_pair == Some(pair) {
            self.duplicate_pair_count = self.duplicate_pair_count.saturating_add(1);
            return Ok(());
        }
        if self
            .current_provider_key
            .is_some_and(|key| key != provider_set_key)
        {
            self.finish_provider(writer, target_format)?;
        }
        self.current_provider_key = Some(provider_set_key);
        if self
            .maximum_code_keys
            .is_some_and(|maximum| self.current_code_keys.len() >= maximum)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "one provider references more code keys than the finalizer dictionary",
            ));
        }
        self.current_code_keys.push(code_key);
        self.maximum_code_keys_buffered = self
            .maximum_code_keys_buffered
            .max(self.current_code_keys.len());
        self.previous_pair = Some(pair);
        self.code_count = self.code_count.saturating_add(1);
        Ok(())
    }

    pub(crate) fn finish_provider<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        let Some(provider_set_key) = self.current_provider_key.take() else {
            return Ok(());
        };
        let block_key = serving_binary_v3_block_key(
            provider_set_key,
            PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN,
            "provider_set_key",
        )?;
        if self
            .current_block_key
            .is_some_and(|current| current != block_key)
        {
            self.flush_block(writer, target_format)?;
        }
        self.current_block_key = Some(block_key);
        let code_keys = std::mem::take(&mut self.current_code_keys);
        let (code_payload, code_stats) =
            ptg2_serving_binary_v3::encode_sorted_provider_code_set(&code_keys)?;
        let block_start = i64::from(block_key)
            .checked_mul(PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PTG2 v3 provider block start overflows i64",
                )
            })?;
        let relative_key = u64::try_from(provider_set_key - block_start).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider key is outside its logical block",
            )
        })?;
        if relative_key >= PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider key is outside its logical block",
            ));
        }
        let mut entry_header = Vec::with_capacity(16);
        write_uvarint_to_vec(&mut entry_header, relative_key);
        write_uvarint_to_vec(&mut entry_header, code_payload.len() as u64);
        self.block_spool.write_all(&entry_header)?;
        self.block_spool.write_all(&code_payload)?;
        let entry_bytes = u64::try_from(entry_header.len())
            .ok()
            .and_then(|header_bytes| header_bytes.checked_add(code_payload.len() as u64))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PTG2 v3 provider-code block byte count overflows u64",
                )
            })?;
        self.block_spool_bytes =
            self.block_spool_bytes
                .checked_add(entry_bytes)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "PTG2 v3 provider-code block byte count overflows u64",
                    )
                })?;
        self.scratch_bytes_written = self.scratch_bytes_written.saturating_add(entry_bytes);
        self.block_provider_count = self.block_provider_count.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider-code block count overflows usize",
            )
        })?;
        self.provider_set_count = self.provider_set_count.saturating_add(1);
        self.container_count = self
            .container_count
            .saturating_add(code_stats.container_count as u64);
        self.sparse_container_count = self
            .sparse_container_count
            .saturating_add(code_stats.sparse_container_count as u64);
        self.run_container_count = self
            .run_container_count
            .saturating_add(code_stats.run_container_count as u64);
        self.bitmap_container_count = self
            .bitmap_container_count
            .saturating_add(code_stats.bitmap_container_count as u64);
        Ok(())
    }

    pub(crate) fn flush_block<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        if self.block_provider_count == 0 {
            return Ok(());
        }
        let block_key = self.current_block_key.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider block is missing its block key",
            )
        })?;
        self.block_spool.flush()?;
        let mut block_prefix = Vec::with_capacity(8);
        write_uvarint_to_vec(&mut block_prefix, self.block_provider_count as u64);
        let scratch_bytes_read = write_serving_binary_v3_spooled_logical_block(
            writer,
            target_format,
            self.max_payload_bytes,
            ServingBinaryV3SpoolBlock {
                artifact_kind: PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
                block_key,
                entry_count: self.block_provider_count,
                prefix: &block_prefix,
                spool_bytes: self.block_spool_bytes,
            },
            &mut self.block_spool,
            &mut self.block_stats,
        )?;
        self.scratch_bytes_read = self.scratch_bytes_read.saturating_add(scratch_bytes_read);
        self.block_spool.set_len(0)?;
        self.block_spool.seek(SeekFrom::Start(0))?;
        self.block_spool_bytes = 0;
        self.block_provider_count = 0;
        Ok(())
    }

    pub(crate) fn finish<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        self.finish_provider(writer, target_format)?;
        self.flush_block(writer, target_format)
    }
}

pub(crate) struct ServingBinaryV3PriceMembershipState {
    pub(crate) max_payload_bytes: usize,
    pub(crate) atom_key_bits: u8,
    pub(crate) previous_pair: Option<(i64, i64)>,
    pub(crate) current_price_key: Option<i64>,
    pub(crate) current_atom_keys: Vec<i64>,
    pub(crate) current_block_key: Option<i32>,
    pub(crate) memberships: Vec<(i64, Vec<i64>)>,
    pub(crate) block_stats: ServingBinaryV3BlockStats,
    pub(crate) row_count: u64,
    pub(crate) price_set_count: u64,
    pub(crate) maximum_price_key: Option<i64>,
}

impl ServingBinaryV3PriceMembershipState {
    pub(crate) fn new(max_payload_bytes: usize, atom_key_bits: u8) -> Self {
        Self {
            max_payload_bytes,
            atom_key_bits,
            previous_pair: None,
            current_price_key: None,
            current_atom_keys: Vec::new(),
            current_block_key: None,
            memberships: Vec::new(),
            block_stats: ServingBinaryV3BlockStats::default(),
            row_count: 0,
            price_set_count: 0,
            maximum_price_key: None,
        }
    }

    pub(crate) fn push<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        price_key: i64,
        atom_key: i64,
    ) -> io::Result<()> {
        if price_key < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price_key cannot be negative",
            ));
        }
        serving_binary_v3_validate_atom_key(atom_key, self.atom_key_bits)?;
        let pair = (price_key, atom_key);
        if self.previous_pair.is_some_and(|previous| pair < previous) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price/atom rows must be ordered by price_key, atom_key",
            ));
        }
        if self.current_price_key.is_some_and(|key| key != price_key) {
            self.finish_membership(writer, target_format)?;
        }
        self.current_price_key = Some(price_key);
        self.current_atom_keys.push(atom_key);
        self.previous_pair = Some(pair);
        self.row_count = self.row_count.saturating_add(1);
        self.maximum_price_key = Some(price_key);
        Ok(())
    }

    pub(crate) fn finish_membership<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        let Some(price_key) = self.current_price_key.take() else {
            return Ok(());
        };
        let block_key = serving_binary_v3_block_key(
            price_key,
            PTG2_SERVING_BINARY_PRICE_MEMBERSHIPS_V3_BLOCK_SPAN,
            "price_key",
        )?;
        if self
            .current_block_key
            .is_some_and(|current| current != block_key)
        {
            self.flush_block(writer, target_format)?;
        }
        self.current_block_key = Some(block_key);
        self.memberships
            .push((price_key, std::mem::take(&mut self.current_atom_keys)));
        self.price_set_count = self.price_set_count.saturating_add(1);
        Ok(())
    }

    pub(crate) fn flush_block<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        if self.memberships.is_empty() {
            return Ok(());
        }
        let block_key = self.current_block_key.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price membership block is missing its block key",
            )
        })?;
        let memberships = std::mem::take(&mut self.memberships);
        let block_payload =
            ptg2_serving_binary_v3::encode_price_memberships(&memberships, self.atom_key_bits)?;
        write_serving_binary_v3_logical_block(
            writer,
            target_format,
            self.max_payload_bytes,
            ServingBinaryV3LogicalBlock {
                artifact_kind: PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND,
                block_key,
                entry_count: memberships.len(),
                payload: &block_payload,
            },
            &mut self.block_stats,
        )
    }

    pub(crate) fn finish<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        self.finish_membership(writer, target_format)?;
        self.flush_block(writer, target_format)
    }
}

pub(crate) struct ServingBinaryV3PriceAtomState {
    pub(crate) max_payload_bytes: usize,
    pub(crate) atom_key_bits: u8,
    pub(crate) expected_atom_key: i64,
    pub(crate) current_block_key: Option<i32>,
    pub(crate) price_atoms: Vec<ptg2_serving_binary_v3::PriceAtomRecord>,
    pub(crate) block_stats: ServingBinaryV3BlockStats,
}

impl ServingBinaryV3PriceAtomState {
    pub(crate) fn new(max_payload_bytes: usize, atom_key_bits: u8) -> Self {
        Self {
            max_payload_bytes,
            atom_key_bits,
            expected_atom_key: 0,
            current_block_key: None,
            price_atoms: Vec::with_capacity(PTG2_SERVING_BINARY_PRICE_ATOMS_V3_BLOCK_SPAN as usize),
            block_stats: ServingBinaryV3BlockStats::default(),
        }
    }

    pub(crate) fn push<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        atom_key: i64,
        negotiated_rate: Option<String>,
        attribute_keys: Vec<Option<i64>>,
    ) -> io::Result<()> {
        if atom_key != self.expected_atom_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "PTG2 v3 atom keys must be dense and ordered from zero: expected {}, got {atom_key}",
                    self.expected_atom_key
                ),
            ));
        }
        serving_binary_v3_validate_atom_key(atom_key, self.atom_key_bits)?;
        if attribute_keys.len() != PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "PTG2 v3 price atom rows must have {PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT} attribute keys"
                ),
            ));
        }
        let block_key = serving_binary_v3_block_key(
            atom_key,
            PTG2_SERVING_BINARY_PRICE_ATOMS_V3_BLOCK_SPAN,
            "atom_key",
        )?;
        if self
            .current_block_key
            .is_some_and(|current| current != block_key)
        {
            self.flush_block(writer, target_format)?;
        }
        self.current_block_key = Some(block_key);
        self.price_atoms
            .push(ptg2_serving_binary_v3::PriceAtomRecord {
                negotiated_rate,
                attribute_keys,
            });
        self.expected_atom_key = self.expected_atom_key.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 atom key overflowed i64",
            )
        })?;
        Ok(())
    }

    pub(crate) fn flush_block<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        if self.price_atoms.is_empty() {
            return Ok(());
        }
        let block_key = self.current_block_key.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price atom block is missing its block key",
            )
        })?;
        let price_atoms = std::mem::take(&mut self.price_atoms);
        let block_payload = ptg2_serving_binary_v3::encode_price_atoms(&price_atoms)?;
        write_serving_binary_v3_logical_block(
            writer,
            target_format,
            self.max_payload_bytes,
            ServingBinaryV3LogicalBlock {
                artifact_kind: PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND,
                block_key,
                entry_count: price_atoms.len(),
                payload: &block_payload,
            },
            &mut self.block_stats,
        )
    }

    pub(crate) fn finish<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        self.flush_block(writer, target_format)
    }
}

#[cfg(test)]
pub(crate) fn write_serving_binary_v3_provider_codes_copy_from_pg_binary_reader<
    R: Read,
    W: Write,
>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
) -> io::Result<Value> {
    read_pg_binary_copy_header(reader)?;
    write_serving_binary_copy_header(writer, target_format)?;
    let mut state = ServingBinaryV3ProviderCodeState::new(max_payload_bytes, None)?;
    while let Some(fields) = read_pg_binary_copy_row(reader, 2, "PTG2 v3 provider codes")? {
        let provider_set_key = pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 0, "provider_set_key")?,
            "provider_set_key",
        )?;
        let code_key = pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 1, "code_key")?,
            "code_key",
        )?;
        state.push(writer, target_format, provider_set_key, code_key)?;
    }
    state.finish(writer, target_format)?;
    write_serving_binary_copy_trailer(writer, target_format)?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
        &mut state.block_stats,
    )?;
    writer.flush()?;
    Ok(json!({
        "name": "serving_binary_v3_provider_set_codes",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "encoder_kind": PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
        "artifact_kind": PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
        "row_count": state.row_count,
        "pair_count": state.code_count,
        "duplicate_pair_count": state.duplicate_pair_count,
        "provider_set_count": state.provider_set_count,
        "code_count": state.code_count,
        "container_count": state.container_count,
        "sparse_container_count": state.sparse_container_count,
        "run_container_count": state.run_container_count,
        "bitmap_container_count": state.bitmap_container_count,
        "block_span": PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN,
        "block_count": state.block_stats.logical_block_count,
        "copy_record_count": state.block_stats.copy_record_count,
        "block_bytes": max_payload_bytes,
        "byte_count": writer.byte_count(),
        "source_copy_format": "postgres_binary",
        "target_copy_format": target_format.label(),
        "storage": state.block_stats.storage_summary(),
    }))
}

pub(crate) fn write_serving_binary_v3_memberships_copy_from_pg_binary_reader<R: Read, W: Write>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    atom_key_bits: u8,
) -> io::Result<Value> {
    read_pg_binary_copy_header(reader)?;
    write_serving_binary_copy_header(writer, target_format)?;
    let mut state = ServingBinaryV3PriceMembershipState::new(max_payload_bytes, atom_key_bits);
    while let Some(fields) = read_pg_binary_copy_row(reader, 2, "PTG2 v3 price memberships")? {
        let price_key = pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 0, "price_key")?,
            "price_key",
        )?;
        let atom_key = pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 1, "atom_key")?,
            "atom_key",
        )?;
        state.push(writer, target_format, price_key, atom_key)?;
    }
    state.finish(writer, target_format)?;
    write_serving_binary_copy_trailer(writer, target_format)?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND,
        &mut state.block_stats,
    )?;
    writer.flush()?;
    Ok(json!({
        "name": "serving_binary_v3_price_set_atom_memberships",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "encoder_kind": PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND,
        "artifact_kind": PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND,
        "row_count": state.row_count,
        "price_set_count": state.price_set_count,
        "atom_reference_count": state.row_count,
        "maximum_price_key": state.maximum_price_key,
        "atom_key_bits": atom_key_bits,
        "atom_key_bytes": atom_key_bits / 8,
        "block_span": PTG2_SERVING_BINARY_PRICE_MEMBERSHIPS_V3_BLOCK_SPAN,
        "block_count": state.block_stats.logical_block_count,
        "copy_record_count": state.block_stats.copy_record_count,
        "block_bytes": max_payload_bytes,
        "byte_count": writer.byte_count(),
        "source_copy_format": "postgres_binary",
        "target_copy_format": target_format.label(),
        "storage": state.block_stats.storage_summary(),
    }))
}

pub(crate) fn write_serving_binary_v3_price_atoms_copy_from_pg_binary_reader<R: Read, W: Write>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    atom_key_bits: u8,
) -> io::Result<Value> {
    read_pg_binary_copy_header(reader)?;
    write_serving_binary_copy_header(writer, target_format)?;
    let mut state = ServingBinaryV3PriceAtomState::new(max_payload_bytes, atom_key_bits);
    while let Some(fields) = read_pg_binary_copy_row(reader, 9, "PTG2 v3 price atoms")? {
        let atom_key = pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 0, "atom_key")?,
            "atom_key",
        )?;
        let negotiated_rate = fields[1]
            .as_deref()
            .map(pg_binary_negotiated_rate)
            .transpose()?;
        let mut attribute_keys =
            Vec::with_capacity(PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT);
        for attribute_index in 0..PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT {
            attribute_keys.push(pg_binary_optional_nonnegative_i64(
                fields[attribute_index + 2].as_deref(),
                &format!("attribute_key_{}", attribute_index + 1),
            )?);
        }
        state.push(
            writer,
            target_format,
            atom_key,
            negotiated_rate,
            attribute_keys,
        )?;
    }
    state.finish(writer, target_format)?;
    write_serving_binary_copy_trailer(writer, target_format)?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND,
        &mut state.block_stats,
    )?;
    writer.flush()?;
    Ok(json!({
        "name": "serving_binary_v3_price_atoms",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "encoder_kind": PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND,
        "artifact_kind": PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND,
        "atom_count": state.expected_atom_key,
        "attribute_count": PTG2_SERVING_BINARY_PRICE_ATOM_V3_ATTRIBUTE_COUNT,
        "atom_key_bits": atom_key_bits,
        "atom_key_bytes": atom_key_bits / 8,
        "block_span": PTG2_SERVING_BINARY_PRICE_ATOMS_V3_BLOCK_SPAN,
        "block_count": state.block_stats.logical_block_count,
        "copy_record_count": state.block_stats.copy_record_count,
        "block_bytes": max_payload_bytes,
        "byte_count": writer.byte_count(),
        "source_copy_format": "postgres_binary",
        "target_copy_format": target_format.label(),
        "storage": state.block_stats.storage_summary(),
    }))
}

pub(crate) fn strict_v3_price_copy_stdio_usage() -> &'static str {
    "usage: ptg2_scanner --serving-binary-copy-from-key-copy-stdio \
<price_set_atom_memberships_v3|price_atoms_v3> <24|32>"
}

pub(crate) fn write_strict_v3_price_copy_from_pg_binary_stdio(
    kind: &str,
    options: &[String],
) -> io::Result<()> {
    if options.len() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            strict_v3_price_copy_stdio_usage(),
        ));
    }
    let atom_key_bits = serving_binary_v3_atom_key_bits(&options[0])?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = CountingWriter::new(BufWriter::new(stdout.lock()));
    let target_format = ServingBinaryTargetCopyFormat::SharedBinary;
    let summary = match kind {
        PTG2_SERVING_BINARY_PRICE_SET_ATOM_MEMBERSHIPS_V3_KIND => {
            write_serving_binary_v3_memberships_copy_from_pg_binary_reader(
                &mut reader,
                &mut writer,
                target_format,
                serving_binary_block_bytes(),
                atom_key_bits,
            )?
        }
        PTG2_SERVING_BINARY_PRICE_ATOMS_V3_KIND => {
            write_serving_binary_v3_price_atoms_copy_from_pg_binary_reader(
                &mut reader,
                &mut writer,
                target_format,
                serving_binary_block_bytes(),
                atom_key_bits,
            )?
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                strict_v3_price_copy_stdio_usage(),
            ));
        }
    };
    writeln!(io::stderr().lock(), "PTG2_SERVING_BINARY_COPY\t{summary}")
}
