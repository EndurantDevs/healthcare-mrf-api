use crate::*;

pub(crate) fn v3_code_dictionary_memory_estimate(
    inputs: &[V3FinalizerCodeDictionaryInput],
) -> io::Result<usize> {
    let source_bytes = inputs.iter().try_fold(0usize, |total, input| {
        let bytes = usize::try_from(input.bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary source bytes exceed addressable memory",
            )
        })?;
        total.checked_add(bytes).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary source byte estimate overflow",
            )
        })
    })?;
    let source_rows = inputs.iter().try_fold(0usize, |total, input| {
        let rows = usize::try_from(input.row_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary source rows exceed addressable memory",
            )
        })?;
        total.checked_add(rows).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary source row estimate overflow",
            )
        })
    })?;
    source_bytes
        .checked_mul(V3_FINALIZER_CODE_DICTIONARY_FILE_MEMORY_MULTIPLIER)
        .and_then(|bytes| {
            source_rows
                .checked_mul(V3_FINALIZER_CODE_DICTIONARY_MEMORY_BYTES_PER_SOURCE_ROW)
                .and_then(|row_bytes| bytes.checked_add(row_bytes))
        })
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary resident memory estimate overflow",
            )
        })
}

pub(crate) fn load_v3_code_dictionary(
    inputs: &[V3FinalizerCodeDictionaryInput],
) -> io::Result<(BTreeMap<[u8; 16], NaturalLeanCode>, u64, u64)> {
    let mut codes = BTreeMap::new();
    let mut source_rows = 0u64;
    let mut source_bytes = 0u64;
    for input in inputs {
        let actual_sha256 = sha256_file(&input.path)?;
        if actual_sha256 != input.sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "code dictionary content digest mismatch for {}: expected {}, got {}",
                    input.path.display(),
                    sha256_hex(&input.sha256),
                    sha256_hex(&actual_sha256),
                ),
            ));
        }
        let records = read_code_dictionary_exact(&input.path, input.row_count, input.bytes)?;
        if records.len() as u64 != input.row_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "code dictionary row count mismatch for {}: expected {}, got {}",
                    input.path.display(),
                    input.row_count,
                    records.len()
                ),
            ));
        }
        source_rows = source_rows.saturating_add(input.row_count);
        source_bytes = source_bytes.saturating_add(input.bytes);
        for code in records {
            if let Some(existing) = codes.get(&code.code_id) {
                if existing != &code {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "code identity collision has conflicting natural-lean tuples",
                    ));
                }
            } else {
                codes.insert(code.code_id, code);
            }
        }
    }
    Ok((codes, source_rows, source_bytes))
}

pub(crate) fn write_pg_binary_copy_nullable_field<W: Write>(
    writer: &mut W,
    field: Option<&[u8]>,
) -> io::Result<()> {
    match field {
        Some(field) => write_pg_binary_copy_field(writer, field),
        None => writer.write_all(&(-1i32).to_be_bytes()),
    }
}

pub(crate) fn update_support_text(hasher: &mut Sha256, value: &str) -> io::Result<()> {
    update_sha256_length_prefixed(hasher, value.as_bytes())
}

pub(crate) fn update_support_optional_text(
    hasher: &mut Sha256,
    value: Option<&str>,
) -> io::Result<()> {
    match value {
        None => {
            hasher.update([0]);
            Ok(())
        }
        Some(value) => {
            hasher.update([1]);
            update_support_text(hasher, value)
        }
    }
}

pub(crate) fn write_v3_code_dictionary_copy_row<W: Write>(
    writer: &mut W,
    code_key: i32,
    code: &NaturalLeanCode,
    rate_count: u64,
    digest: &mut Sha256,
) -> io::Result<()> {
    let rate_count_i64 = i64::try_from(rate_count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "code rate_count exceeds PostgreSQL int8",
        )
    })?;
    writer.write_all(&10i16.to_be_bytes())?;
    write_pg_binary_copy_i32_field(writer, code_key)?;
    write_pg_binary_copy_field(writer, &code.code_id)?;
    write_pg_binary_copy_field(writer, &code.coverage_scope_id)?;
    write_pg_binary_copy_nullable_field(
        writer,
        code.reported_code_system.as_deref().map(str::as_bytes),
    )?;
    write_pg_binary_copy_nullable_field(writer, code.reported_code.as_deref().map(str::as_bytes))?;
    write_pg_binary_copy_nullable_field(
        writer,
        code.negotiation_arrangement.as_deref().map(str::as_bytes),
    )?;
    write_pg_binary_copy_nullable_field(
        writer,
        code.billing_code_type_version.as_deref().map(str::as_bytes),
    )?;
    write_pg_binary_copy_nullable_field(writer, code.name.as_deref().map(str::as_bytes))?;
    write_pg_binary_copy_nullable_field(writer, code.description.as_deref().map(str::as_bytes))?;
    write_pg_binary_copy_i64_field(writer, rate_count_i64)?;
    digest.update(code_key.to_be_bytes());
    digest.update(code.code_id);
    digest.update(code.coverage_scope_id);
    update_support_optional_text(digest, code.reported_code_system.as_deref())?;
    update_support_optional_text(digest, code.reported_code.as_deref())?;
    update_support_optional_text(digest, code.negotiation_arrangement.as_deref())?;
    update_support_optional_text(digest, code.billing_code_type_version.as_deref())?;
    update_support_optional_text(digest, code.name.as_deref())?;
    update_support_optional_text(digest, code.description.as_deref())?;
    digest.update(rate_count.to_be_bytes());
    Ok(())
}

pub(crate) fn read_provider_identity_record<R: Read>(
    reader: &mut R,
) -> io::Result<Option<([u8; 16], u32)>> {
    let mut encoded = [0u8; PROVIDER_IDENTITY_RECORD_BYTES];
    if !read_exact_optional(reader, &mut encoded)? {
        return Ok(None);
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(&encoded[..16]);
    let provider_count = u32::from_be_bytes(encoded[16..].try_into().map_err(to_io_error)?);
    Ok(Some((id, provider_count)))
}

#[cfg(test)]
pub(crate) fn read_v3_price_key_map_by_key_record<R: Read>(
    reader: &mut R,
) -> io::Result<Option<(u32, [u8; GLOBAL_ID_BYTES])>> {
    let mut record = [0u8; V3_FINALIZER_PRICE_KEY_MAP_RECORD_BYTES];
    if !read_exact_optional(reader, &mut record)? {
        return Ok(None);
    }
    let price_key = u32::from_be_bytes(record[..4].try_into().map_err(to_io_error)?);
    let mut price_set_id = [0u8; GLOBAL_ID_BYTES];
    price_set_id.copy_from_slice(&record[4..]);
    Ok(Some((price_key, price_set_id)))
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct V3PriceKeyMapStageSummary {
    pub(crate) row_count: u64,
    pub(crate) input_bytes: u64,
    pub(crate) row_digest: [u8; 32],
}

pub(crate) fn load_v3_price_key_map_and_write_dictionary<W: Write>(
    input_path: &Path,
    expected_rows: u64,
    writer: &mut CountingWriter<W>,
) -> io::Result<(DenseIdentityMap, V3PriceKeyMapStageSummary, Value)> {
    let capacity = usize::try_from(expected_rows).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "price identity map exceeds usize",
        )
    })?;
    let mut map = DenseIdentityMap::with_capacity(capacity)?;
    let input_bytes = input_path.metadata()?.len();
    let mut reader = BufReader::new(File::open(input_path)?);
    read_pg_binary_copy_header(&mut reader)?;
    write_serving_binary_copy_header(writer, ServingBinaryTargetCopyFormat::SharedBinary)?;
    let mut dictionary_state =
        ServingBinaryV3PriceDictionaryState::new(V3_FINALIZER_HOT_BLOCK_BYTES)?;
    let mut row_count = 0u64;
    let mut digest = Sha256::new();
    digest.update(V3_FINALIZER_PRICE_KEY_MAP_HASH_DOMAIN);
    while let Some(fields) = read_pg_binary_copy_row(&mut reader, 2, "PTG2 v3 price-key map")? {
        if row_count >= expected_rows {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("PTG2 v3 price-key map exceeds its declared row count {expected_rows}"),
            ));
        }
        let price_set_id = serving_parse_global_id_binary(required_pg_binary_field(
            &fields,
            0,
            "price_set_global_id_128",
        )?)?;
        if is_zero_identity(&price_set_id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "price-key map contains a zero global identity",
            ));
        }
        let price_key = u32::try_from(pg_binary_nonnegative_int8(
            required_pg_binary_field(&fields, 1, "price_key")?,
            "price_key",
        )?)
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price-key map price_key exceeds u32",
            )
        })?;
        let expected_key = u32::try_from(row_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price-key map row count exceeds u32",
            )
        })?;
        if price_key != expected_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "PTG2 v3 price-key map keys must be dense and ordered from zero: expected {expected_key}, got {price_key}"
                ),
            ));
        }
        map.insert(
            price_set_id,
            DenseIdentityValue {
                key: price_key,
                auxiliary: 0,
            },
        )?;
        dictionary_state.push(
            writer,
            ServingBinaryTargetCopyFormat::SharedBinary,
            u64::from(price_key),
            price_set_id,
        )?;
        digest.update(price_set_id);
        digest.update(price_key.to_be_bytes());
        row_count = row_count.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "price-key map row count overflow",
            )
        })?;
    }
    let mut trailing = [0u8; 1];
    if reader.read(&mut trailing)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PTG2 v3 price-key map has bytes after its COPY trailer",
        ));
    }
    if row_count != expected_rows || map.len() as u64 != expected_rows {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "PTG2 v3 price-key map row count mismatch: expected {expected_rows}, got {row_count}"
            ),
        ));
    }
    dictionary_state.finish(writer, ServingBinaryTargetCopyFormat::SharedBinary)?;
    write_serving_binary_copy_trailer(writer, ServingBinaryTargetCopyFormat::SharedBinary)?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
        &mut dictionary_state.block_stats,
    )?;
    writer.flush()?;
    let dictionary_summary = serving_binary_v3_price_dictionary_summary(
        &dictionary_state,
        writer,
        ServingBinaryTargetCopyFormat::SharedBinary,
        V3_FINALIZER_HOT_BLOCK_BYTES,
        "postgres_binary_dense_price_key_v1",
    );
    Ok((
        map,
        V3PriceKeyMapStageSummary {
            row_count,
            input_bytes,
            row_digest: digest.finalize().into(),
        },
        dictionary_summary,
    ))
}

pub(crate) fn write_v3_provider_dictionary_copy(
    sorted_provider_path: &Path,
    output_path: &Path,
) -> io::Result<(u64, [u8; 32])> {
    let mut reader = BufReader::new(File::open(sorted_provider_path)?);
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output_path)?;
    let mut writer = BufWriter::new(file);
    let mut digest = Sha256::new();
    digest.update(V3_FINALIZER_PROVIDER_ROW_HASH_DOMAIN);
    let mut key = 0u64;
    write_pg_binary_copy_header(&mut writer)?;
    while let Some((provider_id, provider_count)) = read_provider_identity_record(&mut reader)? {
        let provider_key = i32::try_from(key).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider_set_key exceeds PostgreSQL int4",
            )
        })?;
        writer.write_all(&3i16.to_be_bytes())?;
        write_pg_binary_copy_i32_field(&mut writer, provider_key)?;
        write_pg_binary_copy_field(&mut writer, &provider_id)?;
        write_pg_binary_copy_i64_field(&mut writer, i64::from(provider_count))?;
        digest.update(provider_key.to_be_bytes());
        digest.update(provider_id);
        digest.update(provider_count.to_be_bytes());
        key = key.saturating_add(1);
    }
    write_pg_binary_copy_trailer(&mut writer)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok((key, digest.finalize().into()))
}

pub(crate) fn sha256_hex(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(value.len() * 2);
    for byte in value {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

pub(crate) fn v3_support_digest(
    code_digest: &[u8; 32],
    code_count: u64,
    provider_digest: &[u8; 32],
    provider_count: u64,
) -> io::Result<[u8; 32]> {
    let payload = BTreeMap::from([
        ("code_dictionary_digest", json!(sha256_hex(code_digest))),
        ("code_row_count", json!(code_count)),
        (
            "provider_set_dictionary_digest",
            json!(sha256_hex(provider_digest)),
        ),
        ("provider_set_row_count", json!(provider_count)),
    ]);
    let canonical = serde_json::to_vec(&payload).map_err(to_io_error)?;
    let mut digest = Sha256::new();
    digest.update(V3_FINALIZER_SUPPORT_HASH_DOMAIN);
    digest.update(canonical);
    Ok(digest.finalize().into())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AssignedV3Row {
    pub(crate) code_key: i32,
    pub(crate) provider_set_key: i32,
    pub(crate) provider_count: u64,
    pub(crate) price_key: u32,
    pub(crate) source_key: u32,
}

pub(crate) trait AssignedV3RowSource {
    fn next_row(&mut self) -> io::Result<Option<AssignedV3Row>>;
    fn source_copy_format(&self) -> &'static str;
}

pub(crate) struct V3StageWriteSummary {
    pub(crate) row_count: u64,
    pub(crate) code_count: u64,
    pub(crate) code_digest: [u8; 32],
}

pub(crate) fn is_zero_identity(value: &[u8; 16]) -> bool {
    value.iter().all(|byte| *byte == 0)
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct V3ScratchBytes {
    pub(crate) read: u64,
    pub(crate) written: u64,
}

impl V3ScratchBytes {
    pub(crate) fn add(&mut self, other: Self) {
        self.read = self.read.saturating_add(other.read);
        self.written = self.written.saturating_add(other.written);
    }
}

pub(crate) fn try_zeroed_u64_vec(len: usize, label: &str) -> io::Result<Vec<u64>> {
    let bytes = len.checked_mul(std::mem::size_of::<u64>()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{label} allocation size overflow"),
        )
    })?;
    let mut values = Vec::new();
    values.try_reserve_exact(len).map_err(|error| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!("unable to reserve {bytes} bytes for {label}: {error}"),
        )
    })?;
    values.resize(len, 0);
    Ok(values)
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct V3PreparedPartition {
    pub(crate) inputs: Vec<V3FinalizerPartitionInput>,
}

#[derive(Debug)]
pub(crate) struct V3AssignedPartition {
    pub(crate) partition: usize,
    pub(crate) assigned_paths: Vec<PathBuf>,
    pub(crate) row_count: u64,
    pub(crate) code_key_start: u32,
    pub(crate) code_rate_counts: Vec<u64>,
    pub(crate) sort_stats: MultiFileSortStats,
    pub(crate) elapsed_seconds: f64,
    pub(crate) scratch: V3ScratchBytes,
    pub(crate) sync_stats: ScratchSyncStats,
}

pub(crate) struct V3AssignmentContext<'a> {
    pub(crate) partition_count: usize,
    pub(crate) work_root: &'a Path,
    pub(crate) code_map: &'a DenseIdentityMap,
    pub(crate) code_partition_ranges: &'a [(u32, usize)],
    pub(crate) provider_map: &'a DenseIdentityMap,
    pub(crate) provider_key_count: usize,
    pub(crate) price_key_count: usize,
    pub(crate) price_map: &'a DenseIdentityMap,
    pub(crate) combined_provider_seen_words: &'a Mutex<Vec<u64>>,
    pub(crate) combined_price_seen_words: &'a Mutex<Vec<u64>>,
    pub(crate) assigned_record_limit: usize,
    pub(crate) consume_serving_inputs: bool,
    pub(crate) scratch_durability: ScratchDurability,
}

#[cfg(test)]
pub(crate) struct V3PartitionScanContext<'a> {
    pub(crate) partition_count: usize,
    pub(crate) price_key_count: usize,
    pub(crate) work_root: &'a Path,
    pub(crate) code_map: &'a DenseIdentityMap,
    pub(crate) code_partition_ranges: &'a [(u32, usize)],
    pub(crate) price_map: &'a DenseIdentityMap,
    pub(crate) combined_price_seen_words: &'a Mutex<Vec<u64>>,
    pub(crate) provider_sort_record_limit: usize,
}

pub(crate) fn build_v3_code_partition_ranges(
    code_dictionary: &BTreeMap<[u8; 16], NaturalLeanCode>,
    partition_count: usize,
) -> io::Result<Vec<(u32, usize)>> {
    let mut starts = vec![None; partition_count];
    let mut lengths = vec![0usize; partition_count];
    for (key, code_id) in code_dictionary.keys().enumerate() {
        let partition = ptg2_scanner::v3_runs::partition_for_code_id(code_id, partition_count)?;
        let key = u32::try_from(key)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "code_key exceeds uint32"))?;
        let start = starts[partition].get_or_insert(key);
        let expected_key = start
            .checked_add(u32::try_from(lengths[partition]).map_err(to_io_error)?)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "code_key overflow"))?;
        if key != expected_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary is not contiguous within leading-bit partitions",
            ));
        }
        lengths[partition] = lengths[partition].checked_add(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "partition code count overflow")
        })?;
    }
    Ok(starts
        .into_iter()
        .zip(lengths)
        .map(|(start, length)| (start.unwrap_or(0), length))
        .collect())
}

pub(crate) fn emit_v3_partition_progress(
    stage: &str,
    partition: usize,
    partition_count: usize,
    rows: u64,
    elapsed_seconds: f64,
    scratch: V3ScratchBytes,
) {
    eprintln!(
        "{}",
        json!({
            "type": "v3_finalizer_partition_progress",
            "stage": stage,
            "partition": partition,
            "partition_count": partition_count,
            "row_count": rows,
            "elapsed_seconds": elapsed_seconds,
            "scratch_bytes_read": scratch.read,
            "scratch_bytes_written": scratch.written,
        })
    );
}

pub(crate) fn build_v3_code_identity_map(
    code_dictionary: &BTreeMap<[u8; 16], NaturalLeanCode>,
) -> io::Result<DenseIdentityMap> {
    let mut map = DenseIdentityMap::with_capacity(code_dictionary.len())?;
    for (key, identity) in code_dictionary.keys().enumerate() {
        let key = u32::try_from(key)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "code_key exceeds uint32"))?;
        if key > i32::MAX as u32 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "code_key exceeds PostgreSQL int4",
            ));
        }
        map.insert(*identity, DenseIdentityValue { key, auxiliary: 0 })?;
    }
    Ok(map)
}

#[cfg(test)]
pub(crate) fn prepare_v3_partition(
    partition: usize,
    inputs: Vec<V3FinalizerPartitionInput>,
    context: &V3PartitionScanContext<'_>,
) -> io::Result<V3PreparedPartition> {
    let started_at = Instant::now();
    let partition_directory = context.work_root.join(format!("partition-{partition:03}"));
    std::fs::create_dir_all(&partition_directory)?;
    let provider_unsorted_path = partition_directory.join("providers.unsorted");
    let provider_spool_path = partition_directory.join("providers.sorted");
    let mut provider_spool = BufWriter::new(File::create(&provider_unsorted_path)?);
    let &(code_key_start, partition_code_count) = context
        .code_partition_ranges
        .get(partition)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing code partition"))?;
    if partition_code_count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving-run partition has rows but no code dictionary range",
        ));
    }
    let mut code_rate_counts =
        try_zeroed_u64_vec(partition_code_count, "partition code rate counts")?;
    let price_seen_word_count = context.price_key_count.checked_add(63).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "price coverage bitmap length overflow",
        )
    })? / 64;
    let mut price_seen_words =
        try_zeroed_u64_vec(price_seen_word_count, "partition price coverage bitmap")?;
    let mut row_count = 0u64;
    let mut source_bytes_read = 0u64;
    for input in &inputs {
        let mut reader = BufReader::new(File::open(&input.path)?);
        let mut input_digest = Sha256::new();
        let mut input_rows = 0u64;
        while let Some(record) = ServingRunRecord::read_from(&mut reader)? {
            input_digest.update(record.encode());
            let actual_partition = partition_for_record(&record, context.partition_count)?;
            if actual_partition != partition {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run record belongs to partition {actual_partition}, expected {partition}"
                    ),
                ));
            }
            if is_zero_identity(&record.provider_set_id) || is_zero_identity(&record.price_set_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run record is missing a provider-set or price-set identity",
                ));
            }
            let code = context.code_map.get(&record.code_id).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run code identity {} is absent from code dictionaries",
                        sha256_hex(&record.code_id)
                    ),
                )
            })?;
            let price = context.price_map.get(&record.price_set_id).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "source price-set ID {} is missing from the authoritative price-key map",
                        sha256_hex(&record.price_set_id)
                    ),
                )
            })?;
            let price_key = price.key as usize;
            if price_key >= context.price_key_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "assigned price key is outside the authoritative map",
                ));
            }
            price_seen_words[price_key / 64] |= 1u64 << (price_key % 64);
            provider_spool.write_all(&record.provider_set_id)?;
            provider_spool.write_all(&record.provider_count.to_be_bytes())?;
            let relative_code_key = code
                .key
                .checked_sub(code_key_start)
                .and_then(|value| usize::try_from(value).ok())
                .filter(|value| *value < code_rate_counts.len())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "code identity is outside its leading-bit partition range",
                    )
                })?;
            let count = &mut code_rate_counts[relative_code_key];
            *count = count.checked_add(1).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "code rate_count overflow")
            })?;
            row_count = row_count.checked_add(1).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "partition row_count overflow")
            })?;
            input_rows = input_rows.checked_add(1).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "input row_count overflow")
            })?;
        }
        if input_rows != input.row_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "serving run row count mismatch for {}: expected {}, got {input_rows}",
                    input.path.display(),
                    input.row_count
                ),
            ));
        }
        let actual_digest: [u8; 32] = input_digest.finalize().into();
        if actual_digest != input.sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "serving run content digest mismatch during identity scan for {}: expected {}, got {}",
                    input.path.display(),
                    sha256_hex(&input.sha256),
                    sha256_hex(&actual_digest),
                ),
            ));
        }
        source_bytes_read = source_bytes_read.saturating_add(input.bytes);
    }
    provider_spool.flush()?;
    provider_spool.get_ref().sync_all()?;
    drop(provider_spool);
    let expected_rows = inputs.iter().map(|input| input.row_count).sum::<u64>();
    if row_count != expected_rows {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "partition identity extraction changed the source multiset",
        ));
    }
    {
        let mut combined = context
            .combined_price_seen_words
            .lock()
            .map_err(|_| io::Error::other("combined price coverage bitmap mutex is poisoned"))?;
        if combined.len() != price_seen_words.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition price coverage bitmap length mismatch",
            ));
        }
        for (target, value) in combined.iter_mut().zip(price_seen_words) {
            *target |= value;
        }
    }
    let provider_bytes = row_count.saturating_mul(PROVIDER_IDENTITY_RECORD_BYTES as u64);
    let provider_sort_stats = external_sort_provider_identities(
        std::slice::from_ref(&provider_unsorted_path),
        &provider_spool_path,
        &partition_directory,
        context.provider_sort_record_limit,
    )?;
    if provider_sort_stats.input_records != row_count
        || provider_sort_stats.input_bytes != provider_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "partition provider-identity prefold changed its source population",
        ));
    }
    std::fs::remove_file(&provider_unsorted_path)?;
    let scratch = V3ScratchBytes {
        read: source_bytes_read
            .saturating_add(provider_sort_stats.input_bytes)
            .saturating_add(provider_sort_stats.spill_bytes),
        written: provider_bytes
            .saturating_add(provider_sort_stats.spill_bytes)
            .saturating_add(provider_sort_stats.output_bytes),
    };
    let elapsed_seconds = started_at.elapsed().as_secs_f64();
    emit_v3_partition_progress(
        "identity_scan",
        partition,
        context.partition_count,
        row_count,
        elapsed_seconds,
        scratch,
    );
    Ok(V3PreparedPartition { inputs })
}

pub(crate) fn build_v3_provider_identity_map(
    path: &Path,
    expected_rows: u64,
) -> io::Result<DenseIdentityMap> {
    let capacity = usize::try_from(expected_rows).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider identity map exceeds usize",
        )
    })?;
    let mut map = DenseIdentityMap::with_capacity(capacity)?;
    let mut reader = BufReader::new(File::open(path)?);
    let mut key = 0u32;
    while let Some((identity, provider_count)) = read_provider_identity_record(&mut reader)? {
        if key > i32::MAX as u32 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider_set_key exceeds PostgreSQL int4",
            ));
        }
        map.insert(
            identity,
            DenseIdentityValue {
                key,
                auxiliary: provider_count,
            },
        )?;
        key = key.checked_add(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "provider_set_key overflow")
        })?;
    }
    if u64::from(key) != expected_rows {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider identity map row count mismatch",
        ));
    }
    Ok(map)
}

pub(crate) fn validate_v3_provider_network_names_copy_field(field: &[u8]) -> io::Result<()> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider-set metadata contains a non-canonical network_names array",
        )
    };
    let mut decoded = Vec::with_capacity(field.len());
    let mut cursor = 0usize;
    while cursor < field.len() {
        let byte = field[cursor];
        if byte != b'\\' {
            decoded.push(byte);
            cursor += 1;
            continue;
        }
        let escaped = *field.get(cursor + 1).ok_or_else(invalid)?;
        decoded.push(match escaped {
            b'\\' => b'\\',
            b't' => b'\t',
            b'n' => b'\n',
            b'r' => b'\r',
            _ => return Err(invalid()),
        });
        cursor += 2;
    }
    if decoded.len() < 2 || decoded[0] != b'{' || decoded[decoded.len() - 1] != b'}' {
        return Err(invalid());
    }
    let mut values = Vec::new();
    cursor = 1;
    while cursor + 1 < decoded.len() {
        if decoded[cursor] != b'"' {
            return Err(invalid());
        }
        cursor += 1;
        let mut value = Vec::new();
        loop {
            let byte = *decoded.get(cursor).ok_or_else(invalid)?;
            match byte {
                b'\\' => {
                    let escaped = *decoded.get(cursor + 1).ok_or_else(invalid)?;
                    if escaped != b'\\' && escaped != b'"' {
                        return Err(invalid());
                    }
                    value.push(escaped);
                    cursor += 2;
                }
                b'"' => {
                    cursor += 1;
                    break;
                }
                0 => return Err(invalid()),
                _ => {
                    value.push(byte);
                    cursor += 1;
                }
            }
        }
        let value = std::str::from_utf8(&value).map_err(|_| invalid())?;
        if value.is_empty() {
            return Err(invalid());
        }
        values.push(value.to_owned());
        if cursor == decoded.len() - 1 {
            break;
        }
        if decoded.get(cursor) != Some(&b',') {
            return Err(invalid());
        }
        cursor += 1;
    }
    if cursor != decoded.len() - 1
        || values.windows(2).any(|pair| pair[0] >= pair[1])
        || pg_text_array_copy_field(&values).as_bytes() != field
    {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn stage_v3_provider_metadata(
    inputs: &[V3FinalizerProviderMetadataInput],
    unsorted_path: &Path,
    sorted_path: &Path,
    work_directory: &Path,
    sort_record_limit: usize,
) -> io::Result<MultiFileSortStats> {
    let mut writer = BufWriter::new(File::create(unsorted_path)?);
    let mut total_rows = 0u64;
    for input in inputs {
        let input_file = File::open(&input.path)?;
        if input_file.metadata()?.len() != input.bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider-set metadata content changed for source_key {}",
                    input.source_key
                ),
            ));
        }
        let mut reader = BufReader::new(input_file);
        let mut input_digest = Sha256::new();
        let mut input_bytes = 0u64;
        let mut line = Vec::new();
        let mut input_rows = 0u64;
        loop {
            line.clear();
            let bytes_read = reader.read_until(b'\n', &mut line)?;
            if bytes_read == 0 {
                break;
            }
            input_digest.update(&line);
            input_bytes = input_bytes.saturating_add(bytes_read as u64);
            if line.last() != Some(&b'\n') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata contains an unterminated row",
                ));
            }
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.iter().filter(|byte| **byte == b'\t').count() != 2 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata row must contain exactly three fields",
                ));
            }
            let mut fields = line.split(|byte| *byte == b'\t');
            let provider_id_field = fields.next().unwrap_or_default();
            let provider_count_field = fields.next().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata row is missing provider_count",
                )
            })?;
            let network_names_field = fields.next().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata row is missing network_names",
                )
            })?;
            if network_names_field.is_empty()
                || provider_count_field.is_empty()
                || !provider_count_field.iter().all(u8::is_ascii_digit)
                || (provider_count_field.len() > 1 && provider_count_field[0] == b'0')
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata contains non-canonical fields",
                ));
            }
            validate_v3_provider_network_names_copy_field(network_names_field)?;
            let provider_id = global_id_from_hex_bytes(provider_id_field)?.0;
            if is_zero_identity(&provider_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata contains a zero provider identity",
                ));
            }
            let provider_count = std::str::from_utf8(provider_count_field)
                .map_err(to_io_error)?
                .parse::<u32>()
                .map_err(to_io_error)?;
            writer.write_all(&provider_id)?;
            writer.write_all(&provider_count.to_be_bytes())?;
            input_rows = input_rows.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider-set metadata row count overflows u64",
                )
            })?;
        }
        if input_rows != input.row_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider-set metadata row count mismatch for source_key {}: expected {}, got {input_rows}",
                    input.source_key, input.row_count
                ),
            ));
        }
        let actual_digest: [u8; 32] = input_digest.finalize().into();
        if input_bytes != input.bytes || actual_digest != input.sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider-set metadata content changed for source_key {}",
                    input.source_key
                ),
            ));
        }
        total_rows = total_rows.checked_add(input_rows).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-set metadata total row count overflows u64",
            )
        })?;
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    let provider_inputs = [unsorted_path.to_path_buf()];
    let stats = external_sort_provider_identities(
        &provider_inputs,
        sorted_path,
        work_directory,
        sort_record_limit,
    )?;
    if stats.input_records != total_rows
        || stats.input_bytes != total_rows.saturating_mul(PROVIDER_IDENTITY_RECORD_BYTES as u64)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider-set metadata staging changed its authenticated row population",
        ));
    }
    std::fs::remove_file(unsorted_path)?;
    Ok(stats)
}

pub(crate) fn write_v3_code_dictionary_copy(
    code_dictionary: &BTreeMap<[u8; 16], NaturalLeanCode>,
    partitions: &[V3AssignedPartition],
    code_copy_path: &Path,
) -> io::Result<V3StageWriteSummary> {
    let mut expected_code_key = 0usize;
    for partition in partitions {
        if partition.code_key_start as usize != expected_code_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition code-count ranges are not dense and contiguous",
            ));
        }
        expected_code_key = expected_code_key
            .checked_add(partition.code_rate_counts.len())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "partition code-count range overflow",
                )
            })?;
    }
    if expected_code_key != code_dictionary.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "code dictionary rate counts are incomplete",
        ));
    }
    let mut writer = BufWriter::new(
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(code_copy_path)?,
    );
    write_pg_binary_copy_header(&mut writer)?;
    let mut digest = Sha256::new();
    digest.update(V3_FINALIZER_CODE_ROW_HASH_DOMAIN);
    let mut row_count = 0u64;
    let mut rate_counts = partitions
        .iter()
        .flat_map(|partition| partition.code_rate_counts.iter().copied());
    for (key, code) in code_dictionary.values().enumerate() {
        let rate_count = rate_counts.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary rate counts ended early",
            )
        })?;
        if rate_count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "code dictionary rate counts contain an unused code",
            ));
        }
        let code_key = i32::try_from(key).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code_key exceeds PostgreSQL int4",
            )
        })?;
        write_v3_code_dictionary_copy_row(&mut writer, code_key, code, rate_count, &mut digest)?;
        row_count = row_count.saturating_add(rate_count);
    }
    if rate_counts.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "code dictionary rate counts contain trailing entries",
        ));
    }
    write_pg_binary_copy_trailer(&mut writer)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(V3StageWriteSummary {
        row_count,
        code_count: code_dictionary.len() as u64,
        code_digest: digest.finalize().into(),
    })
}

#[cfg(test)]
pub(crate) fn pg_binary_i16(field: &[u8], name: &str) -> io::Result<i16> {
    if field.len() != 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("PostgreSQL binary field {name} must contain int2"),
        ));
    }
    Ok(i16::from_be_bytes(field.try_into().map_err(to_io_error)?))
}

#[cfg(test)]
pub(crate) fn summarize_shared_block_copy(path: &Path) -> io::Result<Value> {
    let mut reader = BufReader::new(File::open(path)?);
    read_pg_binary_copy_header(&mut reader)?;
    let mut row_count = 0u64;
    let mut entry_count = 0u64;
    let mut raw_bytes = 0u64;
    let mut stored_bytes = 0u64;
    let mut artifact_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut digest = Sha256::new();
    digest.update(b"PTG2V3FINALBLOCKS\x01");
    while let Some(fields) = read_pg_binary_copy_row(&mut reader, 10, "v3 shared blocks")? {
        let block_hash = required_pg_binary_field(&fields, 0, "block_hash")?;
        if block_hash.len() != 32 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shared block hash must contain 32 bytes",
            ));
        }
        let format_version = pg_binary_i16(
            required_pg_binary_field(&fields, 1, "format_version")?,
            "format_version",
        )?;
        let object_kind = std::str::from_utf8(required_pg_binary_field(&fields, 2, "object_kind")?)
            .map_err(to_io_error)?;
        let block_key = pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 3, "block_key")?,
            "block_key",
        )?;
        let fragment_no = pg_binary_nonnegative_i32(
            required_pg_binary_field(&fields, 4, "fragment_no")?,
            "fragment_no",
        )?;
        let block_entry_count = pg_binary_u64(
            required_pg_binary_field(&fields, 5, "entry_count")?,
            "entry_count",
        )?;
        let codec = std::str::from_utf8(required_pg_binary_field(&fields, 6, "codec")?)
            .map_err(to_io_error)?;
        let block_raw_bytes = pg_binary_u64(
            required_pg_binary_field(&fields, 7, "raw_byte_count")?,
            "raw_byte_count",
        )?;
        let block_stored_bytes = pg_binary_u64(
            required_pg_binary_field(&fields, 8, "stored_byte_count")?,
            "stored_byte_count",
        )?;
        let payload = required_pg_binary_field(&fields, 9, "payload")?;
        if block_stored_bytes != payload.len() as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shared block stored byte count does not match payload",
            ));
        }
        let decoded_bytes = match codec {
            "none" => payload.len() as u64,
            "zlib" => {
                let mut decoder = ZlibDecoder::new(payload);
                io::copy(&mut decoder, &mut io::sink())?
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported shared block codec {codec:?}"),
                ));
            }
        };
        if decoded_bytes != block_raw_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shared block raw byte count does not match decoded payload",
            ));
        }
        let expected_hash = shared_v3_block_hash(format_version, object_kind, codec, payload)?;
        if block_hash != expected_hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shared block hash mismatch",
            ));
        }
        if matches!(
            object_kind,
            PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND
                | PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND
                | PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND
                | PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND
        ) && block_raw_bytes > V3_FINALIZER_HOT_BLOCK_BYTES as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("hot shared block {object_kind} exceeds 64 KiB"),
            ));
        }
        digest.update(block_hash);
        update_sha256_length_prefixed(&mut digest, object_kind.as_bytes())?;
        digest.update(block_key.to_be_bytes());
        digest.update(fragment_no.to_be_bytes());
        digest.update(block_entry_count.to_be_bytes());
        *artifact_counts.entry(object_kind.to_owned()).or_insert(0) += 1;
        row_count = row_count.saturating_add(1);
        entry_count = entry_count.saturating_add(block_entry_count);
        raw_bytes = raw_bytes.saturating_add(block_raw_bytes);
        stored_bytes = stored_bytes.saturating_add(block_stored_bytes);
    }
    let mut trailing = [0u8; 1];
    if reader.read(&mut trailing)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shared block COPY has trailing bytes",
        ));
    }
    Ok(json!({
        "path": path.file_name().and_then(|value| value.to_str()).unwrap_or_default(),
        "copy_format": "postgresql_binary_copy",
        "field_count": 10,
        "fields": ["block_hash", "format_version", "object_kind", "block_key", "fragment_no", "entry_count", "codec", "raw_byte_count", "stored_byte_count", "payload"],
        "mapping_identity_fields": ["object_kind", "block_key", "fragment_no", "entry_count", "block_hash"],
        "snapshot_key_included": false,
        "copy_bytes": path.metadata()?.len(),
        "copy_sha256": sha256_hex(&sha256_file(path)?),
        "row_count": row_count,
        "entry_count": entry_count,
        "raw_payload_bytes": raw_bytes,
        "stored_payload_bytes": stored_bytes,
        "block_hash_digest": sha256_hex(&digest.finalize()),
        "artifact_record_counts": artifact_counts,
    }))
}

pub(crate) fn accumulate_sort_stats(total: &mut MultiFileSortStats, value: MultiFileSortStats) {
    total.input_file_count = total
        .input_file_count
        .saturating_add(value.input_file_count);
    total.input_records = total.input_records.saturating_add(value.input_records);
    total.unique_records = total.unique_records.saturating_add(value.unique_records);
    total.duplicate_records = total
        .duplicate_records
        .saturating_add(value.duplicate_records);
    total.input_bytes = total.input_bytes.saturating_add(value.input_bytes);
    total.spill_bytes = total.spill_bytes.saturating_add(value.spill_bytes);
    total.chunk_count = total.chunk_count.saturating_add(value.chunk_count);
    total.output_bytes = total.output_bytes.saturating_add(value.output_bytes);
    total.final_copy_bytes = total
        .final_copy_bytes
        .saturating_add(value.final_copy_bytes);
}

pub(crate) fn sort_stats_payload(stats: MultiFileSortStats) -> Value {
    json!({
        "input_file_count": stats.input_file_count,
        "input_records": stats.input_records,
        "unique_records": stats.unique_records,
        "duplicate_records": stats.duplicate_records,
        "input_bytes": stats.input_bytes,
        "spill_bytes": stats.spill_bytes,
        "chunk_count": stats.chunk_count,
        "output_bytes": stats.output_bytes,
        "final_copy_bytes": stats.final_copy_bytes,
    })
}

pub(crate) fn sync_counting_writer(
    writer: &mut CountingWriter<BufWriter<File>>,
    durability: ScratchDurability,
) -> io::Result<ScratchSyncStats> {
    writer.flush()?;
    let byte_count = writer.inner.get_ref().metadata()?.len();
    if byte_count != writer.byte_count() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shared-block COPY byte count differs from flushed file length",
        ));
    }
    durability.sync_file(writer.inner.get_ref(), byte_count)
}

pub(crate) fn scratch_sync_stats_payload(stats: ScratchSyncStats) -> Value {
    json!({
        "sync_calls": stats.sync_calls,
        "sync_bytes": stats.sync_bytes,
        "sync_seconds": stats.sync_seconds,
        "sync_max_seconds": stats.sync_max_seconds,
        "skipped_sync_calls": stats.skipped_sync_calls,
        "skipped_sync_bytes": stats.skipped_sync_bytes,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct V3SortMemoryBudget {
    pub(crate) active_workers: usize,
    pub(crate) reserved_overhead_bytes: usize,
    pub(crate) payload_bytes: usize,
    pub(crate) bytes_per_active_worker: usize,
    pub(crate) single_sort_payload_bytes: usize,
    pub(crate) assigned_records_per_worker: usize,
}

pub(crate) fn v3_sort_memory_budget(
    total_sort_memory_bytes: usize,
    active_workers: usize,
) -> io::Result<V3SortMemoryBudget> {
    if active_workers == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "v3 finalizer must have at least one active worker",
        ));
    }
    let reserved_overhead_bytes = V3_FINALIZER_SORT_OVERHEAD_BYTES_PER_ACTIVE_WORKER
        .checked_mul(active_workers)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "v3 finalizer sort overhead estimate overflow",
            )
        })?;
    let payload_bytes = total_sort_memory_bytes
        .checked_sub(reserved_overhead_bytes)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "--total-sort-memory-bytes must reserve {V3_FINALIZER_SORT_OVERHEAD_BYTES_PER_ACTIVE_WORKER} bytes per active worker"
                ),
            )
        })?;
    let bytes_per_active_worker = payload_bytes / active_workers;
    let single_sort_payload_bytes = total_sort_memory_bytes
        .checked_sub(V3_FINALIZER_SORT_OVERHEAD_BYTES_PER_ACTIVE_WORKER)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "--total-sort-memory-bytes cannot reserve single-sort overhead",
            )
        })?;
    let assigned_records_per_worker = bytes_per_active_worker / V3_FINALIZER_ASSIGNED_BYTES;
    if assigned_records_per_worker == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "--total-sort-memory-bytes must provide at least {} bytes per active worker",
                V3_FINALIZER_ASSIGNED_BYTES.max(PROVIDER_IDENTITY_RECORD_BYTES)
            ),
        ));
    }
    Ok(V3SortMemoryBudget {
        active_workers,
        reserved_overhead_bytes,
        payload_bytes,
        bytes_per_active_worker,
        single_sort_payload_bytes,
        assigned_records_per_worker,
    })
}

pub(crate) fn finalize_v3_runs(options: &V3FinalizerOptions) -> io::Result<Value> {
    let started_at = Instant::now();
    let validation_started_at = Instant::now();
    let mut inputs = load_v3_finalizer_inputs(&options.manifest_paths)?;
    if options.consume_serving_inputs {
        preflight_owned_serving_inputs(options, &mut inputs)?;
    }
    let source_encoding = SourceEncoding {
        count: inputs.source_count,
        key_bits: inputs.source_key_bits,
        tagged_codec: inputs.tagged_codec,
    };
    let code_dictionary_memory_estimate =
        v3_code_dictionary_memory_estimate(&inputs.code_dictionaries)?;
    if code_dictionary_memory_estimate > options.identity_map_max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "code dictionary resident state requires {code_dictionary_memory_estimate} bytes, exceeding --identity-map-max-bytes {}",
                options.identity_map_max_bytes
            ),
        ));
    }
    let (code_dictionary, code_dictionary_source_rows, code_dictionary_source_bytes) =
        load_v3_code_dictionary(&inputs.code_dictionaries)?;
    let validation_seconds = validation_started_at.elapsed().as_secs_f64();
    let source_record_count = inputs
        .partitions
        .iter()
        .map(|input| input.row_count)
        .sum::<u64>();
    let source_run_bytes = inputs
        .partitions
        .iter()
        .map(|input| input.bytes)
        .sum::<u64>();
    let mut source_record_counts = BTreeMap::<u32, u64>::new();
    for input in &inputs.partitions {
        let count = source_record_counts.entry(input.source_key).or_insert(0);
        *count = count.saturating_add(input.row_count);
    }

    let work_parent = options
        .output_directory
        .parent()
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(work_parent)?;
    let work_directory = tempfile::Builder::new()
        .prefix("ptg2-v3-finalizer-work-")
        .tempdir_in(work_parent)?;
    let output = AtomicFinalizerDirectory::new(&options.output_directory)?;

    let partition_jobs = (0..inputs.partition_count)
        .filter_map(|partition| {
            let partition_inputs = inputs
                .partitions
                .iter()
                .filter(|input| input.partition == partition)
                .cloned()
                .collect::<Vec<_>>();
            (!partition_inputs.is_empty()).then_some((partition, partition_inputs))
        })
        .collect::<Vec<_>>();
    let active_workers = options.workers.min(partition_jobs.len().max(1));
    let sort_memory = v3_sort_memory_budget(options.total_sort_memory_bytes, active_workers)?;
    let worker_pool = rayon::ThreadPoolBuilder::new()
        .num_threads(active_workers)
        .thread_name(|index| format!("ptg2-v3-finalizer-{index:02}"))
        .build()
        .map_err(to_io_error)?;
    let grouped_payload_bytes = serving_binary_block_bytes();
    let encoder_workspace_max_bytes = v3_finalizer_encoder_workspace_max_bytes(
        grouped_payload_bytes,
        code_dictionary.len(),
        active_workers,
    )?;
    let code_map_estimate = DenseIdentityMap::estimated_memory_bytes(code_dictionary.len())?;
    let code_identity_peak_bytes = code_dictionary_memory_estimate
        .checked_add(code_map_estimate)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "code identity state memory estimate overflow",
            )
        })?;
    if code_identity_peak_bytes > options.identity_map_max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "code dictionary and immutable identity map require {code_identity_peak_bytes} bytes, exceeding --identity-map-max-bytes {}",
                options.identity_map_max_bytes
            ),
        ));
    }
    let code_map = Arc::new(build_v3_code_identity_map(&code_dictionary)?);
    let code_partition_ranges =
        build_v3_code_partition_ranges(&code_dictionary, inputs.partition_count)?;
    let code_count_bytes = code_dictionary
        .len()
        .checked_mul(std::mem::size_of::<u64>())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "partition code-count memory estimate overflow",
            )
        })?;
    let price_map_entries = usize::try_from(options.price_key_map_row_count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "price identity map exceeds usize",
        )
    })?;
    let price_map_bytes = DenseIdentityMap::estimated_memory_bytes(price_map_entries)?;
    let price_build_peak_bytes = code_dictionary_memory_estimate
        .checked_add(code_map.memory_bytes())
        .and_then(|value| value.checked_add(price_map_bytes))
        .and_then(|value| value.checked_add(encoder_workspace_max_bytes))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "price identity state memory estimate overflow",
            )
        })?;
    if price_build_peak_bytes > options.identity_map_max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "price dictionary build requires {price_build_peak_bytes} bytes, exceeding --identity-map-max-bytes {}",
                options.identity_map_max_bytes
            ),
        ));
    }
    let price_key_map_load_started_at = Instant::now();
    let price_blocks_path = output.path("shared_price_dictionary_blocks.copy");
    let price_blocks_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&price_blocks_path)?;
    let mut price_blocks_writer = CountingWriter::with_shared_block_preparation_batch(
        BufWriter::new(price_blocks_file),
        SharedBlockPreparationBatchLimits::finalizer_default(),
    )?;
    let (price_map, price_key_map_stage, price_dictionary_summary) = worker_pool.install(|| {
        load_v3_price_key_map_and_write_dictionary(
            &options.price_key_map_input,
            options.price_key_map_row_count,
            &mut price_blocks_writer,
        )
    })?;
    let price_copy_sync =
        sync_counting_writer(&mut price_blocks_writer, options.scratch_durability)?;
    let price_block_summary = price_blocks_writer.shared_block_summary(&price_blocks_path);
    drop(price_blocks_writer);
    let price_key_map_and_dictionary_seconds =
        price_key_map_load_started_at.elapsed().as_secs_f64();
    let price_dictionary_encode_seconds = price_key_map_and_dictionary_seconds;
    let price_map = Arc::new(price_map);
    #[cfg(any())]
    {
        let price_bitmap_bytes_per_worker = price_map_entries
            .saturating_add(63)
            .checked_div(64)
            .and_then(|words| words.checked_mul(std::mem::size_of::<u64>()))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "price coverage bitmap memory estimate overflow",
                )
            })?;
        let identity_scan_peak_bytes = code_dictionary_memory_estimate
            .checked_add(code_map.memory_bytes())
            .and_then(|value| value.checked_add(price_map.memory_bytes()))
            .and_then(|value| value.checked_add(code_count_bytes))
            .and_then(|value| {
                price_bitmap_bytes_per_worker
                    .checked_mul(active_workers.saturating_add(1))
                    .and_then(|bitmap_bytes| value.checked_add(bitmap_bytes))
            })
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "identity scan memory estimate overflow",
                )
            })?;
        if identity_scan_peak_bytes > options.identity_map_max_bytes {
            return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "identity scan maps and coverage bitmaps require {identity_scan_peak_bytes} bytes, exceeding --identity-map-max-bytes {}",
                options.identity_map_max_bytes
            ),
        ));
        }
        let combined_price_seen_words = Arc::new(Mutex::new(try_zeroed_u64_vec(
            price_map_entries.saturating_add(63) / 64,
            "combined price coverage bitmap",
        )?));
        let worker_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(active_workers)
            .thread_name(|index| format!("ptg2-v3-finalizer-{index:02}"))
            .build()
            .map_err(to_io_error)?;
        let identity_scan_started_at = Instant::now();
        let mut prepared_partitions = {
            let scan_context = V3PartitionScanContext {
                partition_count: inputs.partition_count,
                price_key_count: price_map_entries,
                work_root: work_directory.path(),
                code_map: code_map.as_ref(),
                code_partition_ranges: &code_partition_ranges,
                price_map: price_map.as_ref(),
                combined_price_seen_words: combined_price_seen_words.as_ref(),
                provider_sort_record_limit: sort_memory.assigned_records_per_worker,
            };
            worker_pool.install(|| {
                partition_jobs
                    .into_par_iter()
                    .map(|(partition, partition_inputs)| {
                        prepare_v3_partition(partition, partition_inputs, &scan_context)
                    })
                    .collect::<io::Result<Vec<_>>>()
            })?
        };
        prepared_partitions.sort_by_key(|partition| partition.partition);
        let mut preparation_scratch = V3ScratchBytes::default();
        for prepared in &prepared_partitions {
            preparation_scratch.add(prepared.scratch);
        }
        if prepared_partitions
            .iter()
            .map(|partition| partition.row_count)
            .sum::<u64>()
            != source_record_count
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "serving run source metadata does not match identity-scan inputs",
            ));
        }
        let price_seen_words = combined_price_seen_words
            .lock()
            .map_err(|_| io::Error::other("combined price coverage bitmap mutex is poisoned"))?;
        if let Some(missing_price_key) = (0..price_map_entries)
            .find(|key| price_seen_words[*key / 64] & (1u64 << (*key % 64)) == 0)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "authoritative price-key map contains unused price key {missing_price_key}"
                ),
            ));
        }
        drop(price_seen_words);
        drop(combined_price_seen_words);
        let identity_scan_seconds = identity_scan_started_at.elapsed().as_secs_f64();

        let identity_sort_started_at = Instant::now();
        let provider_sorted_path = work_directory.path().join("providers.sorted");
        let provider_spool_paths = prepared_partitions
            .iter()
            .map(|partition| partition.provider_spool_path.clone())
            .collect::<Vec<_>>();
        let provider_merge_stats =
            merge_sorted_provider_identities(&provider_spool_paths, &provider_sorted_path)?;
        let provider_prefold_input_records = prepared_partitions
            .iter()
            .map(|partition| partition.provider_sort_stats.input_records)
            .sum::<u64>();
        let provider_prefold_input_bytes = prepared_partitions
            .iter()
            .map(|partition| partition.provider_sort_stats.input_bytes)
            .sum::<u64>();
        let provider_prefold_spill_bytes = prepared_partitions
            .iter()
            .map(|partition| partition.provider_sort_stats.spill_bytes)
            .sum::<u64>();
        let provider_prefold_chunk_count = prepared_partitions
            .iter()
            .map(|partition| partition.provider_sort_stats.chunk_count)
            .sum::<u64>();
        if provider_prefold_input_records != source_record_count
            || provider_prefold_input_bytes
                != source_record_count.saturating_mul(PROVIDER_IDENTITY_RECORD_BYTES as u64)
            || provider_merge_stats.input_records
                != prepared_partitions
                    .iter()
                    .map(|partition| partition.provider_sort_stats.unique_records)
                    .sum::<u64>()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition provider-identity prefold did not preserve its complete source contract",
            ));
        }
        let provider_sort_stats = MultiFileSortStats {
            input_file_count: prepared_partitions.len() as u64,
            input_records: provider_prefold_input_records,
            unique_records: provider_merge_stats.unique_records,
            duplicate_records: provider_prefold_input_records
                .saturating_sub(provider_merge_stats.unique_records),
            input_bytes: provider_prefold_input_bytes,
            spill_bytes: provider_prefold_spill_bytes,
            chunk_count: provider_prefold_chunk_count,
            output_bytes: provider_merge_stats.output_bytes,
            final_copy_bytes: provider_merge_stats.final_copy_bytes,
        };
        let provider_map_entries =
            usize::try_from(provider_sort_stats.unique_records).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider identity map exceeds usize",
                )
            })?;
        let provider_map_bytes = DenseIdentityMap::estimated_memory_bytes(provider_map_entries)?;
        let provider_projection_max_bytes =
            v3_finalizer_provider_projection_max_bytes(provider_map_entries)?;
        let provider_projection_dense_index_bytes = provider_map_entries
            .checked_mul(std::mem::size_of::<Option<ServingBinaryV3ProviderProjection>>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "dense provider projection index memory estimate overflow",
                )
            })?;
        let grouped_payload_bytes = serving_binary_block_bytes();
        let encoder_workspace_max_bytes = v3_finalizer_encoder_workspace_max_bytes(
            grouped_payload_bytes,
            code_map.len(),
            active_workers,
        )?;
        let estimated_resident_state_without_provider_code_bitmap_bytes =
            code_dictionary_memory_estimate
                .checked_add(code_map.memory_bytes())
                .and_then(|value| value.checked_add(provider_map_bytes))
                .and_then(|value| value.checked_add(price_map.memory_bytes()))
                .and_then(|value| value.checked_add(code_count_bytes))
                .and_then(|value| value.checked_add(provider_projection_max_bytes))
                .and_then(|value| value.checked_add(encoder_workspace_max_bytes))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "finalizer resident-state memory estimate overflow",
                    )
                })?;
        if estimated_resident_state_without_provider_code_bitmap_bytes
            > options.identity_map_max_bytes
        {
            return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "identity maps, bounded provider projections, and encoder workspace require {estimated_resident_state_without_provider_code_bitmap_bytes} bytes, exceeding --identity-map-max-bytes {}",
                options.identity_map_max_bytes
            ),
        ));
        }
        let provider_code_bitmap_candidate_bytes =
            provider_code_bitmap_layout_bytes(provider_map_entries, code_map.len())
                .ok()
                .map(|(_, bytes)| bytes);
        let provider_code_bitmap_remaining_identity_bytes = options
            .identity_map_max_bytes
            .saturating_sub(estimated_resident_state_without_provider_code_bitmap_bytes);
        let provider_code_bitmap_maximum_bytes = V3_FINALIZER_PROVIDER_CODE_BITMAP_MAX_BYTES
            .min(provider_code_bitmap_remaining_identity_bytes);
        let provider_code_bitmap_charged_bytes = provider_code_bitmap_candidate_bytes
            .filter(|bytes| *bytes <= provider_code_bitmap_maximum_bytes)
            .unwrap_or(0);
        let estimated_resident_state_bytes =
            estimated_resident_state_without_provider_code_bitmap_bytes
                .checked_add(provider_code_bitmap_charged_bytes)
                .ok_or_else(|| {
                    io::Error::new(
                    io::ErrorKind::InvalidData,
                    "finalizer resident-state memory estimate with provider-code bitmap overflow",
                )
                })?;
        let provider_map = Arc::new(build_v3_provider_identity_map(
            &provider_sorted_path,
            provider_sort_stats.unique_records,
        )?);
        let identity_sort_seconds = identity_sort_started_at.elapsed().as_secs_f64();

        let stage_started_at = Instant::now();
        let code_copy_path = output.path("code_dictionary.copy");
        let stage_summary =
            write_v3_code_dictionary_copy(&code_dictionary, &prepared_partitions, &code_copy_path)?;
        if stage_summary.row_count != source_record_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition code counts do not preserve the source multiset",
            ));
        }
        let provider_dictionary_path = output.path("provider_set_dictionary.copy");
        let (provider_dictionary_rows, provider_digest) =
            write_v3_provider_dictionary_copy(&provider_sorted_path, &provider_dictionary_path)?;
        if provider_dictionary_rows != provider_sort_stats.unique_records {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider dictionary output count mismatch",
            ));
        }
        for prepared in &mut prepared_partitions {
            prepared.code_rate_counts = Vec::new();
        }
        let stage_seconds = stage_started_at.elapsed().as_secs_f64();

        let assignment_started_at = Instant::now();
        let mut assigned_partitions = worker_pool.install(|| {
            prepared_partitions
                .par_iter()
                .map(|prepared| {
                    assign_v3_partition(
                        prepared,
                        inputs.partition_count,
                        sort_memory.assigned_records_per_worker,
                        &code_map,
                        &provider_map,
                        &price_map,
                    )
                })
                .collect::<io::Result<Vec<_>>>()
        })?;
        assigned_partitions.sort_by_key(|partition| partition.partition);
        let mut assigned_sort_stats = MultiFileSortStats::default();
        let mut assignment_scratch = V3ScratchBytes::default();
        for assigned in &assigned_partitions {
            accumulate_sort_stats(&mut assigned_sort_stats, assigned.sort_stats);
            assignment_scratch.add(assigned.scratch);
        }
        if assigned_sort_stats.unique_records != stage_summary.row_count
            || assigned_sort_stats.input_records != stage_summary.row_count
            || assigned_partitions
                .iter()
                .map(|value| value.row_count)
                .sum::<u64>()
                != stage_summary.row_count
        {
            return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source serving-row multiset was not exactly preserved through partition-local assignment",
        ));
        }
        let assignment_seconds = assignment_started_at.elapsed().as_secs_f64();
    }

    let identity_sort_started_at = Instant::now();
    let provider_unsorted_path = work_directory.path().join("providers.unsorted");
    let provider_sorted_path = work_directory.path().join("providers.sorted");
    let provider_sort_stats = stage_v3_provider_metadata(
        &inputs.provider_metadata,
        &provider_unsorted_path,
        &provider_sorted_path,
        work_directory.path(),
        sort_memory.assigned_records_per_worker,
    )?;
    let provider_map_entries =
        usize::try_from(provider_sort_stats.unique_records).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider identity map exceeds usize",
            )
        })?;
    let provider_map_bytes = DenseIdentityMap::estimated_memory_bytes(provider_map_entries)?;
    let rate_schedule_observe = env_bool(
        RATE_SCHEDULE_OBSERVE_ENV,
        env_bool("HLTHPRT_PTG2_PROVIDER_GRAPH_V4", false),
    );
    let rate_schedule_observe_memory_charge_bytes = if rate_schedule_observe {
        rate_schedule_observe_memory_upper_bound_bytes(provider_map_entries)?
    } else {
        0
    };
    let identity_scan_seconds = 0.0;
    let preparation_scratch = V3ScratchBytes::default();

    let provider_projection_max_bytes =
        v3_finalizer_provider_projection_max_bytes(provider_map_entries)?;
    let provider_projection_dense_index_bytes = provider_map_entries
        .checked_mul(std::mem::size_of::<Option<ServingBinaryV3ProviderProjection>>())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "dense provider projection index memory estimate overflow",
            )
        })?;
    let provider_bitmap_bytes_per_worker = provider_map_entries
        .saturating_add(63)
        .checked_div(64)
        .and_then(|words| words.checked_mul(std::mem::size_of::<u64>()))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider coverage bitmap memory estimate overflow",
            )
        })?;
    let price_bitmap_bytes_per_worker = price_map_entries
        .saturating_add(63)
        .checked_div(64)
        .and_then(|words| words.checked_mul(std::mem::size_of::<u64>()))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "price coverage bitmap memory estimate overflow",
            )
        })?;
    let coverage_bitmap_peak_bytes = provider_bitmap_bytes_per_worker
        .checked_add(price_bitmap_bytes_per_worker)
        .and_then(|bytes| bytes.checked_mul(active_workers.saturating_add(1)))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "assignment coverage bitmap memory estimate overflow",
            )
        })?;
    let identity_scan_peak_bytes = code_dictionary_memory_estimate
        .checked_add(code_map.memory_bytes())
        .and_then(|value| value.checked_add(provider_map_bytes))
        .and_then(|value| value.checked_add(price_map.memory_bytes()))
        .and_then(|value| value.checked_add(code_count_bytes))
        .and_then(|value| value.checked_add(coverage_bitmap_peak_bytes))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "assignment identity-state memory estimate overflow",
            )
        })?;
    let estimated_resident_state_without_provider_code_bitmap_bytes = identity_scan_peak_bytes
        .checked_add(provider_projection_max_bytes)
        .and_then(|value| value.checked_add(encoder_workspace_max_bytes))
        .and_then(|value| value.checked_add(rate_schedule_observe_memory_charge_bytes))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "finalizer resident-state memory estimate overflow",
            )
        })?;
    if estimated_resident_state_without_provider_code_bitmap_bytes > options.identity_map_max_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "identity maps, coverage bitmaps, bounded provider projections, rate-schedule observation, and encoder workspace require {estimated_resident_state_without_provider_code_bitmap_bytes} bytes, exceeding --identity-map-max-bytes {}",
                options.identity_map_max_bytes
            ),
        ));
    }
    let provider_code_bitmap_candidate_bytes =
        provider_code_bitmap_layout_bytes(provider_map_entries, code_map.len())
            .ok()
            .map(|(_, bytes)| bytes);
    let provider_code_bitmap_remaining_identity_bytes = options
        .identity_map_max_bytes
        .saturating_sub(estimated_resident_state_without_provider_code_bitmap_bytes);
    let provider_code_bitmap_maximum_bytes = V3_FINALIZER_PROVIDER_CODE_BITMAP_MAX_BYTES
        .min(provider_code_bitmap_remaining_identity_bytes);
    let provider_code_bitmap_charged_bytes = provider_code_bitmap_candidate_bytes
        .filter(|bytes| *bytes <= provider_code_bitmap_maximum_bytes)
        .unwrap_or(0);
    let estimated_resident_state_bytes =
        estimated_resident_state_without_provider_code_bitmap_bytes
            .checked_add(provider_code_bitmap_charged_bytes)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "finalizer resident-state memory estimate with provider-code bitmap overflow",
                )
            })?;

    let provider_map = Arc::new(build_v3_provider_identity_map(
        &provider_sorted_path,
        provider_sort_stats.unique_records,
    )?);
    let identity_sort_seconds = identity_sort_started_at.elapsed().as_secs_f64();

    let combined_provider_seen_words = Arc::new(Mutex::new(try_zeroed_u64_vec(
        provider_map_entries.saturating_add(63) / 64,
        "combined provider coverage bitmap",
    )?));
    let combined_price_seen_words = Arc::new(Mutex::new(try_zeroed_u64_vec(
        price_map_entries.saturating_add(63) / 64,
        "combined price coverage bitmap",
    )?));
    let assignment_started_at = Instant::now();
    let mut assigned_partitions = {
        let assignment_context = V3AssignmentContext {
            partition_count: inputs.partition_count,
            work_root: work_directory.path(),
            code_map: code_map.as_ref(),
            code_partition_ranges: &code_partition_ranges,
            provider_map: provider_map.as_ref(),
            provider_key_count: provider_map_entries,
            price_key_count: price_map_entries,
            price_map: price_map.as_ref(),
            combined_provider_seen_words: combined_provider_seen_words.as_ref(),
            combined_price_seen_words: combined_price_seen_words.as_ref(),
            assigned_record_limit: sort_memory.assigned_records_per_worker,
            consume_serving_inputs: options.consume_serving_inputs,
            scratch_durability: options.scratch_durability,
        };
        worker_pool.install(|| {
            partition_jobs
                .into_par_iter()
                .map(|(partition, partition_inputs)| {
                    assign_v3_partition(partition, &partition_inputs, &assignment_context)
                })
                .collect::<io::Result<Vec<_>>>()
        })?
    };
    assigned_partitions.sort_by_key(|partition| partition.partition);
    let mut assigned_sort_stats = MultiFileSortStats::default();
    let mut assignment_scratch = V3ScratchBytes::default();
    let mut assigned_final_run_sync = ScratchSyncStats::default();
    for assigned in &assigned_partitions {
        accumulate_sort_stats(&mut assigned_sort_stats, assigned.sort_stats);
        assignment_scratch.add(assigned.scratch);
        assigned_final_run_sync.add(assigned.sync_stats);
    }
    if assigned_sort_stats.unique_records != source_record_count
        || assigned_sort_stats.input_records != source_record_count
        || assigned_partitions
            .iter()
            .map(|value| value.row_count)
            .sum::<u64>()
            != source_record_count
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source serving-row multiset was not exactly preserved through assignment",
        ));
    }
    let provider_seen_words = combined_provider_seen_words
        .lock()
        .map_err(|_| io::Error::other("combined provider coverage bitmap is poisoned"))?;
    if let Some(missing_provider_key) = (0..provider_map_entries)
        .find(|key| provider_seen_words[*key / 64] & (1u64 << (*key % 64)) == 0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "authenticated provider metadata contains unused provider key {missing_provider_key}"
            ),
        ));
    }
    drop(provider_seen_words);
    drop(combined_provider_seen_words);
    let price_seen_words = combined_price_seen_words
        .lock()
        .map_err(|_| io::Error::other("combined price coverage bitmap is poisoned"))?;
    if let Some(missing_price_key) =
        (0..price_map_entries).find(|key| price_seen_words[*key / 64] & (1u64 << (*key % 64)) == 0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("authoritative price-key map contains unused price key {missing_price_key}"),
        ));
    }
    drop(price_seen_words);
    drop(combined_price_seen_words);
    let assignment_seconds = assignment_started_at.elapsed().as_secs_f64();

    let stage_started_at = Instant::now();
    let code_copy_path = output.path("code_dictionary.copy");
    let stage_summary =
        write_v3_code_dictionary_copy(&code_dictionary, &assigned_partitions, &code_copy_path)?;
    if stage_summary.row_count != source_record_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "assignment code counts do not preserve the source multiset",
        ));
    }
    let provider_dictionary_path = output.path("provider_set_dictionary.copy");
    let (provider_dictionary_rows, provider_digest) =
        write_v3_provider_dictionary_copy(&provider_sorted_path, &provider_dictionary_path)?;
    if provider_dictionary_rows != provider_sort_stats.unique_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider dictionary output count mismatch",
        ));
    }
    for assigned in &mut assigned_partitions {
        assigned.code_rate_counts = Vec::new();
    }
    let stage_seconds = stage_started_at.elapsed().as_secs_f64();

    let serving_encode_started_at = Instant::now();
    let serving_blocks_path = output.path("shared_serving_blocks.copy");
    let serving_blocks_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&serving_blocks_path)?;
    let mut serving_blocks_writer = CountingWriter::with_shared_block_preparation_batch(
        BufWriter::new(serving_blocks_file),
        SharedBlockPreparationBatchLimits::finalizer_default(),
    )?;
    let assigned_partition_runs = assigned_partitions
        .iter()
        .map(|partition| partition.assigned_paths.clone())
        .collect::<Vec<_>>();
    let mut assigned_stream = AssignedFixedRecordStream::new_owned_partition_runs(
        assigned_partition_runs,
        assigned_sort_stats.unique_records,
    )?;
    let assigned_summary = worker_pool.install(|| {
        write_serving_binary_v3_assigned_rows_copy_with_provenance(
            &mut assigned_stream,
            &mut serving_blocks_writer,
            ServingBinaryTargetCopyFormat::SharedBinary,
            AssignedV3EncoderOptions {
                grouped_payload_bytes,
                hot_payload_bytes: V3_FINALIZER_HOT_BLOCK_BYTES,
                provider_code_sort_chunk_bytes: serving_binary_v3_provider_code_sort_chunk_bytes()
                    .min(sort_memory.single_sort_payload_bytes),
                provider_set_count: Some(provider_map_entries),
                provider_code_count: Some(code_map.len()),
                provider_code_bitmap_max_bytes: provider_code_bitmap_maximum_bytes,
                rate_schedule_observe,
                source: source_encoding,
            },
        )
    })?;
    let serving_copy_sync =
        sync_counting_writer(&mut serving_blocks_writer, options.scratch_durability)?;
    let serving_block_summary = serving_blocks_writer.shared_block_summary(&serving_blocks_path);
    drop(serving_blocks_writer);
    let serving_encode_seconds = serving_encode_started_at.elapsed().as_secs_f64();

    let audit_candidate_path = output.path("audit_candidates.bin");
    let distinct_serving_records = assigned_stream.distinct_record_count();
    let duplicate_serving_records = assigned_stream.duplicate_record_count();
    let audit_candidate_records = assigned_stream.audit_candidates()?;
    let mut audit_candidate_counts_by_source = BTreeMap::<u32, u64>::new();
    for candidate in audit_candidate_records {
        let count = audit_candidate_counts_by_source
            .entry(candidate.source_key)
            .or_insert(0);
        *count = count.saturating_add(1);
    }
    let audit_candidate_file = write_audit_candidate_file(
        &audit_candidate_path,
        assigned_sort_stats.unique_records,
        audit_candidate_records,
    )?;

    let encode_seconds = serving_encode_seconds + price_dictionary_encode_seconds;

    let support_digest = v3_support_digest(
        &stage_summary.code_digest,
        stage_summary.code_count,
        &provider_digest,
        provider_dictionary_rows,
    )?;
    let assigned_output_rows = assigned_summary
        .get("row_count")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "assigned encoder summary lacks row_count",
            )
        })?;
    if assigned_output_rows != stage_summary.row_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "assigned encoder did not preserve every source row",
        ));
    }
    let assigned_price_set_count = assigned_summary
        .get("price_set_count")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "assigned encoder summary lacks price_set_count",
            )
        })?;
    let dictionary_price_set_count = price_dictionary_summary
        .get("price_set_count")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "price dictionary encoder summary lacks price_set_count",
            )
        })?;
    if assigned_price_set_count != price_key_map_stage.row_count
        || dictionary_price_set_count != price_key_map_stage.row_count
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "encoded price-key bounds do not match the authoritative price-key map",
        ));
    }

    let provider_metadata_source_bytes = inputs
        .provider_metadata
        .iter()
        .map(|input| input.bytes)
        .sum::<u64>();
    let identity_scratch = V3ScratchBytes {
        read: provider_metadata_source_bytes
            .saturating_add(provider_sort_stats.input_bytes)
            .saturating_add(provider_sort_stats.spill_bytes)
            .saturating_add(provider_sort_stats.output_bytes.saturating_mul(2))
            .saturating_add(price_key_map_stage.input_bytes),
        written: provider_sort_stats
            .input_bytes
            .saturating_add(provider_sort_stats.spill_bytes)
            .saturating_add(provider_sort_stats.output_bytes),
    };
    let provider_code_scratch_read = assigned_summary
        .pointer("/provider_set_codes/scratch_bytes_read")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let provider_code_scratch_written = assigned_summary
        .pointer("/provider_set_codes/scratch_bytes_written")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let encoding_scratch = V3ScratchBytes {
        read: assigned_sort_stats
            .output_bytes
            .saturating_add(provider_code_scratch_read),
        written: provider_code_scratch_written,
    };
    let validation_scratch = V3ScratchBytes {
        read: inputs
            .manifest_bytes
            .saturating_add(code_dictionary_source_bytes.saturating_mul(2)),
        written: 0,
    };
    let mut total_scratch = V3ScratchBytes::default();
    for stage in [
        validation_scratch,
        preparation_scratch,
        identity_scratch,
        assignment_scratch,
        encoding_scratch,
    ] {
        total_scratch.add(stage);
    }
    let mut total_sync_stats = ScratchSyncStats::default();
    for category in [assigned_final_run_sync, price_copy_sync, serving_copy_sync] {
        total_sync_stats.add(category);
    }
    let Some(rate_schedule_observe_summary) =
        assigned_summary.get("rate_schedule_observe").cloned()
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "assigned encoder summary lacks rate-schedule observe status",
        ));
    };

    let summary = json!({
        "format": "ptg2_v3_direct_finalizer_v3",
        "storage_generation": REQUIRED_STORAGE_GENERATION,
        "cold_lookup_contract": REQUIRED_COLD_LOOKUP_CONTRACT,
        "shared_block_layout": REQUIRED_SHARED_BLOCK_LAYOUT,
        "output_directory": options.output_directory.display().to_string(),
        "input_manifest_count": options.manifest_paths.len(),
        "partition_count": inputs.partition_count,
        "source_count": inputs.source_count,
        "source_key_bits": inputs.source_key_bits,
        "source_key_bytes": inputs.source_key_bytes,
        "tagged_record_bytes": inputs.tagged_record_bytes,
        "rate_schedule_observe": rate_schedule_observe_summary,
        "source": {
            "source_count": inputs.source_count,
            "source_key_bits": inputs.source_key_bits,
            "source_key_bytes": inputs.source_key_bytes,
            "tagged_record_bytes": inputs.tagged_record_bytes,
            "source_key_bit_order": "lsb0",
            "run_file_count": inputs.partitions.len(),
            "record_count": source_record_count,
            "record_counts_by_source": source_record_counts,
            "bytes": source_run_bytes,
            "code_dictionary_file_count": inputs.code_dictionaries.len(),
            "code_dictionary_rows": code_dictionary_source_rows,
            "code_dictionary_bytes": code_dictionary_source_bytes,
            "provider_metadata_file_count": inputs.provider_metadata.len(),
            "provider_metadata_rows": inputs.provider_metadata.iter().map(|input| input.row_count).sum::<u64>(),
            "provider_metadata_bytes": provider_metadata_source_bytes,
            "manifest_bytes": inputs.manifest_bytes,
        },
        "source_identity_scan": {
            "strategy": "assignment_integrated_exact_coverage_v1",
            "passes": 0,
            "record_count": source_record_count,
            "bytes_read": 0,
            "provider_identity_bytes_written": 0,
            "price_identity_spool": false,
            "tagged_partition_sort": false,
        },
        "provider_identity_sort": sort_stats_payload(provider_sort_stats),
        "provider_identity_prefold": {
            "strategy": "authenticated_provider_metadata_sort_dedupe_v1",
            "partition_count": 0,
            "source_records": provider_sort_stats.input_records,
            "partition_unique_records": provider_sort_stats.unique_records,
            "global_unique_records": provider_sort_stats.unique_records,
            "global_merge_input_bytes": provider_sort_stats.input_bytes,
            "global_merge_output_bytes": provider_sort_stats.output_bytes,
            "partitions": [],
        },
        "price_identity_assignment": {
            "strategy": "authoritative_dense_map_lookup_with_source_coverage_bitmap_v1",
            "source_identity_spool": false,
            "source_identity_sort": false,
            "source_ids_exact_match": true,
        },
        "price_key_map": {
            "path": options.price_key_map_input.display().to_string(),
            "copy_format": "postgresql_binary_copy",
            "field_count": 2,
            "fields": ["price_set_global_id_128", "price_key"],
            "row_count": price_key_map_stage.row_count,
            "byte_count": price_key_map_stage.input_bytes,
            "row_digest": sha256_hex(&price_key_map_stage.row_digest),
            "input_ordering": "price_key_dense_ascending_v1",
            "dense_price_ordering": "minimum_negotiated_rate_then_global_id_128_v1",
            "keys_unique_dense_contiguous": true,
            "source_ids_exact_match": true,
            "dictionary_strategy": "single_pass_map_and_shared_blocks_v1",
            "dictionary_external_sort": false,
            "input_passes": 1,
            "fixed_map_scratch_files": 0,
        },
        "partition_assignment_sorts": {
            "strategy": "immutable_dense_maps_bounded_direct_runs_v2",
            "global_assignment_cascade": false,
            "unsorted_materialization": false,
            "final_sorted_materialization": false,
            "record_bytes": V3_FINALIZER_ASSIGNED_BYTES,
            "aggregate": sort_stats_payload(assigned_sort_stats),
            "partitions": assigned_partitions.iter().map(|partition| json!({
                "partition": partition.partition,
                "row_count": partition.row_count,
                "elapsed_seconds": partition.elapsed_seconds,
                "scratch_bytes_read": partition.scratch.read,
                "scratch_bytes_written": partition.scratch.written,
                "sort": sort_stats_payload(partition.sort_stats),
            })).collect::<Vec<_>>(),
        },
        "identity_maps": {
            "implementation": "immutable_open_addressed_128_v1",
            "code_dictionary_resident_memory_estimate_bytes": code_dictionary_memory_estimate,
            "code_dictionary_memory_contract": "twice_source_bytes_plus_512_bytes_per_source_row_v1",
            "code": {"entries": code_map.len(), "memory_bytes": code_map.memory_bytes()},
            "provider_set": {"entries": provider_map.len(), "memory_bytes": provider_map.memory_bytes()},
            "price": {"entries": price_map.len(), "memory_bytes": price_map.memory_bytes()},
            "price_coverage_bitmap_bytes_per_worker": price_bitmap_bytes_per_worker,
            "identity_scan_peak_bytes": identity_scan_peak_bytes,
            "provider_projection_max_bytes": provider_projection_max_bytes,
            "provider_projection_dense_index_bytes": provider_projection_dense_index_bytes,
            "rate_schedule_observe_enabled": rate_schedule_observe,
            "rate_schedule_observe_memory_charge_bytes": rate_schedule_observe_memory_charge_bytes,
            "provider_code_bitmap_candidate_bytes": provider_code_bitmap_candidate_bytes,
            "provider_code_bitmap_charged_bytes": provider_code_bitmap_charged_bytes,
            "provider_code_bitmap_maximum_bytes": provider_code_bitmap_maximum_bytes,
            "provider_code_bitmap_conservative_cap_bytes": V3_FINALIZER_PROVIDER_CODE_BITMAP_MAX_BYTES,
            "provider_code_bitmap_remaining_identity_bytes": provider_code_bitmap_remaining_identity_bytes,
            "provider_code_bitmap_planned_mode": if provider_code_bitmap_charged_bytes > 0 || provider_code_bitmap_candidate_bytes == Some(0) { "provider_major_bitmap_v1" } else { "pair_spool_sort_v1" },
            "provider_code_bitmap_planned_fallback_reason": if provider_code_bitmap_candidate_bytes.is_none() { Some("matrix_size_overflow") } else if provider_code_bitmap_charged_bytes == 0 && provider_code_bitmap_candidate_bytes != Some(0) { Some("memory_cap_exceeded") } else { None },
            "encoder_workspace_max_bytes": encoder_workspace_max_bytes,
            "encoder_workspace_contract": "bounded_serving_encoder_v2",
            "total_map_memory_bytes": code_map.memory_bytes().saturating_add(provider_map.memory_bytes()).saturating_add(price_map.memory_bytes()),
            "estimated_peak_resident_state_bytes": estimated_resident_state_bytes,
        },
        "dense_keys": {
            "code": {"count": stage_summary.code_count, "minimum": (stage_summary.code_count > 0).then_some(0), "maximum": stage_summary.code_count.checked_sub(1)},
            "provider_set": {"count": provider_dictionary_rows, "minimum": (provider_dictionary_rows > 0).then_some(0), "maximum": provider_dictionary_rows.checked_sub(1), "ordering": "global_id_128_unsigned_lexicographic"},
            "price": {"count": price_key_map_stage.row_count, "minimum": (price_key_map_stage.row_count > 0).then_some(0), "maximum": price_key_map_stage.row_count.checked_sub(1), "ordering": "minimum_negotiated_rate_then_global_id_128_v1"},
        },
        "dictionaries": {
            "code": {
                "path": "code_dictionary.copy",
                "copy_format": "postgresql_binary_copy",
                "field_count": 10,
                "fields": ["code_key", "code_global_id_128", "coverage_scope_id", "reported_code_system", "reported_code", "negotiation_arrangement", "billing_code_type_version", "source_name", "source_description", "rate_count"],
                "row_count": stage_summary.code_count,
                "rate_count_total": stage_summary.row_count,
                "rate_count_contract": "exact_source_serving_row_occurrences_per_code",
                "byte_count": code_copy_path.metadata()?.len(),
                "row_digest": sha256_hex(&stage_summary.code_digest),
            },
            "provider_set": {
                "path": "provider_set_dictionary.copy",
                "copy_format": "postgresql_binary_copy",
                "field_count": 3,
                "fields": ["provider_set_key", "provider_set_global_id_128", "provider_count"],
                "row_count": provider_dictionary_rows,
                "byte_count": provider_dictionary_path.metadata()?.len(),
                "row_digest": sha256_hex(&provider_digest),
            },
            "support_digest": sha256_hex(&support_digest),
            "support_digest_contract": "PTG2V3SUPPORT_v1_canonical_dictionary_summary",
        },
        "blocks": {
            "serving": serving_block_summary,
            "price_dictionary": price_block_summary,
            "assigned_encoder": assigned_summary,
            "price_dictionary_encoder": price_dictionary_summary,
        },
        "audit_candidates": {
            "path": "audit_candidates.bin",
            "record_format": AUDIT_CANDIDATE_FORMAT,
            "format_version": AUDIT_CANDIDATE_FORMAT_VERSION,
            "record_bytes": AUDIT_CANDIDATE_RECORD_BYTES,
            "fields": ["code_key", "provider_set_key", "price_key", "source_key", "provider_count"],
            "source_key_included": true,
            "source_count": inputs.source_count,
            "source_key_bits": inputs.source_key_bits,
            "record_counts_by_source": audit_candidate_counts_by_source,
            "row_count": audit_candidate_records.len(),
            "maximum_rows": AUDIT_CANDIDATE_MAX_RECORDS,
            "selection_method": AUDIT_CANDIDATE_SELECTION,
            "source_row_count": assigned_sort_stats.unique_records,
            "row_digest": sha256_hex(&audit_candidate_file.sha256),
        },
        "preservation": {
            "source_records": source_record_count,
            "sorted_records": assigned_sort_stats.unique_records,
            "staged_records": stage_summary.row_count,
            "assigned_records": assigned_sort_stats.unique_records,
            "encoded_records": assigned_output_rows,
            "distinct_serving_records": distinct_serving_records,
            "duplicate_serving_records": duplicate_serving_records,
            "source_equals_sorted": source_record_count == assigned_sort_stats.unique_records,
            "sorted_equals_staged": source_record_count == stage_summary.row_count,
            "staged_equals_assigned": stage_summary.row_count == assigned_sort_stats.unique_records,
            "assigned_equals_encoded": assigned_sort_stats.unique_records == assigned_output_rows,
            "all_source_occurrences_preserved": source_record_count == stage_summary.row_count && stage_summary.row_count == assigned_sort_stats.unique_records && assigned_sort_stats.unique_records == assigned_output_rows,
        },
        "deferred_atom_inputs": {
            "price_membership_inputs": options.price_membership_inputs.iter().map(|path| path.display().to_string()).collect::<Vec<_>>(),
            "price_atom_inputs": options.price_atom_inputs.iter().map(|path| path.display().to_string()).collect::<Vec<_>>(),
            "fused": false,
        },
        "resource_configuration": {
            "contract": V3_FINALIZER_RESOURCE_CONTRACT,
            "workers": options.workers,
            "identity_map_max_bytes": options.identity_map_max_bytes,
            "total_sort_memory_bytes": options.total_sort_memory_bytes,
            "sort_memory_scope": V3_FINALIZER_SORT_MEMORY_SCOPE,
        },
        "scratch_durability": {
            "contract": V3_SCRATCH_DURABILITY_CONTRACT,
            "policy": options.scratch_durability.as_str(),
            "scope": "selected_rebuildable_categories_v1",
            "atomic_directory_publish": true,
            "sync_bytes_definition": "logical_file_bytes_presented_to_sync_all_v1",
            "sync_seconds_definition": "cumulative_elapsed_around_sync_all_calls_v1",
            "sync_max_seconds_definition": "maximum_single_sync_all_call_elapsed_v1",
            "crash_recovery": if options.scratch_durability == ScratchDurability::Durable {
                "synced_files_before_atomic_directory_publish_v1"
            } else {
                "caller_discards_and_rebuilds_uncommitted_attempt_v1"
            },
            "categories": {
                "assigned_final_runs": scratch_sync_stats_payload(assigned_final_run_sync),
                "price_copy_output": scratch_sync_stats_payload(price_copy_sync),
                "serving_copy_output": scratch_sync_stats_payload(serving_copy_sync),
            },
            "selected_total": scratch_sync_stats_payload(total_sync_stats),
        },
        "workers": active_workers,
        "configured_workers": options.workers,
        "total_sort_memory_bytes": options.total_sort_memory_bytes,
        "sort_memory_reserved_overhead_bytes": sort_memory.reserved_overhead_bytes,
        "sort_memory_payload_bytes": sort_memory.payload_bytes,
        "sort_memory_bytes_per_active_worker": sort_memory.bytes_per_active_worker,
        "single_sort_payload_bytes": sort_memory.single_sort_payload_bytes,
        "assigned_sort_record_limit_per_worker": sort_memory.assigned_records_per_worker,
        "provider_identity_prefold_record_limit_per_worker": sort_memory.assigned_records_per_worker,
        "identity_map_max_bytes": options.identity_map_max_bytes,
        "scratch_io": {
            "definition": "all finalizer input and temporary-file IO; committed output writes excluded",
            "validation": {"bytes_read": validation_scratch.read, "bytes_written": validation_scratch.written},
            "identity_scan": {"bytes_read": preparation_scratch.read, "bytes_written": preparation_scratch.written},
            "identity_maps": {"bytes_read": identity_scratch.read, "bytes_written": identity_scratch.written},
            "partition_assignment": {"bytes_read": assignment_scratch.read, "bytes_written": assignment_scratch.written},
            "block_encoding": {"bytes_read": encoding_scratch.read, "bytes_written": encoding_scratch.written},
            "total_bytes_read": total_scratch.read,
            "total_bytes_written": total_scratch.written,
        },
        "partition_progress": assigned_partitions.iter().map(|partition| json!({
            "partition": partition.partition,
            "row_count": partition.row_count,
            "prepare_seconds": 0.0,
            "assignment_seconds": partition.elapsed_seconds,
        })).collect::<Vec<_>>(),
        "timings": {
            "validation_seconds": validation_seconds,
            "identity_scan_seconds": identity_scan_seconds,
            "stage_seconds": stage_seconds,
            "identity_sort_seconds": identity_sort_seconds,
            "assignment_seconds": assignment_seconds,
            "serving_encode_seconds": serving_encode_seconds,
            "price_dictionary_encode_seconds": price_dictionary_encode_seconds,
            "price_dictionary_encode_contract": "includes_price_key_map_load_single_pass_v1",
            "price_key_map_and_dictionary_seconds": price_key_map_and_dictionary_seconds,
            "encode_seconds": encode_seconds,
            "elapsed_seconds": started_at.elapsed().as_secs_f64(),
        },
    });
    let summary_path = output.path("summary.json");
    let summary_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&summary_path)?;
    let mut summary_writer = BufWriter::new(summary_file);
    serde_json::to_writer(&mut summary_writer, &summary).map_err(to_io_error)?;
    summary_writer.write_all(b"\n")?;
    summary_writer.flush()?;
    summary_writer.get_ref().sync_all()?;
    let final_path = output.commit()?;
    let mut committed_summary = summary;
    committed_summary["output_directory"] = json!(final_path.display().to_string());
    Ok(committed_summary)
}

pub(crate) fn run_v3_finalizer(arguments: &[String]) -> io::Result<()> {
    let options = parse_v3_finalizer_options(arguments)?;
    let summary = finalize_v3_runs(&options)?;
    let mut writer = BufWriter::new(io::stdout().lock());
    emit_json_record(&mut writer, "v3_finalizer_summary", &summary)?;
    writer.flush()
}
