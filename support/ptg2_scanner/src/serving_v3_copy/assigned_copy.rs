use crate::*;

#[derive(Clone, Copy)]
pub(crate) struct SourceEncoding {
    pub(crate) count: u64,
    pub(crate) key_bits: u8,
    pub(crate) tagged_codec: TaggedServingRunCodec,
}

#[derive(Clone, Copy)]
pub(crate) struct AssignedV3EncoderOptions {
    pub(crate) grouped_payload_bytes: usize,
    pub(crate) hot_payload_bytes: usize,
    pub(crate) provider_code_sort_chunk_bytes: usize,
    pub(crate) provider_set_count: Option<usize>,
    pub(crate) provider_code_count: Option<usize>,
    pub(crate) provider_code_bitmap_max_bytes: usize,
    pub(crate) rate_schedule_observe: bool,
    pub(crate) source: SourceEncoding,
}

pub(crate) fn validate_source_encoding(source_count: u64, source_bits: u8) -> io::Result<()> {
    let expected_bits = source_key_bits(source_count)?;
    if source_bits != expected_bits {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "source_key_bits mismatch for source_count {source_count}: expected {expected_bits}, got {source_bits}"
            ),
        ));
    }
    Ok(())
}

pub(crate) fn append_source_encoding_header(
    payload: &mut Vec<u8>,
    format_version: u8,
    source_count: u64,
    source_bits: u8,
) -> io::Result<()> {
    validate_source_encoding(source_count, source_bits)?;
    payload.push(format_version);
    write_uvarint_to_vec(payload, source_count);
    payload.push(source_bits);
    Ok(())
}

pub(crate) fn encode_source_key_vector(
    source_keys: &[u32],
    source_count: u64,
    source_bits: u8,
) -> io::Result<Vec<u8>> {
    validate_source_encoding(source_count, source_bits)?;
    let total_bits = source_keys
        .len()
        .checked_mul(usize::from(source_bits))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "source provenance bit count overflows usize",
            )
        })?;
    let mut encoded = vec![0u8; total_bits.div_ceil(8)];
    let mut bit_offset = 0usize;
    for &source_key in source_keys {
        if u64::from(source_key) >= source_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("source_key {source_key} is outside dense source_count {source_count}"),
            ));
        }
        for source_bit in 0..source_bits {
            if source_key & (1u32 << source_bit) != 0 {
                encoded[bit_offset / 8] |= 1u8 << (bit_offset % 8);
            }
            bit_offset += 1;
        }
    }
    Ok(encoded)
}

pub(crate) fn serving_binary_by_code_provider_shard_no(provider_set_key: i32) -> io::Result<i64> {
    if provider_set_key < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_set_key cannot be negative",
        ));
    }
    Ok(i64::from(provider_set_key) / PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN)
}

pub(crate) fn serving_binary_by_code_provider_shard_block_key(
    code_key: i32,
    provider_set_key: i32,
) -> io::Result<i64> {
    if code_key < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "code_key cannot be negative",
        ));
    }
    let shard_no = serving_binary_by_code_provider_shard_no(provider_set_key)?;
    if shard_no >= (1i64 << 31) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider shard number exceeds its 31-bit block-key field",
        ));
    }
    Ok((i64::from(code_key) << 31) | shard_no)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ServingByCodeGroupLayout {
    pub(crate) provider_delta: u64,
    pub(crate) encoded_bytes: usize,
}

pub(crate) fn serving_by_code_group_layout(
    provider_set_key: i32,
    previous_provider_set_key: i32,
    occurrence_count: usize,
    price_payload: &[u8],
    source_payload: &[u8],
) -> io::Result<ServingByCodeGroupLayout> {
    if provider_set_key < previous_provider_set_key {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving-binary grouped by-code rows must be ordered by provider_set_key within code_key",
        ));
    }
    if occurrence_count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "grouped by-code occurrence chunk cannot be empty",
        ));
    }
    let provider_delta = (provider_set_key - previous_provider_set_key) as u64;
    let encoded_bytes = uvarint_encoded_len(provider_delta)
        .checked_add(uvarint_encoded_len(occurrence_count as u64))
        .and_then(|value| value.checked_add(price_payload.len()))
        .and_then(|value| value.checked_add(source_payload.len()))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code payload size overflows usize",
            )
        })?;
    Ok(ServingByCodeGroupLayout {
        provider_delta,
        encoded_bytes,
    })
}

pub(crate) fn append_serving_by_code_group(
    output: &mut Vec<u8>,
    layout: ServingByCodeGroupLayout,
    occurrence_count: usize,
    price_payload: &[u8],
    source_payload: &[u8],
) {
    let initial_bytes = output.len();
    write_uvarint_to_vec(output, layout.provider_delta);
    write_uvarint_to_vec(output, occurrence_count as u64);
    output.extend_from_slice(price_payload);
    output.extend_from_slice(source_payload);
    debug_assert_eq!(output.len() - initial_bytes, layout.encoded_bytes);
}

pub(crate) fn serving_by_code_group_standalone_bytes(
    provider_set_key: i32,
    occurrence_count: usize,
    price_uvarint_bytes: usize,
    source_count: u64,
    source_bits: u8,
) -> io::Result<usize> {
    validate_source_encoding(source_count, source_bits)?;
    let provider_key = u64::try_from(provider_set_key).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_set_key cannot be negative",
        )
    })?;
    let source_bytes = occurrence_count
        .checked_mul(usize::from(source_bits))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code source bit count overflows usize",
            )
        })?
        .div_ceil(8);
    2usize
        .checked_add(uvarint_encoded_len(source_count))
        .and_then(|value| value.checked_add(uvarint_encoded_len(provider_key)))
        .and_then(|value| value.checked_add(uvarint_encoded_len(occurrence_count as u64)))
        .and_then(|value| value.checked_add(price_uvarint_bytes))
        .and_then(|value| value.checked_add(source_bytes))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code payload size overflows usize",
            )
        })
}

pub(crate) struct ServingBinaryByCodeProviderShardState {
    pub(crate) current_code: Option<i32>,
    pub(crate) current_block_key: Option<i64>,
    pub(crate) max_payload_bytes: usize,
    pub(crate) fragment_no: usize,
    pub(crate) current_entry_count: usize,
    pub(crate) previous_provider_set_key: i32,
    pub(crate) current_payload: Vec<u8>,
    pub(crate) current_provider_set_key: Option<i32>,
    pub(crate) current_occurrence_count: usize,
    pub(crate) current_price_payload: Vec<u8>,
    pub(crate) current_source_payload: Vec<u8>,
    pub(crate) current_group_is_continuation: bool,
    pub(crate) source_count: u64,
    pub(crate) source_bits: u8,
    pub(crate) copy_record_count: u64,
    pub(crate) logical_block_count: u64,
    pub(crate) group_count: u64,
    pub(crate) occurrence_chunk_count: u64,
    pub(crate) maximum_occurrences_buffered: usize,
    pub(crate) direct_group_payload_bytes: u64,
}

impl ServingBinaryByCodeProviderShardState {
    pub(crate) fn new(
        max_payload_bytes: usize,
        source_count: u64,
        source_bits: u8,
    ) -> io::Result<Self> {
        if max_payload_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "by-code provider shard payload limit must be positive",
            ));
        }
        validate_source_encoding(source_count, source_bits)?;
        Ok(Self {
            current_code: None,
            current_block_key: None,
            max_payload_bytes,
            fragment_no: 0,
            current_entry_count: 0,
            previous_provider_set_key: 0,
            current_payload: Vec::with_capacity(max_payload_bytes.min(1024 * 1024)),
            current_provider_set_key: None,
            current_occurrence_count: 0,
            current_price_payload: Vec::new(),
            current_source_payload: Vec::new(),
            current_group_is_continuation: false,
            source_count,
            source_bits,
            copy_record_count: 0,
            logical_block_count: 0,
            group_count: 0,
            occurrence_chunk_count: 0,
            maximum_occurrences_buffered: 0,
            direct_group_payload_bytes: 0,
        })
    }

    pub(crate) fn begin_logical_shard(&mut self, code_key: i32, block_key: i64) -> io::Result<()> {
        if self.current_entry_count != 0 || !self.current_payload.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cannot begin a by-code provider shard before flushing the previous shard",
            ));
        }
        self.current_code = Some(code_key);
        self.current_block_key = Some(block_key);
        self.fragment_no = 0;
        self.previous_provider_set_key = 0;
        self.current_provider_set_key = None;
        self.current_group_is_continuation = false;
        self.logical_block_count = self.logical_block_count.saturating_add(1);
        Ok(())
    }
}

pub(crate) fn flush_serving_binary_by_code_provider_shard_fragment<W: SharedBlockCopyWriter>(
    writer: &mut W,
    state: &mut ServingBinaryByCodeProviderShardState,
    target_format: ServingBinaryTargetCopyFormat,
) -> io::Result<()> {
    if state.current_entry_count == 0 {
        return Ok(());
    }
    let block_key = state.current_block_key.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "by-code provider shard payload has no logical block key",
        )
    })?;
    write_serving_binary_copy_record_with_i64_key_and_stats(
        writer,
        target_format,
        PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        block_key,
        state.fragment_no,
        state.current_entry_count,
        &state.current_payload,
    )?;
    state.copy_record_count = state.copy_record_count.saturating_add(1);
    state.current_payload.clear();
    state.current_entry_count = 0;
    Ok(())
}

pub(crate) fn append_serving_binary_by_code_provider_group<W: SharedBlockCopyWriter>(
    writer: &mut W,
    state: &mut ServingBinaryByCodeProviderShardState,
    target_format: ServingBinaryTargetCopyFormat,
) -> io::Result<()> {
    let Some(provider_set_key) = state.current_provider_set_key else {
        state.current_occurrence_count = 0;
        state.current_price_payload.clear();
        state.current_source_payload.clear();
        return Ok(());
    };
    if state.current_occurrence_count == 0 {
        return Ok(());
    }
    let Some(_code_key) = state.current_code else {
        state.current_occurrence_count = 0;
        state.current_price_payload.clear();
        state.current_source_payload.clear();
        return Ok(());
    };
    if state.current_payload.is_empty() {
        append_source_encoding_header(
            &mut state.current_payload,
            PTG2_SERVING_BINARY_V3_GROUPED_FORMAT_VERSION,
            state.source_count,
            state.source_bits,
        )?;
    }
    let mut layout = serving_by_code_group_layout(
        provider_set_key,
        state.previous_provider_set_key,
        state.current_occurrence_count,
        &state.current_price_payload,
        &state.current_source_payload,
    )?;
    if state.current_entry_count > 0
        && state
            .current_payload
            .len()
            .checked_add(layout.encoded_bytes)
            .is_none_or(|payload_bytes| payload_bytes > state.max_payload_bytes)
    {
        flush_serving_binary_by_code_provider_shard_fragment(writer, state, target_format)?;
        state.fragment_no = state.fragment_no.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "by-code provider shard fragment number overflows usize",
            )
        })?;
        state.previous_provider_set_key = 0;
        append_source_encoding_header(
            &mut state.current_payload,
            PTG2_SERVING_BINARY_V3_GROUPED_FORMAT_VERSION,
            state.source_count,
            state.source_bits,
        )?;
        layout = serving_by_code_group_layout(
            provider_set_key,
            0,
            state.current_occurrence_count,
            &state.current_price_payload,
            &state.current_source_payload,
        )?;
    }
    if state
        .current_payload
        .len()
        .checked_add(layout.encoded_bytes)
        .is_none_or(|payload_bytes| payload_bytes > state.max_payload_bytes)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "one grouped by-code occurrence chunk exceeds its payload limit",
        ));
    }
    append_serving_by_code_group(
        &mut state.current_payload,
        layout,
        state.current_occurrence_count,
        &state.current_price_payload,
        &state.current_source_payload,
    );
    state.direct_group_payload_bytes = state
        .direct_group_payload_bytes
        .saturating_add(layout.encoded_bytes as u64);
    state.current_entry_count += 1;
    state.previous_provider_set_key = provider_set_key;
    if !state.current_group_is_continuation {
        state.group_count = state.group_count.saturating_add(1);
    }
    state.occurrence_chunk_count = state.occurrence_chunk_count.saturating_add(1);
    state.current_occurrence_count = 0;
    state.current_price_payload.clear();
    state.current_source_payload.clear();
    Ok(())
}

pub(crate) fn push_serving_binary_by_code_occurrence<W: SharedBlockCopyWriter>(
    writer: &mut W,
    state: &mut ServingBinaryByCodeProviderShardState,
    target_format: ServingBinaryTargetCopyFormat,
    price_key: u32,
    source_key: u32,
) -> io::Result<()> {
    let provider_set_key = state.current_provider_set_key.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "grouped by-code occurrence has no provider_set_key",
        )
    })?;
    if u64::from(source_key) >= state.source_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "source_key {source_key} is outside dense source_count {}",
                state.source_count
            ),
        ));
    }
    let next_count = state
        .current_occurrence_count
        .checked_add(1)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code occurrence count overflows usize",
            )
        })?;
    let next_price_bytes = state
        .current_price_payload
        .len()
        .checked_add(uvarint_encoded_len(u64::from(price_key)))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code price byte count overflows usize",
            )
        })?;
    let next_standalone_bytes = serving_by_code_group_standalone_bytes(
        provider_set_key,
        next_count,
        next_price_bytes,
        state.source_count,
        state.source_bits,
    )?;
    let mut appended_count = next_count;
    if next_standalone_bytes > state.max_payload_bytes {
        if state.current_occurrence_count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "one grouped by-code occurrence cannot fit in the configured payload limit",
            ));
        }
        append_serving_binary_by_code_provider_group(writer, state, target_format)?;
        state.current_group_is_continuation = true;
        appended_count = 1;
        let single_occurrence_bytes = serving_by_code_group_standalone_bytes(
            provider_set_key,
            1,
            uvarint_encoded_len(u64::from(price_key)),
            state.source_count,
            state.source_bits,
        )?;
        if single_occurrence_bytes > state.max_payload_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "one grouped by-code occurrence cannot fit in the configured payload limit",
            ));
        }
    }
    write_uvarint_to_vec(&mut state.current_price_payload, u64::from(price_key));
    let source_bit_offset = state
        .current_occurrence_count
        .checked_mul(usize::from(state.source_bits))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code source bit offset overflows usize",
            )
        })?;
    let next_source_bits = appended_count
        .checked_mul(usize::from(state.source_bits))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "grouped by-code source bit count overflows usize",
            )
        })?;
    state
        .current_source_payload
        .resize(next_source_bits.div_ceil(8), 0);
    for source_bit in 0..state.source_bits {
        if source_key & (1u32 << source_bit) != 0 {
            let bit_offset = source_bit_offset + usize::from(source_bit);
            state.current_source_payload[bit_offset / 8] |= 1u8 << (bit_offset % 8);
        }
    }
    state.current_occurrence_count = appended_count;
    state.maximum_occurrences_buffered = state
        .maximum_occurrences_buffered
        .max(state.current_occurrence_count);
    Ok(())
}

pub(crate) type ServingBinaryV3ForwardPageCandidate = (u32, i32, u32, u64);

pub(crate) fn push_serving_binary_v3_forward_page_candidate(
    candidates: &mut BinaryHeap<ServingBinaryV3ForwardPageCandidate>,
    candidate: ServingBinaryV3ForwardPageCandidate,
) {
    if candidates.len() < PTG2_SERVING_BINARY_V3_PAGE_ROWS {
        candidates.push(candidate);
        return;
    }
    if candidates
        .peek()
        .is_some_and(|worst_candidate| candidate < *worst_candidate)
    {
        candidates.pop();
        candidates.push(candidate);
    }
}

pub(crate) fn write_serving_binary_v3_forward_page<W: SharedBlockCopyWriter>(
    writer: &mut W,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    code_key: Option<i32>,
    candidates: &mut BinaryHeap<ServingBinaryV3ForwardPageCandidate>,
    block_stats: &mut ServingBinaryV3BlockStats,
    source: SourceEncoding,
) -> io::Result<()> {
    let Some(code_key) = code_key else {
        candidates.clear();
        return Ok(());
    };
    if candidates.is_empty() {
        return Ok(());
    }
    let mut ordered_candidates = candidates.drain().collect::<Vec<_>>();
    ordered_candidates.sort_unstable();
    let mut payload = Vec::with_capacity(4 + ordered_candidates.len() * 8);
    append_source_encoding_header(
        &mut payload,
        PTG2_SERVING_BINARY_PAGE_FORMAT_VERSION,
        source.count,
        source.key_bits,
    )?;
    write_uvarint_to_vec(&mut payload, ordered_candidates.len() as u64);
    for (price_key, provider_set_key, _, provider_count) in &ordered_candidates {
        write_uvarint_to_vec(&mut payload, *provider_set_key as u64);
        write_uvarint_to_vec(&mut payload, *provider_count);
        write_uvarint_to_vec(&mut payload, u64::from(*price_key));
    }
    payload.extend_from_slice(&encode_source_key_vector(
        &ordered_candidates
            .iter()
            .map(|(_, _, source_key, _)| *source_key)
            .collect::<Vec<_>>(),
        source.count,
        source.key_bits,
    )?);
    write_serving_binary_v3_logical_block(
        writer,
        target_format,
        max_payload_bytes,
        ServingBinaryV3LogicalBlock {
            artifact_kind: PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND,
            block_key: code_key,
            entry_count: ordered_candidates.len(),
            payload: &payload,
        },
        block_stats,
    )
}

pub(crate) struct ServingBinaryV3ProviderProjection {
    pub(crate) provider_count: u64,
    pub(crate) total_row_count: u64,
    pub(crate) page_rows: Vec<(i32, u32, u32)>,
}

pub(crate) enum ServingBinaryV3ProviderProjections {
    Dense {
        entries: Vec<Option<ServingBinaryV3ProviderProjection>>,
        populated_entries: usize,
    },
    Sparse {
        entries: BTreeMap<i32, ServingBinaryV3ProviderProjection>,
        storage_kind: &'static str,
        expected_entries: Option<usize>,
    },
}

pub(crate) enum ServingBinaryV3ProviderProjectionIter<'a> {
    Dense {
        entries: &'a [Option<ServingBinaryV3ProviderProjection>],
        next_index: usize,
    },
    Sparse(std::collections::btree_map::Iter<'a, i32, ServingBinaryV3ProviderProjection>),
}

impl<'a> Iterator for ServingBinaryV3ProviderProjectionIter<'a> {
    type Item = (i32, &'a ServingBinaryV3ProviderProjection);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Dense {
                entries,
                next_index,
            } => {
                while *next_index < entries.len() {
                    let index = *next_index;
                    *next_index += 1;
                    if let Some(projection) = entries[index].as_ref() {
                        return Some((index as i32, projection));
                    }
                }
                None
            }
            Self::Sparse(entries) => entries.next().map(|(key, value)| (*key, value)),
        }
    }
}

impl ServingBinaryV3ProviderProjections {
    pub(crate) fn new(expected_provider_set_count: Option<usize>) -> Self {
        let Some(expected_provider_set_count) = expected_provider_set_count else {
            return Self::Sparse {
                entries: BTreeMap::new(),
                storage_kind: "sparse_unbounded_v1",
                expected_entries: None,
            };
        };
        if expected_provider_set_count > i32::MAX as usize + 1 {
            return Self::Sparse {
                entries: BTreeMap::new(),
                storage_kind: "sparse_key_range_fallback_v1",
                expected_entries: Some(expected_provider_set_count),
            };
        }
        let mut entries = Vec::new();
        if entries
            .try_reserve_exact(expected_provider_set_count)
            .is_err()
        {
            return Self::Sparse {
                entries: BTreeMap::new(),
                storage_kind: "sparse_allocation_fallback_v1",
                expected_entries: Some(expected_provider_set_count),
            };
        }
        entries.resize_with(expected_provider_set_count, || None);
        Self::Dense {
            entries,
            populated_entries: 0,
        }
    }

    pub(crate) fn push(
        &mut self,
        provider_set_key: i32,
        provider_count: u64,
        code_key: i32,
        price_key: u32,
        source_key: u32,
    ) -> io::Result<()> {
        let projection = match self {
            Self::Dense {
                entries,
                populated_entries,
            } => {
                let provider_index = usize::try_from(provider_set_key).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider_set_key cannot be negative",
                    )
                })?;
                let dense_entry_count = entries.len();
                let slot = entries.get_mut(provider_index).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "provider_set_key {provider_set_key} is outside the charged dense provider projection table of {} entries",
                            dense_entry_count,
                        ),
                    )
                })?;
                if slot.is_none() {
                    *slot = Some(ServingBinaryV3ProviderProjection {
                        provider_count,
                        total_row_count: 0,
                        page_rows: Vec::with_capacity(1),
                    });
                    *populated_entries = populated_entries.saturating_add(1);
                }
                slot.as_mut()
                    .expect("dense provider projection was inserted")
            }
            Self::Sparse {
                entries,
                expected_entries,
                ..
            } => {
                let provider_index = usize::try_from(provider_set_key).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider_set_key cannot be negative",
                    )
                })?;
                if expected_entries.is_some_and(|expected| provider_index >= expected) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "provider_set_key {provider_set_key} is outside the charged sparse provider projection table of {} entries",
                            expected_entries.unwrap_or_default(),
                        ),
                    ));
                }
                entries.entry(provider_set_key).or_insert_with(|| {
                    ServingBinaryV3ProviderProjection {
                        provider_count,
                        total_row_count: 0,
                        page_rows: Vec::with_capacity(1),
                    }
                })
            }
        };
        update_serving_binary_v3_provider_projection(
            projection,
            provider_set_key,
            provider_count,
            code_key,
            price_key,
            source_key,
        )
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Dense {
                populated_entries, ..
            } => *populated_entries,
            Self::Sparse { entries, .. } => entries.len(),
        }
    }

    pub(crate) fn iter(&self) -> ServingBinaryV3ProviderProjectionIter<'_> {
        match self {
            Self::Dense { entries, .. } => ServingBinaryV3ProviderProjectionIter::Dense {
                entries,
                next_index: 0,
            },
            Self::Sparse { entries, .. } => {
                ServingBinaryV3ProviderProjectionIter::Sparse(entries.iter())
            }
        }
    }

    pub(crate) fn validate_complete(&self) -> io::Result<()> {
        let (actual_entries, expected_entries) = match self {
            Self::Dense {
                entries,
                populated_entries,
            } => (*populated_entries, Some(entries.len())),
            Self::Sparse {
                entries,
                expected_entries,
                ..
            } => (entries.len(), *expected_entries),
        };
        if expected_entries.is_some_and(|expected| actual_entries != expected) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "assigned rows populated {actual_entries} provider projections, expected {} from the charged provider identity dictionary",
                    expected_entries.unwrap_or_default(),
                ),
            ));
        }
        Ok(())
    }

    pub(crate) fn storage_summary(&self) -> Value {
        match self {
            Self::Dense {
                entries,
                populated_entries,
            } => json!({
                "storage_kind": "dense_vec_v1",
                "entry_count": populated_entries,
                "slot_count": entries.len(),
                "dense_index_bytes": entries.len().saturating_mul(std::mem::size_of::<Option<ServingBinaryV3ProviderProjection>>()),
                "charged_max_bytes": entries.len().saturating_mul(V3_FINALIZER_PROVIDER_PROJECTION_MAX_BYTES_PER_ENTRY),
            }),
            Self::Sparse {
                entries,
                storage_kind,
                expected_entries,
            } => json!({
                "storage_kind": storage_kind,
                "entry_count": entries.len(),
                "slot_count": expected_entries,
                "dense_index_bytes": 0,
                "charged_max_bytes": expected_entries.unwrap_or(entries.len()).saturating_mul(V3_FINALIZER_PROVIDER_PROJECTION_MAX_BYTES_PER_ENTRY),
            }),
        }
    }
}

pub(crate) fn update_serving_binary_v3_provider_projection(
    projection: &mut ServingBinaryV3ProviderProjection,
    provider_set_key: i32,
    provider_count: u64,
    code_key: i32,
    price_key: u32,
    source_key: u32,
) -> io::Result<()> {
    if projection.provider_count != provider_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "provider_count changed for provider_set_key {provider_set_key}: {} != {provider_count}",
                projection.provider_count
            ),
        ));
    }
    projection.total_row_count = projection.total_row_count.saturating_add(1);
    if projection.page_rows.len() < PTG2_SERVING_BINARY_V3_PAGE_ROWS {
        projection.page_rows.push((code_key, price_key, source_key));
    }
    Ok(())
}

pub(crate) fn serving_binary_provider_projection_count_payload(
    projections: &ServingBinaryV3ProviderProjections,
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(projections.len() * 2);
    let mut previous_provider_set_key = 0i32;
    for (provider_set_key, projection) in projections.iter() {
        write_uvarint_to_vec(
            &mut payload,
            (provider_set_key - previous_provider_set_key) as u64,
        );
        write_uvarint_to_vec(&mut payload, projection.provider_count);
        previous_provider_set_key = provider_set_key;
    }
    payload
}

pub(crate) fn serving_binary_v3_provider_page_block_payload(
    block_key: i32,
    provider_entries: &[(i32, &ServingBinaryV3ProviderProjection)],
    source_count: u64,
    source_bits: u8,
) -> io::Result<Vec<u8>> {
    let block_start = i64::from(block_key) * PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_BLOCK_SPAN;
    let mut payload = Vec::new();
    append_source_encoding_header(
        &mut payload,
        PTG2_SERVING_BINARY_PAGE_FORMAT_VERSION,
        source_count,
        source_bits,
    )?;
    write_uvarint_to_vec(&mut payload, provider_entries.len() as u64);
    for (provider_set_key, projection) in provider_entries {
        let relative_key = i64::from(*provider_set_key) - block_start;
        if !(0..PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_BLOCK_SPAN).contains(&relative_key) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 provider page key is outside its logical block",
            ));
        }
        write_uvarint_to_vec(&mut payload, relative_key as u64);
        write_uvarint_to_vec(&mut payload, projection.provider_count);
        write_uvarint_to_vec(&mut payload, projection.total_row_count);
        write_uvarint_to_vec(&mut payload, projection.page_rows.len() as u64);
        let mut previous_code_key = 0i32;
        let mut previous_pair = None;
        for (code_key, price_key, source_key) in &projection.page_rows {
            let pair = (*code_key, *price_key, *source_key);
            if previous_pair.is_some_and(|previous| pair < previous) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PTG2 v3 provider page rows are not ordered",
                ));
            }
            write_uvarint_to_vec(&mut payload, (*code_key - previous_code_key) as u64);
            write_uvarint_to_vec(&mut payload, u64::from(*price_key));
            previous_code_key = *code_key;
            previous_pair = Some(pair);
        }
        payload.extend_from_slice(&encode_source_key_vector(
            &projection
                .page_rows
                .iter()
                .map(|(_, _, source_key)| *source_key)
                .collect::<Vec<_>>(),
            source_count,
            source_bits,
        )?);
    }
    Ok(payload)
}

pub(crate) fn write_serving_binary_v3_provider_pages<W: SharedBlockCopyWriter>(
    writer: &mut W,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    projections: &ServingBinaryV3ProviderProjections,
    block_stats: &mut ServingBinaryV3BlockStats,
    source_count: u64,
    source_bits: u8,
) -> io::Result<()> {
    let mut current_block_key = None;
    let mut provider_entries = Vec::new();
    for (provider_set_key, projection) in projections.iter() {
        let block_key = serving_binary_v3_block_key(
            i64::from(provider_set_key),
            PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_BLOCK_SPAN,
            "provider_set_key",
        )?;
        if current_block_key.is_some_and(|current| current != block_key) {
            let payload = serving_binary_v3_provider_page_block_payload(
                current_block_key.unwrap_or_default(),
                &provider_entries,
                source_count,
                source_bits,
            )?;
            write_serving_binary_v3_logical_block(
                writer,
                target_format,
                max_payload_bytes,
                ServingBinaryV3LogicalBlock {
                    artifact_kind: PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND,
                    block_key: current_block_key.unwrap_or_default(),
                    entry_count: provider_entries.len(),
                    payload: &payload,
                },
                block_stats,
            )?;
            provider_entries.clear();
        }
        current_block_key = Some(block_key);
        provider_entries.push((provider_set_key, projection));
    }
    if let Some(block_key) = current_block_key {
        let payload = serving_binary_v3_provider_page_block_payload(
            block_key,
            &provider_entries,
            source_count,
            source_bits,
        )?;
        write_serving_binary_v3_logical_block(
            writer,
            target_format,
            max_payload_bytes,
            ServingBinaryV3LogicalBlock {
                artifact_kind: PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND,
                block_key,
                entry_count: provider_entries.len(),
                payload: &payload,
            },
            block_stats,
        )?;
    }
    Ok(())
}

pub(crate) const SERVING_BINARY_V3_PROVIDER_CODE_MERGE_FAN_IN: usize = 64;

pub(crate) struct ServingBinaryV3ProviderCodeSpool {
    pub(crate) path: PathBuf,
    pub(crate) writer: BufWriter<File>,
    pub(crate) row_count: u64,
}

#[derive(Default)]
pub(crate) struct ServingBinaryV3ProviderCodeSortSummary {
    pub(crate) input_pair_count: u64,
    pub(crate) unique_pair_count: u64,
    pub(crate) spill_bytes: u64,
    pub(crate) scratch_read_bytes: u64,
    pub(crate) scratch_written_bytes: u64,
    pub(crate) chunk_count: u64,
    pub(crate) merge_pass_count: usize,
    pub(crate) maximum_merge_fan_in: usize,
    pub(crate) external_sort: bool,
    pub(crate) index_mode: &'static str,
    pub(crate) bitmap_candidate_bytes: Option<u64>,
    pub(crate) bitmap_charged_bytes: u64,
    pub(crate) bitmap_maximum_bytes: u64,
    pub(crate) bitmap_fallback_reason: Option<&'static str>,
}

impl ServingBinaryV3ProviderCodeSpool {
    pub(crate) fn new() -> io::Result<Self> {
        let base_dir = serving_binary_v3_spill_directory()?;
        let process_id = std::process::id();
        for attempt in 0..1000u32 {
            let path = base_dir.join(format!(
                "ptg2_v3_provider_codes_{process_id}_{:?}_{attempt}.pairs",
                thread::current().id()
            ));
            match OpenOptions::new().create_new(true).write(true).open(&path) {
                Ok(file) => {
                    return Ok(Self {
                        path,
                        writer: BufWriter::new(file),
                        row_count: 0,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "unable to allocate PTG2 v3 provider-code spill file",
        ))
    }

    pub(crate) fn push(&mut self, provider_set_key: i32, code_key: i32) -> io::Result<()> {
        let mut pair = [0u8; PROVIDER_CODE_PAIR_RECORD_BYTES];
        pair[..4].copy_from_slice(&provider_set_key.to_be_bytes());
        pair[4..].copy_from_slice(&code_key.to_be_bytes());
        self.writer.write_all(&pair)?;
        self.row_count = self.row_count.saturating_add(1);
        Ok(())
    }

    pub(crate) fn emit_sorted_unique<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        state: &mut ServingBinaryV3ProviderCodeState,
        chunk_bytes: usize,
    ) -> io::Result<ServingBinaryV3ProviderCodeSortSummary> {
        self.writer.flush()?;
        let spill_bytes = self
            .row_count
            .saturating_mul(PROVIDER_CODE_PAIR_RECORD_BYTES as u64);
        if spill_bytes <= chunk_bytes as u64 {
            let unique_pair_count = self.emit_in_memory(writer, target_format, state)?;
            return Ok(ServingBinaryV3ProviderCodeSortSummary {
                input_pair_count: self.row_count,
                unique_pair_count,
                spill_bytes,
                scratch_read_bytes: spill_bytes,
                scratch_written_bytes: spill_bytes,
                chunk_count: u64::from(self.row_count > 0),
                merge_pass_count: 0,
                maximum_merge_fan_in: 0,
                external_sort: false,
                ..ServingBinaryV3ProviderCodeSortSummary::default()
            });
        }

        let mut temporary_files = ManifestPairTemporaryFiles::default();
        let sorted_path = manifest_pair_temporary_path(&self.path, "provider-code-sorted", 0);
        let temporary_directory = self.path.parent().unwrap_or_else(|| Path::new("."));
        let records_per_chunk = (chunk_bytes / PROVIDER_CODE_PAIR_RECORD_BYTES).max(1);
        let stats = external_sort_provider_code_pairs(
            std::slice::from_ref(&self.path),
            &sorted_path,
            temporary_directory,
            records_per_chunk,
        )?;
        temporary_files.track(sorted_path.clone());
        if stats.input_records != self.row_count || stats.input_bytes != spill_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-code external sort input accounting mismatch",
            ));
        }
        let mut sorted_reader = BufReader::new(File::open(&sorted_path)?);
        let mut unique_pair_count = 0u64;
        while let Some(pair) = read_provider_code_pair(&mut sorted_reader)? {
            emit_provider_code_pair(writer, target_format, state, pair)?;
            unique_pair_count = unique_pair_count.saturating_add(1);
        }
        if unique_pair_count != stats.unique_records {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-code external sort output accounting mismatch",
            ));
        }
        let merge_pass_count = {
            let mut chunk_count = stats.chunk_count;
            if chunk_count == 0 {
                0
            } else {
                let mut pass_count = 1usize;
                while chunk_count >= SERVING_BINARY_V3_PROVIDER_CODE_MERGE_FAN_IN as u64 {
                    chunk_count =
                        chunk_count.div_ceil(SERVING_BINARY_V3_PROVIDER_CODE_MERGE_FAN_IN as u64);
                    pass_count = pass_count.saturating_add(1);
                }
                pass_count
            }
        };
        Ok(ServingBinaryV3ProviderCodeSortSummary {
            input_pair_count: self.row_count,
            unique_pair_count,
            spill_bytes,
            scratch_read_bytes: stats
                .input_bytes
                .saturating_add(stats.spill_bytes)
                .saturating_add(stats.output_bytes),
            scratch_written_bytes: spill_bytes
                .saturating_add(stats.spill_bytes)
                .saturating_add(stats.output_bytes),
            chunk_count: stats.chunk_count,
            merge_pass_count,
            maximum_merge_fan_in: usize::try_from(stats.chunk_count)
                .unwrap_or(usize::MAX)
                .min(SERVING_BINARY_V3_PROVIDER_CODE_MERGE_FAN_IN),
            external_sort: true,
            ..ServingBinaryV3ProviderCodeSortSummary::default()
        })
    }

    pub(crate) fn emit_in_memory<W: SharedBlockCopyWriter>(
        &self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        state: &mut ServingBinaryV3ProviderCodeState,
    ) -> io::Result<u64> {
        let mut reader = BufReader::new(File::open(&self.path)?);
        let pair_capacity = usize::try_from(self.row_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-code pair count exceeds usize",
            )
        })?;
        let mut pairs = Vec::new();
        pairs.try_reserve_exact(pair_capacity).map_err(|error| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "unable to reserve {} bytes for provider-code sorting: {error}",
                    pair_capacity.saturating_mul(PROVIDER_CODE_PAIR_RECORD_BYTES)
                ),
            )
        })?;
        while let Some(pair) = read_provider_code_pair(&mut reader)? {
            pairs.push(pair);
        }
        pairs.sort_unstable();
        pairs.dedup();
        for pair in &pairs {
            emit_provider_code_pair(writer, target_format, state, *pair)?;
        }
        Ok(pairs.len() as u64)
    }
}

impl Drop for ServingBinaryV3ProviderCodeSpool {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) fn read_provider_code_pair<R: Read>(
    reader: &mut R,
) -> io::Result<Option<[u8; PROVIDER_CODE_PAIR_RECORD_BYTES]>> {
    let mut pair = [0u8; PROVIDER_CODE_PAIR_RECORD_BYTES];
    let mut offset = 0usize;
    while offset < pair.len() {
        let bytes_read = reader.read(&mut pair[offset..])?;
        if bytes_read == 0 {
            if offset == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "PTG2 v3 provider-code spool ended with a partial record",
            ));
        }
        offset += bytes_read;
    }
    Ok(Some(pair))
}

pub(crate) fn emit_provider_code_pair<W: SharedBlockCopyWriter>(
    writer: &mut W,
    target_format: ServingBinaryTargetCopyFormat,
    state: &mut ServingBinaryV3ProviderCodeState,
    pair: [u8; PROVIDER_CODE_PAIR_RECORD_BYTES],
) -> io::Result<()> {
    let provider_set_key = i32::from_be_bytes(pair[..4].try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider-code provider key is invalid",
        )
    })?);
    let code_key = i32::from_be_bytes(pair[4..].try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider-code code key is invalid",
        )
    })?);
    state.push(
        writer,
        target_format,
        i64::from(provider_set_key),
        i64::from(code_key),
    )
}

pub(crate) fn provider_code_bitmap_layout_bytes(
    provider_set_count: usize,
    code_count: usize,
) -> io::Result<(usize, usize)> {
    let words_per_provider = code_count.checked_add(63).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider-code bitmap code dimension overflows usize",
        )
    })? / 64;
    let total_words = provider_set_count
        .checked_mul(words_per_provider)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-code bitmap word count overflows usize",
            )
        })?;
    let total_bytes = total_words
        .checked_mul(std::mem::size_of::<u64>())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider-code bitmap byte count overflows usize",
            )
        })?;
    Ok((words_per_provider, total_bytes))
}

pub(crate) enum ServingBinaryV3ProviderCodeIndex {
    Bitmap {
        words: Vec<u64>,
        words_per_provider: usize,
        provider_set_count: usize,
        code_count: usize,
        input_pair_count: u64,
        unique_pair_count: u64,
        maximum_bytes: usize,
    },
    Spool {
        spool: ServingBinaryV3ProviderCodeSpool,
        bitmap_candidate_bytes: Option<usize>,
        bitmap_maximum_bytes: usize,
        bitmap_fallback_reason: &'static str,
    },
}

impl ServingBinaryV3ProviderCodeIndex {
    pub(crate) fn new(
        provider_set_count: Option<usize>,
        code_count: Option<usize>,
        bitmap_maximum_bytes: usize,
    ) -> io::Result<Self> {
        let (Some(provider_set_count), Some(code_count)) = (provider_set_count, code_count) else {
            return Ok(Self::Spool {
                spool: ServingBinaryV3ProviderCodeSpool::new()?,
                bitmap_candidate_bytes: None,
                bitmap_maximum_bytes,
                bitmap_fallback_reason: "dimensions_unavailable",
            });
        };
        let (words_per_provider, bitmap_candidate_bytes) =
            match provider_code_bitmap_layout_bytes(provider_set_count, code_count) {
                Ok(layout) => layout,
                Err(_) => {
                    return Ok(Self::Spool {
                        spool: ServingBinaryV3ProviderCodeSpool::new()?,
                        bitmap_candidate_bytes: None,
                        bitmap_maximum_bytes,
                        bitmap_fallback_reason: "matrix_size_overflow",
                    });
                }
            };
        if bitmap_candidate_bytes > bitmap_maximum_bytes {
            return Ok(Self::Spool {
                spool: ServingBinaryV3ProviderCodeSpool::new()?,
                bitmap_candidate_bytes: Some(bitmap_candidate_bytes),
                bitmap_maximum_bytes,
                bitmap_fallback_reason: "memory_cap_exceeded",
            });
        }
        let total_words = bitmap_candidate_bytes / std::mem::size_of::<u64>();
        let mut words = Vec::new();
        if words.try_reserve_exact(total_words).is_err() {
            return Ok(Self::Spool {
                spool: ServingBinaryV3ProviderCodeSpool::new()?,
                bitmap_candidate_bytes: Some(bitmap_candidate_bytes),
                bitmap_maximum_bytes,
                bitmap_fallback_reason: "allocation_failed",
            });
        }
        words.resize(total_words, 0);
        Ok(Self::Bitmap {
            words,
            words_per_provider,
            provider_set_count,
            code_count,
            input_pair_count: 0,
            unique_pair_count: 0,
            maximum_bytes: bitmap_maximum_bytes,
        })
    }

    pub(crate) fn push(&mut self, provider_set_key: i32, code_key: i32) -> io::Result<()> {
        match self {
            Self::Bitmap {
                words,
                words_per_provider,
                provider_set_count,
                code_count,
                input_pair_count,
                unique_pair_count,
                ..
            } => {
                let provider_index = usize::try_from(provider_set_key).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider_set_key cannot be negative",
                    )
                })?;
                let code_index = usize::try_from(code_key).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "code_key cannot be negative")
                })?;
                if provider_index >= *provider_set_count || code_index >= *code_count {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "provider/code pair ({provider_set_key}, {code_key}) is outside charged bitmap dimensions {} x {}",
                            provider_set_count, code_count,
                        ),
                    ));
                }
                let word_index = provider_index
                    .checked_mul(*words_per_provider)
                    .and_then(|offset| offset.checked_add(code_index / 64))
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "provider-code bitmap index overflows usize",
                        )
                    })?;
                let bit = 1u64 << (code_index % 64);
                *input_pair_count = input_pair_count.saturating_add(1);
                if words[word_index] & bit == 0 {
                    words[word_index] |= bit;
                    *unique_pair_count = unique_pair_count.saturating_add(1);
                }
                Ok(())
            }
            Self::Spool { spool, .. } => spool.push(provider_set_key, code_key),
        }
    }

    pub(crate) fn emit_sorted_unique<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        state: &mut ServingBinaryV3ProviderCodeState,
        chunk_bytes: usize,
    ) -> io::Result<ServingBinaryV3ProviderCodeSortSummary> {
        match self {
            Self::Bitmap {
                words,
                words_per_provider,
                provider_set_count,
                code_count,
                input_pair_count,
                unique_pair_count,
                maximum_bytes,
            } => {
                let mut emitted_pairs = 0u64;
                for provider_index in 0..*provider_set_count {
                    let word_start = provider_index * *words_per_provider;
                    for (relative_word, stored_word) in words
                        [word_start..word_start + *words_per_provider]
                        .iter()
                        .copied()
                        .enumerate()
                    {
                        let mut pending_bits = stored_word;
                        while pending_bits != 0 {
                            let bit_index = pending_bits.trailing_zeros() as usize;
                            let code_index = relative_word * 64 + bit_index;
                            if code_index >= *code_count {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "provider-code bitmap contains a bit outside the code dimension",
                                ));
                            }
                            state.push(
                                writer,
                                target_format,
                                provider_index as i64,
                                code_index as i64,
                            )?;
                            emitted_pairs = emitted_pairs.saturating_add(1);
                            pending_bits &= pending_bits - 1;
                        }
                    }
                }
                if emitted_pairs != *unique_pair_count {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider-code bitmap emission count mismatch",
                    ));
                }
                Ok(ServingBinaryV3ProviderCodeSortSummary {
                    input_pair_count: *input_pair_count,
                    unique_pair_count: *unique_pair_count,
                    index_mode: "provider_major_bitmap_v1",
                    bitmap_candidate_bytes: Some(words.len() as u64 * 8),
                    bitmap_charged_bytes: words.len() as u64 * 8,
                    bitmap_maximum_bytes: *maximum_bytes as u64,
                    ..ServingBinaryV3ProviderCodeSortSummary::default()
                })
            }
            Self::Spool {
                spool,
                bitmap_candidate_bytes,
                bitmap_maximum_bytes,
                bitmap_fallback_reason,
            } => {
                let mut summary =
                    spool.emit_sorted_unique(writer, target_format, state, chunk_bytes)?;
                summary.index_mode = "pair_spool_sort_v1";
                summary.bitmap_candidate_bytes = bitmap_candidate_bytes.map(|bytes| bytes as u64);
                summary.bitmap_maximum_bytes = *bitmap_maximum_bytes as u64;
                summary.bitmap_fallback_reason = Some(*bitmap_fallback_reason);
                Ok(summary)
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn provider_code_merge_pass_count(mut chunk_count: u64) -> usize {
    if chunk_count == 0 {
        return 0;
    }
    let mut pass_count = 1usize;
    while chunk_count >= SERVING_BINARY_V3_PROVIDER_CODE_MERGE_FAN_IN as u64 {
        chunk_count = chunk_count.div_ceil(SERVING_BINARY_V3_PROVIDER_CODE_MERGE_FAN_IN as u64);
        pass_count = pass_count.saturating_add(1);
    }
    pass_count
}

#[cfg(test)]
pub(crate) struct PgBinaryAssignedV3RowSource<'a, R> {
    pub(crate) reader: &'a mut R,
    pub(crate) field_count: i16,
    pub(crate) source_field_present: bool,
}

#[cfg(test)]
impl<'a, R: Read> PgBinaryAssignedV3RowSource<'a, R> {
    pub(crate) fn new(reader: &'a mut R, source_field_present: bool) -> io::Result<Self> {
        read_pg_binary_copy_header(reader)?;
        Ok(Self {
            reader,
            field_count: if source_field_present { 5 } else { 4 },
            source_field_present,
        })
    }
}

#[cfg(test)]
impl<R: Read> AssignedV3RowSource for PgBinaryAssignedV3RowSource<'_, R> {
    fn next_row(&mut self) -> io::Result<Option<AssignedV3Row>> {
        let Some(fields) =
            read_pg_binary_copy_row(self.reader, self.field_count, "PTG2 v3 assigned by-code")?
        else {
            return Ok(None);
        };
        let code_key = pg_binary_nonnegative_i32(
            required_pg_binary_field(&fields, 0, "code_key")?,
            "code_key",
        )?;
        let provider_set_key = pg_binary_nonnegative_i32(
            required_pg_binary_field(&fields, 1, "provider_set_key")?,
            "provider_set_key",
        )?;
        let provider_count = pg_binary_u64(
            required_pg_binary_field(&fields, 2, "provider_count")?,
            "provider_count",
        )?;
        let price_key = u32::try_from(pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 3, "price_key")?,
            "price_key",
        )?)
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 assigned price_key exceeds u32",
            )
        })?;
        let source_key = if self.source_field_present {
            u32::try_from(pg_binary_nonnegative_i64(
                required_pg_binary_field(&fields, 4, "source_key")?,
                "source_key",
            )?)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PTG2 v3 assigned source_key exceeds u32",
                )
            })?
        } else {
            0
        };
        Ok(Some(AssignedV3Row {
            code_key,
            provider_set_key,
            provider_count,
            price_key,
            source_key,
        }))
    }

    fn source_copy_format(&self) -> &'static str {
        "postgres_binary"
    }
}

#[cfg(test)]
pub(crate) fn write_serving_binary_v3_assigned_by_code_copy_from_pg_binary_reader<
    R: Read,
    W: Write,
>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
) -> io::Result<Value> {
    write_serving_binary_v3_assigned_by_code_copy_from_pg_binary_reader_with_limits(
        reader,
        writer,
        target_format,
        max_payload_bytes,
        max_payload_bytes,
    )
}

#[cfg(test)]
pub(crate) fn write_serving_binary_v3_assigned_by_code_copy_from_pg_binary_reader_with_limits<
    R: Read,
    W: Write,
>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    grouped_payload_bytes: usize,
    hot_payload_bytes: usize,
) -> io::Result<Value> {
    write_serving_binary_v3_assigned_by_code_copy_from_pg_binary_reader_with_provenance(
        reader,
        writer,
        target_format,
        AssignedV3EncoderOptions {
            grouped_payload_bytes,
            hot_payload_bytes,
            provider_code_sort_chunk_bytes: serving_binary_v3_provider_code_sort_chunk_bytes(),
            provider_set_count: None,
            provider_code_count: None,
            provider_code_bitmap_max_bytes: 0,
            rate_schedule_observe: false,
            source: SourceEncoding {
                count: 1,
                key_bits: 0,
                tagged_codec: TaggedServingRunCodec::new(1, 0)?,
            },
        },
        false,
    )
}

#[cfg(test)]
pub(crate) fn write_serving_binary_v3_assigned_by_code_copy_from_pg_binary_reader_with_provenance<
    R: Read,
    W: Write,
>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    options: AssignedV3EncoderOptions,
    source_field_present: bool,
) -> io::Result<Value> {
    let mut rows = PgBinaryAssignedV3RowSource::new(reader, source_field_present)?;
    write_serving_binary_v3_assigned_rows_copy_with_provenance(
        &mut rows,
        writer,
        target_format,
        options,
    )
}

pub(crate) fn write_serving_binary_v3_assigned_rows_copy_with_provenance<
    R: AssignedV3RowSource,
    W: Write,
>(
    rows: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    options: AssignedV3EncoderOptions,
) -> io::Result<Value> {
    let AssignedV3EncoderOptions {
        grouped_payload_bytes,
        hot_payload_bytes,
        provider_code_sort_chunk_bytes,
        provider_set_count,
        provider_code_count,
        provider_code_bitmap_max_bytes,
        rate_schedule_observe,
        source,
    } = options;
    let source_count = source.count;
    let source_bits = source.key_bits;
    if provider_code_sort_chunk_bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-code sort chunk bytes must be positive",
        ));
    }
    validate_source_encoding(source_count, source_bits)?;
    if source.tagged_codec.source_count() != source_count
        || source.tagged_codec.source_key_bytes()
            != source_key_bytes(source_count).map_err(to_io_error)?
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source_key_bytes does not match source_count",
        ));
    }
    write_serving_binary_copy_header(writer, target_format)?;
    let source_copy_format = rows.source_copy_format();
    let mut provider_projection_by_key =
        ServingBinaryV3ProviderProjections::new(provider_set_count);
    let mut provider_shard_state = ServingBinaryByCodeProviderShardState::new(
        grouped_payload_bytes,
        source_count,
        source_bits,
    )?;
    let mut forward_page_candidates = BinaryHeap::new();
    let mut forward_page_block_stats = ServingBinaryV3BlockStats::default();
    let mut previous_row_key: Option<(i32, i32, u32, u32)> = None;
    let mut row_count = 0u64;
    let mut code_count = 0u64;
    let mut maximum_price_key: Option<u32> = None;
    let mut provider_code_index = ServingBinaryV3ProviderCodeIndex::new(
        provider_set_count,
        provider_code_count,
        provider_code_bitmap_max_bytes,
    )?;
    let mut rate_schedule_observer = if rate_schedule_observe {
        let Some(provider_set_count) = provider_set_count else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rate-schedule observe mode requires the exact provider-set count",
            ));
        };
        Some(RateScheduleObserver::new(provider_set_count)?)
    } else {
        None
    };
    let mut previous_provider_code_pair: Option<(i32, i32)> = None;

    while let Some(AssignedV3Row {
        code_key,
        provider_set_key,
        provider_count,
        price_key,
        source_key,
    }) = rows.next_row()?
    {
        if u64::from(source_key) >= source_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "PTG2 v3 assigned source_key {source_key} is outside source_count {source_count}"
                ),
            ));
        }
        let row_key = (code_key, provider_set_key, price_key, source_key);
        if previous_row_key.is_some_and(|previous| row_key < previous) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 assigned by-code rows must be ordered by code_key, provider_set_key, price_key",
            ));
        }
        previous_row_key = Some(row_key);
        if let Some(observer) = rate_schedule_observer.as_mut() {
            let provider_set_key = match u32::try_from(provider_set_key) {
                Ok(provider_set_key) => provider_set_key,
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "rate-schedule provider_set_key cannot be negative",
                    ));
                }
            };
            let code_key = match u32::try_from(code_key) {
                Ok(code_key) => code_key,
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "rate-schedule code_key cannot be negative",
                    ));
                }
            };
            observer.observe(RateScheduleOccurrence {
                provider_set_key,
                code_key,
                price_set_key: price_key,
                source_key,
            })?;
        }
        let provider_code_pair = (provider_set_key, code_key);
        if previous_provider_code_pair != Some(provider_code_pair) {
            provider_code_index.push(provider_set_key, code_key)?;
            previous_provider_code_pair = Some(provider_code_pair);
        }

        if provider_shard_state.current_code != Some(code_key) {
            write_serving_binary_v3_forward_page(
                writer,
                target_format,
                hot_payload_bytes,
                provider_shard_state.current_code,
                &mut forward_page_candidates,
                &mut forward_page_block_stats,
                source,
            )?;
            code_count = code_count.saturating_add(1);
        }
        let provider_shard_block_key =
            serving_binary_by_code_provider_shard_block_key(code_key, provider_set_key)?;
        if provider_shard_state.current_block_key != Some(provider_shard_block_key) {
            append_serving_binary_by_code_provider_group(
                writer,
                &mut provider_shard_state,
                target_format,
            )?;
            flush_serving_binary_by_code_provider_shard_fragment(
                writer,
                &mut provider_shard_state,
                target_format,
            )?;
            provider_shard_state.begin_logical_shard(code_key, provider_shard_block_key)?;
        } else if provider_shard_state.current_provider_set_key != Some(provider_set_key) {
            append_serving_binary_by_code_provider_group(
                writer,
                &mut provider_shard_state,
                target_format,
            )?;
            provider_shard_state.current_group_is_continuation = false;
        }
        provider_shard_state.current_provider_set_key = Some(provider_set_key);
        push_serving_binary_by_code_occurrence(
            writer,
            &mut provider_shard_state,
            target_format,
            price_key,
            source_key,
        )?;
        push_serving_binary_v3_forward_page_candidate(
            &mut forward_page_candidates,
            (price_key, provider_set_key, source_key, provider_count),
        );
        provider_projection_by_key.push(
            provider_set_key,
            provider_count,
            code_key,
            price_key,
            source_key,
        )?;
        maximum_price_key = Some(maximum_price_key.map_or(price_key, |value| value.max(price_key)));
        row_count = row_count.saturating_add(1);
    }

    append_serving_binary_by_code_provider_group(writer, &mut provider_shard_state, target_format)?;
    flush_serving_binary_by_code_provider_shard_fragment(
        writer,
        &mut provider_shard_state,
        target_format,
    )?;
    write_serving_binary_v3_forward_page(
        writer,
        target_format,
        hot_payload_bytes,
        provider_shard_state.current_code,
        &mut forward_page_candidates,
        &mut forward_page_block_stats,
        source,
    )?;
    let provider_shard_copy_record_count = provider_shard_state.copy_record_count;
    let provider_shard_block_count = provider_shard_state.logical_block_count;
    provider_projection_by_key.validate_complete()?;
    let provider_count_payload =
        serving_binary_provider_projection_count_payload(&provider_projection_by_key);
    let mut provider_count_block_stats = ServingBinaryV3BlockStats::default();
    if provider_count_payload.is_empty() {
        write_serving_binary_copy_record_with_stats(
            writer,
            target_format,
            PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND,
            0,
            0,
            0,
            &[],
        )?;
        provider_count_block_stats.logical_block_count = 1;
        provider_count_block_stats.record_queued_payload(0);
    } else {
        write_serving_binary_v3_logical_block(
            writer,
            target_format,
            hot_payload_bytes,
            ServingBinaryV3LogicalBlock {
                artifact_kind: PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND,
                block_key: 0,
                entry_count: provider_projection_by_key.len(),
                payload: &provider_count_payload,
            },
            &mut provider_count_block_stats,
        )?;
    }
    provider_shard_state.copy_record_count = provider_shard_state
        .copy_record_count
        .saturating_add(provider_count_block_stats.copy_record_count);
    let maximum_code_keys = usize::try_from(code_count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "PTG2 v3 code count exceeds usize",
        )
    })?;
    let mut provider_code_state =
        ServingBinaryV3ProviderCodeState::new(grouped_payload_bytes, Some(maximum_code_keys))?;
    let provider_code_sort = provider_code_index.emit_sorted_unique(
        writer,
        target_format,
        &mut provider_code_state,
        provider_code_sort_chunk_bytes,
    )?;
    provider_code_state.finish(writer, target_format)?;
    let mut provider_page_block_stats = ServingBinaryV3BlockStats::default();
    write_serving_binary_v3_provider_pages(
        writer,
        target_format,
        hot_payload_bytes,
        &provider_projection_by_key,
        &mut provider_page_block_stats,
        source_count,
        source_bits,
    )?;
    writer.flush_shared_block_preparation()?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND,
        &mut provider_count_block_stats,
    )?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
        &mut provider_code_state.block_stats,
    )?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND,
        &mut forward_page_block_stats,
    )?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND,
        &mut provider_page_block_stats,
    )?;
    let by_code_copy_record_count = provider_shard_copy_record_count;
    let provider_code_summary = json!({
        "name": "serving_binary_v3_provider_set_codes",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "encoder_kind": PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
        "artifact_kind": PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
        "row_count": provider_code_state.row_count,
        "pair_count": provider_code_state.code_count,
        "duplicate_pair_count": provider_code_state.duplicate_pair_count,
        "index_mode": provider_code_sort.index_mode,
        "bitmap_candidate_bytes": provider_code_sort.bitmap_candidate_bytes,
        "bitmap_charged_bytes": provider_code_sort.bitmap_charged_bytes,
        "bitmap_maximum_bytes": provider_code_sort.bitmap_maximum_bytes,
        "bitmap_fallback_reason": provider_code_sort.bitmap_fallback_reason,
        "spool_input_pair_count": provider_code_sort.input_pair_count,
        "spool_unique_pair_count": provider_code_sort.unique_pair_count,
        "spool_bytes": provider_code_sort.spill_bytes,
        "scratch_bytes_read": provider_code_sort.scratch_read_bytes.saturating_add(provider_code_state.scratch_bytes_read),
        "scratch_bytes_written": provider_code_sort.scratch_written_bytes.saturating_add(provider_code_state.scratch_bytes_written),
        "sort_scratch_bytes_read": provider_code_sort.scratch_read_bytes,
        "sort_scratch_bytes_written": provider_code_sort.scratch_written_bytes,
        "block_spool_scratch_bytes_read": provider_code_state.scratch_bytes_read,
        "block_spool_scratch_bytes_written": provider_code_state.scratch_bytes_written,
        "sort_chunk_bytes": provider_code_sort_chunk_bytes,
        "sort_chunk_count": provider_code_sort.chunk_count,
        "merge_pass_count": provider_code_sort.merge_pass_count,
        "maximum_merge_fan_in": provider_code_sort.maximum_merge_fan_in,
        "external_sort": provider_code_sort.external_sort,
        "provider_set_count": provider_code_state.provider_set_count,
        "maximum_code_keys_buffered": provider_code_state.maximum_code_keys_buffered,
        "code_count": provider_code_state.code_count,
        "container_count": provider_code_state.container_count,
        "sparse_container_count": provider_code_state.sparse_container_count,
        "run_container_count": provider_code_state.run_container_count,
        "bitmap_container_count": provider_code_state.bitmap_container_count,
        "block_span": PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_BLOCK_SPAN,
        "block_count": provider_code_state.block_stats.logical_block_count,
        "copy_record_count": provider_code_state.block_stats.copy_record_count,
        "block_bytes": grouped_payload_bytes,
        "source_copy_format": "fused_assigned_by_code",
        "target_copy_format": target_format.label(),
        "storage": provider_code_state.block_stats.storage_summary(),
        "source_count": source_count,
        "source_key_bits": source_bits,
    });
    let forward_page_summary = json!({
        "name": "serving_binary_v3_by_code_page",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "artifact_kind": PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND,
        "payload_format_version": PTG2_SERVING_BINARY_PAGE_FORMAT_VERSION,
        "ranking": ["price_key", "provider_set_key", "source_key", "provider_count"],
        "page_rows": PTG2_SERVING_BINARY_V3_PAGE_ROWS,
        "row_count": forward_page_block_stats.entry_count,
        "code_count": forward_page_block_stats.logical_block_count,
        "block_count": forward_page_block_stats.logical_block_count,
        "copy_record_count": forward_page_block_stats.copy_record_count,
        "block_bytes": hot_payload_bytes,
        "storage": forward_page_block_stats.storage_summary(),
        "source_count": source_count,
        "source_key_bits": source_bits,
    });
    let provider_page_row_count = provider_projection_by_key
        .iter()
        .map(|(_, projection)| projection.page_rows.len() as u64)
        .sum::<u64>();
    let provider_page_source_row_count = provider_projection_by_key
        .iter()
        .map(|(_, projection)| projection.total_row_count)
        .sum::<u64>();
    let truncated_provider_set_count = provider_projection_by_key
        .iter()
        .filter(|(_, projection)| projection.total_row_count > projection.page_rows.len() as u64)
        .count();
    let provider_page_summary = json!({
        "name": "serving_binary_v3_provider_set_page",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "artifact_kind": PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND,
        "payload_format_version": PTG2_SERVING_BINARY_PAGE_FORMAT_VERSION,
        "block_span": PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_BLOCK_SPAN,
        "page_rows": PTG2_SERVING_BINARY_V3_PAGE_ROWS,
        "row_count": provider_page_row_count,
        "source_row_count": provider_page_source_row_count,
        "provider_set_count": provider_projection_by_key.len(),
        "provider_projection": provider_projection_by_key.storage_summary(),
        "truncated_provider_set_count": truncated_provider_set_count,
        "block_count": provider_page_block_stats.logical_block_count,
        "copy_record_count": provider_page_block_stats.copy_record_count,
        "block_bytes": hot_payload_bytes,
        "storage": provider_page_block_stats.storage_summary(),
        "source_count": source_count,
        "source_key_bits": source_bits,
    });
    provider_shard_state.copy_record_count = provider_shard_state
        .copy_record_count
        .saturating_add(provider_code_state.block_stats.copy_record_count)
        .saturating_add(forward_page_block_stats.copy_record_count)
        .saturating_add(provider_page_block_stats.copy_record_count);
    write_serving_binary_copy_trailer(writer, target_format)?;
    writer.flush()?;
    let price_key_upper_bound = maximum_price_key.map_or(0u64, |key| u64::from(key) + 1);
    let rate_schedule_observe_summary = match rate_schedule_observer {
        Some(observer) => {
            let observe_summary = observer.finish()?;
            if observe_summary.rate_occurrence_count_r != row_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "rate-schedule observe occurrence count differs from encoded rows",
                ));
            }
            serde_json::to_value(observe_summary).map_err(to_io_error)?
        }
        None => json!({
            "enabled": false,
            "format": "ptg2_rate_schedule_observe_v1",
            "representation_effect": "observe_only_no_serving_change",
            "gate_environment": RATE_SCHEDULE_OBSERVE_ENV,
            "reason": "feature_flag_disabled",
        }),
    };
    Ok(json!({
        "name": "serving_binary_v3_assigned_by_code",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "encoder_kind": PTG2_SERVING_BINARY_BY_CODE_ASSIGNED_V3_ENCODER_KIND,
        "artifact_kind": PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        "emitted_artifact_kinds": [
            PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
            PTG2_SERVING_BINARY_BY_CODE_PRICE_PAGE_V4_KIND,
            PTG2_SERVING_BINARY_PROVIDER_COUNT_DICTIONARY_KIND,
            PTG2_SERVING_BINARY_PROVIDER_SET_CODES_V3_KIND,
            PTG2_SERVING_BINARY_PROVIDER_SET_PAGE_V3_KIND,
        ],
        "row_count": row_count,
        "group_count": provider_shard_state.group_count,
        "code_count": code_count,
        "provider_shard_span": PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN,
        "block_count": provider_shard_block_count,
        "by_code_provider_shard": {
            "artifact_kind": PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
            "payload_format_version": PTG2_SERVING_BINARY_V3_GROUPED_FORMAT_VERSION,
            "provider_shard_span": PTG2_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN,
            "group_count": provider_shard_state.group_count,
            "occurrence_chunk_count": provider_shard_state.occurrence_chunk_count,
            "group_encoding": "direct_append_v1",
            "temporary_group_allocations_avoided": provider_shard_state.occurrence_chunk_count,
            "temporary_group_payload_bytes_avoided": provider_shard_state.direct_group_payload_bytes,
            "maximum_occurrences_buffered": provider_shard_state.maximum_occurrences_buffered,
            "block_count": provider_shard_block_count,
            "copy_record_count": provider_shard_copy_record_count,
        },
        "price_set_count": price_key_upper_bound,
        "maximum_price_key": maximum_price_key,
        "price_key_upper_bound": price_key_upper_bound,
        "provider_set_count": provider_projection_by_key.len(),
        "source_count": source_count,
        "source_key_bits": source_bits,
        "source_key_bit_order": "lsb0",
        "copy_record_count": provider_shard_state.copy_record_count,
        "by_code_copy_record_count": by_code_copy_record_count,
        "provider_set_codes": provider_code_summary,
        "by_code_page": forward_page_summary,
        "provider_set_page": provider_page_summary,
        "rate_schedule_observe": rate_schedule_observe_summary,
        "shared_block_preparation": writer.shared_block_preparation_summary(),
        "byte_count": writer.byte_count(),
        "block_bytes": grouped_payload_bytes,
        "hot_block_bytes": hot_payload_bytes,
        "source_copy_format": source_copy_format,
        "target_copy_format": target_format.label(),
    }))
}

pub(crate) struct ServingBinaryV3PriceDictionaryState {
    pub(crate) max_payload_bytes: usize,
    pub(crate) expected_price_key: u64,
    pub(crate) current_payload: Vec<u8>,
    pub(crate) current_entry_count: usize,
    pub(crate) block_no: usize,
    pub(crate) block_stats: ServingBinaryV3BlockStats,
}

impl ServingBinaryV3PriceDictionaryState {
    pub(crate) fn new(max_payload_bytes: usize) -> io::Result<Self> {
        if max_payload_bytes < GLOBAL_ID_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "PTG2 v3 price dictionary block limit must be at least {GLOBAL_ID_BYTES} bytes"
                ),
            ));
        }
        Ok(Self {
            max_payload_bytes,
            expected_price_key: 0,
            current_payload: Vec::with_capacity(max_payload_bytes.min(1024 * 1024)),
            current_entry_count: 0,
            block_no: 0,
            block_stats: ServingBinaryV3BlockStats::default(),
        })
    }

    pub(crate) fn push<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
        price_key: u64,
        price_set_id: [u8; GLOBAL_ID_BYTES],
    ) -> io::Result<()> {
        if price_key != self.expected_price_key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "PTG2 v3 price dictionary keys must be dense and ordered from zero: expected {}, got {price_key}",
                    self.expected_price_key
                ),
            ));
        }
        if price_key > u64::from(u32::MAX) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price dictionary key exceeds u32",
            ));
        }
        if !self.current_payload.is_empty()
            && self.current_payload.len() + GLOBAL_ID_BYTES > self.max_payload_bytes
        {
            self.flush_block(writer, target_format)?;
        }
        self.current_payload.extend_from_slice(&price_set_id);
        self.current_entry_count += 1;
        self.expected_price_key = self.expected_price_key.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price dictionary key overflows u64",
            )
        })?;
        Ok(())
    }

    pub(crate) fn flush_block<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        if self.current_entry_count == 0 {
            return Ok(());
        }
        write_serving_binary_copy_record_with_stats(
            writer,
            target_format,
            PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
            0,
            self.block_no,
            self.current_entry_count,
            &self.current_payload,
        )?;
        self.block_stats.logical_block_count =
            self.block_stats.logical_block_count.saturating_add(1);
        self.block_stats
            .record_queued_payload(self.current_payload.len());
        self.block_stats.entry_count = self
            .block_stats
            .entry_count
            .saturating_add(self.current_entry_count as u64);
        self.current_payload.clear();
        self.current_entry_count = 0;
        self.block_no += 1;
        Ok(())
    }

    pub(crate) fn finish<W: SharedBlockCopyWriter>(
        &mut self,
        writer: &mut W,
        target_format: ServingBinaryTargetCopyFormat,
    ) -> io::Result<()> {
        self.flush_block(writer, target_format)?;
        if self.block_stats.copy_record_count == 0 {
            write_serving_binary_copy_record_with_stats(
                writer,
                target_format,
                PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
                0,
                0,
                0,
                &[],
            )?;
            self.block_stats.logical_block_count = 1;
            self.block_stats.record_queued_payload(0);
        }
        Ok(())
    }
}

pub(crate) fn serving_binary_v3_price_dictionary_summary<W: Write>(
    state: &ServingBinaryV3PriceDictionaryState,
    writer: &CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
    source_copy_format: &str,
) -> Value {
    json!({
        "name": "serving_binary_v3_price_dictionary",
        "format": PTG2_SERVING_BINARY_V3_FORMAT,
        "encoder_kind": PTG2_SERVING_BINARY_PRICE_DICTIONARY_V3_ENCODER_KIND,
        "artifact_kind": PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
        "dense_price_ordering": "minimum_negotiated_rate_then_global_id_128_v1",
        "price_set_count": state.expected_price_key,
        "row_count": state.expected_price_key,
        "id_bytes": GLOBAL_ID_BYTES,
        "block_count": state.block_stats.logical_block_count,
        "copy_record_count": state.block_stats.copy_record_count,
        "byte_count": writer.byte_count(),
        "block_bytes": max_payload_bytes,
        "source_copy_format": source_copy_format,
        "target_copy_format": target_format.label(),
        "storage": state.block_stats.storage_summary(),
        "shared_block_preparation": writer.shared_block_preparation_summary(),
    })
}

#[cfg(test)]
pub(crate) fn write_serving_binary_v3_price_dictionary_copy_from_pg_binary_reader<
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
    let mut state = ServingBinaryV3PriceDictionaryState::new(max_payload_bytes)?;
    while let Some(fields) = read_pg_binary_copy_row(reader, 2, "PTG2 v3 price dictionary")? {
        let price_key = u64::try_from(pg_binary_nonnegative_i64(
            required_pg_binary_field(&fields, 0, "price_key")?,
            "price_key",
        )?)
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "PTG2 v3 price dictionary key cannot be negative",
            )
        })?;
        let price_set_id =
            serving_parse_global_id_binary(required_pg_binary_field(&fields, 1, "price_set_id")?)?;
        state.push(writer, target_format, price_key, price_set_id)?;
    }
    state.finish(writer, target_format)?;
    write_serving_binary_copy_trailer(writer, target_format)?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
        &mut state.block_stats,
    )?;
    writer.flush()?;
    Ok(serving_binary_v3_price_dictionary_summary(
        &state,
        writer,
        target_format,
        max_payload_bytes,
        "postgres_binary",
    ))
}

#[cfg(test)]
pub(crate) fn write_serving_binary_v3_price_dictionary_copy_from_fixed_reader<R: Read, W: Write>(
    reader: &mut R,
    writer: &mut CountingWriter<W>,
    target_format: ServingBinaryTargetCopyFormat,
    max_payload_bytes: usize,
) -> io::Result<Value> {
    write_serving_binary_copy_header(writer, target_format)?;
    let mut state = ServingBinaryV3PriceDictionaryState::new(max_payload_bytes)?;
    while let Some((price_key, price_set_id)) = read_v3_price_key_map_by_key_record(reader)? {
        state.push(writer, target_format, u64::from(price_key), price_set_id)?;
    }
    state.finish(writer, target_format)?;
    write_serving_binary_copy_trailer(writer, target_format)?;
    writer.hydrate_shared_block_stats(
        PTG2_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
        &mut state.block_stats,
    )?;
    writer.flush()?;
    Ok(serving_binary_v3_price_dictionary_summary(
        &state,
        writer,
        target_format,
        max_payload_bytes,
        "price_key_map_by_key_fixed_v1",
    ))
}
