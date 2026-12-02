//! Native decoders for strict PTG V3/V4 shared-block serving payloads.

/// Domain-classified error returned by strict PTG serving decoders.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ptg2DecodeError {
    SharedBlock(&'static str),
    ManifestArtifact(&'static str),
}

impl Ptg2DecodeError {
    /// Format a tagged message so Python callers preserve exact exception types.
    pub fn tagged_message(self) -> String {
        match self {
            Self::SharedBlock(message) => format!("shared:{message}"),
            Self::ManifestArtifact(message) => format!("manifest:{message}"),
        }
    }
}

/// Parameters for decoding one provider set's ordered forward occurrences.
pub struct ForwardOccurrencesSpec {
    pub source_count: i64,
    pub source_bits: i64,
    pub price_item_count: Option<u64>,
    pub previous_occurrence: Option<(u32, u32)>,
}

/// Parameters for validating and filtering one grouped by-code forward fragment.
pub struct ForwardFragmentSpec<'a> {
    pub entry_count: i64,
    pub expected_source_count: Option<i64>,
    pub price_item_count: Option<u64>,
    pub provider_key_min: Option<i64>,
    pub provider_key_max: Option<i64>,
    pub previous_provider_set_key: Option<i64>,
    pub previous_occurrence: Option<(u32, u32)>,
    pub provider_filter_sorted: Option<&'a [u32]>,
    pub source_filter_sorted: Option<&'a [u32]>,
    pub prefix_bound: Option<(usize, bool)>,
}

/// Validated output and cursor state from one grouped forward fragment parse.
#[derive(Debug, Eq, PartialEq)]
pub struct DecodedForwardFragment {
    pub selected_triples: Vec<(u32, u32, u32)>,
    pub first_triple: (u32, u32, u32),
    pub last_provider_set_key: u32,
    pub last_occurrence: (u32, u32),
    pub source_count: u32,
}

/// Read one canonical unsigned 64-bit varint from `encoded_bytes` at `offset`.
pub fn read_strict_uvarint(
    encoded_bytes: &[u8],
    offset: usize,
) -> Result<(u64, usize), &'static str> {
    let mut cursor = offset;
    let mut decoded_value = 0_u64;
    let mut shift = 0_u32;
    loop {
        if cursor >= encoded_bytes.len() {
            return Err("shared PTG payload ended inside a uvarint");
        }
        let current_byte = encoded_bytes[cursor];
        cursor += 1;
        if shift == 63 && current_byte > 1 {
            return Err("shared PTG payload uvarint exceeds uint64");
        }
        decoded_value |= u64::from(current_byte & 0x7F) << shift;
        if current_byte < 0x80 {
            if cursor - offset > 1 && current_byte == 0 {
                return Err("shared PTG payload contains a non-canonical uvarint");
            }
            return Ok((decoded_value, cursor));
        }
        shift += 7;
        if shift > 63 {
            return Err("shared PTG payload uvarint exceeds uint64");
        }
    }
}

/// Validate `source_count` and return its minimum dense-key bit width.
pub fn dense_source_key_bits(source_count: i64) -> Result<u32, &'static str> {
    if !(1..=(1_i64 << 31)).contains(&source_count) {
        return Err("shared PTG source_count must be in 1..=2^31");
    }
    if source_count == 1 {
        return Ok(0);
    }
    let max_index = (source_count - 1) as u64;
    Ok(u64::BITS - max_index.leading_zeros())
}

/// Validate a dense-source header and return `(source_count, source_bits, next_offset)`.
pub fn decode_dense_source_header(
    encoded_bytes: &[u8],
    offset: usize,
    format_version: u8,
    expected_source_count: Option<i64>,
) -> Result<(u32, u32, usize), &'static str> {
    if offset >= encoded_bytes.len() || encoded_bytes[offset] != format_version {
        return Err("shared PTG payload has an unsupported format version");
    }
    let (raw_source_count, mut cursor) = read_strict_uvarint(encoded_bytes, offset + 1)?;
    if cursor >= encoded_bytes.len() {
        return Err("shared PTG payload is missing source_bits");
    }
    let source_bits = u32::from(encoded_bytes[cursor]);
    cursor += 1;
    let source_count_i64 = i64::try_from(raw_source_count)
        .map_err(|_| "shared PTG source_count must be in 1..=2^31")?;
    let expected_bits = dense_source_key_bits(source_count_i64)?;
    if source_bits != expected_bits {
        return Err("shared PTG payload source_bits does not match source_count");
    }
    if expected_source_count.is_some_and(|expected_count| source_count_i64 != expected_count) {
        return Err("shared PTG payload source_count does not match the snapshot manifest");
    }
    Ok((raw_source_count as u32, source_bits, cursor))
}

#[inline]
fn extract_packed_bits(encoded_slice: &[u8], bit_offset: usize, bit_width: u32) -> u32 {
    let byte_index = bit_offset >> 3;
    let bit_shift = (bit_offset & 7) as u32;
    let remaining = &encoded_slice[byte_index..];
    let word = if remaining.len() >= 8 {
        let mut word_bytes = [0_u8; 8];
        word_bytes.copy_from_slice(&remaining[..8]);
        u64::from_le_bytes(word_bytes)
    } else {
        let mut word_bytes = [0_u8; 8];
        word_bytes[..remaining.len()].copy_from_slice(remaining);
        u64::from_le_bytes(word_bytes)
    };
    let bit_mask = (1_u64 << bit_width) - 1;
    ((word >> bit_shift) & bit_mask) as u32
}

fn validated_source_slice<'a>(
    encoded_bytes: &'a [u8],
    offset: usize,
    entry_count: usize,
    source_count: i64,
    source_bits: i64,
    messages: (&'static str, &'static str, &'static str),
) -> Result<(&'a [u8], usize, u32, u32), &'static str> {
    let expected_bits = dense_source_key_bits(source_count)?;
    if source_bits != i64::from(expected_bits) {
        return Err(messages.0);
    }
    let total_bits = (entry_count as u128) * (expected_bits as u128);
    let byte_count = usize::try_from(total_bits.div_ceil(8)).map_err(|_| messages.1)?;
    let end_offset = offset.checked_add(byte_count).ok_or(messages.1)?;
    if end_offset > encoded_bytes.len() {
        return Err(messages.1);
    }
    let encoded_slice = &encoded_bytes[offset..end_offset];
    let remainder_bits = (total_bits % 8) as u32;
    if remainder_bits != 0
        && !encoded_slice.is_empty()
        && (encoded_slice[encoded_slice.len() - 1] >> remainder_bits) != 0
    {
        return Err(messages.2);
    }
    Ok((
        encoded_slice,
        end_offset,
        source_count as u32,
        expected_bits,
    ))
}

/// Decode a validated bit-packed source-key vector from `encoded_bytes` at `offset`.
pub fn decode_dense_source_vector(
    encoded_bytes: &[u8],
    offset: usize,
    entry_count: i64,
    source_count: i64,
    source_bits: i64,
) -> Result<(Vec<u32>, usize), &'static str> {
    if entry_count < 0 {
        return Err("shared PTG source vector count is negative");
    }
    let normalized_entries =
        usize::try_from(entry_count).map_err(|_| "shared PTG source vector is truncated")?;
    let (encoded_slice, end_offset, max_source_count, bit_width) = validated_source_slice(
        encoded_bytes,
        offset,
        normalized_entries,
        source_count,
        source_bits,
        (
            "shared PTG source vector width is invalid",
            "shared PTG source vector is truncated",
            "shared PTG source vector has non-zero padding bits",
        ),
    )?;
    if bit_width == 0 {
        let mut source_keys = Vec::new();
        source_keys
            .try_reserve_exact(normalized_entries)
            .map_err(|_| "shared PTG source vector is truncated")?;
        source_keys.resize(normalized_entries, 0);
        return Ok((source_keys, end_offset));
    }
    let mut source_keys = Vec::with_capacity(normalized_entries);
    let width_usize = bit_width as usize;
    for entry_index in 0..normalized_entries {
        let source_key = extract_packed_bits(encoded_slice, entry_index * width_usize, bit_width);
        if source_key >= max_source_count {
            return Err("shared PTG source vector contains an out-of-range key");
        }
        source_keys.push(source_key);
    }
    Ok((source_keys, end_offset))
}

pub type OccurrencePair = (u32, u32);
pub type DecodedOccurrences = (Vec<OccurrencePair>, usize, OccurrencePair);
type VisitedOccurrenceBounds = (usize, OccurrencePair, OccurrencePair);

fn validate_price_key(
    raw_price_key: u64,
    price_item_count: Option<u64>,
) -> Result<u32, Ptg2DecodeError> {
    if raw_price_key > u64::from(u32::MAX)
        || price_item_count.is_some_and(|item_limit| raw_price_key >= item_limit)
    {
        return Err(Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 grouped by-code price key is out of range",
        ));
    }
    Ok(raw_price_key as u32)
}

fn visit_provider_occurrences<F>(
    fragment_bytes: &[u8],
    offset: usize,
    spec: &ForwardOccurrencesSpec,
    mut on_occurrence: F,
) -> Result<VisitedOccurrenceBounds, Ptg2DecodeError>
where
    F: FnMut(u32, u32),
{
    let (raw_count, mut cursor) =
        read_strict_uvarint(fragment_bytes, offset).map_err(Ptg2DecodeError::SharedBlock)?;
    if raw_count == 0 {
        return Err(Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 grouped by-code occurrence count is invalid",
        ));
    }
    let price_key_count = usize::try_from(raw_count).map_err(|_| {
        Ptg2DecodeError::SharedBlock("PTG2 v3 grouped by-code source vector is truncated")
    })?;
    if spec.source_count == 1 && spec.source_bits == 0 {
        return visit_single_source_occurrences(
            fragment_bytes,
            cursor,
            price_key_count,
            spec,
            on_occurrence,
        );
    }
    let mut price_keys = Vec::with_capacity(price_key_count.min(4096));
    for _ in 0..price_key_count {
        let (raw_price_key, next_cursor) =
            read_strict_uvarint(fragment_bytes, cursor).map_err(Ptg2DecodeError::SharedBlock)?;
        cursor = next_cursor;
        price_keys.push(validate_price_key(raw_price_key, spec.price_item_count)?);
    }
    let (encoded_slice, end_offset, max_source_count, bit_width) = validated_source_slice(
        fragment_bytes,
        cursor,
        price_key_count,
        spec.source_count,
        spec.source_bits,
        (
            "PTG2 v3 grouped by-code source vector width is invalid",
            "PTG2 v3 grouped by-code source vector is truncated",
            "PTG2 v3 grouped by-code source vector has non-zero padding bits",
        ),
    )
    .map_err(Ptg2DecodeError::SharedBlock)?;
    let mut previous_pair = spec.previous_occurrence;
    let mut first_pair = (0_u32, 0_u32);
    let width_usize = bit_width as usize;
    for (entry_index, &price_key) in price_keys.iter().enumerate() {
        let source_key = if bit_width == 0 {
            0
        } else {
            extract_packed_bits(encoded_slice, entry_index * width_usize, bit_width)
        };
        if source_key >= max_source_count {
            return Err(Ptg2DecodeError::SharedBlock(
                "PTG2 v3 grouped by-code source key is out of range",
            ));
        }
        let current_pair = (price_key, source_key);
        if previous_pair.is_some_and(|prev| current_pair < prev) {
            return Err(Ptg2DecodeError::ManifestArtifact(
                "PTG2 v3 grouped by-code occurrences are not ordered",
            ));
        }
        if entry_index == 0 {
            first_pair = current_pair;
        }
        previous_pair = Some(current_pair);
        on_occurrence(price_key, source_key);
    }
    Ok((end_offset, first_pair, previous_pair.unwrap_or(first_pair)))
}

fn visit_single_source_occurrences<F>(
    fragment_bytes: &[u8],
    mut cursor: usize,
    price_key_count: usize,
    spec: &ForwardOccurrencesSpec,
    mut on_occurrence: F,
) -> Result<VisitedOccurrenceBounds, Ptg2DecodeError>
where
    F: FnMut(u32, u32),
{
    let mut previous_pair = spec.previous_occurrence;
    let mut first_pair = (0_u32, 0_u32);
    for entry_index in 0..price_key_count {
        let (raw_price_key, next_cursor) =
            read_strict_uvarint(fragment_bytes, cursor).map_err(Ptg2DecodeError::SharedBlock)?;
        cursor = next_cursor;
        let price_key = validate_price_key(raw_price_key, spec.price_item_count)?;
        let current_pair = (price_key, 0_u32);
        if previous_pair.is_some_and(|prev| current_pair < prev) {
            return Err(Ptg2DecodeError::ManifestArtifact(
                "PTG2 v3 grouped by-code occurrences are not ordered",
            ));
        }
        if entry_index == 0 {
            first_pair = current_pair;
        }
        previous_pair = Some(current_pair);
        on_occurrence(price_key, 0);
    }
    let (_slice, end_offset, _max_source, _bits) = validated_source_slice(
        fragment_bytes,
        cursor,
        price_key_count,
        1,
        0,
        (
            "PTG2 v3 grouped by-code source vector width is invalid",
            "PTG2 v3 grouped by-code source vector is truncated",
            "PTG2 v3 grouped by-code source vector has non-zero padding bits",
        ),
    )
    .map_err(Ptg2DecodeError::SharedBlock)?;
    Ok((end_offset, first_pair, previous_pair.unwrap_or(first_pair)))
}

/// Decode one provider set's ordered `(price_key, source_key)` pairs.
pub fn decode_forward_occurrences(
    fragment_bytes: &[u8],
    offset: usize,
    spec: &ForwardOccurrencesSpec,
    collect_pairs: bool,
) -> Result<DecodedOccurrences, Ptg2DecodeError> {
    let mut pairs = Vec::new();
    let (end_offset, first_pair, last_pair) =
        visit_provider_occurrences(fragment_bytes, offset, spec, |price_key, source_key| {
            if collect_pairs {
                pairs.push((price_key, source_key));
            }
        })?;
    if !collect_pairs {
        pairs.push(first_pair);
    }
    Ok((pairs, end_offset, last_pair))
}

fn validate_provider_set_key(
    candidate_key: u128,
    previous_key: Option<i64>,
    spec: &ForwardFragmentSpec<'_>,
) -> Result<u32, Ptg2DecodeError> {
    let max_dense_key = 0x7FFF_FFFF_u128;
    if candidate_key > max_dense_key
        || previous_key.is_some_and(|prev| (candidate_key as i128) < i128::from(prev))
    {
        return Err(Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 grouped by-code provider sets are not ordered",
        ));
    }
    let key_i128 = candidate_key as i128;
    if spec
        .provider_key_min
        .is_some_and(|min_key| key_i128 < i128::from(min_key))
        || spec
            .provider_key_max
            .is_some_and(|max_key| key_i128 >= i128::from(max_key))
    {
        return Err(Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 provider set is outside its forward shard",
        ));
    }
    Ok(candidate_key as u32)
}

/// Validate a grouped by-code forward fragment and return only filter-matched triples.
pub fn decode_forward_fragment(
    fragment_bytes: &[u8],
    spec: &ForwardFragmentSpec<'_>,
) -> Result<DecodedForwardFragment, Ptg2DecodeError> {
    let (source_count, source_bits, mut cursor) =
        decode_dense_source_header(fragment_bytes, 0, 2, spec.expected_source_count)
            .map_err(Ptg2DecodeError::SharedBlock)?;
    if spec.entry_count <= 0 {
        return Err(Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 grouped by-code fragment has an invalid entry count",
        ));
    }
    let entry_count = usize::try_from(spec.entry_count).map_err(|_| {
        Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 grouped by-code fragment has an invalid entry count",
        )
    })?;
    let mut accumulated_provider_key = 0_u128;
    let mut cursor_provider_key = spec.previous_provider_set_key;
    let mut cursor_occurrence = spec.previous_occurrence;
    let mut first_triple = (0_u32, 0_u32, 0_u32);
    let mut selected_triples = Vec::new();
    let mut bounded_heap: std::collections::BinaryHeap<(i64, u32, u32, u64, u32)> =
        std::collections::BinaryHeap::new();
    let mut matched_ordinal = 0_u64;

    for provider_index in 0..entry_count {
        let (provider_delta, next_cursor) =
            read_strict_uvarint(fragment_bytes, cursor).map_err(Ptg2DecodeError::SharedBlock)?;
        cursor = next_cursor;
        accumulated_provider_key =
            accumulated_provider_key.saturating_add(u128::from(provider_delta));
        let provider_key =
            validate_provider_set_key(accumulated_provider_key, cursor_provider_key, spec)?;
        let is_provider_selected = spec
            .provider_filter_sorted
            .is_none_or(|allowed| allowed.binary_search(&provider_key).is_ok());
        let occ_spec = ForwardOccurrencesSpec {
            source_count: i64::from(source_count),
            source_bits: i64::from(source_bits),
            price_item_count: spec.price_item_count,
            previous_occurrence: if cursor_provider_key == Some(i64::from(provider_key)) {
                cursor_occurrence
            } else {
                None
            },
        };
        let (after_occ, provider_first, provider_last) = visit_provider_occurrences(
            fragment_bytes,
            cursor,
            &occ_spec,
            |price_key, source_key| {
                if is_provider_selected
                    && spec
                        .source_filter_sorted
                        .is_none_or(|allowed| allowed.binary_search(&source_key).is_ok())
                {
                    if let Some((limit, descending)) = spec.prefix_bound {
                        if limit > 0 {
                            let ordinal = matched_ordinal;
                            matched_ordinal += 1;
                            let price_rank = if descending {
                                -i64::from(price_key)
                            } else {
                                i64::from(price_key)
                            };
                            let entry = (price_rank, provider_key, source_key, ordinal, price_key);
                            if bounded_heap.len() < limit {
                                bounded_heap.push(entry);
                            } else if let Some(&worst) = bounded_heap.peek()
                                && entry < worst
                            {
                                bounded_heap.pop();
                                bounded_heap.push(entry);
                            }
                        }
                    } else {
                        selected_triples.push((provider_key, price_key, source_key));
                    }
                }
            },
        )?;
        if provider_index == 0 {
            first_triple = (provider_key, provider_first.0, provider_first.1);
        }
        cursor = after_occ;
        cursor_provider_key = Some(i64::from(provider_key));
        cursor_occurrence = Some(provider_last);
    }
    if cursor != fragment_bytes.len() {
        return Err(Ptg2DecodeError::ManifestArtifact(
            "PTG2 v3 grouped by-code fragment has trailing bytes",
        ));
    }
    if spec.prefix_bound.is_some() {
        let mut retained = bounded_heap.into_vec();
        retained.sort_unstable_by_key(|entry| entry.3);
        selected_triples = retained
            .into_iter()
            .map(|(_, provider_key, source_key, _, price_key)| {
                (provider_key, price_key, source_key)
            })
            .collect();
    }
    Ok(DecodedForwardFragment {
        selected_triples,
        first_triple,
        last_provider_set_key: accumulated_provider_key as u32,
        last_occurrence: cursor_occurrence.unwrap_or((first_triple.1, first_triple.2)),
        source_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_uvarint(mut integer: u64) -> Vec<u8> {
        let mut encoded = Vec::new();
        while integer >= 0x80 {
            encoded.push(((integer & 0x7F) as u8) | 0x80);
            integer >>= 7;
        }
        encoded.push(integer as u8);
        encoded
    }

    #[test]
    fn strict_uvarint_and_source_vector_enforce_canonical_framing() {
        let encoded = encode_uvarint(300);
        assert_eq!(read_strict_uvarint(&encoded, 0).unwrap(), (300, 2));
        assert!(read_strict_uvarint(&[0x80, 0x00], 0).is_err());
        assert!(read_strict_uvarint(&[0x80], 0).is_err());

        let (keys, end_offset) = decode_dense_source_vector(&[0b0000_0110], 0, 3, 2, 1).unwrap();
        assert_eq!(keys, vec![0, 1, 1]);
        assert_eq!(end_offset, 1);
        assert!(decode_dense_source_vector(&[0b1000_0000], 0, 3, 2, 1).is_err());
        assert!(decode_dense_source_vector(&[], 0, i64::MAX, 1, 0).is_err());
    }

    #[test]
    fn forward_fragment_filters_and_preserves_ordering_checks() {
        let mut fragment_bytes = vec![2, 2, 1];
        fragment_bytes.extend(encode_uvarint(5));
        fragment_bytes.extend(encode_uvarint(2));
        fragment_bytes.extend(encode_uvarint(8));
        fragment_bytes.extend(encode_uvarint(9));
        fragment_bytes.push(0b0000_0010);

        let allowed_providers = [5_u32];
        let allowed_sources = [1_u32];
        let spec = ForwardFragmentSpec {
            entry_count: 1,
            expected_source_count: Some(2),
            price_item_count: Some(128),
            provider_key_min: Some(0),
            provider_key_max: Some(1024),
            previous_provider_set_key: None,
            previous_occurrence: None,
            provider_filter_sorted: Some(&allowed_providers),
            source_filter_sorted: Some(&allowed_sources),
            prefix_bound: None,
        };
        let decoded = decode_forward_fragment(&fragment_bytes, &spec).unwrap();
        assert_eq!(decoded.first_triple, (5, 8, 0));
        assert_eq!(decoded.selected_triples, vec![(5, 9, 1)]);
        assert_eq!(decoded.last_provider_set_key, 5);
        assert_eq!(decoded.last_occurrence, (9, 1));

        let bounded_spec = ForwardFragmentSpec {
            provider_filter_sorted: None,
            source_filter_sorted: None,
            prefix_bound: Some((1, true)),
            ..spec
        };
        let bounded = decode_forward_fragment(&fragment_bytes, &bounded_spec).unwrap();
        assert_eq!(bounded.selected_triples, vec![(5, 9, 1)]);
    }
}
