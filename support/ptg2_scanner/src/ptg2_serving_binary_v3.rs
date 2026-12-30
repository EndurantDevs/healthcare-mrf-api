#[cfg(test)]
use std::collections::{BTreeMap, BTreeSet};
use std::io;

pub(crate) const FORMAT_VERSION: u8 = 1;
pub(crate) const INDEXED_FORMAT_VERSION: u8 = 2;
pub(crate) const CHECKPOINT_INTERVAL: usize = 32;
pub(crate) const ATOM_KEY_24_BITS: u8 = 24;
pub(crate) const ATOM_KEY_32_BITS: u8 = 32;
#[cfg(test)]
pub(crate) const MAX_24_BIT_KEY_COUNT: i64 = 1 << ATOM_KEY_24_BITS;
#[cfg(test)]
pub(crate) const MAX_32_BIT_KEY_COUNT: i64 = 1_i64 << ATOM_KEY_32_BITS;

const CODE_CONTAINER_SHIFT: u32 = 16;
const CODE_CONTAINER_LOW_MASK: u64 = (1 << CODE_CONTAINER_SHIFT) - 1;
const CODE_CONTAINER_BITMAP_BYTES: usize = 1 << (CODE_CONTAINER_SHIFT - 3);
const CODE_CONTAINER_SPARSE: u8 = 1;
const CODE_CONTAINER_RUNS: u8 = 2;
const CODE_CONTAINER_BITMAP: u8 = 3;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CodeSetStats {
    pub(crate) code_count: usize,
    pub(crate) container_count: usize,
    pub(crate) sparse_container_count: usize,
    pub(crate) run_container_count: usize,
    pub(crate) bitmap_container_count: usize,
    pub(crate) encoded_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PriceAtomRecord {
    pub(crate) negotiated_rate: Option<String>,
    pub(crate) attribute_keys: Vec<Option<i64>>,
}

fn invalid_input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

#[cfg(test)]
fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn append_uvarint(buffer: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buffer.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    buffer.push(value as u8);
}

fn append_checkpoint_offset(buffer: &mut Vec<u8>, record_offset: usize) -> io::Result<()> {
    let encoded_offset = u32::try_from(record_offset)
        .map_err(|_| invalid_input("PTG2 v3 checkpoint offset exceeds uint32"))?;
    buffer.extend_from_slice(&encoded_offset.to_le_bytes());
    Ok(())
}

#[cfg(test)]
fn read_uvarint(payload: &[u8], offset: usize) -> io::Result<(u64, usize)> {
    let mut value = 0u64;
    let mut shift = 0u32;
    let mut cursor = offset;
    while let Some(&current_byte) = payload.get(cursor) {
        cursor += 1;
        let low_bits = u64::from(current_byte & 0x7f);
        if shift >= 64 || low_bits > (u64::MAX >> shift) {
            return Err(invalid_data("uvarint is too large"));
        }
        value |= low_bits << shift;
        if current_byte & 0x80 == 0 {
            return Ok((value, cursor));
        }
        shift += 7;
        if shift > 63 {
            return Err(invalid_data("uvarint is too large"));
        }
    }
    Err(invalid_data("uvarint is truncated"))
}

#[cfg(test)]
pub(super) fn read_checkpoint_offset(payload: &[u8], cursor: usize) -> io::Result<(u32, usize)> {
    let checkpoint_end = cursor
        .checked_add(4)
        .ok_or_else(|| invalid_data("PTG2 v3 checkpoint offset overflows"))?;
    let checkpoint_bytes: [u8; 4] = payload
        .get(cursor..checkpoint_end)
        .ok_or_else(|| invalid_data("PTG2 v3 checkpoint directory is truncated"))?
        .try_into()
        .map_err(|_| invalid_data("PTG2 v3 checkpoint directory is truncated"))?;
    Ok((u32::from_le_bytes(checkpoint_bytes), checkpoint_end))
}

#[cfg(test)]
fn checkpoint_shape(
    payload: &[u8],
    cursor: usize,
    entry_count: usize,
) -> io::Result<(usize, usize)> {
    let (checkpoint_interval, cursor) = read_uvarint(payload, cursor)?;
    let checkpoint_interval = usize::try_from(checkpoint_interval)
        .map_err(|_| invalid_data("PTG2 v3 checkpoint interval is too large"))?;
    if checkpoint_interval == 0 {
        return Err(invalid_data("PTG2 v3 checkpoint interval is invalid"));
    }
    let (checkpoint_count, cursor) = read_uvarint(payload, cursor)?;
    let checkpoint_count = usize::try_from(checkpoint_count)
        .map_err(|_| invalid_data("PTG2 v3 checkpoint count is too large"))?;
    if checkpoint_count != entry_count.div_ceil(checkpoint_interval) {
        return Err(invalid_data("PTG2 v3 checkpoint count is invalid"));
    }
    Ok((checkpoint_count, cursor))
}

#[cfg(test)]
fn skip_membership_checkpoint_directory(
    payload: &[u8],
    cursor: usize,
    entry_count: usize,
) -> io::Result<usize> {
    let (checkpoint_count, mut cursor) = checkpoint_shape(payload, cursor, entry_count)?;
    for checkpoint_index in 0..checkpoint_count {
        let (previous_key_plus_one, next_cursor) = read_uvarint(payload, cursor)?;
        cursor = next_cursor;
        let (record_offset, next_cursor) = read_checkpoint_offset(payload, cursor)?;
        cursor = next_cursor;
        if checkpoint_index == 0 && (previous_key_plus_one != 0 || record_offset != 0) {
            return Err(invalid_data(
                "PTG2 v3 membership checkpoint directory must start at zero",
            ));
        }
    }
    Ok(cursor)
}

#[cfg(test)]
fn skip_atom_checkpoint_directory(
    payload: &[u8],
    cursor: usize,
    entry_count: usize,
) -> io::Result<usize> {
    let (checkpoint_count, mut cursor) = checkpoint_shape(payload, cursor, entry_count)?;
    for checkpoint_index in 0..checkpoint_count {
        let (record_offset, next_cursor) = read_checkpoint_offset(payload, cursor)?;
        cursor = next_cursor;
        if checkpoint_index == 0 && record_offset != 0 {
            return Err(invalid_data(
                "PTG2 v3 atom checkpoint directory must start at zero",
            ));
        }
    }
    Ok(cursor)
}

#[cfg(test)]
pub(crate) fn select_atom_key_bits(atom_count: i64) -> io::Result<u8> {
    if atom_count < 0 {
        return Err(invalid_input("atom_count cannot be negative"));
    }
    if atom_count <= MAX_24_BIT_KEY_COUNT {
        return Ok(ATOM_KEY_24_BITS);
    }
    if atom_count <= MAX_32_BIT_KEY_COUNT {
        return Ok(ATOM_KEY_32_BITS);
    }
    Err(invalid_input("PTG2 v3 supports at most 2^32 price atoms"))
}

fn dense_key_bytes(key_bits: u8) -> io::Result<usize> {
    match key_bits {
        ATOM_KEY_24_BITS => Ok(3),
        ATOM_KEY_32_BITS => Ok(4),
        _ => Err(invalid_input("PTG2 v3 dense keys must use 24 or 32 bits")),
    }
}

#[cfg(test)]
fn key_bits_from_bytes(key_bytes: u8) -> io::Result<u8> {
    match key_bytes {
        3 => Ok(ATOM_KEY_24_BITS),
        4 => Ok(ATOM_KEY_32_BITS),
        _ => Err(invalid_data(
            "PTG2 v3 dense-key payload must use three or four bytes",
        )),
    }
}

pub(crate) fn encode_dense_keys(keys: &[i64], key_bits: u8) -> io::Result<Vec<u8>> {
    let key_bytes = dense_key_bytes(key_bits)?;
    let maximum_key = (1_u64 << key_bits) - 1;
    let mut payload = Vec::with_capacity(keys.len().saturating_mul(key_bytes));
    for &source_key in keys {
        let normalized_key = u64::try_from(source_key).map_err(|_| {
            invalid_input(format!(
                "dense key {source_key} does not fit in {key_bits} bits"
            ))
        })?;
        if normalized_key > maximum_key {
            return Err(invalid_input(format!(
                "dense key {source_key} does not fit in {key_bits} bits"
            )));
        }
        let encoded = normalized_key.to_le_bytes();
        payload.extend_from_slice(&encoded[..key_bytes]);
    }
    Ok(payload)
}

#[cfg(test)]
pub(crate) fn decode_dense_keys(payload: &[u8], key_bits: u8) -> io::Result<Vec<u32>> {
    let key_bytes = dense_key_bytes(key_bits)?;
    if !payload.len().is_multiple_of(key_bytes) {
        return Err(invalid_data(
            "dense-key payload length is not aligned to its key width",
        ));
    }
    Ok(payload
        .chunks_exact(key_bytes)
        .map(|chunk| {
            let mut encoded = [0u8; 4];
            encoded[..key_bytes].copy_from_slice(chunk);
            u32::from_le_bytes(encoded)
        })
        .collect())
}

pub(crate) fn encode_price_memberships(
    memberships: &[(i64, Vec<i64>)],
    atom_key_bits: u8,
) -> io::Result<Vec<u8>> {
    let key_bytes = dense_key_bytes(atom_key_bits)?;
    let mut previous_price_key = None;
    for (price_key, _) in memberships {
        if *price_key < 0 {
            return Err(invalid_input("price keys cannot be negative"));
        }
        if previous_price_key.is_some_and(|previous| *price_key <= previous) {
            return Err(invalid_input(
                "price memberships must be strictly ordered by price key",
            ));
        }
        previous_price_key = Some(*price_key);
    }

    let mut encoded_records = Vec::new();
    let mut checkpoints = Vec::new();
    let mut previous_price_key = 0i64;
    for (membership_index, (price_key, atom_keys)) in memberships.iter().enumerate() {
        if membership_index.is_multiple_of(CHECKPOINT_INTERVAL) {
            let previous_key_plus_one = if membership_index == 0 {
                0
            } else {
                u64::try_from(previous_price_key)
                    .ok()
                    .and_then(|value| value.checked_add(1))
                    .ok_or_else(|| invalid_input("price membership key exceeds uint64"))?
            };
            checkpoints.push((previous_key_plus_one, encoded_records.len()));
        }
        let price_delta = if membership_index == 0 {
            *price_key
        } else {
            *price_key - previous_price_key
        };
        append_uvarint(&mut encoded_records, price_delta as u64);
        append_uvarint(&mut encoded_records, atom_keys.len() as u64);
        encoded_records.extend_from_slice(&encode_dense_keys(atom_keys, atom_key_bits)?);
        previous_price_key = *price_key;
    }
    let mut encoded = vec![INDEXED_FORMAT_VERSION, key_bytes as u8];
    append_uvarint(&mut encoded, memberships.len() as u64);
    append_uvarint(&mut encoded, CHECKPOINT_INTERVAL as u64);
    append_uvarint(&mut encoded, checkpoints.len() as u64);
    for (previous_key_plus_one, record_offset) in checkpoints {
        append_uvarint(&mut encoded, previous_key_plus_one);
        append_checkpoint_offset(&mut encoded, record_offset)?;
    }
    encoded.extend_from_slice(&encoded_records);
    Ok(encoded)
}

#[cfg(test)]
pub(crate) fn decode_price_memberships(payload: &[u8]) -> io::Result<BTreeMap<u64, Vec<u32>>> {
    if payload.len() < 2 || !matches!(payload[0], FORMAT_VERSION | INDEXED_FORMAT_VERSION) {
        return Err(invalid_data(
            "unsupported PTG2 v3 price-membership payload version",
        ));
    }
    let atom_key_bits = key_bits_from_bytes(payload[1])?;
    let key_bytes = dense_key_bytes(atom_key_bits)?;
    let (membership_count, mut cursor) = read_uvarint(payload, 2)?;
    let membership_count = usize::try_from(membership_count)
        .map_err(|_| invalid_data("PTG2 v3 price-membership count is too large"))?;
    if payload[0] == INDEXED_FORMAT_VERSION {
        cursor = skip_membership_checkpoint_directory(payload, cursor, membership_count)?;
    }
    if membership_count > payload.len().saturating_sub(cursor) / 2 {
        return Err(invalid_data("uvarint is truncated"));
    }

    let mut memberships_by_price_key = BTreeMap::new();
    let mut previous_price_key = 0u64;
    for membership_index in 0..membership_count {
        let (price_delta, next_cursor) = read_uvarint(payload, cursor)?;
        cursor = next_cursor;
        let price_key = if membership_index == 0 {
            price_delta
        } else {
            previous_price_key
                .checked_add(price_delta)
                .ok_or_else(|| invalid_data("price membership key overflows u64"))?
        };
        let (atom_count, next_cursor) = read_uvarint(payload, cursor)?;
        cursor = next_cursor;
        let atom_count = usize::try_from(atom_count)
            .map_err(|_| invalid_data("PTG2 v3 price-membership atom count is too large"))?;
        let atom_bytes = atom_count
            .checked_mul(key_bytes)
            .ok_or_else(|| invalid_data("PTG2 v3 price-membership atom byte count overflows"))?;
        let atom_end = cursor
            .checked_add(atom_bytes)
            .ok_or_else(|| invalid_data("PTG2 v3 price-membership atom byte count overflows"))?;
        if atom_end > payload.len() {
            return Err(invalid_data(
                "PTG2 v3 price-membership atom keys are truncated",
            ));
        }
        memberships_by_price_key.insert(
            price_key,
            decode_dense_keys(&payload[cursor..atom_end], atom_key_bits)?,
        );
        cursor = atom_end;
        previous_price_key = price_key;
    }
    if cursor != payload.len() {
        return Err(invalid_data(
            "PTG2 v3 price-membership payload has trailing bytes",
        ));
    }
    Ok(memberships_by_price_key)
}

pub(crate) fn encode_price_atoms(price_atoms: &[PriceAtomRecord]) -> io::Result<Vec<u8>> {
    let attribute_count = price_atoms
        .first()
        .map_or(0, |price_atom| price_atom.attribute_keys.len());
    if price_atoms
        .iter()
        .any(|price_atom| price_atom.attribute_keys.len() != attribute_count)
    {
        return Err(invalid_input(
            "all PTG2 v3 price atoms must have the same attribute-key count",
        ));
    }

    let mut encoded_records = Vec::new();
    let mut checkpoint_offsets = Vec::new();
    for (atom_index, price_atom) in price_atoms.iter().enumerate() {
        if atom_index.is_multiple_of(CHECKPOINT_INTERVAL) {
            checkpoint_offsets.push(encoded_records.len());
        }
        append_optional_text(&mut encoded_records, price_atom.negotiated_rate.as_deref())?;
        for attribute_key in &price_atom.attribute_keys {
            let encoded_key = match attribute_key {
                None => 0,
                Some(key) => u64::try_from(*key)
                    .ok()
                    .and_then(|value| value.checked_add(1))
                    .ok_or_else(|| invalid_input("uvarint cannot encode negative values"))?,
            };
            append_uvarint(&mut encoded_records, encoded_key);
        }
    }
    let mut encoded = vec![INDEXED_FORMAT_VERSION];
    append_uvarint(&mut encoded, attribute_count as u64);
    append_uvarint(&mut encoded, price_atoms.len() as u64);
    append_uvarint(&mut encoded, CHECKPOINT_INTERVAL as u64);
    append_uvarint(&mut encoded, checkpoint_offsets.len() as u64);
    for checkpoint_offset in checkpoint_offsets {
        append_checkpoint_offset(&mut encoded, checkpoint_offset)?;
    }
    encoded.extend_from_slice(&encoded_records);
    Ok(encoded)
}

#[cfg(test)]
pub(crate) fn decode_price_atoms(payload: &[u8]) -> io::Result<Vec<PriceAtomRecord>> {
    if !matches!(
        payload.first(),
        Some(&FORMAT_VERSION | &INDEXED_FORMAT_VERSION)
    ) {
        return Err(invalid_data(
            "unsupported PTG2 v3 price-atom payload version",
        ));
    }
    let (attribute_count, mut cursor) = read_uvarint(payload, 1)?;
    let attribute_count = usize::try_from(attribute_count)
        .map_err(|_| invalid_data("PTG2 v3 price-atom attribute count is too large"))?;
    let (atom_count, next_cursor) = read_uvarint(payload, cursor)?;
    cursor = next_cursor;
    let atom_count = usize::try_from(atom_count)
        .map_err(|_| invalid_data("PTG2 v3 price-atom count is too large"))?;
    if payload[0] == INDEXED_FORMAT_VERSION {
        cursor = skip_atom_checkpoint_directory(payload, cursor, atom_count)?;
    }
    let minimum_atom_bytes = attribute_count
        .checked_add(1)
        .and_then(|bytes| bytes.checked_mul(atom_count))
        .ok_or_else(|| invalid_data("PTG2 v3 price-atom counts overflow"))?;
    if minimum_atom_bytes > payload.len().saturating_sub(cursor) {
        return Err(invalid_data("PTG2 v3 price-atom payload is truncated"));
    }

    let mut price_atoms = Vec::with_capacity(atom_count);
    for _ in 0..atom_count {
        let (negotiated_rate, next_cursor) = read_optional_text(payload, cursor)?;
        cursor = next_cursor;
        let mut attribute_keys = Vec::with_capacity(attribute_count);
        for _ in 0..attribute_count {
            let (encoded_key, next_cursor) = read_uvarint(payload, cursor)?;
            cursor = next_cursor;
            let attribute_key =
                if encoded_key == 0 {
                    None
                } else {
                    Some(i64::try_from(encoded_key - 1).map_err(|_| {
                        invalid_data("PTG2 v3 price-atom attribute key exceeds i64")
                    })?)
                };
            attribute_keys.push(attribute_key);
        }
        price_atoms.push(PriceAtomRecord {
            negotiated_rate,
            attribute_keys,
        });
    }
    if cursor != payload.len() {
        return Err(invalid_data(
            "PTG2 v3 price-atom payload has trailing bytes",
        ));
    }
    Ok(price_atoms)
}

fn append_optional_text(buffer: &mut Vec<u8>, text_value: Option<&str>) -> io::Result<()> {
    let Some(text_value) = text_value else {
        append_uvarint(buffer, 0);
        return Ok(());
    };
    let encoded_length = text_value
        .len()
        .checked_add(1)
        .and_then(|length| u64::try_from(length).ok())
        .ok_or_else(|| invalid_input("PTG2 v3 price-atom text is too large"))?;
    append_uvarint(buffer, encoded_length);
    buffer.extend_from_slice(text_value.as_bytes());
    Ok(())
}

#[cfg(test)]
fn read_optional_text(payload: &[u8], offset: usize) -> io::Result<(Option<String>, usize)> {
    let (encoded_length, cursor) = read_uvarint(payload, offset)?;
    if encoded_length == 0 {
        return Ok((None, cursor));
    }
    let text_bytes = usize::try_from(encoded_length - 1)
        .map_err(|_| invalid_data("PTG2 v3 price-atom text is too large"))?;
    let text_end = cursor
        .checked_add(text_bytes)
        .ok_or_else(|| invalid_data("PTG2 v3 price-atom text length overflows"))?;
    if text_end > payload.len() {
        return Err(invalid_data("PTG2 v3 price-atom text is truncated"));
    }
    let text = std::str::from_utf8(&payload[cursor..text_end])
        .map_err(|_| invalid_data("PTG2 v3 price-atom text is not valid UTF-8"))?;
    Ok((Some(text.to_owned()), text_end))
}

#[cfg(test)]
pub(crate) fn encode_provider_code_set(code_keys: &[i64]) -> io::Result<(Vec<u8>, CodeSetStats)> {
    let normalized_keys = normalized_code_keys(code_keys)?;
    let containers = code_containers(&normalized_keys);
    let mut encoded = vec![FORMAT_VERSION];
    append_uvarint(&mut encoded, containers.len() as u64);
    let mut previous_high = 0u16;
    let mut stats = CodeSetStats {
        code_count: normalized_keys.len(),
        container_count: containers.len(),
        sparse_container_count: 0,
        run_container_count: 0,
        bitmap_container_count: 0,
        encoded_bytes: 0,
    };
    for (container_index, (high_bits, low_keys)) in containers.iter().enumerate() {
        let (kind, body) = smallest_code_container(low_keys);
        let high_delta = if container_index == 0 {
            *high_bits
        } else {
            *high_bits - previous_high
        };
        append_uvarint(&mut encoded, u64::from(high_delta));
        encoded.push(kind);
        append_uvarint(&mut encoded, low_keys.len() as u64);
        append_uvarint(&mut encoded, body.len() as u64);
        encoded.extend_from_slice(&body);
        previous_high = *high_bits;
        match kind {
            CODE_CONTAINER_SPARSE => stats.sparse_container_count += 1,
            CODE_CONTAINER_RUNS => stats.run_container_count += 1,
            CODE_CONTAINER_BITMAP => stats.bitmap_container_count += 1,
            _ => unreachable!(),
        }
    }
    stats.encoded_bytes = encoded.len();
    Ok((encoded, stats))
}

pub(crate) fn encode_sorted_provider_code_set(
    code_keys: &[i64],
) -> io::Result<(Vec<u8>, CodeSetStats)> {
    if code_keys.first().is_some_and(|key| *key < 0)
        || code_keys
            .last()
            .is_some_and(|key| *key > i64::from(i32::MAX))
    {
        return Err(invalid_input(
            "sorted provider code keys must fit in nonnegative signed PostgreSQL integers",
        ));
    }
    if code_keys.windows(2).any(|keys| keys[0] >= keys[1]) {
        return Err(invalid_input(
            "sorted provider code keys must be strictly ordered",
        ));
    }
    let container_count = code_keys
        .iter()
        .map(|key| (*key as u32 >> CODE_CONTAINER_SHIFT) as u16)
        .fold((None, 0usize), |(previous, count), high_bits| {
            if previous == Some(high_bits) {
                (previous, count)
            } else {
                (Some(high_bits), count.saturating_add(1))
            }
        })
        .1;
    let mut encoded = vec![FORMAT_VERSION];
    append_uvarint(&mut encoded, container_count as u64);
    let mut previous_high = 0u16;
    let mut container_index = 0usize;
    let mut code_index = 0usize;
    let mut stats = CodeSetStats {
        code_count: code_keys.len(),
        container_count,
        sparse_container_count: 0,
        run_container_count: 0,
        bitmap_container_count: 0,
        encoded_bytes: 0,
    };
    while code_index < code_keys.len() {
        let high_bits = (code_keys[code_index] as u32 >> CODE_CONTAINER_SHIFT) as u16;
        let container_start = code_index;
        while code_index < code_keys.len()
            && (code_keys[code_index] as u32 >> CODE_CONTAINER_SHIFT) as u16 == high_bits
        {
            code_index += 1;
        }
        let low_keys = code_keys[container_start..code_index]
            .iter()
            .map(|key| (*key as u32 & CODE_CONTAINER_LOW_MASK as u32) as u16)
            .collect::<Vec<_>>();
        let (kind, body) = smallest_code_container(&low_keys);
        let high_delta = if container_index == 0 {
            high_bits
        } else {
            high_bits - previous_high
        };
        append_uvarint(&mut encoded, u64::from(high_delta));
        encoded.push(kind);
        append_uvarint(&mut encoded, low_keys.len() as u64);
        append_uvarint(&mut encoded, body.len() as u64);
        encoded.extend_from_slice(&body);
        match kind {
            CODE_CONTAINER_SPARSE => stats.sparse_container_count += 1,
            CODE_CONTAINER_RUNS => stats.run_container_count += 1,
            CODE_CONTAINER_BITMAP => stats.bitmap_container_count += 1,
            _ => unreachable!(),
        }
        previous_high = high_bits;
        container_index += 1;
    }
    stats.encoded_bytes = encoded.len();
    Ok((encoded, stats))
}

#[cfg(test)]
pub(crate) fn decode_provider_code_set(payload: &[u8]) -> io::Result<Vec<u64>> {
    if payload.first() != Some(&FORMAT_VERSION) {
        return Err(invalid_data(
            "unsupported PTG2 v3 provider-code payload version",
        ));
    }
    let (container_count, mut cursor) = read_uvarint(payload, 1)?;
    let container_count = usize::try_from(container_count)
        .map_err(|_| invalid_data("provider-code container count is too large"))?;
    if container_count > payload.len().saturating_sub(cursor) / 4 {
        return Err(invalid_data("provider-code container is truncated"));
    }

    let mut code_keys = Vec::new();
    let mut previous_high = 0u64;
    for container_index in 0..container_count {
        let (high_delta, next_cursor) = read_uvarint(payload, cursor)?;
        cursor = next_cursor;
        let high_bits = if container_index == 0 {
            high_delta
        } else {
            previous_high
                .checked_add(high_delta)
                .ok_or_else(|| invalid_data("provider-code high key overflows u64"))?
        };
        let container_kind = *payload
            .get(cursor)
            .ok_or_else(|| invalid_data("provider-code container kind is truncated"))?;
        cursor += 1;
        let (cardinality, next_cursor) = read_uvarint(payload, cursor)?;
        cursor = next_cursor;
        let cardinality = usize::try_from(cardinality)
            .map_err(|_| invalid_data("provider-code cardinality is too large"))?;
        let (body_bytes, next_cursor) = read_uvarint(payload, cursor)?;
        cursor = next_cursor;
        let body_bytes = usize::try_from(body_bytes)
            .map_err(|_| invalid_data("provider-code body byte count is too large"))?;
        let body_end = cursor
            .checked_add(body_bytes)
            .ok_or_else(|| invalid_data("provider-code body byte count overflows"))?;
        if body_end > payload.len() {
            return Err(invalid_data("provider-code container body is truncated"));
        }
        let low_keys =
            decode_code_container(container_kind, &payload[cursor..body_end], cardinality)?;
        if high_bits > (u64::MAX >> CODE_CONTAINER_SHIFT) {
            return Err(invalid_data("provider-code key overflows u64"));
        }
        let high_prefix = high_bits << CODE_CONTAINER_SHIFT;
        code_keys.extend(low_keys.into_iter().map(|low_key| high_prefix | low_key));
        cursor = body_end;
        previous_high = high_bits;
    }
    if cursor != payload.len() {
        return Err(invalid_data("provider-code payload has trailing bytes"));
    }
    if code_keys.windows(2).any(|keys| keys[0] >= keys[1]) {
        return Err(invalid_data(
            "provider-code payload is not strictly ordered",
        ));
    }
    Ok(code_keys)
}

#[cfg(test)]
fn normalized_code_keys(code_keys: &[i64]) -> io::Result<Vec<u32>> {
    let normalized_keys: BTreeSet<i64> = code_keys.iter().copied().collect();
    if normalized_keys.first().is_some_and(|key| *key < 0) {
        return Err(invalid_input("code keys cannot be negative"));
    }
    if normalized_keys
        .last()
        .is_some_and(|key| *key > i64::from(i32::MAX))
    {
        return Err(invalid_input(
            "code keys must fit in signed PostgreSQL integer keys",
        ));
    }
    normalized_keys
        .into_iter()
        .map(|key| u32::try_from(key).map_err(|error| invalid_input(error.to_string())))
        .collect()
}

#[cfg(test)]
fn code_containers(code_keys: &[u32]) -> Vec<(u16, Vec<u16>)> {
    let mut containers: BTreeMap<u16, Vec<u16>> = BTreeMap::new();
    for &code_key in code_keys {
        containers
            .entry((code_key >> CODE_CONTAINER_SHIFT) as u16)
            .or_default()
            .push((u64::from(code_key) & CODE_CONTAINER_LOW_MASK) as u16);
    }
    containers.into_iter().collect()
}

fn smallest_code_container(low_keys: &[u16]) -> (u8, Vec<u8>) {
    let candidates = [
        (
            CODE_CONTAINER_SPARSE,
            encode_sparse_code_container(low_keys),
        ),
        (CODE_CONTAINER_RUNS, encode_run_code_container(low_keys)),
        (
            CODE_CONTAINER_BITMAP,
            encode_bitmap_code_container(low_keys),
        ),
    ];
    candidates
        .into_iter()
        .min_by_key(|(kind, body)| (body.len(), *kind))
        .expect("provider-code container candidates are non-empty")
}

fn encode_sparse_code_container(low_keys: &[u16]) -> Vec<u8> {
    let mut payload = Vec::new();
    let mut previous_low = 0u16;
    for (key_index, &low_key) in low_keys.iter().enumerate() {
        let encoded_low = if key_index == 0 {
            low_key
        } else {
            low_key - previous_low
        };
        append_uvarint(&mut payload, u64::from(encoded_low));
        previous_low = low_key;
    }
    payload
}

fn encode_run_code_container(low_keys: &[u16]) -> Vec<u8> {
    let runs = code_runs(low_keys);
    let mut payload = Vec::new();
    append_uvarint(&mut payload, runs.len() as u64);
    let mut previous_end = -1i64;
    for (run_start, run_end) in runs {
        append_uvarint(
            &mut payload,
            i64::from(run_start) as u64 - (previous_end + 1) as u64,
        );
        append_uvarint(&mut payload, u64::from(run_end - run_start));
        previous_end = i64::from(run_end);
    }
    payload
}

fn code_runs(low_keys: &[u16]) -> Vec<(u16, u16)> {
    let Some(&first_key) = low_keys.first() else {
        return Vec::new();
    };
    let mut runs = Vec::new();
    let mut run_start = first_key;
    let mut run_end = first_key;
    for &low_key in &low_keys[1..] {
        if run_end.checked_add(1) == Some(low_key) {
            run_end = low_key;
        } else {
            runs.push((run_start, run_end));
            run_start = low_key;
            run_end = low_key;
        }
    }
    runs.push((run_start, run_end));
    runs
}

fn encode_bitmap_code_container(low_keys: &[u16]) -> Vec<u8> {
    let mut payload = vec![0u8; CODE_CONTAINER_BITMAP_BYTES];
    for &low_key in low_keys {
        let low_key = usize::from(low_key);
        payload[low_key >> 3] |= 1 << (low_key & 7);
    }
    payload
}

#[cfg(test)]
fn decode_code_container(
    container_kind: u8,
    body: &[u8],
    cardinality: usize,
) -> io::Result<Vec<u64>> {
    let low_keys = match container_kind {
        CODE_CONTAINER_SPARSE => decode_sparse_code_container(body, cardinality)?,
        CODE_CONTAINER_RUNS => decode_run_code_container(body)?,
        CODE_CONTAINER_BITMAP => decode_bitmap_code_container(body)?,
        _ => {
            return Err(invalid_data(format!(
                "unknown provider-code container kind: {container_kind}"
            )));
        }
    };
    if low_keys.len() != cardinality {
        return Err(invalid_data(
            "provider-code container cardinality does not match its payload",
        ));
    }
    Ok(low_keys)
}

#[cfg(test)]
fn decode_sparse_code_container(body: &[u8], cardinality: usize) -> io::Result<Vec<u64>> {
    if cardinality > body.len() {
        return Err(invalid_data("uvarint is truncated"));
    }
    let mut low_keys = Vec::with_capacity(cardinality);
    let mut cursor = 0usize;
    let mut previous_low = 0u64;
    for key_index in 0..cardinality {
        let (encoded_low, next_cursor) = read_uvarint(body, cursor)?;
        cursor = next_cursor;
        let low_key = if key_index == 0 {
            encoded_low
        } else {
            previous_low
                .checked_add(encoded_low)
                .ok_or_else(|| invalid_data("sparse provider-code key overflows u64"))?
        };
        if low_key > CODE_CONTAINER_LOW_MASK {
            return Err(invalid_data(
                "sparse provider-code key exceeds its 16-bit container",
            ));
        }
        low_keys.push(low_key);
        previous_low = low_key;
    }
    if cursor != body.len() {
        return Err(invalid_data(
            "sparse provider-code container has trailing bytes",
        ));
    }
    Ok(low_keys)
}

#[cfg(test)]
fn decode_run_code_container(body: &[u8]) -> io::Result<Vec<u64>> {
    let (run_count, mut cursor) = read_uvarint(body, 0)?;
    let run_count = usize::try_from(run_count)
        .map_err(|_| invalid_data("run provider-code count is too large"))?;
    if run_count > body.len().saturating_sub(cursor) / 2 {
        return Err(invalid_data("uvarint is truncated"));
    }
    let mut low_keys = Vec::new();
    let mut previous_end = None;
    for _ in 0..run_count {
        let (start_delta, next_cursor) = read_uvarint(body, cursor)?;
        cursor = next_cursor;
        let (run_length, next_cursor) = read_uvarint(body, cursor)?;
        cursor = next_cursor;
        let next_available = previous_end.map_or(0u64, |end: u64| end + 1);
        let run_start = next_available
            .checked_add(start_delta)
            .ok_or_else(|| invalid_data("run provider-code key overflows u64"))?;
        let run_end = run_start
            .checked_add(run_length)
            .ok_or_else(|| invalid_data("run provider-code key overflows u64"))?;
        if run_end > CODE_CONTAINER_LOW_MASK {
            return Err(invalid_data(
                "run provider-code key exceeds its 16-bit container",
            ));
        }
        low_keys.extend(run_start..=run_end);
        previous_end = Some(run_end);
    }
    if cursor != body.len() {
        return Err(invalid_data(
            "run provider-code container has trailing bytes",
        ));
    }
    Ok(low_keys)
}

#[cfg(test)]
fn decode_bitmap_code_container(body: &[u8]) -> io::Result<Vec<u64>> {
    if body.len() != CODE_CONTAINER_BITMAP_BYTES {
        return Err(invalid_data(
            "bitmap provider-code container has an invalid byte count",
        ));
    }
    let mut low_keys = Vec::new();
    for (byte_index, &current_byte) in body.iter().enumerate() {
        for bit_index in 0..8 {
            if current_byte & (1 << bit_index) != 0 {
                low_keys.push((byte_index * 8 + bit_index) as u64);
            }
        }
    }
    Ok(low_keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn price_atoms_fixture() -> Vec<PriceAtomRecord> {
        vec![
            PriceAtomRecord {
                negotiated_rate: Some("15.25".to_string()),
                attribute_keys: vec![Some(0), None, Some(2), Some(3), Some(4), Some(5), None],
            },
            PriceAtomRecord {
                negotiated_rate: None,
                attribute_keys: vec![
                    Some(1),
                    Some(8),
                    Some(13),
                    None,
                    Some(21),
                    Some(34),
                    Some(55),
                ],
            },
        ]
    }

    #[test]
    fn dense_keys_match_python_goldens_and_boundaries() {
        let keys = [0, 1, 255, 65_535, (1 << 24) - 1];
        let expected_24 = [
            0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0xff, 0x00, 0x00, 0xff, 0xff, 0x00, 0xff, 0xff,
            0xff,
        ];
        assert_eq!(encode_dense_keys(&keys, 24).unwrap(), expected_24);
        assert_eq!(
            decode_dense_keys(&expected_24, 24).unwrap(),
            keys.map(|key| key as u32)
        );

        let keys_32 = [0, 1, 255, 65_535, u32::MAX as i64];
        let expected_32 = [
            0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xff, 0x00, 0x00, 0x00, 0xff, 0xff,
            0x00, 0x00, 0xff, 0xff, 0xff, 0xff,
        ];
        assert_eq!(encode_dense_keys(&keys_32, 32).unwrap(), expected_32);
        assert_eq!(
            decode_dense_keys(&expected_32, 32).unwrap(),
            keys_32.map(|key| key as u32)
        );
        assert_eq!(select_atom_key_bits(0).unwrap(), 24);
        assert_eq!(select_atom_key_bits(1 << 24).unwrap(), 24);
        assert_eq!(select_atom_key_bits((1 << 24) + 1).unwrap(), 32);
        assert!(select_atom_key_bits(-1).is_err());
        assert!(select_atom_key_bits((1_i64 << 32) + 1).is_err());
        assert!(encode_dense_keys(&[1 << 24], 24).is_err());
        assert!(decode_dense_keys(&[0, 1], 24).is_err());
        assert!(encode_dense_keys(&[], 16).is_err());
    }

    #[test]
    fn price_memberships_match_python_goldens_and_round_trip() {
        let memberships = vec![(3, vec![0, 1, 257]), (9, vec![65_535])];
        let expected_24 = [
            0x02, 0x03, 0x02, 0x20, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x03, 0x00, 0x00,
            0x00, 0x01, 0x00, 0x00, 0x01, 0x01, 0x00, 0x06, 0x01, 0xff, 0xff, 0x00,
        ];
        let expected_32 = [
            0x02, 0x04, 0x02, 0x20, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x03, 0x00, 0x00,
            0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x06, 0x01, 0xff, 0xff,
            0x00, 0x00,
        ];
        assert_eq!(
            encode_price_memberships(&memberships, 24).unwrap(),
            expected_24
        );
        assert_eq!(
            encode_price_memberships(&memberships, 32).unwrap(),
            expected_32
        );
        let expected = BTreeMap::from([(3, vec![0, 1, 257]), (9, vec![65_535])]);
        assert_eq!(decode_price_memberships(&expected_24).unwrap(), expected);
        assert_eq!(decode_price_memberships(&expected_32).unwrap(), expected);

        let duplicate_membership = vec![(3, vec![1, 1, 257])];
        let duplicate_payload = encode_price_memberships(&duplicate_membership, 24).unwrap();
        assert_eq!(
            decode_price_memberships(&duplicate_payload).unwrap(),
            BTreeMap::from([(3, vec![1, 1, 257])])
        );
    }

    #[test]
    fn price_memberships_reject_invalid_order_and_corruption() {
        assert!(encode_price_memberships(&[(2, vec![1]), (2, vec![3])], 24).is_err());
        assert!(encode_price_memberships(&[(-1, vec![1])], 24).is_err());
        assert!(decode_price_memberships(&[2, 3, 0]).is_err());
        assert!(decode_price_memberships(&[1, 2, 0]).is_err());
        assert!(decode_price_memberships(&[1, 3, 1, 0, 1, 0, 0]).is_err());

        let mut trailing = encode_price_memberships(&[(0, vec![])], 24).unwrap();
        trailing.push(0);
        assert!(decode_price_memberships(&trailing).is_err());
        assert!(read_uvarint(&[0x80; 10], 0).is_err());
        let mut oversized = vec![0xff; 9];
        oversized.push(0x02);
        assert!(read_uvarint(&oversized, 0).is_err());
        let mut maximum = Vec::new();
        append_uvarint(&mut maximum, u64::MAX);
        assert_eq!(read_uvarint(&maximum, 0).unwrap().0, u64::MAX);
    }

    #[test]
    fn price_atoms_match_python_golden_and_round_trip() {
        let expected = [
            0x02, 0x07, 0x02, 0x20, 0x01, 0x00, 0x00, 0x00, 0x00, 0x06, 0x31, 0x35, 0x2e, 0x32,
            0x35, 0x01, 0x00, 0x03, 0x04, 0x05, 0x06, 0x00, 0x00, 0x02, 0x09, 0x0e, 0x00, 0x16,
            0x23, 0x38,
        ];
        let atoms = price_atoms_fixture();
        assert_eq!(encode_price_atoms(&atoms).unwrap(), expected);
        assert_eq!(decode_price_atoms(&expected).unwrap(), atoms);

        let unicode = vec![PriceAtomRecord {
            negotiated_rate: Some("12.50 EUR".to_string()),
            attribute_keys: vec![],
        }];
        assert_eq!(
            decode_price_atoms(&encode_price_atoms(&unicode).unwrap()).unwrap(),
            unicode
        );
    }

    #[test]
    fn price_atoms_reject_shape_and_payload_corruption() {
        let mismatched = vec![
            PriceAtomRecord {
                negotiated_rate: None,
                attribute_keys: vec![Some(1)],
            },
            PriceAtomRecord {
                negotiated_rate: None,
                attribute_keys: vec![],
            },
        ];
        assert!(encode_price_atoms(&mismatched).is_err());
        assert!(encode_price_atoms(&[PriceAtomRecord {
            negotiated_rate: None,
            attribute_keys: vec![Some(-2)],
        }])
        .is_err());
        assert!(encode_price_atoms(&[PriceAtomRecord {
            negotiated_rate: None,
            attribute_keys: vec![Some(-1)],
        }])
        .is_err());
        assert!(decode_price_atoms(&[1, 0, 1, 3, b'1']).is_err());
        assert!(decode_price_atoms(&[1, 0, 1, 2, 0xff]).is_err());

        let mut trailing = encode_price_atoms(&price_atoms_fixture()).unwrap();
        trailing.push(0);
        assert!(decode_price_atoms(&trailing).is_err());
    }

    #[test]
    fn provider_code_set_matches_python_golden() {
        let source = [1, 9, 65_000, 65_536, 65_537, 65_538, 65_539, 65_540];
        let expected = [
            0x01, 0x02, 0x00, 0x01, 0x03, 0x05, 0x01, 0x08, 0xdf, 0xfb, 0x03, 0x01, 0x02, 0x05,
            0x03, 0x01, 0x00, 0x04,
        ];
        let (encoded, stats) = encode_provider_code_set(&source).unwrap();
        assert_eq!(encoded, expected);
        assert_eq!(
            decode_provider_code_set(&expected).unwrap(),
            source.map(|key| key as u64)
        );
        assert_eq!(stats.code_count, source.len());
        assert_eq!(stats.container_count, 2);
        assert_eq!(stats.sparse_container_count, 1);
        assert_eq!(stats.run_container_count, 1);
        assert_eq!(stats.bitmap_container_count, 0);
        assert_eq!(stats.encoded_bytes, expected.len());
    }

    #[test]
    fn provider_code_set_selects_all_container_modes_and_round_trips() {
        let mut source = vec![1, 9, 65_000];
        source.extend(65_536..69_536);
        source.extend((0..=65_534).step_by(2).map(|low| 131_072 + low));
        source.reverse();
        source.push(1);

        let (encoded, stats) = encode_provider_code_set(&source).unwrap();
        let mut expected = source.clone();
        expected.sort_unstable();
        expected.dedup();
        let (sorted_encoded, sorted_stats) = encode_sorted_provider_code_set(&expected).unwrap();
        assert_eq!(sorted_encoded, encoded);
        assert_eq!(sorted_stats, stats);
        assert_eq!(
            decode_provider_code_set(&encoded).unwrap(),
            expected
                .into_iter()
                .map(|key| key as u64)
                .collect::<Vec<_>>()
        );
        assert_eq!(stats.code_count, 36_771);
        assert_eq!(stats.container_count, 3);
        assert_eq!(stats.sparse_container_count, 1);
        assert_eq!(stats.run_container_count, 1);
        assert_eq!(stats.bitmap_container_count, 1);
        assert_eq!(stats.encoded_bytes, encoded.len());

        let empty = encode_provider_code_set(&[]).unwrap();
        assert_eq!(empty.0, [1, 0]);
        assert_eq!(
            decode_provider_code_set(&empty.0).unwrap(),
            Vec::<u64>::new()
        );
    }

    #[test]
    fn provider_code_set_rejects_boundaries_and_corruption() {
        assert!(encode_provider_code_set(&[-1]).is_err());
        assert!(encode_provider_code_set(&[i64::from(i32::MAX) + 1]).is_err());
        assert!(encode_sorted_provider_code_set(&[2, 1]).is_err());
        assert!(encode_sorted_provider_code_set(&[1, 1]).is_err());

        let valid = encode_provider_code_set(&(0..100).collect::<Vec<_>>())
            .unwrap()
            .0;
        assert!(decode_provider_code_set(&valid[..valid.len() - 1]).is_err());
        assert!(decode_provider_code_set(&[2, 0]).is_err());
        assert!(decode_provider_code_set(&[1, 1, 0, 9, 0, 0]).is_err());
        assert!(decode_provider_code_set(&[1, 1, 0, 1, 2, 1, 1]).is_err());
        assert!(decode_provider_code_set(&[1, 1, 0, 3, 0, 1, 0]).is_err());

        let mut trailing = encode_provider_code_set(&[1, 2]).unwrap().0;
        trailing.push(0);
        assert!(decode_provider_code_set(&trailing).is_err());
    }
}
