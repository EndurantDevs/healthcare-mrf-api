// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Binary PostgreSQL COPY emitters for `TypedBatchOfficeResolver`.

use super::office_verifier_shard::RequestedLookup;
use super::write_field;
use crate::network_membership_codec::COPY_HEADER;

#[derive(Clone, Copy)]
pub(crate) struct EmittedMembershipRow {
    pub(crate) prov_off: u32,
    pub(crate) prov_len: u32,
    pub(crate) location_id: [u8; 16],
    pub(crate) global_set_id: i32,
    pub(crate) membership_rows: i64,
}

#[derive(Clone, Copy)]
pub(crate) struct GlobalBindingEntry {
    pub(crate) prov_off: u32,
    pub(crate) prov_len: u32,
    pub(crate) location_id: [u8; 16],
    pub(crate) loc_key_off: u64,
    pub(crate) loc_key_len: u32,
}

pub(crate) fn encode_requested_copy_chunk(
    lookup: &RequestedLookup,
    slot_order: Option<&[u32]>,
    start_pos: usize,
    end_pos: usize,
    cursor: &mut usize,
    max_bytes: usize,
    with_seq: bool,
) -> Result<(Vec<u8>, usize), &'static str> {
    if *cursor < start_pos {
        return Err("requested export cursor precedes start_pos; call reset_requested_export");
    }
    if *cursor >= end_pos || start_pos >= end_pos {
        return Ok((Vec::new(), 0));
    }
    let budget = max_bytes.max(1);
    let remaining = end_pos - *cursor;
    let est_row = if with_seq { 64 } else { 52 };
    let est_cap = COPY_HEADER
        .len()
        .saturating_add(remaining.saturating_mul(est_row).min(budget))
        .saturating_add(256);
    let mut buf = Vec::with_capacity(est_cap);
    buf.extend_from_slice(COPY_HEADER);
    let col_count = if with_seq { 4i16 } else { 3i16 };
    let mut emitted = 0usize;
    while *cursor < end_pos {
        if emitted > 0 && buf.len() >= budget {
            break;
        }
        let pos = *cursor;
        *cursor += 1;
        let slot_idx = match slot_order {
            Some(order) => order[pos] as usize,
            None => pos,
        };
        let key = &lookup.keys[slot_idx];
        let prov = &lookup.arena
            [key.provider_off as usize..key.provider_off as usize + key.provider_len as usize];
        buf.extend_from_slice(&col_count.to_be_bytes());
        if with_seq {
            let rel = pos
                .checked_sub(start_pos)
                .ok_or("requested export seq underflow")?;
            let seq = i64::try_from(rel.checked_add(1).ok_or("requested export seq overflow")?)
                .map_err(|_| "requested export seq i64 overflow")?;
            write_field(&mut buf, &seq.to_be_bytes());
        }
        write_field(&mut buf, &key.provider_npi.to_be_bytes());
        write_field(&mut buf, prov);
        write_field(&mut buf, &key.address_key);
        emitted += 1;
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    Ok((buf, emitted))
}

pub(crate) fn encode_memberships_copy_chunk(
    prov_arena: &[u8],
    rows: &mut Vec<EmittedMembershipRow>,
    cursor: &mut usize,
    max_bytes: usize,
) -> Option<(Vec<u8>, usize)> {
    if *cursor >= rows.len() {
        *rows = Vec::new();
        *cursor = 0;
        return None;
    }
    let budget = max_bytes.max(1);
    let remaining = rows.len() - *cursor;
    let est_cap = COPY_HEADER
        .len()
        .saturating_add(remaining.saturating_mul(72).min(budget))
        .saturating_add(256);
    let mut buf = Vec::with_capacity(est_cap);
    buf.extend_from_slice(COPY_HEADER);
    let mut emitted = 0usize;
    while *cursor < rows.len() {
        if emitted > 0 && buf.len() >= budget {
            break;
        }
        let row = rows[*cursor];
        *cursor += 1;
        let prov =
            &prov_arena[row.prov_off as usize..row.prov_off as usize + row.prov_len as usize];
        buf.extend_from_slice(&5i16.to_be_bytes());
        write_field(&mut buf, b"npi");
        write_field(&mut buf, prov);
        write_field(&mut buf, &row.location_id);
        write_field(&mut buf, &row.global_set_id.to_be_bytes());
        write_field(&mut buf, &row.membership_rows.to_be_bytes());
        emitted += 1;
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    if *cursor >= rows.len() {
        *rows = Vec::new();
        *cursor = 0;
    }
    Some((buf, emitted))
}

pub(crate) fn encode_global_bindings_copy_chunk(
    prov_arena: &[u8],
    verified_arena: &[u8],
    entries: &[GlobalBindingEntry],
    sorted_indices: &[u32],
    cursor: &mut usize,
    max_bytes: usize,
) -> Option<(Vec<u8>, usize)> {
    if *cursor >= sorted_indices.len() {
        return None;
    }
    let budget = max_bytes.max(1);
    let remaining = sorted_indices.len() - *cursor;
    let est_cap = COPY_HEADER
        .len()
        .saturating_add(remaining.saturating_mul(112).min(budget))
        .saturating_add(256);
    let mut buf = Vec::with_capacity(est_cap);
    buf.extend_from_slice(COPY_HEADER);
    let mut emitted = 0usize;
    while *cursor < sorted_indices.len() {
        if emitted > 0 && buf.len() >= budget {
            break;
        }
        let entry = entries[sorted_indices[*cursor] as usize];
        *cursor += 1;
        let prov =
            &prov_arena[entry.prov_off as usize..entry.prov_off as usize + entry.prov_len as usize];
        let loc_start = entry.loc_key_off as usize;
        let loc_key = &verified_arena[loc_start..loc_start + entry.loc_key_len as usize];
        buf.extend_from_slice(&6i16.to_be_bytes());
        write_field(&mut buf, b"npi");
        write_field(&mut buf, prov);
        write_field(&mut buf, &entry.location_id);
        write_field(&mut buf, loc_key);
        write_field(&mut buf, b"npi");
        write_field(&mut buf, prov);
        emitted += 1;
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    Some((buf, emitted))
}
