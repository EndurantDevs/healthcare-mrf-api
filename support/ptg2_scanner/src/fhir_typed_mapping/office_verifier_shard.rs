// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Shared immutable requested-key lookup and worker-local scan shards for parallel `Tid Range Scan` waves.

use super::{
    hash_provider_uuid, next_field_slice, parse_uuid_str, read_be_i16, require_i64_field,
    require_non_null_field, require_uuid_field, CopyStreamState, FastHashMap, EMPTY_SLOT,
};
use crate::address_canon::canonicalize_address;
use rayon::prelude::*;
use std::sync::Arc;

pub(super) const DEFAULT_SHARD_SCAN_FLUSH_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) struct AddressFieldSpan {
    pub(super) off: u32,
    pub(super) len: u32,
}

impl AddressFieldSpan {
    pub(super) const NONE: Self = Self {
        off: 0,
        len: u32::MAX,
    };

    #[inline]
    pub(super) fn as_str(self, arena: &[u8]) -> Option<&str> {
        if self.len == u32::MAX {
            return None;
        }
        let start = self.off as usize;
        std::str::from_utf8(&arena[start..start + self.len as usize]).ok()
    }
}

#[derive(Clone, Copy)]
pub(super) struct CandidateAddressRow {
    pub(super) provider_off: u32,
    pub(super) provider_len: u32,
    pub(super) address_key: [u8; 16],
    pub(super) location_off: u32,
    pub(super) location_len: u32,
    pub(super) fields: [AddressFieldSpan; 6],
}

#[derive(Clone, Copy)]
pub(crate) struct VerifiedSpan {
    pub(crate) loc_off: u64,
    pub(crate) loc_len: u32,
    pub(crate) ident_off: u64,
    pub(crate) ident_len: u32,
}

#[derive(Clone, Copy)]
pub(super) enum ShardSlotState {
    PendingChunk,
    Verified(VerifiedSpan),
    RejectedSingle,
    Ambiguous,
}

#[derive(Clone, Copy)]
pub(crate) struct RequestedOfficeKey {
    pub(crate) provider_npi: i64,
    pub(crate) provider_off: u32,
    pub(crate) provider_len: u32,
    pub(crate) address_key: [u8; 16],
}

pub(crate) struct RequestedOfficeIndex {
    pub(crate) heads: Vec<u32>,
    pub(crate) next: Vec<u32>,
}

impl RequestedOfficeIndex {
    pub(crate) fn new() -> Self {
        Self {
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    pub(crate) fn reserve(&mut self, expected_slots: usize) {
        if expected_slots == 0 {
            return;
        }
        self.next.reserve(expected_slots);
        if !self.next.is_empty() {
            return;
        }
        let target_buckets = expected_slots
            .saturating_mul(10)
            .div_ceil(7)
            .max(1024)
            .checked_next_power_of_two()
            .unwrap_or(1 << 28);
        if target_buckets > self.heads.len() {
            self.heads = vec![EMPTY_SLOT; target_buckets];
        }
    }

    pub(crate) fn ensure_capacity(&mut self, keys: &[RequestedOfficeKey], arena: &[u8]) {
        if (keys.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(keys.len(), EMPTY_SLOT);
        for (idx, key) in keys.iter().enumerate() {
            let p_bytes = &arena
                [key.provider_off as usize..key.provider_off as usize + key.provider_len as usize];
            let bucket = (hash_provider_uuid(p_bytes, &key.address_key) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    #[inline]
    pub(crate) fn find(
        &self,
        keys: &[RequestedOfficeKey],
        arena: &[u8],
        provider_id: &[u8],
        address_key: &[u8; 16],
        hash: u64,
    ) -> Option<usize> {
        let mask = self.heads.len().checked_sub(1)?;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let key = &keys[idx];
            if key.address_key == *address_key && key.provider_len as usize == provider_id.len() {
                let start = key.provider_off as usize;
                if &arena[start..start + provider_id.len()] == provider_id {
                    return Some(idx);
                }
            }
            cursor = self.next[idx];
        }
        None
    }

    pub(crate) fn insert(&mut self, slot_idx: usize, hash: u64) {
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        debug_assert_eq!(self.next.len(), slot_idx);
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = slot_idx as u32;
    }
}

pub(crate) struct RequestedLookup {
    pub(crate) arena: Vec<u8>,
    pub(crate) keys: Vec<RequestedOfficeKey>,
    pub(crate) index: RequestedOfficeIndex,
}

impl RequestedLookup {
    #[inline]
    pub(crate) fn find_matching_slot(
        &self,
        entity_id: &[u8],
        npi: i64,
        address_key: &[u8; 16],
    ) -> Option<usize> {
        let hash = hash_provider_uuid(entity_id, address_key);
        let slot_idx = self
            .index
            .find(&self.keys, &self.arena, entity_id, address_key, hash)?;
        (self.keys[slot_idx].provider_npi == npi).then_some(slot_idx)
    }

    #[inline]
    pub(crate) fn find_slot(&self, provider_id: &[u8], address_key: &[u8; 16]) -> Option<usize> {
        let hash = hash_provider_uuid(provider_id, address_key);
        self.index
            .find(&self.keys, &self.arena, provider_id, address_key, hash)
    }
}

pub(super) fn push_optional_field(
    arena: &mut Vec<u8>,
    field: Option<&[u8]>,
) -> Result<AddressFieldSpan, &'static str> {
    let Some(bytes) = field else {
        return Ok(AddressFieldSpan::NONE);
    };
    if std::str::from_utf8(bytes).is_err() {
        return Err("non-UTF8 address field in PostgreSQL binary COPY stream");
    }
    let off = u32::try_from(arena.len()).map_err(|_| "address arena capacity exceeded")?;
    let len = u32::try_from(bytes.len()).map_err(|_| "address field length overflow")?;
    arena.extend_from_slice(bytes);
    Ok(AddressFieldSpan { off, len })
}

pub(super) fn push_candidate_row(
    arena: &mut Vec<u8>,
    provider_id: &[u8],
    address_key: [u8; 16],
    location_key: &[u8],
    raw_fields: &[Option<&[u8]>; 6],
    arena_err: &'static str,
) -> Result<CandidateAddressRow, &'static str> {
    let provider_off = u32::try_from(arena.len()).map_err(|_| arena_err)?;
    let provider_len =
        u32::try_from(provider_id.len()).map_err(|_| "provider_id length overflow")?;
    arena.extend_from_slice(provider_id);
    let location_off = u32::try_from(arena.len()).map_err(|_| arena_err)?;
    let location_len =
        u32::try_from(location_key.len()).map_err(|_| "location_key length overflow")?;
    arena.extend_from_slice(location_key);
    let mut spans = [AddressFieldSpan::NONE; 6];
    for (dst, raw) in spans.iter_mut().zip(raw_fields.iter()) {
        *dst = push_optional_field(arena, *raw)?;
    }
    Ok(CandidateAddressRow {
        provider_off,
        provider_len,
        address_key,
        location_off,
        location_len,
        fields: spans,
    })
}

pub(super) fn canonicalize_candidate(
    candidate: CandidateAddressRow,
    arena: &[u8],
) -> Option<String> {
    let canonical = canonicalize_address(
        candidate.fields[0].as_str(arena),
        candidate.fields[1].as_str(arena),
        candidate.fields[2].as_str(arena),
        candidate.fields[3].as_str(arena),
        candidate.fields[4].as_str(arena),
        candidate.fields[5].as_str(arena),
    );
    canonical
        .address_key
        .as_deref()
        .and_then(parse_uuid_str)
        .filter(|&parsed| parsed == candidate.address_key)
        .and(canonical.identity_key)
}

pub(super) fn append_verified_span(
    verified_arena: &mut Vec<u8>,
    loc_bytes: &[u8],
    ident_bytes: &[u8],
) -> Result<VerifiedSpan, &'static str> {
    let loc_off =
        u64::try_from(verified_arena.len()).map_err(|_| "verified arena capacity exceeded")?;
    let loc_len = u32::try_from(loc_bytes.len()).map_err(|_| "location_key length overflow")?;
    verified_arena.extend_from_slice(loc_bytes);
    let ident_off =
        u64::try_from(verified_arena.len()).map_err(|_| "verified arena capacity exceeded")?;
    let ident_len =
        u32::try_from(ident_bytes.len()).map_err(|_| "canonical_identity length overflow")?;
    verified_arena.extend_from_slice(ident_bytes);
    Ok(VerifiedSpan {
        loc_off,
        loc_len,
        ident_off,
        ident_len,
    })
}

pub(super) type DecodedScanRow<'a> = (&'a [u8], i64, [u8; 16], &'a [u8], [Option<&'a [u8]>; 6]);

pub(super) fn decode_scan_copy_row<'a>(
    buf: &'a [u8],
    pos: &mut usize,
    eof: &mut bool,
) -> Result<Option<DecodedScanRow<'a>>, &'static str> {
    if buf.len() - *pos < 2 {
        return Ok(None);
    }
    let start = *pos;
    let field_count = read_be_i16(buf, *pos);
    if field_count == -1 {
        *pos += 2;
        *eof = true;
        return Ok(None);
    }
    if field_count != 10 {
        return Err("expected 10 columns in address scan COPY stream");
    }
    *pos += 2;
    let Some(entity_id) = require_non_null_field(buf, pos)? else {
        *pos = start;
        return Ok(None);
    };
    let Some(npi) = require_i64_field(buf, pos)? else {
        *pos = start;
        return Ok(None);
    };
    let Some(address_key) = require_uuid_field(buf, pos)? else {
        *pos = start;
        return Ok(None);
    };
    let Some(location_key) = require_non_null_field(buf, pos)? else {
        *pos = start;
        return Ok(None);
    };
    let mut raw_fields: [Option<&[u8]>; 6] = [None; 6];
    for slot in &mut raw_fields {
        match next_field_slice(buf, pos)? {
            None => {
                *pos = start;
                return Ok(None);
            }
            Some(val) => *slot = val,
        }
    }
    Ok(Some((
        entity_id,
        npi,
        address_key,
        location_key,
        raw_fields,
    )))
}

fn flush_pending_shard_rows(
    scan_rows: &mut Vec<(u32, CandidateAddressRow)>,
    scan_arena: &mut Vec<u8>,
    slot_states: &mut FastHashMap<u32, ShardSlotState>,
    local_verified_arena: &mut Vec<u8>,
) -> Result<(), &'static str> {
    if scan_rows.is_empty() {
        scan_arena.clear();
        return Ok(());
    }
    let arena: &[u8] = scan_arena;
    let states: &FastHashMap<u32, ShardSlotState> = slot_states;
    let resolved: Vec<_> = scan_rows
        .par_iter()
        .filter_map(|&(slot_idx, candidate)| {
            if !matches!(states.get(&slot_idx), Some(ShardSlotState::PendingChunk)) {
                return None;
            }
            let payload = canonicalize_candidate(candidate, arena)
                .map(|identity| (candidate.location_off, candidate.location_len, identity));
            Some((slot_idx, payload))
        })
        .collect();

    for (slot_idx, maybe_payload) in resolved {
        let next_state = match maybe_payload {
            Some((loc_start, loc_len, identity)) => {
                let loc_bytes =
                    &scan_arena[loc_start as usize..loc_start as usize + loc_len as usize];
                ShardSlotState::Verified(append_verified_span(
                    local_verified_arena,
                    loc_bytes,
                    identity.as_bytes(),
                )?)
            }
            None => ShardSlotState::RejectedSingle,
        };
        slot_states.insert(slot_idx, next_state);
    }
    scan_rows.clear();
    scan_arena.clear();
    Ok(())
}

/// Worker-local scan shard sharing an immutable `RequestedLookup` for parallel `Tid Range Scan` waves.
#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedOfficeScanShard {
    pub(super) lookup: Option<Arc<RequestedLookup>>,
    pub(super) scan_stream: CopyStreamState,
    pub(super) scan_chunk_open: bool,
    pub(super) has_completed_chunk: bool,
    pub(super) scan_failed: bool,
    pub(super) merged: bool,
    pub(super) scan_arena: Vec<u8>,
    pub(super) scan_rows: Vec<(u32, CandidateAddressRow)>,
    scan_flush_bytes: usize,
    pub(super) local_verified_arena: Vec<u8>,
    pub(super) slot_states: FastHashMap<u32, ShardSlotState>,
}

impl TypedOfficeScanShard {
    pub(super) fn new(lookup: Arc<RequestedLookup>, scan_flush_bytes: usize) -> Self {
        Self {
            lookup: Some(lookup),
            scan_stream: CopyStreamState::default(),
            scan_chunk_open: false,
            has_completed_chunk: false,
            scan_failed: false,
            merged: false,
            scan_arena: Vec::new(),
            scan_rows: Vec::new(),
            scan_flush_bytes: scan_flush_bytes.max(1),
            local_verified_arena: Vec::new(),
            slot_states: FastHashMap::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_scan_flush_bytes_for_test(&mut self, max_bytes: usize) {
        self.scan_flush_bytes = max_bytes.max(1);
    }

    pub fn reset_scan_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.merged {
            return Err("address scan shard already merged");
        }
        if self.scan_failed {
            return Err("address scan shard failed on an earlier chunk");
        }
        if self.scan_chunk_open {
            self.scan_failed = true;
            return Err("previous address scan chunk was not finished");
        }
        self.scan_stream.reset();
        self.scan_rows.clear();
        self.scan_arena.clear();
        self.scan_chunk_open = true;
        Ok(())
    }

    pub fn feed_address_scan_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.merged {
            return Err("address scan shard already merged");
        }
        if self.scan_failed {
            return Err("address scan shard failed on an earlier chunk");
        }
        let Some(lookup) = self.lookup.as_ref() else {
            return Err("address scan shard lookup already released");
        };
        if !chunk.is_empty() {
            self.scan_chunk_open = true;
        }
        let scan_arena = &mut self.scan_arena;
        let scan_rows = &mut self.scan_rows;
        let slot_states = &mut self.slot_states;
        let local_verified_arena = &mut self.local_verified_arena;
        let scan_flush_bytes = self.scan_flush_bytes;
        let result = self.scan_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                let Some((entity_id, npi, address_key, location_key, raw_fields)) =
                    decode_scan_copy_row(buf, pos, eof)?
                else {
                    break;
                };
                let Some(slot_idx) = lookup.find_matching_slot(entity_id, npi, &address_key) else {
                    continue;
                };
                let slot_u32 = slot_idx as u32;
                match slot_states.get_mut(&slot_u32) {
                    None => {
                        let candidate = push_candidate_row(
                            scan_arena,
                            entity_id,
                            address_key,
                            location_key,
                            &raw_fields,
                            "scan arena capacity exceeded",
                        )?;
                        scan_rows.push((slot_u32, candidate));
                        slot_states.insert(slot_u32, ShardSlotState::PendingChunk);
                        if scan_arena.len() >= scan_flush_bytes {
                            flush_pending_shard_rows(
                                scan_rows,
                                scan_arena,
                                slot_states,
                                local_verified_arena,
                            )?;
                        }
                    }
                    Some(
                        state @ (ShardSlotState::PendingChunk
                        | ShardSlotState::Verified(_)
                        | ShardSlotState::RejectedSingle),
                    ) => {
                        *state = ShardSlotState::Ambiguous;
                    }
                    Some(ShardSlotState::Ambiguous) => {}
                }
            }
            Ok(())
        });
        if result.is_err() {
            self.scan_failed = true;
        }
        result
    }

    pub fn finish_scan_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.merged {
            return Err("address scan shard already merged");
        }
        if self.scan_failed {
            return Err("address scan shard failed on an earlier chunk");
        }
        if let Err(err) = self.scan_stream.require_complete() {
            self.scan_failed = true;
            return Err(err);
        }
        if let Err(err) = flush_pending_shard_rows(
            &mut self.scan_rows,
            &mut self.scan_arena,
            &mut self.slot_states,
            &mut self.local_verified_arena,
        ) {
            self.scan_failed = true;
            return Err(err);
        }
        self.scan_chunk_open = false;
        self.has_completed_chunk = true;
        Ok(())
    }
}
