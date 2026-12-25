// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel address canonicalization and ambiguity filtering for shared office matches.

use super::{
    hash_provider_uuid, next_field_slice, parse_uuid_str, read_be_i16, require_i64_field,
    require_non_null_field, require_uuid_field, write_field, CopyStreamState, FastHashMap,
    EMPTY_SLOT,
};
use crate::address_canon::canonicalize_address;
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;

const DEFAULT_SCAN_FLUSH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy)]
struct AddressFieldSpan {
    off: u32,
    len: u32,
}

impl AddressFieldSpan {
    const NONE: Self = Self {
        off: 0,
        len: u32::MAX,
    };

    #[inline]
    fn as_str(self, arena: &[u8]) -> Option<&str> {
        if self.len == u32::MAX {
            return None;
        }
        let start = self.off as usize;
        std::str::from_utf8(&arena[start..start + self.len as usize]).ok()
    }
}

#[derive(Clone, Copy)]
struct CandidateAddressRow {
    provider_off: u32,
    provider_len: u32,
    address_key: [u8; 16],
    location_off: u32,
    location_len: u32,
    fields: [AddressFieldSpan; 6],
}

#[derive(Clone, Copy)]
struct VerifiedSpan {
    loc_off: u64,
    loc_len: u32,
    ident_off: u64,
    ident_len: u32,
}

enum RequestedSlotState {
    Empty,
    PendingChunk,
    Verified(VerifiedSpan),
    RejectedSingle,
    Ambiguous,
}

struct RequestedOfficeSlot {
    provider_off: u32,
    provider_len: u32,
    provider_npi: i64,
    address_key: [u8; 16],
    state: RequestedSlotState,
}

struct RequestedOfficeIndex {
    heads: Vec<u32>,
    next: Vec<u32>,
}

impl RequestedOfficeIndex {
    fn new() -> Self {
        Self {
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    fn reserve(&mut self, expected_slots: usize) {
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

    fn ensure_capacity(&mut self, slots: &[RequestedOfficeSlot], arena: &[u8]) {
        if (slots.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(slots.len(), EMPTY_SLOT);
        for (idx, slot) in slots.iter().enumerate() {
            let p_bytes = &arena[slot.provider_off as usize
                ..slot.provider_off as usize + slot.provider_len as usize];
            let bucket = (hash_provider_uuid(p_bytes, &slot.address_key) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    #[inline]
    fn find(
        &self,
        slots: &[RequestedOfficeSlot],
        arena: &[u8],
        provider_id: &[u8],
        address_key: &[u8; 16],
        hash: u64,
    ) -> Option<usize> {
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let slot = &slots[idx];
            if slot.address_key == *address_key && slot.provider_len as usize == provider_id.len() {
                let start = slot.provider_off as usize;
                if &arena[start..start + provider_id.len()] == provider_id {
                    return Some(idx);
                }
            }
            cursor = self.next[idx];
        }
        None
    }

    fn insert(&mut self, slot_idx: usize, hash: u64) {
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        debug_assert_eq!(self.next.len(), slot_idx);
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = slot_idx as u32;
    }
}

fn push_optional_field(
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

fn canonicalize_and_encode_verified_rows(
    candidates: &[CandidateAddressRow],
    arena: &[u8],
) -> (Vec<u8>, usize) {
    if candidates.is_empty() {
        return (Vec::new(), 0);
    }
    let mut accepted: Vec<(usize, String)> = candidates
        .par_iter()
        .enumerate()
        .filter_map(|(idx, candidate)| {
            let canonical = canonicalize_address(
                candidate.fields[0].as_str(arena),
                candidate.fields[1].as_str(arena),
                candidate.fields[2].as_str(arena),
                candidate.fields[3].as_str(arena),
                candidate.fields[4].as_str(arena),
                candidate.fields[5].as_str(arena),
            );
            let addr_key_str = canonical.address_key.as_deref()?;
            let identity = canonical.identity_key?;
            let parsed_uuid = parse_uuid_str(addr_key_str)?;
            if parsed_uuid == candidate.address_key {
                Some((idx, identity))
            } else {
                None
            }
        })
        .collect();

    if accepted.is_empty() {
        return (Vec::new(), 0);
    }

    accepted.par_sort_unstable_by(|left, right| {
        let l_row = &candidates[left.0];
        let r_row = &candidates[right.0];
        let l_prov = &arena[l_row.provider_off as usize
            ..l_row.provider_off as usize + l_row.provider_len as usize];
        let r_prov = &arena[r_row.provider_off as usize
            ..r_row.provider_off as usize + r_row.provider_len as usize];
        l_prov
            .cmp(r_prov)
            .then_with(|| l_row.address_key.cmp(&r_row.address_key))
    });

    let mut out = Vec::with_capacity(COPY_HEADER.len() + accepted.len() * 144 + 2);
    out.extend_from_slice(COPY_HEADER);
    for (idx, identity) in &accepted {
        let row = &candidates[*idx];
        let provider = &arena
            [row.provider_off as usize..row.provider_off as usize + row.provider_len as usize];
        let location = &arena
            [row.location_off as usize..row.location_off as usize + row.location_len as usize];
        out.extend_from_slice(&4i16.to_be_bytes());
        write_field(&mut out, provider);
        write_field(&mut out, &row.address_key);
        write_field(&mut out, location);
        write_field(&mut out, identity.as_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    (out, accepted.len())
}

/// Parallel verifier for unique `(provider_id, address_key)` matches from `entity_address_unified`.
///
/// Supports both bounded keyset page streams (9 columns) and full `Tid Range Scan` streams (10 columns)
/// filtered against a preloaded `(provider_id, address_key)` set.
#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedOfficeMatchVerifier {
    page_stream: CopyStreamState,
    page_arena: Vec<u8>,
    page_rows: Vec<CandidateAddressRow>,

    requested_stream: CopyStreamState,
    scan_stream: CopyStreamState,
    scan_chunk_open: bool,
    scan_failed: bool,
    scan_finalized: bool,
    requested_arena: Vec<u8>,
    requested_slots: Vec<RequestedOfficeSlot>,
    requested_index: RequestedOfficeIndex,
    scan_arena: Vec<u8>,
    scan_rows: Vec<(usize, CandidateAddressRow)>,
    scan_flush_bytes: usize,
    verified_arena: Vec<u8>,
    export_indices: Vec<u32>,
    export_cursor: usize,
}

impl Default for TypedOfficeMatchVerifier {
    fn default() -> Self {
        Self::new_inner()
    }
}

fn flush_pending_scan_rows_parts(
    scan_rows: &mut Vec<(usize, CandidateAddressRow)>,
    scan_arena: &mut Vec<u8>,
    requested_slots: &mut [RequestedOfficeSlot],
    verified_arena: &mut Vec<u8>,
) -> Result<(), &'static str> {
    if scan_rows.is_empty() {
        scan_arena.clear();
        return Ok(());
    }
    let arena: &[u8] = scan_arena;
    let slots: &[RequestedOfficeSlot] = requested_slots;
    let resolved: Vec<_> = scan_rows
        .par_iter()
        .filter_map(|&(slot_idx, candidate)| {
            if !matches!(slots[slot_idx].state, RequestedSlotState::PendingChunk) {
                return None;
            }
            let canonical = canonicalize_address(
                candidate.fields[0].as_str(arena),
                candidate.fields[1].as_str(arena),
                candidate.fields[2].as_str(arena),
                candidate.fields[3].as_str(arena),
                candidate.fields[4].as_str(arena),
                candidate.fields[5].as_str(arena),
            );
            let payload = canonical
                .address_key
                .as_deref()
                .and_then(parse_uuid_str)
                .filter(|&parsed| parsed == candidate.address_key)
                .and(canonical.identity_key)
                .map(|identity| (candidate.location_off, candidate.location_len, identity));
            Some((slot_idx, payload))
        })
        .collect();

    for (slot_idx, maybe_payload) in resolved {
        requested_slots[slot_idx].state = match maybe_payload {
            Some((loc_start, loc_len, identity)) => {
                let loc_bytes =
                    &scan_arena[loc_start as usize..loc_start as usize + loc_len as usize];
                let loc_off = u64::try_from(verified_arena.len())
                    .map_err(|_| "verified arena capacity exceeded")?;
                verified_arena.extend_from_slice(loc_bytes);
                let ident_bytes = identity.as_bytes();
                let ident_off = u64::try_from(verified_arena.len())
                    .map_err(|_| "verified arena capacity exceeded")?;
                let ident_len = u32::try_from(ident_bytes.len())
                    .map_err(|_| "canonical_identity length overflow")?;
                verified_arena.extend_from_slice(ident_bytes);
                RequestedSlotState::Verified(VerifiedSpan {
                    loc_off,
                    loc_len,
                    ident_off,
                    ident_len,
                })
            }
            None => RequestedSlotState::RejectedSingle,
        };
    }
    scan_rows.clear();
    scan_arena.clear();
    Ok(())
}

impl TypedOfficeMatchVerifier {
    pub fn new_inner() -> Self {
        Self {
            page_stream: CopyStreamState::default(),
            page_arena: Vec::new(),
            page_rows: Vec::new(),
            requested_stream: CopyStreamState::default(),
            scan_stream: CopyStreamState::default(),
            scan_chunk_open: false,
            scan_failed: false,
            scan_finalized: false,
            requested_arena: Vec::new(),
            requested_slots: Vec::new(),
            requested_index: RequestedOfficeIndex::new(),
            scan_arena: Vec::new(),
            scan_rows: Vec::new(),
            scan_flush_bytes: DEFAULT_SCAN_FLUSH_BYTES,
            verified_arena: Vec::new(),
            export_indices: Vec::new(),
            export_cursor: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_scan_flush_bytes_for_test(&mut self, max_bytes: usize) {
        self.scan_flush_bytes = max_bytes.max(1);
    }

    #[cfg(test)]
    pub(crate) fn scan_arena_len_for_test(&self) -> usize {
        self.scan_arena.len()
    }

    pub fn reserve_requested_inner(&mut self, count: usize) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        let capped = count.min(40_000_000);
        self.requested_slots.reserve(capped);
        self.requested_arena.reserve(capped.saturating_mul(10));
        self.requested_index.reserve(capped);
        Ok(())
    }

    pub fn reset_page_inner(&mut self) {
        self.page_stream.reset();
        self.page_arena.clear();
        self.page_rows.clear();
    }

    pub fn feed_page_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let arena = &mut self.page_arena;
        let rows = &mut self.page_rows;
        self.page_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, *pos);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 9 {
                    return Err("expected 9 columns in office match page COPY stream");
                }
                *pos += 2;
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(address_key) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(location_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let mut raw_fields: [Option<&[u8]>; 6] = [None; 6];
                let mut incomplete = false;
                for slot in &mut raw_fields {
                    match next_field_slice(buf, pos)? {
                        None => {
                            incomplete = true;
                            break;
                        }
                        Some(val) => *slot = val,
                    }
                }
                if incomplete {
                    *pos = start;
                    break;
                }
                let provider_off =
                    u32::try_from(arena.len()).map_err(|_| "page arena capacity exceeded")?;
                let provider_len =
                    u32::try_from(provider_id.len()).map_err(|_| "provider_id length overflow")?;
                arena.extend_from_slice(provider_id);
                let location_off =
                    u32::try_from(arena.len()).map_err(|_| "page arena capacity exceeded")?;
                let location_len = u32::try_from(location_key.len())
                    .map_err(|_| "location_key length overflow")?;
                arena.extend_from_slice(location_key);
                let mut spans = [AddressFieldSpan::NONE; 6];
                for (dst, raw) in spans.iter_mut().zip(raw_fields.iter()) {
                    *dst = push_optional_field(arena, *raw)?;
                }
                rows.push(CandidateAddressRow {
                    provider_off,
                    provider_len,
                    address_key,
                    location_off,
                    location_len,
                    fields: spans,
                });
            }
            Ok(())
        })
    }

    pub fn finish_page_copy_bytes_inner(
        &mut self,
    ) -> Result<(Vec<u8>, usize, usize), &'static str> {
        self.page_stream.require_complete()?;
        let raw_count = self.page_rows.len();
        if raw_count == 0 {
            self.reset_page_inner();
            return Ok((Vec::new(), 0, 0));
        }

        let arena = &self.page_arena;
        let rows = &self.page_rows;
        let mut counts: FastHashMap<(&[u8], [u8; 16]), u32> =
            FastHashMap::with_capacity_and_hasher(rows.len(), Default::default());
        for row in rows {
            let provider = &arena
                [row.provider_off as usize..row.provider_off as usize + row.provider_len as usize];
            *counts.entry((provider, row.address_key)).or_insert(0) += 1;
        }
        let unique_rows: Vec<CandidateAddressRow> = rows
            .iter()
            .copied()
            .filter(|row| {
                let provider = &arena[row.provider_off as usize
                    ..row.provider_off as usize + row.provider_len as usize];
                counts.get(&(provider, row.address_key)).copied() == Some(1)
            })
            .collect();
        let (out, accepted_count) = canonicalize_and_encode_verified_rows(&unique_rows, arena);
        self.reset_page_inner();
        Ok((out, accepted_count, raw_count))
    }

    pub fn feed_requested_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        let arena = &mut self.requested_arena;
        let slots = &mut self.requested_slots;
        let index = &mut self.requested_index;
        self.requested_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, *pos);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 2 {
                    return Err("expected 2 columns in requested office keys COPY stream");
                }
                *pos += 2;
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(address_key) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let hash = hash_provider_uuid(provider_id, &address_key);
                if index
                    .find(slots, arena, provider_id, &address_key, hash)
                    .is_some()
                {
                    continue;
                }
                let provider_str = std::str::from_utf8(provider_id)
                    .map_err(|_| "invalid UTF-8 provider_id in requested keys")?;
                let provider_npi = provider_str
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| "invalid integer provider_id in requested keys")?;
                let provider_off =
                    u32::try_from(arena.len()).map_err(|_| "requested arena capacity exceeded")?;
                let provider_len =
                    u32::try_from(provider_id.len()).map_err(|_| "provider_id length overflow")?;
                arena.extend_from_slice(provider_id);
                index.ensure_capacity(slots, arena);
                let slot_idx = slots.len();
                slots.push(RequestedOfficeSlot {
                    provider_off,
                    provider_len,
                    provider_npi,
                    address_key,
                    state: RequestedSlotState::Empty,
                });
                index.insert(slot_idx, hash);
            }
            Ok(())
        })
    }

    pub fn finish_requested_inner(&self) -> Result<(), &'static str> {
        self.requested_stream.require_complete()
    }

    pub fn reset_scan_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.scan_chunk_open {
            self.scan_failed = true;
            return Err("previous address scan chunk was not finished");
        }
        self.scan_stream.reset();
        self.scan_rows.clear();
        self.scan_arena.clear();
        Ok(())
    }

    pub fn feed_address_scan_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.scan_failed {
            return Err("address scan failed on an earlier chunk");
        }
        if !chunk.is_empty() {
            self.requested_stream.require_complete()?;
            self.scan_chunk_open = true;
        }
        let req_arena = &self.requested_arena;
        let req_slots = &mut self.requested_slots;
        let req_index = &self.requested_index;
        let scan_arena = &mut self.scan_arena;
        let scan_rows = &mut self.scan_rows;
        let verified_arena = &mut self.verified_arena;
        let scan_flush_bytes = self.scan_flush_bytes;
        let result = self.scan_stream.feed(chunk, |buf, pos, eof| {
            while !*eof {
                if buf.len() - *pos < 2 {
                    break;
                }
                let start = *pos;
                let field_count = read_be_i16(buf, *pos);
                if field_count == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if field_count != 10 {
                    return Err("expected 10 columns in address scan COPY stream");
                }
                *pos += 2;
                let Some(entity_id) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(npi) = require_i64_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(address_key) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(location_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let mut raw_fields: [Option<&[u8]>; 6] = [None; 6];
                let mut incomplete = false;
                for slot in &mut raw_fields {
                    match next_field_slice(buf, pos)? {
                        None => {
                            incomplete = true;
                            break;
                        }
                        Some(val) => *slot = val,
                    }
                }
                if incomplete {
                    *pos = start;
                    break;
                }
                let hash = hash_provider_uuid(entity_id, &address_key);
                let Some(slot_idx) =
                    req_index.find(req_slots, req_arena, entity_id, &address_key, hash)
                else {
                    continue;
                };
                let slot = &mut req_slots[slot_idx];
                if slot.provider_npi != npi {
                    continue;
                }
                match slot.state {
                    RequestedSlotState::Empty => {
                        let provider_off = u32::try_from(scan_arena.len())
                            .map_err(|_| "scan arena capacity exceeded")?;
                        let provider_len = u32::try_from(entity_id.len())
                            .map_err(|_| "entity_id length overflow")?;
                        scan_arena.extend_from_slice(entity_id);
                        let location_off = u32::try_from(scan_arena.len())
                            .map_err(|_| "scan arena capacity exceeded")?;
                        let location_len = u32::try_from(location_key.len())
                            .map_err(|_| "location_key length overflow")?;
                        scan_arena.extend_from_slice(location_key);
                        let mut spans = [AddressFieldSpan::NONE; 6];
                        for (dst, raw) in spans.iter_mut().zip(raw_fields.iter()) {
                            *dst = push_optional_field(scan_arena, *raw)?;
                        }
                        scan_rows.push((
                            slot_idx,
                            CandidateAddressRow {
                                provider_off,
                                provider_len,
                                address_key,
                                location_off,
                                location_len,
                                fields: spans,
                            },
                        ));
                        slot.state = RequestedSlotState::PendingChunk;
                        if scan_arena.len() >= scan_flush_bytes {
                            flush_pending_scan_rows_parts(
                                scan_rows,
                                scan_arena,
                                req_slots,
                                verified_arena,
                            )?;
                        }
                    }
                    RequestedSlotState::PendingChunk
                    | RequestedSlotState::Verified(_)
                    | RequestedSlotState::RejectedSingle => {
                        slot.state = RequestedSlotState::Ambiguous;
                    }
                    RequestedSlotState::Ambiguous => {}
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
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.scan_failed {
            return Err("address scan failed on an earlier chunk");
        }
        if let Err(err) = self.scan_stream.require_complete() {
            self.scan_failed = true;
            return Err(err);
        }
        if let Err(err) = flush_pending_scan_rows_parts(
            &mut self.scan_rows,
            &mut self.scan_arena,
            &mut self.requested_slots,
            &mut self.verified_arena,
        ) {
            self.scan_failed = true;
            return Err(err);
        }
        self.scan_chunk_open = false;
        Ok(())
    }

    fn release_scan_export_storage(&mut self) {
        self.export_indices = Vec::new();
        self.export_cursor = 0;
        self.requested_slots = Vec::new();
        self.requested_arena = Vec::new();
        self.verified_arena = Vec::new();
        self.scan_rows = Vec::new();
        self.scan_arena = Vec::new();
    }

    pub fn finish_scan_inner(&mut self) -> Result<usize, &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        self.requested_stream.require_complete()?;
        if self.scan_failed || self.scan_stream.is_failed() {
            return Err("address scan failed on an earlier chunk");
        }
        if self.scan_chunk_open {
            return Err("incomplete address scan chunk");
        }
        self.requested_index.heads = Vec::new();
        self.requested_index.next = Vec::new();
        self.scan_rows = Vec::new();
        self.scan_arena = Vec::new();
        let req_arena = &self.requested_arena;
        let slots = &self.requested_slots;
        let mut verified_indices: Vec<u32> = slots
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| {
                matches!(slot.state, RequestedSlotState::Verified(_)).then_some(idx as u32)
            })
            .collect();
        let verified_count = verified_indices.len();
        if verified_count > 1 {
            verified_indices.par_sort_unstable_by(|&left, &right| {
                let l_slot = &slots[left as usize];
                let r_slot = &slots[right as usize];
                let l_prov = &req_arena[l_slot.provider_off as usize
                    ..l_slot.provider_off as usize + l_slot.provider_len as usize];
                let r_prov = &req_arena[r_slot.provider_off as usize
                    ..r_slot.provider_off as usize + r_slot.provider_len as usize];
                l_prov
                    .cmp(r_prov)
                    .then_with(|| l_slot.address_key.cmp(&r_slot.address_key))
            });
        }
        self.scan_finalized = true;
        self.export_indices = verified_indices;
        self.export_cursor = 0;
        if verified_count == 0 {
            self.release_scan_export_storage();
        }
        Ok(verified_count)
    }

    pub fn take_scan_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if !self.scan_finalized {
            return Err("address scan must be finalized before taking COPY chunks");
        }
        if self.export_cursor >= self.export_indices.len() {
            self.release_scan_export_storage();
            return Ok((Vec::new(), 0));
        }
        let budget = max_bytes.max(1);
        let remaining = self.export_indices.len() - self.export_cursor;
        let est_cap = if max_bytes == usize::MAX {
            COPY_HEADER
                .len()
                .saturating_add(remaining.saturating_mul(144))
                .saturating_add(2)
        } else {
            COPY_HEADER
                .len()
                .saturating_add(remaining.saturating_mul(144).min(budget))
                .saturating_add(256)
        };
        let mut buf = Vec::with_capacity(est_cap);
        buf.extend_from_slice(COPY_HEADER);
        let req_arena = &self.requested_arena;
        let verified_arena = &self.verified_arena;
        let slots = &self.requested_slots;
        let mut emitted = 0usize;
        while self.export_cursor < self.export_indices.len() {
            if emitted > 0 && buf.len() >= budget {
                break;
            }
            let slot_idx = self.export_indices[self.export_cursor] as usize;
            self.export_cursor += 1;
            let slot = &slots[slot_idx];
            if let RequestedSlotState::Verified(span) = slot.state {
                let provider = &req_arena[slot.provider_off as usize
                    ..slot.provider_off as usize + slot.provider_len as usize];
                let loc_start = span.loc_off as usize;
                let location_key = &verified_arena[loc_start..loc_start + span.loc_len as usize];
                let ident_start = span.ident_off as usize;
                let canonical_identity =
                    &verified_arena[ident_start..ident_start + span.ident_len as usize];
                buf.extend_from_slice(&4i16.to_be_bytes());
                write_field(&mut buf, provider);
                write_field(&mut buf, &slot.address_key);
                write_field(&mut buf, location_key);
                write_field(&mut buf, canonical_identity);
                emitted += 1;
            }
        }
        buf.extend_from_slice(&(-1i16).to_be_bytes());
        if self.export_cursor >= self.export_indices.len() {
            self.release_scan_export_storage();
        }
        Ok((buf, emitted))
    }

    pub fn finish_scan_copy_bytes_inner(&mut self) -> Result<(Vec<u8>, usize), &'static str> {
        let verified_count = self.finish_scan_inner()?;
        if verified_count == 0 {
            return Ok((Vec::new(), 0));
        }
        self.take_scan_copy_chunk_inner(usize::MAX)
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl TypedOfficeMatchVerifier {
    #[new]
    fn py_new() -> Self {
        Self::new_inner()
    }

    #[staticmethod]
    fn supports_bounded_scan_flush() -> bool {
        true
    }

    fn reserve_requested(&mut self, count: usize) -> pyo3::PyResult<()> {
        self.reserve_requested_inner(count)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn reset_page(&mut self) {
        self.reset_page_inner();
    }

    fn feed_page_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_page_inner(bytes))
    }

    fn finish_page_copy_bytes<'py>(
        &mut self,
        py: pyo3::Python<'py>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize, usize)> {
        let (bytes, accepted, raw) = py
            .detach(|| self.finish_page_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((
            pyo3::types::PyBytes::new(py, &bytes).unbind(),
            accepted,
            raw,
        ))
    }

    fn feed_requested_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_requested_inner(bytes))
    }

    fn finish_requested(&self) -> pyo3::PyResult<()> {
        self.finish_requested_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn reset_scan_chunk(&mut self) -> pyo3::PyResult<()> {
        self.reset_scan_chunk_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_address_scan_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        super::feed_py_chunk(py, chunk, |bytes| self.feed_address_scan_inner(bytes))
    }

    fn finish_scan_chunk(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
        py.detach(|| self.finish_scan_chunk_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_scan(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<usize> {
        py.detach(|| self.finish_scan_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    #[pyo3(signature = (max_bytes=8 * 1024 * 1024))]
    fn take_scan_copy_chunk<'py>(
        &mut self,
        py: pyo3::Python<'py>,
        max_bytes: usize,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, count) = py
            .detach(|| self.take_scan_copy_chunk_inner(max_bytes))
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), count))
    }

    fn finish_scan_copy_bytes<'py>(
        &mut self,
        py: pyo3::Python<'py>,
    ) -> pyo3::PyResult<(pyo3::Py<pyo3::types::PyBytes>, usize)> {
        let (bytes, accepted) = py
            .detach(|| self.finish_scan_copy_bytes_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes).unbind(), accepted))
    }
}
