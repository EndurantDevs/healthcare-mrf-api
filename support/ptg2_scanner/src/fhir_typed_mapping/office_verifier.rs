// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel address canonicalization and ambiguity filtering for shared office matches.

pub use super::office_verifier_shard::TypedOfficeScanShard;
use super::office_verifier_shard::{
    append_verified_span, canonicalize_candidate, decode_scan_copy_row, push_candidate_row,
    CandidateAddressRow, RequestedLookup, RequestedOfficeIndex, RequestedOfficeKey, ShardSlotState,
    VerifiedSpan, DEFAULT_SHARD_SCAN_FLUSH_BYTES,
};
use super::{
    hash_provider_uuid, next_field_slice, read_be_i16, require_non_null_field, require_uuid_field,
    write_field, CopyStreamState, FastHashMap, EMPTY_SLOT,
};
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;
use std::sync::Arc;

const DEFAULT_SCAN_FLUSH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(crate) enum RequestedSlotState {
    Empty,
    PendingChunk,
    Verified(VerifiedSpan),
    RejectedSingle,
    Ambiguous,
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
        .filter_map(|(idx, &candidate)| Some((idx, canonicalize_candidate(candidate, arena)?)))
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

fn flush_pending_scan_rows_parts(
    scan_rows: &mut Vec<(usize, CandidateAddressRow)>,
    scan_arena: &mut Vec<u8>,
    requested_states: &mut [RequestedSlotState],
    verified_arena: &mut Vec<u8>,
) -> Result<(), &'static str> {
    if scan_rows.is_empty() {
        scan_arena.clear();
        return Ok(());
    }
    let arena: &[u8] = scan_arena;
    let states: &[RequestedSlotState] = requested_states;
    let resolved: Vec<_> = scan_rows
        .par_iter()
        .filter_map(|&(slot_idx, candidate)| {
            if !matches!(states[slot_idx], RequestedSlotState::PendingChunk) {
                return None;
            }
            let payload = canonicalize_candidate(candidate, arena)
                .map(|identity| (candidate.location_off, candidate.location_len, identity));
            Some((slot_idx, payload))
        })
        .collect();

    for (slot_idx, maybe_payload) in resolved {
        requested_states[slot_idx] = match maybe_payload {
            Some((loc_start, loc_len, identity)) => {
                let loc_bytes =
                    &scan_arena[loc_start as usize..loc_start as usize + loc_len as usize];
                RequestedSlotState::Verified(append_verified_span(
                    verified_arena,
                    loc_bytes,
                    identity.as_bytes(),
                )?)
            }
            None => RequestedSlotState::RejectedSingle,
        };
    }
    scan_rows.clear();
    scan_arena.clear();
    Ok(())
}

/// Parallel verifier for unique `(provider_id, address_key)` matches from `entity_address_unified`.
///
/// Supports bounded keyset page streams (9 columns), sequential `Tid Range Scan` streams (10 columns),
/// and concurrent worker `TypedOfficeScanShard` waves sharing an immutable requested-key lookup.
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
    outstanding_shards: usize,
    requested_arena: Vec<u8>,
    requested_keys: Vec<RequestedOfficeKey>,
    requested_index: RequestedOfficeIndex,
    requested_lookup: Option<Arc<RequestedLookup>>,
    requested_states: Vec<RequestedSlotState>,
    batch_origin: Option<(u64, usize, usize)>,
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
            outstanding_shards: 0,
            requested_arena: Vec::new(),
            requested_keys: Vec::new(),
            requested_index: RequestedOfficeIndex::new(),
            requested_lookup: None,
            requested_states: Vec::new(),
            batch_origin: None,
            scan_arena: Vec::new(),
            scan_rows: Vec::new(),
            scan_flush_bytes: DEFAULT_SCAN_FLUSH_BYTES,
            verified_arena: Vec::new(),
            export_indices: Vec::new(),
            export_cursor: 0,
        }
    }

    pub(crate) fn from_shared_lookup(
        lookup: Arc<RequestedLookup>,
        batch_origin: (u64, usize, usize),
    ) -> Self {
        let key_count = lookup.keys.len();
        let mut verifier = Self::new_inner();
        verifier.requested_lookup = Some(lookup);
        verifier.requested_states = vec![RequestedSlotState::Empty; key_count];
        verifier.batch_origin = Some(batch_origin);
        verifier
    }

    pub(crate) fn take_raw_scan_results(
        &mut self,
        expected_origin: (u64, usize, usize),
    ) -> Result<(Vec<RequestedSlotState>, Vec<u8>), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.batch_origin != Some(expected_origin) {
            return Err("scan verifier provenance or slot range mismatch");
        }
        self.ensure_requested_lookup()?;
        if self.scan_failed || self.scan_stream.is_failed() {
            return Err("address scan failed on an earlier chunk");
        }
        if self.scan_chunk_open {
            return Err("incomplete address scan chunk");
        }
        if self.outstanding_shards > 0 {
            return Err("unmerged address scan shards remain");
        }
        self.scan_finalized = true;
        self.scan_rows = Vec::new();
        self.scan_arena = Vec::new();
        self.requested_lookup = None;
        let states = std::mem::take(&mut self.requested_states);
        let verified_arena = std::mem::take(&mut self.verified_arena);
        Ok((states, verified_arena))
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
        if self.scan_finalized || self.requested_lookup.is_some() {
            return Err("address scan requested keys already finalized");
        }
        let capped = count.min(40_000_000);
        self.requested_keys.reserve(capped);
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
                rows.push(push_candidate_row(
                    arena,
                    provider_id,
                    address_key,
                    location_key,
                    &raw_fields,
                    "page arena capacity exceeded",
                )?);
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
        if self.scan_finalized || self.requested_lookup.is_some() {
            return Err("address scan requested keys already finalized");
        }
        let arena = &mut self.requested_arena;
        let keys = &mut self.requested_keys;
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
                    .find(keys, arena, provider_id, &address_key, hash)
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
                if keys.len() >= EMPTY_SLOT as usize {
                    return Err("requested office key capacity exceeded");
                }
                let provider_off =
                    u32::try_from(arena.len()).map_err(|_| "requested arena capacity exceeded")?;
                let provider_len =
                    u32::try_from(provider_id.len()).map_err(|_| "provider_id length overflow")?;
                arena.extend_from_slice(provider_id);
                index.ensure_capacity(keys, arena);
                let slot_idx = keys.len();
                keys.push(RequestedOfficeKey {
                    provider_npi,
                    provider_off,
                    provider_len,
                    address_key,
                });
                index.insert(slot_idx, hash);
            }
            Ok(())
        })
    }

    pub fn finish_requested_inner(&mut self) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        self.requested_stream.require_complete()?;
        if self.requested_lookup.is_some() {
            return Ok(());
        }
        let keys = std::mem::take(&mut self.requested_keys);
        let key_count = keys.len();
        let arena = std::mem::take(&mut self.requested_arena);
        let index = std::mem::replace(&mut self.requested_index, RequestedOfficeIndex::new());
        self.requested_lookup = Some(Arc::new(RequestedLookup { arena, keys, index }));
        self.requested_states = vec![RequestedSlotState::Empty; key_count];
        Ok(())
    }

    fn ensure_requested_lookup(&mut self) -> Result<&Arc<RequestedLookup>, &'static str> {
        if self.requested_lookup.is_none() {
            self.finish_requested_inner()?;
        }
        self.requested_lookup
            .as_ref()
            .ok_or("requested office keys have not been finalized")
    }

    pub fn new_scan_shard_inner(&mut self) -> Result<TypedOfficeScanShard, &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.scan_failed {
            return Err("address scan failed on an earlier chunk");
        }
        if self.scan_chunk_open {
            return Err("cannot allocate scan shard while sequential scan chunk is open");
        }
        let lookup = Arc::clone(self.ensure_requested_lookup()?);
        self.outstanding_shards = self
            .outstanding_shards
            .checked_add(1)
            .ok_or("address scan shard count overflow")?;
        let shard_flush = self.scan_flush_bytes.min(DEFAULT_SHARD_SCAN_FLUSH_BYTES);
        Ok(TypedOfficeScanShard::new(lookup, shard_flush))
    }

    pub fn merge_scan_shard_inner(
        &mut self,
        shard: &mut TypedOfficeScanShard,
    ) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.scan_failed {
            return Err("address scan failed on an earlier chunk");
        }
        if self.scan_chunk_open {
            return Err("cannot merge scan shard while sequential scan chunk is open");
        }
        if shard.merged {
            return Err("address scan shard already merged");
        }
        if shard.scan_failed || shard.scan_stream.is_failed() {
            self.scan_failed = true;
            return Err("address scan shard failed on an earlier chunk");
        }
        if !shard.has_completed_chunk || shard.scan_chunk_open || !shard.scan_rows.is_empty() {
            return Err("incomplete address scan shard chunk");
        }
        let Some(self_lookup) = self.requested_lookup.as_ref() else {
            return Err("requested office keys have not been finalized");
        };
        let Some(shard_lookup) = shard.lookup.as_ref() else {
            return Err("address scan shard lookup already released");
        };
        if !Arc::ptr_eq(self_lookup, shard_lookup) {
            return Err("address scan shard belongs to a different verifier");
        }
        let shard_states = std::mem::take(&mut shard.slot_states);
        let shard_verified_arena = std::mem::take(&mut shard.local_verified_arena);
        shard.merged = true;
        shard.lookup = None;
        self.outstanding_shards = self.outstanding_shards.saturating_sub(1);
        for (slot_u32, shard_state) in shard_states {
            let slot_idx = slot_u32 as usize;
            let Some(dst) = self.requested_states.get_mut(slot_idx) else {
                self.scan_failed = true;
                return Err("address scan shard slot index out of bounds");
            };
            match (*dst, shard_state) {
                (_, ShardSlotState::PendingChunk) => {
                    self.scan_failed = true;
                    return Err("incomplete address scan shard slot state");
                }
                (RequestedSlotState::Empty, ShardSlotState::Verified(span)) => {
                    let loc_start = span.loc_off as usize;
                    let loc_bytes =
                        &shard_verified_arena[loc_start..loc_start + span.loc_len as usize];
                    let ident_start = span.ident_off as usize;
                    let ident_bytes =
                        &shard_verified_arena[ident_start..ident_start + span.ident_len as usize];
                    let verified_span = match append_verified_span(
                        &mut self.verified_arena,
                        loc_bytes,
                        ident_bytes,
                    ) {
                        Ok(span) => span,
                        Err(err) => {
                            self.scan_failed = true;
                            return Err(err);
                        }
                    };
                    *dst = RequestedSlotState::Verified(verified_span);
                }
                (RequestedSlotState::Empty, ShardSlotState::RejectedSingle) => {
                    *dst = RequestedSlotState::RejectedSingle;
                }
                (RequestedSlotState::Empty, ShardSlotState::Ambiguous) => {
                    *dst = RequestedSlotState::Ambiguous;
                }
                (RequestedSlotState::PendingChunk, _) => {
                    self.scan_failed = true;
                    return Err("cannot merge into pending sequential scan slot");
                }
                (
                    RequestedSlotState::Verified(_)
                    | RequestedSlotState::RejectedSingle
                    | RequestedSlotState::Ambiguous,
                    ShardSlotState::Verified(_)
                    | ShardSlotState::RejectedSingle
                    | ShardSlotState::Ambiguous,
                ) => {
                    *dst = RequestedSlotState::Ambiguous;
                }
            }
        }
        Ok(())
    }

    pub fn reset_scan_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        if self.scan_failed {
            return Err("address scan failed on an earlier chunk");
        }
        if self.outstanding_shards > 0 {
            return Err("unmerged address scan shards remain");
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
        if self.outstanding_shards > 0 {
            return Err("unmerged address scan shards remain");
        }
        if !chunk.is_empty() {
            self.ensure_requested_lookup()?;
            self.scan_chunk_open = true;
        }
        let Some(lookup) = self.requested_lookup.as_ref() else {
            return Ok(());
        };
        let req_states = &mut self.requested_states;
        let scan_arena = &mut self.scan_arena;
        let scan_rows = &mut self.scan_rows;
        let verified_arena = &mut self.verified_arena;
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
                match req_states[slot_idx] {
                    RequestedSlotState::Empty => {
                        let candidate = push_candidate_row(
                            scan_arena,
                            entity_id,
                            address_key,
                            location_key,
                            &raw_fields,
                            "scan arena capacity exceeded",
                        )?;
                        scan_rows.push((slot_idx, candidate));
                        req_states[slot_idx] = RequestedSlotState::PendingChunk;
                        if scan_arena.len() >= scan_flush_bytes {
                            flush_pending_scan_rows_parts(
                                scan_rows,
                                scan_arena,
                                req_states,
                                verified_arena,
                            )?;
                        }
                    }
                    RequestedSlotState::PendingChunk
                    | RequestedSlotState::Verified(_)
                    | RequestedSlotState::RejectedSingle => {
                        req_states[slot_idx] = RequestedSlotState::Ambiguous;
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
            &mut self.requested_states,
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
        self.requested_lookup = None;
        self.requested_states = Vec::new();
        self.requested_keys = Vec::new();
        self.requested_arena = Vec::new();
        self.requested_index = RequestedOfficeIndex::new();
        self.verified_arena = Vec::new();
        self.scan_rows = Vec::new();
        self.scan_arena = Vec::new();
    }

    pub fn finish_scan_inner(&mut self) -> Result<usize, &'static str> {
        if self.scan_finalized {
            return Err("address scan already finalized");
        }
        self.ensure_requested_lookup()?;
        if self.scan_failed || self.scan_stream.is_failed() {
            return Err("address scan failed on an earlier chunk");
        }
        if self.scan_chunk_open {
            return Err("incomplete address scan chunk");
        }
        if self.outstanding_shards > 0 {
            return Err("unmerged address scan shards remain");
        }
        self.scan_rows = Vec::new();
        self.scan_arena = Vec::new();
        if let Some(lookup_mut) = self.requested_lookup.as_mut().and_then(Arc::get_mut) {
            lookup_mut.index.heads = Vec::new();
            lookup_mut.index.next = Vec::new();
        }
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested office keys have not been finalized")?;
        let req_arena = &lookup.arena;
        let keys = &lookup.keys;
        let mut verified_indices: Vec<u32> = self
            .requested_states
            .iter()
            .enumerate()
            .filter_map(|(idx, state)| {
                matches!(state, RequestedSlotState::Verified(_)).then_some(idx as u32)
            })
            .collect();
        let verified_count = verified_indices.len();
        if verified_count > 1 {
            verified_indices.par_sort_unstable_by(|&left, &right| {
                let l_key = &keys[left as usize];
                let r_key = &keys[right as usize];
                let l_prov = &req_arena[l_key.provider_off as usize
                    ..l_key.provider_off as usize + l_key.provider_len as usize];
                let r_prov = &req_arena[r_key.provider_off as usize
                    ..r_key.provider_off as usize + r_key.provider_len as usize];
                l_prov
                    .cmp(r_prov)
                    .then_with(|| l_key.address_key.cmp(&r_key.address_key))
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
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested office keys already released")?;
        let req_arena = &lookup.arena;
        let keys = &lookup.keys;
        let verified_arena = &self.verified_arena;
        let states = &self.requested_states;
        let mut emitted = 0usize;
        while self.export_cursor < self.export_indices.len() {
            if emitted > 0 && buf.len() >= budget {
                break;
            }
            let slot_idx = self.export_indices[self.export_cursor] as usize;
            self.export_cursor += 1;
            if let RequestedSlotState::Verified(span) = states[slot_idx] {
                let key = &keys[slot_idx];
                let provider = &req_arena[key.provider_off as usize
                    ..key.provider_off as usize + key.provider_len as usize];
                let loc_start = span.loc_off as usize;
                let location_key = &verified_arena[loc_start..loc_start + span.loc_len as usize];
                let ident_start = span.ident_off as usize;
                let canonical_identity =
                    &verified_arena[ident_start..ident_start + span.ident_len as usize];
                buf.extend_from_slice(&4i16.to_be_bytes());
                write_field(&mut buf, provider);
                write_field(&mut buf, &key.address_key);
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
