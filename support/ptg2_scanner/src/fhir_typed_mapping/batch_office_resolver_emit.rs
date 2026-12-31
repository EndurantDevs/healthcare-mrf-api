// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Binary PostgreSQL COPY emitters for `TypedBatchOfficeResolver`.

use super::office_verifier_shard::RequestedLookup;
use super::{write_field, EMPTY_SLOT};
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;
use std::collections::HashSet;
use std::hash::BuildHasherDefault;
use xxhash_rust::xxh3::xxh3_64;

type FastHashSet<K> = HashSet<K, BuildHasherDefault<super::Xxh3Hasher>>;

pub(crate) struct BatchIdentityArena {
    arena: Vec<u8>,
    pub(crate) spans: Vec<(u32, u32)>,
    heads: Vec<u32>,
    next: Vec<u32>,
}

impl BatchIdentityArena {
    pub(crate) fn new() -> Self {
        Self {
            arena: Vec::new(),
            spans: Vec::new(),
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    fn ensure_capacity(&mut self) {
        if (self.spans.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(self.spans.len(), EMPTY_SLOT);
        for (idx, &(off, len)) in self.spans.iter().enumerate() {
            let slice = &self.arena[off as usize..off as usize + len as usize];
            let bucket = (xxh3_64(slice) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    pub(crate) fn intern(&mut self, bytes: &[u8]) -> Result<u32, &'static str> {
        let hash = xxh3_64(bytes);
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let (off, len) = self.spans[idx];
            if len as usize == bytes.len()
                && &self.arena[off as usize..off as usize + len as usize] == bytes
            {
                return Ok(cursor);
            }
            cursor = self.next[idx];
        }
        if self.spans.len() >= EMPTY_SLOT as usize {
            return Err("batch canonical_identity capacity exceeded");
        }
        let off =
            u32::try_from(self.arena.len()).map_err(|_| "identity arena capacity exceeded")?;
        let len = u32::try_from(bytes.len()).map_err(|_| "canonical_identity length overflow")?;
        self.arena.extend_from_slice(bytes);
        self.ensure_capacity();
        let idx = self.spans.len();
        self.spans.push((off, len));
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = idx as u32;
        Ok(idx as u32)
    }

    #[inline]
    pub(crate) fn get(&self, id: u32) -> &[u8] {
        let (off, len) = self.spans[id as usize];
        &self.arena[off as usize..off as usize + len as usize]
    }

    fn contains(&self, bytes: &[u8]) -> bool {
        if self.heads.is_empty() {
            return false;
        }
        let hash = xxh3_64(bytes);
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let (off, len) = self.spans[idx];
            if len as usize == bytes.len()
                && &self.arena[off as usize..off as usize + len as usize] == bytes
            {
                return true;
            }
            cursor = self.next[idx];
        }
        false
    }

    pub(crate) fn estimate_additional_bytes(
        &self,
        ident_arena: &[u8],
        ident_spans: &[(u32, u32)],
    ) -> usize {
        let mut seen_offs: FastHashSet<(u32, u32)> = FastHashSet::default();
        let mut seen_new: FastHashSet<&[u8]> = FastHashSet::default();
        let mut added = 0usize;
        let span_bytes = std::mem::size_of::<(u32, u32)>();
        for &(id_off, id_len) in ident_spans {
            if !seen_offs.insert((id_off, id_len)) {
                continue;
            }
            let slice = &ident_arena[id_off as usize..id_off as usize + id_len as usize];
            if !self.contains(slice) && seen_new.insert(slice) {
                added = added.saturating_add(slice.len()).saturating_add(span_bytes);
            }
        }
        added
    }

    pub(crate) fn resident_bytes(&self) -> usize {
        self.arena.len() + self.spans.len() * std::mem::size_of::<(u32, u32)>()
    }

    pub(crate) fn drop_index(&mut self) {
        self.heads = Vec::new();
        self.next = Vec::new();
    }

    pub(crate) fn clear_all(&mut self) {
        self.arena = Vec::new();
        self.spans = Vec::new();
        self.heads = Vec::new();
        self.next = Vec::new();
    }
}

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

#[inline]
pub(crate) fn cmp_membership_row(
    arena: &[u8],
    left: &EmittedMembershipRow,
    right: &EmittedMembershipRow,
) -> std::cmp::Ordering {
    if left.prov_off == right.prov_off && left.prov_len == right.prov_len {
        return left
            .location_id
            .cmp(&right.location_id)
            .then_with(|| left.global_set_id.cmp(&right.global_set_id));
    }
    let lp = &arena[left.prov_off as usize..left.prov_off as usize + left.prov_len as usize];
    let rp = &arena[right.prov_off as usize..right.prov_off as usize + right.prov_len as usize];
    lp.cmp(rp)
        .then_with(|| left.location_id.cmp(&right.location_id))
        .then_with(|| left.global_set_id.cmp(&right.global_set_id))
}

pub(crate) fn compact_group_rows_in_place(
    arena: &[u8],
    rows: &mut Vec<EmittedMembershipRow>,
) -> Result<(), &'static str> {
    if rows.len() <= 1 {
        return Ok(());
    }
    rows.par_sort_unstable_by(|left, right| cmp_membership_row(arena, left, right));
    let mut write_idx = 0usize;
    for read_idx in 1..rows.len() {
        let cur = rows[read_idx];
        let dst = &mut rows[write_idx];
        if dst.prov_off == cur.prov_off
            && dst.prov_len == cur.prov_len
            && dst.location_id == cur.location_id
            && dst.global_set_id == cur.global_set_id
        {
            dst.membership_rows = dst
                .membership_rows
                .checked_add(cur.membership_rows)
                .ok_or("merged source group membership_rows overflow")?;
        } else {
            write_idx += 1;
            rows[write_idx] = cur;
        }
    }
    rows.truncate(write_idx + 1);
    if rows.capacity() > rows.len().saturating_mul(2).saturating_add(1024) {
        rows.shrink_to_fit();
    }
    Ok(())
}

pub(crate) fn merge_sorted_group_rows(
    arena: &[u8],
    existing: &mut Vec<EmittedMembershipRow>,
    incoming: &[EmittedMembershipRow],
) -> Result<(), &'static str> {
    let mut merged = Vec::with_capacity(existing.len().saturating_add(incoming.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < existing.len() && j < incoming.len() {
        match cmp_membership_row(arena, &existing[i], &incoming[j]) {
            std::cmp::Ordering::Less => {
                merged.push(existing[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                merged.push(incoming[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                let mut combined = existing[i];
                combined.membership_rows = combined
                    .membership_rows
                    .checked_add(incoming[j].membership_rows)
                    .ok_or("merged source group membership_rows overflow")?;
                merged.push(combined);
                i += 1;
                j += 1;
            }
        }
    }
    if i < existing.len() {
        merged.extend_from_slice(&existing[i..]);
    }
    if j < incoming.len() {
        merged.extend_from_slice(&incoming[j..]);
    }
    if merged.capacity() > merged.len().saturating_mul(2).saturating_add(1024) {
        merged.shrink_to_fit();
    }
    *existing = merged;
    Ok(())
}
