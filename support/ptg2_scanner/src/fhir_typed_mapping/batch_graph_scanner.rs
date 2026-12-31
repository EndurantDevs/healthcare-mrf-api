// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Single-pass worker scanner for frozen hyperedge captures feeding `TypedBatchOfficeResolver`.
//!
//! Accumulates per-candidate `(provider_id, location_id)` office network sets, pair/reference
//! counters, and intra-graph collision checks in one pass over `source_roles`, then sorts
//! candidates in `COLLATE "C", uuid` order and expands compact local factored network sets.

use super::array_codec::require_bool_field;
use super::factored_mapper::{
    emit_weighted_office_sets, LocalNetSetCache, LocalNetworkSetInterner, OfficeNetSets,
};
use super::hyperedge_mapper::{parse_set_row, ApprovedNetEntry, EvaluatedLocSet, EvaluatedNetSet};
use super::pair_producer::feed_copy_rows;
use super::{
    hash_provider_uuid, require_i32_field, require_non_null_field, require_uuid_field,
    CopyStreamState, FastHashMap, EMPTY_SLOT,
};
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

struct ScanLocationEntry {
    location_id: [u8; 16],
    address_key: [u8; 16],
    ident_off: u32,
    ident_len: u32,
}

impl ScanLocationEntry {
    #[inline]
    fn ident<'a>(&self, arena: &'a [u8]) -> &'a [u8] {
        let start = self.ident_off as usize;
        &arena[start..start + self.ident_len as usize]
    }
}

struct CandOfficeEntry {
    prov_off: u32,
    prov_len: u32,
    location_id: [u8; 16],
    first_loc_seq: u32,
    pair_rows: i64,
    ref_rows: i64,
}

struct CandOfficeIndex {
    heads: Vec<u32>,
    next: Vec<u32>,
}

impl CandOfficeIndex {
    fn new() -> Self {
        Self {
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    fn ensure_capacity(&mut self, entries: &[CandOfficeEntry], prov_arena: &[u8]) {
        if (entries.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(entries.len(), EMPTY_SLOT);
        for (idx, entry) in entries.iter().enumerate() {
            let p_start = entry.prov_off as usize;
            let p_bytes = &prov_arena[p_start..p_start + entry.prov_len as usize];
            let bucket = (hash_provider_uuid(p_bytes, &entry.location_id) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    #[inline]
    fn find(
        &self,
        entries: &[CandOfficeEntry],
        prov_arena: &[u8],
        provider_id: &[u8],
        location_id: &[u8; 16],
        hash: u64,
    ) -> Option<usize> {
        let mask = self.heads.len().checked_sub(1)?;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let entry = &entries[idx];
            if entry.location_id == *location_id && entry.prov_len as usize == provider_id.len() {
                let start = entry.prov_off as usize;
                if &prov_arena[start..start + provider_id.len()] == provider_id {
                    return Some(idx);
                }
            }
            cursor = self.next[idx];
        }
        None
    }

    fn insert(&mut self, entry_idx: usize, hash: u64) {
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        debug_assert_eq!(self.next.len(), entry_idx);
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = entry_idx as u32;
    }
}

/// Compact sorted Pass-1 output produced off-connection by `TypedBatchGraphScanner`.
pub(crate) struct PreparedGraphScan {
    pub(crate) unapproved_pair_rows: i64,
    pub(crate) unapproved_reference_rows: i64,
    pub(crate) approved_pair_rows: i64,
    pub(crate) approved_reference_rows: i64,
    pub(crate) prov_arena: Vec<u8>,
    pub(crate) ident_arena: Vec<u8>,
    pub(crate) prov_spans: Vec<(u32, u32)>,
    pub(crate) location_ids: Vec<[u8; 16]>,
    pub(crate) address_keys: Vec<[u8; 16]>,
    pub(crate) ident_spans: Vec<(u32, u32)>,
    pub(crate) ref_rows: Vec<i64>,
    pub(crate) span_offsets: Vec<u32>,
    pub(crate) span_local_set_ids: Vec<u32>,
    pub(crate) span_rows: Vec<i64>,
    pub(crate) local_sets: Vec<Box<[i32]>>,
}

impl PreparedGraphScan {
    #[inline]
    pub(crate) fn office_count(&self) -> usize {
        self.location_ids.len()
    }

    pub(crate) fn buffered_heap_bytes(&self) -> usize {
        let m = self.location_ids.len();
        let s = self.span_local_set_ids.len();
        let set_bytes: usize = self
            .local_sets
            .iter()
            .map(|ids| ids.len() * std::mem::size_of::<i32>() + 16)
            .sum();
        m * (4 + 4 + 16 + 8 + 4) + s * (4 + 8) + set_bytes
    }

    pub(crate) fn content_digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(self.unapproved_pair_rows.to_le_bytes());
        hasher.update(self.unapproved_reference_rows.to_le_bytes());
        hasher.update(self.approved_pair_rows.to_le_bytes());
        hasher.update(self.approved_reference_rows.to_le_bytes());
        hasher.update((self.location_ids.len() as u64).to_le_bytes());
        for i in 0..self.location_ids.len() {
            let (p_off, p_len) = self.prov_spans[i];
            let prov = &self.prov_arena[p_off as usize..p_off as usize + p_len as usize];
            hasher.update(p_len.to_le_bytes());
            hasher.update(prov);
            hasher.update(self.location_ids[i]);
            hasher.update(self.address_keys[i]);
            let (id_off, id_len) = self.ident_spans[i];
            let ident = &self.ident_arena[id_off as usize..id_off as usize + id_len as usize];
            hasher.update(id_len.to_le_bytes());
            hasher.update(ident);
            hasher.update(self.ref_rows[i].to_le_bytes());
            let s_start = self.span_offsets[i] as usize;
            let s_end = self.span_offsets[i + 1] as usize;
            hasher.update(((s_end - s_start) as u32).to_le_bytes());
            for s in s_start..s_end {
                hasher.update(self.span_local_set_ids[s].to_le_bytes());
                hasher.update(self.span_rows[s].to_le_bytes());
            }
        }
        hasher.update((self.local_sets.len() as u64).to_le_bytes());
        for set in &self.local_sets {
            hasher.update((set.len() as u32).to_le_bytes());
            for &nid in set.iter() {
                hasher.update(nid.to_le_bytes());
            }
        }
        hasher.finalize().into()
    }
}

/// Single-pass frozen hyperedge scanner owned by a worker thread prior to batch ingestion.
#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedBatchGraphScanner {
    approved_stream: CopyStreamState,
    approved_by_key: HashMap<Box<[u8]>, Vec<i32>>,
    approved_row_count: usize,
    has_duplicate_approved: bool,

    networks_stream: CopyStreamState,
    locations_stream: CopyStreamState,
    net_sets_stream: CopyStreamState,
    loc_sets_stream: CopyStreamState,

    networks: Vec<Vec<u8>>,
    loc_ident_arena: Vec<u8>,
    locations: Vec<ScanLocationEntry>,
    raw_net_sets: Vec<(Vec<i32>, Vec<i64>)>,
    eval_net_sets: Vec<EvaluatedNetSet>,
    approved_ids_pool: Vec<i32>,
    eval_loc_sets: Vec<EvaluatedLocSet>,
    dictionaries_ready: bool,

    roles_stream: CopyStreamState,
    chunk_in_progress: bool,
    chunk_failed: bool,
    has_office_collision: bool,

    prov_arena: Vec<u8>,
    cands: Vec<CandOfficeEntry>,
    cand_net_sets: Vec<OfficeNetSets>,
    cand_index: CandOfficeIndex,

    unapproved_pair_rows: i64,
    unapproved_reference_rows: i64,
    approved_pair_rows: i64,
    approved_reference_rows: i64,

    prepared: Option<PreparedGraphScan>,
    consumed: bool,
}

impl Default for TypedBatchGraphScanner {
    fn default() -> Self {
        Self::new_inner()
    }
}

impl TypedBatchGraphScanner {
    pub fn new_inner() -> Self {
        Self {
            approved_stream: CopyStreamState::default(),
            approved_by_key: HashMap::new(),
            approved_row_count: 0,
            has_duplicate_approved: false,
            networks_stream: CopyStreamState::default(),
            locations_stream: CopyStreamState::default(),
            net_sets_stream: CopyStreamState::default(),
            loc_sets_stream: CopyStreamState::default(),
            networks: Vec::new(),
            loc_ident_arena: Vec::new(),
            locations: Vec::new(),
            raw_net_sets: Vec::new(),
            eval_net_sets: Vec::new(),
            approved_ids_pool: Vec::new(),
            eval_loc_sets: Vec::new(),
            dictionaries_ready: false,
            roles_stream: CopyStreamState::default(),
            chunk_in_progress: false,
            chunk_failed: false,
            has_office_collision: false,
            prov_arena: Vec::new(),
            cands: Vec::new(),
            cand_net_sets: Vec::new(),
            cand_index: CandOfficeIndex::new(),
            unapproved_pair_rows: 0,
            unapproved_reference_rows: 0,
            approved_pair_rows: 0,
            approved_reference_rows: 0,
            prepared: None,
            consumed: false,
        }
    }

    pub fn approved_count_inner(&self) -> usize {
        self.approved_row_count
    }

    pub fn has_duplicate_approved_inner(&self) -> bool {
        self.has_duplicate_approved
    }

    pub fn feed_approved_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.dictionaries_ready || self.prepared.is_some() || self.consumed {
            return Err("batch graph scanner approved keys already finalized");
        }
        let map = &mut self.approved_by_key;
        let row_count = &mut self.approved_row_count;
        let has_dup = &mut self.has_duplicate_approved;
        feed_copy_rows(
            &mut self.approved_stream,
            chunk,
            2,
            "expected 2 columns in approved bindings COPY stream",
            |buf, pos| {
                let Some(source_key) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(network_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                if let Some(ids) = map.get_mut(source_key) {
                    ids.push(network_id);
                    *has_dup = true;
                } else {
                    map.insert(source_key.to_vec().into_boxed_slice(), vec![network_id]);
                }
                *row_count += 1;
                Ok(true)
            },
        )
    }

    pub fn finish_approved_inner(&self) -> Result<(), &'static str> {
        self.approved_stream.require_complete()
    }

    pub fn feed_dictionary_inner(&mut self, kind: &str, chunk: &[u8]) -> Result<(), &'static str> {
        if self.dictionaries_ready || self.prepared.is_some() || self.consumed {
            return Err("batch graph scanner dictionaries already finalized");
        }
        match kind {
            "networks" => {
                let networks = &mut self.networks;
                feed_copy_rows(
                    &mut self.networks_stream,
                    chunk,
                    2,
                    "expected 2 columns in source_networks",
                    |buf, pos| {
                        let Some(seq) = require_i32_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(key) = require_non_null_field(buf, pos)? else {
                            return Ok(false);
                        };
                        if seq < 0 || seq as usize != networks.len() {
                            return Err("out-of-order network_seq in source_networks");
                        }
                        networks.push(key.to_vec());
                        Ok(true)
                    },
                )
            }
            "locations_4col" => {
                let locations = &mut self.locations;
                let ident_arena = &mut self.loc_ident_arena;
                feed_copy_rows(
                    &mut self.locations_stream,
                    chunk,
                    4,
                    "expected 4 columns in source_locations",
                    |buf, pos| {
                        let Some(seq) = require_i32_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(location_id) = require_uuid_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(address_key) = require_uuid_field(buf, pos)? else {
                            return Ok(false);
                        };
                        let Some(ident) = require_non_null_field(buf, pos)? else {
                            return Ok(false);
                        };
                        if seq < 0 || seq as usize != locations.len() {
                            return Err("out-of-order location_seq in source_locations");
                        }
                        let ident_off = u32::try_from(ident_arena.len())
                            .map_err(|_| "location identity arena capacity exceeded")?;
                        let ident_len = u32::try_from(ident.len())
                            .map_err(|_| "location identity length overflow")?;
                        ident_arena.extend_from_slice(ident);
                        locations.push(ScanLocationEntry {
                            location_id,
                            address_key,
                            ident_off,
                            ident_len,
                        });
                        Ok(true)
                    },
                )
            }
            "network_sets" => {
                let raw_sets = &mut self.raw_net_sets;
                feed_copy_rows(
                    &mut self.net_sets_stream,
                    chunk,
                    3,
                    "expected 3 columns in source_network_sets",
                    |buf, pos| {
                        let Some(pair) = parse_set_row(buf, pos, raw_sets.len())? else {
                            return Ok(false);
                        };
                        raw_sets.push(pair);
                        Ok(true)
                    },
                )
            }
            "location_sets" => {
                let eval_sets = &mut self.eval_loc_sets;
                let loc_count = self.locations.len();
                feed_copy_rows(
                    &mut self.loc_sets_stream,
                    chunk,
                    3,
                    "expected 3 columns in source_location_sets",
                    |buf, pos| {
                        let Some((seqs, mults)) = parse_set_row(buf, pos, eval_sets.len())? else {
                            return Ok(false);
                        };
                        let mut items = Vec::with_capacity(seqs.len());
                        let mut total_ref_sum = 0i64;
                        for (&seq, &mult) in seqs.iter().zip(mults.iter()) {
                            if seq < 0 || (seq as usize) >= loc_count || mult <= 0 {
                                return Err("location_seq or multiplicity out of bounds");
                            }
                            total_ref_sum = total_ref_sum
                                .checked_add(mult)
                                .ok_or("location_set multiplicity overflow")?;
                            items.push((seq as usize, mult));
                        }
                        eval_sets.push(EvaluatedLocSet {
                            total_count: items.len() as i64,
                            total_ref_sum,
                            items,
                        });
                        Ok(true)
                    },
                )
            }
            _ => Err("unknown batch scanner dictionary kind"),
        }
    }

    pub fn finish_dictionaries_inner(&mut self) -> Result<(), &'static str> {
        if self.chunk_failed {
            return Err("batch graph scanner previously failed");
        }
        if self.dictionaries_ready {
            return Ok(());
        }
        if self.approved_stream.is_started()
            && let Err(err) = self.approved_stream.require_complete()
        {
            self.chunk_failed = true;
            return Err(err);
        }
        if self.networks_stream.is_started()
            && let Err(err) = self.networks_stream.require_complete()
        {
            self.chunk_failed = true;
            return Err(err);
        }
        if self.locations_stream.is_started()
            && let Err(err) = self.locations_stream.require_complete()
        {
            self.chunk_failed = true;
            return Err(err);
        }
        if self.net_sets_stream.is_started()
            && let Err(err) = self.net_sets_stream.require_complete()
        {
            self.chunk_failed = true;
            return Err(err);
        }
        if self.loc_sets_stream.is_started()
            && let Err(err) = self.loc_sets_stream.require_complete()
        {
            self.chunk_failed = true;
            return Err(err);
        }
        let net_count = self.networks.len();
        self.eval_net_sets.clear();
        self.eval_net_sets.reserve(self.raw_net_sets.len());
        self.approved_ids_pool.clear();

        let raw_sets = std::mem::take(&mut self.raw_net_sets);
        for (seqs, mults) in raw_sets {
            let mut unapproved_count = 0i64;
            let mut unapproved_ref_sum = 0i64;
            let mut approved_expanded_count = 0i64;
            let mut approved_expanded_ref_sum = 0i64;
            let mut approved_entries = Vec::new();
            for (&seq, &mult) in seqs.iter().zip(mults.iter()) {
                if seq < 0 || (seq as usize) >= net_count || mult <= 0 {
                    return Err("network_seq or multiplicity out of bounds");
                }
                let net_seq = seq as usize;
                let net_key = self.networks[net_seq].as_slice();
                if let Some(ids) = self.approved_by_key.get(net_key) {
                    let k = ids.len() as i64;
                    approved_expanded_count = approved_expanded_count
                        .checked_add(k)
                        .ok_or("approved_expanded_count overflow")?;
                    approved_expanded_ref_sum = approved_expanded_ref_sum
                        .checked_add(
                            k.checked_mul(mult)
                                .ok_or("approved_expanded_ref_sum overflow")?,
                        )
                        .ok_or("approved_expanded_ref_sum overflow")?;
                    let ids_start = self.approved_ids_pool.len();
                    self.approved_ids_pool.extend_from_slice(ids);
                    approved_entries.push(ApprovedNetEntry {
                        net_seq,
                        net_mult: mult,
                        ids_start,
                        ids_len: ids.len(),
                    });
                } else {
                    unapproved_count += 1;
                    unapproved_ref_sum = unapproved_ref_sum
                        .checked_add(mult)
                        .ok_or("unapproved_ref_sum overflow")?;
                }
            }
            self.eval_net_sets.push(EvaluatedNetSet {
                unapproved_count,
                unapproved_ref_sum,
                approved_expanded_count,
                approved_expanded_ref_sum,
                approved_entries,
            });
        }
        self.approved_by_key = HashMap::new();
        self.networks = Vec::new();
        self.dictionaries_ready = true;
        Ok(())
    }

    pub fn feed_roles_compact_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.feed_roles_with_layout(chunk, true)
    }

    pub fn feed_roles_full_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.feed_roles_with_layout(chunk, false)
    }

    fn feed_roles_with_layout(
        &mut self,
        chunk: &[u8],
        compact_columns: bool,
    ) -> Result<(), &'static str> {
        if !self.dictionaries_ready {
            return Err("batch graph scanner dictionaries must be finished before feeding roles");
        }
        if self.prepared.is_some() || self.consumed {
            return Err("batch graph scanner already finalized");
        }
        if self.chunk_failed {
            return Err("batch graph scanner chunk previously failed");
        }
        self.chunk_in_progress = true;
        let eval_net_sets = &self.eval_net_sets;
        let eval_loc_sets = &self.eval_loc_sets;
        let locations = &self.locations;
        let ident_arena = &self.loc_ident_arena;
        let prov_arena = &mut self.prov_arena;
        let cands = &mut self.cands;
        let cand_net_sets = &mut self.cand_net_sets;
        let cand_index = &mut self.cand_index;
        let has_collision = &mut self.has_office_collision;
        let unapp_pairs = &mut self.unapproved_pair_rows;
        let unapp_refs = &mut self.unapproved_reference_rows;
        let app_pairs = &mut self.approved_pair_rows;
        let app_refs = &mut self.approved_reference_rows;
        let ns_len = eval_net_sets.len();
        let ls_len = eval_loc_sets.len();
        let expected_cols = if compact_columns { 3 } else { 5 };
        let col_err = if compact_columns {
            "expected 3 columns in compact batch scanner roles COPY stream"
        } else {
            "expected 5 columns in batch scanner roles COPY stream"
        };

        let result = feed_copy_rows(
            &mut self.roles_stream,
            chunk,
            expected_cols,
            col_err,
            |buf, pos| {
                let Some(provider_id) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                if !compact_columns {
                    let Some(_is_aff) = require_bool_field(buf, pos)? else {
                        return Ok(false);
                    };
                    let Some(_rid) = require_non_null_field(buf, pos)? else {
                        return Ok(false);
                    };
                }
                let Some(net_set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(loc_set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                if net_set_id < 0
                    || (net_set_id as usize) >= ns_len
                    || loc_set_id < 0
                    || (loc_set_id as usize) >= ls_len
                {
                    return Err("role set_id out of bounds");
                }
                let net_set = &eval_net_sets[net_set_id as usize];
                let loc_set = &eval_loc_sets[loc_set_id as usize];
                let unapp_pair_add = net_set
                    .unapproved_count
                    .checked_mul(loc_set.total_count)
                    .ok_or("batch scanner unapproved_pair_rows overflow")?;
                *unapp_pairs = unapp_pairs
                    .checked_add(unapp_pair_add)
                    .ok_or("batch scanner unapproved_pair_rows overflow")?;
                let unapp_ref_add = net_set
                    .unapproved_ref_sum
                    .checked_mul(loc_set.total_ref_sum)
                    .ok_or("batch scanner unapproved_reference_rows overflow")?;
                *unapp_refs = unapp_refs
                    .checked_add(unapp_ref_add)
                    .ok_or("batch scanner unapproved_reference_rows overflow")?;
                if net_set.approved_expanded_count == 0 {
                    return Ok(true);
                }
                let app_pair_add = net_set
                    .approved_expanded_count
                    .checked_mul(loc_set.total_count)
                    .ok_or("batch scanner approved_pair_rows overflow")?;
                *app_pairs = app_pairs
                    .checked_add(app_pair_add)
                    .ok_or("batch scanner approved_pair_rows overflow")?;
                let app_ref_add = net_set
                    .approved_expanded_ref_sum
                    .checked_mul(loc_set.total_ref_sum)
                    .ok_or("batch scanner approved_reference_rows overflow")?;
                *app_refs = app_refs
                    .checked_add(app_ref_add)
                    .ok_or("batch scanner approved_reference_rows overflow")?;

                let mut role_prov_span: Option<(u32, u32)> = None;
                for &(loc_seq, loc_mult) in &loc_set.items {
                    let loc = &locations[loc_seq];
                    let hash = hash_provider_uuid(provider_id, &loc.location_id);
                    if let Some(cand_idx) =
                        cand_index.find(cands, prov_arena, provider_id, &loc.location_id, hash)
                    {
                        let entry = &mut cands[cand_idx];
                        if entry.first_loc_seq != loc_seq as u32 && !*has_collision {
                            let first = &locations[entry.first_loc_seq as usize];
                            if first.address_key != loc.address_key
                                || first.ident(ident_arena) != loc.ident(ident_arena)
                            {
                                *has_collision = true;
                            }
                        }
                        entry.pair_rows = entry
                            .pair_rows
                            .checked_add(net_set.approved_expanded_count)
                            .ok_or("batch scanner office pair_rows overflow")?;
                        let ref_add = net_set
                            .approved_expanded_ref_sum
                            .checked_mul(loc_mult)
                            .ok_or("batch scanner office ref_rows overflow")?;
                        entry.ref_rows = entry
                            .ref_rows
                            .checked_add(ref_add)
                            .ok_or("batch scanner office ref_rows overflow")?;
                        cand_net_sets[cand_idx].insert(net_set_id as u32)?;
                    } else {
                        if cands.len() >= EMPTY_SLOT as usize {
                            return Err("batch scanner candidate office capacity exceeded");
                        }
                        let (prov_off, prov_len) = match role_prov_span {
                            Some(span) => span,
                            None => {
                                let off = u32::try_from(prov_arena.len()).map_err(|_| {
                                    "batch scanner provider arena capacity exceeded"
                                })?;
                                let len = u32::try_from(provider_id.len())
                                    .map_err(|_| "batch scanner provider_id length overflow")?;
                                prov_arena.extend_from_slice(provider_id);
                                role_prov_span = Some((off, len));
                                (off, len)
                            }
                        };
                        cand_index.ensure_capacity(cands, prov_arena);
                        let cand_idx = cands.len();
                        let ref_rows = net_set
                            .approved_expanded_ref_sum
                            .checked_mul(loc_mult)
                            .ok_or("batch scanner office ref_rows overflow")?;
                        cands.push(CandOfficeEntry {
                            prov_off,
                            prov_len,
                            location_id: loc.location_id,
                            first_loc_seq: loc_seq as u32,
                            pair_rows: net_set.approved_expanded_count,
                            ref_rows,
                        });
                        cand_net_sets.push(OfficeNetSets::One(net_set_id as u32, 1));
                        cand_index.insert(cand_idx, hash);
                    }
                }
                Ok(true)
            },
        );
        if result.is_err() {
            self.chunk_failed = true;
        }
        result
    }

    pub fn finish_roles_chunk_inner(&mut self) -> Result<(), &'static str> {
        if self.prepared.is_some() || self.consumed {
            return Err("batch graph scanner already finalized");
        }
        if self.chunk_failed {
            return Err("batch graph scanner chunk previously failed");
        }
        if let Err(err) = self.roles_stream.require_complete() {
            self.chunk_failed = true;
            return Err(err);
        }
        self.roles_stream.reset();
        self.chunk_in_progress = false;
        Ok(())
    }

    pub fn prepare_pass1_local_inner(&mut self) -> Result<usize, &'static str> {
        if !self.dictionaries_ready {
            return Err("batch graph scanner dictionaries must be finished before preparing");
        }
        if self.prepared.is_some() || self.consumed {
            return Err("batch graph scanner already finalized");
        }
        if self.chunk_failed || self.chunk_in_progress {
            return Err("batch graph scanner has an unfinished or failed COPY chunk");
        }
        if self.has_office_collision {
            self.chunk_failed = true;
            return Err("office_collision");
        }
        // Poison before draining state so any mid-finalization error prevents re-entry with empty cands.
        self.chunk_failed = true;

        self.cand_index = CandOfficeIndex {
            heads: Vec::new(),
            next: Vec::new(),
        };
        let cands = std::mem::take(&mut self.cands);
        let cand_net_sets = std::mem::take(&mut self.cand_net_sets);
        let locations = std::mem::take(&mut self.locations);
        let eval_net_sets = std::mem::take(&mut self.eval_net_sets);
        let approved_ids_pool = std::mem::take(&mut self.approved_ids_pool);
        self.eval_loc_sets = Vec::new();
        let prov_arena = std::mem::take(&mut self.prov_arena);
        let ident_arena = std::mem::take(&mut self.loc_ident_arena);

        let office_count = cands.len();
        let mut sorted_order: Vec<u32> = (0..office_count as u32).collect();
        if office_count > 1 {
            sorted_order.par_sort_unstable_by(|&left, &right| {
                let l_entry = &cands[left as usize];
                let r_entry = &cands[right as usize];
                let l_prov = &prov_arena[l_entry.prov_off as usize
                    ..l_entry.prov_off as usize + l_entry.prov_len as usize];
                let r_prov = &prov_arena[r_entry.prov_off as usize
                    ..r_entry.prov_off as usize + r_entry.prov_len as usize];
                l_prov
                    .cmp(r_prov)
                    .then_with(|| l_entry.location_id.cmp(&r_entry.location_id))
            });
        }

        #[derive(Clone)]
        enum PreEvalNetSet {
            Uniform(Box<[i32]>),
            Weighted,
        }
        let pre_eval_net_sets: Vec<PreEvalNetSet> = eval_net_sets
            .par_iter()
            .map(|net_set| {
                let mut ids: Vec<i32> = Vec::new();
                for app in &net_set.approved_entries {
                    ids.extend_from_slice(
                        &approved_ids_pool[app.ids_start..app.ids_start + app.ids_len],
                    );
                }
                if ids.len() > 1 {
                    ids.sort_unstable();
                }
                if ids.windows(2).all(|p| p[0] != p[1]) {
                    PreEvalNetSet::Uniform(ids.into_boxed_slice())
                } else {
                    PreEvalNetSet::Weighted
                }
            })
            .collect();

        struct Pass1ChunkOut {
            prov_spans: Vec<(u32, u32)>,
            location_ids: Vec<[u8; 16]>,
            address_keys: Vec<[u8; 16]>,
            ident_spans: Vec<(u32, u32)>,
            ref_rows: Vec<i64>,
            span_counts: Vec<u32>,
            span_local_set_ids: Vec<u32>,
            span_rows: Vec<i64>,
            local_sets: Vec<Box<[i32]>>,
        }

        let chunk_size = 4_096usize;
        let process_chunk = |chunk_start: usize,
                             chunk_slice: &[u32]|
         -> Result<Pass1ChunkOut, &'static str> {
            let n = chunk_slice.len();
            let mut local_interner = LocalNetworkSetInterner::default();
            let mut local_cache: Vec<LocalNetSetCache> =
                vec![LocalNetSetCache::Uncomputed; eval_net_sets.len()];
            let mut counts_map: FastHashMap<i32, i64> = FastHashMap::default();
            let mut counts_scratch: Vec<(i32, i64)> = Vec::new();
            let mut group_ids: Vec<i32> = Vec::new();
            let mut office_spans_tmp: Vec<(u32, u32, i64)> = Vec::new();

            let mut prov_spans = Vec::with_capacity(n);
            let mut location_ids = Vec::with_capacity(n);
            let mut address_keys = Vec::with_capacity(n);
            let mut ident_spans = Vec::with_capacity(n);
            let mut ref_rows = Vec::with_capacity(n);
            let mut span_counts = Vec::with_capacity(n);
            let mut span_local_set_ids = Vec::with_capacity(n);
            let mut span_rows = Vec::with_capacity(n);

            let accumulate_weighted_set_ids = |ns_idx: usize,
                                               role_count: i64,
                                               dst: &mut FastHashMap<i32, i64>|
             -> Result<(), &'static str> {
                for entry in &eval_net_sets[ns_idx].approved_entries {
                    for &id in &approved_ids_pool[entry.ids_start..entry.ids_start + entry.ids_len]
                    {
                        let acc = dst.entry(id).or_insert(0);
                        *acc = acc
                            .checked_add(role_count)
                            .ok_or("factored office network multiplicity overflow")?;
                    }
                }
                Ok(())
            };

            for (offset_in_chunk, &orig_u32) in chunk_slice.iter().enumerate() {
                let sorted_idx = chunk_start + offset_in_chunk;
                let orig_idx = orig_u32 as usize;
                let entry = &cands[orig_idx];
                let loc = &locations[entry.first_loc_seq as usize];
                prov_spans.push((entry.prov_off, entry.prov_len));
                location_ids.push(entry.location_id);
                address_keys.push(loc.address_key);
                ident_spans.push((loc.ident_off, loc.ident_len));
                ref_rows.push(entry.ref_rows);

                let rows = entry.pair_rows;
                office_spans_tmp.clear();
                match &cand_net_sets[orig_idx] {
                    OfficeNetSets::Empty => {
                        return Err("factored office has positive rows but no network sets");
                    }
                    OfficeNetSets::One(ns_id, role_count) => {
                        let ns_idx = *ns_id as usize;
                        let cached = match local_cache[ns_idx] {
                            LocalNetSetCache::Uncomputed => {
                                let cache_val = match &pre_eval_net_sets[ns_idx] {
                                    PreEvalNetSet::Uniform(ids) => {
                                        let local_set_idx =
                                            local_interner.intern_sorted_unique(ids)?;
                                        LocalNetSetCache::Uniform {
                                            local_set_idx,
                                            len: ids.len() as i64,
                                        }
                                    }
                                    PreEvalNetSet::Weighted => LocalNetSetCache::Weighted,
                                };
                                local_cache[ns_idx] = cache_val;
                                cache_val
                            }
                            existing => existing,
                        };
                        if let LocalNetSetCache::Uniform { local_set_idx, len } = cached {
                            let expected = (*role_count as i64)
                                .checked_mul(len)
                                .ok_or("factored office membership_rows overflow")?;
                            if expected != rows {
                                return Err("factored office membership_rows accounting mismatch");
                            }
                            office_spans_tmp.push((sorted_idx as u32, local_set_idx, rows));
                        } else {
                            counts_map.clear();
                            accumulate_weighted_set_ids(
                                ns_idx,
                                *role_count as i64,
                                &mut counts_map,
                            )?;
                            counts_scratch.clear();
                            counts_scratch.extend(counts_map.drain());
                            let mut intern_local =
                                |ids: &[i32]| local_interner.intern_sorted_unique(ids);
                            emit_weighted_office_sets(
                                sorted_idx as u32,
                                rows,
                                &mut counts_scratch,
                                &mut group_ids,
                                &mut intern_local,
                                &mut office_spans_tmp,
                            )?;
                        }
                    }
                    OfficeNetSets::Small(entries) => {
                        counts_map.clear();
                        for &(ns_id, role_count) in entries {
                            accumulate_weighted_set_ids(
                                ns_id as usize,
                                role_count as i64,
                                &mut counts_map,
                            )?;
                        }
                        counts_scratch.clear();
                        counts_scratch.extend(counts_map.drain());
                        let mut intern_local =
                            |ids: &[i32]| local_interner.intern_sorted_unique(ids);
                        emit_weighted_office_sets(
                            sorted_idx as u32,
                            rows,
                            &mut counts_scratch,
                            &mut group_ids,
                            &mut intern_local,
                            &mut office_spans_tmp,
                        )?;
                    }
                    OfficeNetSets::Large(map) => {
                        counts_map.clear();
                        for (&ns_id, &role_count) in map {
                            accumulate_weighted_set_ids(
                                ns_id as usize,
                                role_count as i64,
                                &mut counts_map,
                            )?;
                        }
                        counts_scratch.clear();
                        counts_scratch.extend(counts_map.drain());
                        let mut intern_local =
                            |ids: &[i32]| local_interner.intern_sorted_unique(ids);
                        emit_weighted_office_sets(
                            sorted_idx as u32,
                            rows,
                            &mut counts_scratch,
                            &mut group_ids,
                            &mut intern_local,
                            &mut office_spans_tmp,
                        )?;
                    }
                }
                for &(_, local_set_idx, span_row_count) in &office_spans_tmp {
                    span_local_set_ids.push(local_set_idx);
                    span_rows.push(span_row_count);
                }
                span_counts.push(office_spans_tmp.len() as u32);
            }

            Ok(Pass1ChunkOut {
                prov_spans,
                location_ids,
                address_keys,
                ident_spans,
                ref_rows,
                span_counts,
                span_local_set_ids,
                span_rows,
                local_sets: local_interner.sets,
            })
        };

        let chunk_outputs: Vec<Pass1ChunkOut> = if office_count >= chunk_size * 2 {
            sorted_order
                .par_chunks(chunk_size)
                .enumerate()
                .map(|(chunk_idx, slice)| process_chunk(chunk_idx * chunk_size, slice))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![process_chunk(0, &sorted_order)?]
        };

        let (
            prov_spans,
            location_ids,
            address_keys,
            ident_spans,
            ref_rows,
            span_offsets,
            span_local_set_ids,
            span_rows,
            local_sets,
        ) = if chunk_outputs.len() == 1 {
            let single = chunk_outputs.into_iter().next().unwrap();
            let mut span_offsets = Vec::with_capacity(office_count + 1);
            span_offsets.push(0u32);
            let mut acc = 0u32;
            for count in single.span_counts {
                acc = acc
                    .checked_add(count)
                    .ok_or("batch scanner span offset overflow")?;
                span_offsets.push(acc);
            }
            (
                single.prov_spans,
                single.location_ids,
                single.address_keys,
                single.ident_spans,
                single.ref_rows,
                span_offsets,
                single.span_local_set_ids,
                single.span_rows,
                single.local_sets,
            )
        } else {
            let total_spans: usize = chunk_outputs
                .iter()
                .map(|c| c.span_local_set_ids.len())
                .sum();
            let mut global_interner = LocalNetworkSetInterner::default();
            let mut prov_spans = Vec::with_capacity(office_count);
            let mut location_ids = Vec::with_capacity(office_count);
            let mut address_keys = Vec::with_capacity(office_count);
            let mut ident_spans = Vec::with_capacity(office_count);
            let mut ref_rows = Vec::with_capacity(office_count);
            let mut span_offsets = Vec::with_capacity(office_count + 1);
            let mut span_local_set_ids = Vec::with_capacity(total_spans);
            let mut span_rows = Vec::with_capacity(total_spans);
            span_offsets.push(0u32);
            let mut acc = 0u32;
            let mut remap: Vec<u32> = Vec::new();
            for chunk in chunk_outputs {
                remap.clear();
                remap.reserve(chunk.local_sets.len());
                for set in &chunk.local_sets {
                    let gid = global_interner.intern_sorted_unique(set)?;
                    remap.push(gid);
                }
                prov_spans.extend(chunk.prov_spans);
                location_ids.extend(chunk.location_ids);
                address_keys.extend(chunk.address_keys);
                ident_spans.extend(chunk.ident_spans);
                ref_rows.extend(chunk.ref_rows);
                for count in chunk.span_counts {
                    acc = acc
                        .checked_add(count)
                        .ok_or("batch scanner span offset overflow")?;
                    span_offsets.push(acc);
                }
                for local_id in chunk.span_local_set_ids {
                    span_local_set_ids.push(remap[local_id as usize]);
                }
                span_rows.extend(chunk.span_rows);
            }
            (
                prov_spans,
                location_ids,
                address_keys,
                ident_spans,
                ref_rows,
                span_offsets,
                span_local_set_ids,
                span_rows,
                global_interner.sets,
            )
        };

        self.prepared = Some(PreparedGraphScan {
            unapproved_pair_rows: self.unapproved_pair_rows,
            unapproved_reference_rows: self.unapproved_reference_rows,
            approved_pair_rows: self.approved_pair_rows,
            approved_reference_rows: self.approved_reference_rows,
            prov_arena,
            ident_arena,
            prov_spans,
            location_ids,
            address_keys,
            ident_spans,
            ref_rows,
            span_offsets,
            span_local_set_ids,
            span_rows,
            local_sets,
        });
        self.chunk_failed = false;
        Ok(office_count)
    }

    pub(crate) fn take_prepared(&mut self) -> Result<PreparedGraphScan, &'static str> {
        if self.consumed {
            return Err("batch graph scanner already consumed");
        }
        let scan = self
            .prepared
            .take()
            .ok_or("batch graph scanner has not been prepared")?;
        self.consumed = true;
        Ok(scan)
    }
}
