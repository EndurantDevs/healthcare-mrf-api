// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Unified single-pass batch office resolver replacing per-graph `pg_temp` staging.
//!
//! Collects unique `(provider_id, address_key)` lookup keys across an entire frozen hyperedge
//! batch, buffers per-graph factored accumulations within a hard memory budget (with automatic
//! Pass-2 spill for excess graphs), resolves matches directly against `TypedOfficeMatchVerifier`
//! in memory, coalesces multi-recipe `source_id` memberships, and streams binary COPY output.

use super::batch_graph_scanner::TypedBatchGraphScanner;
use super::batch_office_resolver_emit::{
    compact_group_rows_in_place, encode_global_bindings_copy_chunk, encode_memberships_copy_chunk,
    encode_requested_copy_chunk, merge_sorted_group_rows, BatchIdentityArena, EmittedMembershipRow,
    GlobalBindingEntry,
};
use super::factored_mapper::FactoredNetworkSetInterner;
use super::office_verifier::{RequestedSlotState, TypedOfficeMatchVerifier};
use super::office_verifier_shard::{
    append_verified_span, RequestedLookup, RequestedOfficeIndex, RequestedOfficeKey, VerifiedSpan,
};
use super::{
    hash_provider_uuid, read_be_i16, require_non_null_field, require_uuid_field, CopyStreamState,
    FastHashMap, EMPTY_SLOT,
};
use rayon::prelude::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

static NEXT_RESOLVER_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(any(feature = "python", test))]
pub const DEFAULT_MAX_BUFFERED_BYTES: usize = 2 * 1024 * 1024 * 1024;

struct BatchProviderArena {
    arena: Vec<u8>,
    spans: Vec<(u32, u32, i64)>,
    heads: Vec<u32>,
    next: Vec<u32>,
}

impl BatchProviderArena {
    fn new() -> Self {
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
        for (idx, &(off, len, _)) in self.spans.iter().enumerate() {
            let slice = &self.arena[off as usize..off as usize + len as usize];
            let bucket = (xxh3_64(slice) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    fn intern(&mut self, bytes: &[u8]) -> Result<(u32, u32, i64), &'static str> {
        let hash = xxh3_64(bytes);
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let idx = cursor as usize;
            let (off, len, npi) = self.spans[idx];
            if len as usize == bytes.len()
                && &self.arena[off as usize..off as usize + len as usize] == bytes
            {
                return Ok((off, len, npi));
            }
            cursor = self.next[idx];
        }
        let prov_str = std::str::from_utf8(bytes)
            .map_err(|_| "invalid UTF-8 provider_id in requested keys")?;
        let npi = prov_str
            .trim()
            .parse::<i64>()
            .map_err(|_| "invalid integer provider_id in requested keys")?;
        let off =
            u32::try_from(self.arena.len()).map_err(|_| "requested arena capacity exceeded")?;
        let len = u32::try_from(bytes.len()).map_err(|_| "provider_id length overflow")?;
        if self.spans.len() >= EMPTY_SLOT as usize {
            return Err("batch provider capacity exceeded");
        }
        self.arena.extend_from_slice(bytes);
        self.ensure_capacity();
        let idx = self.spans.len();
        self.spans.push((off, len, npi));
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = idx as u32;
        Ok((off, len, npi))
    }

    fn take_arena_and_drop_index(&mut self) -> Vec<u8> {
        self.spans = Vec::new();
        self.heads = Vec::new();
        self.next = Vec::new();
        std::mem::take(&mut self.arena)
    }
}

struct GlobalBindingTable {
    entries: Vec<GlobalBindingEntry>,
    heads: Vec<u32>,
    next: Vec<u32>,
}

pub type PagedRequestArrays = (Vec<i64>, Vec<String>, Vec<[u8; 16]>, usize);

#[derive(Clone, Copy)]
struct GlobalBindingInsert {
    prov_off: u32,
    prov_len: u32,
    location_id: [u8; 16],
    loc_key_off: u64,
    loc_key_len: u32,
}

impl GlobalBindingTable {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            heads: vec![EMPTY_SLOT; 1024],
            next: Vec::new(),
        }
    }

    fn ensure_capacity(&mut self, prov_arena: &[u8]) {
        if (self.entries.len() + 1) * 10 <= self.heads.len() * 7 {
            return;
        }
        let new_cap = (self.heads.len() * 2).max(1024);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_SLOT; new_cap];
        self.next.resize(self.entries.len(), EMPTY_SLOT);
        for (idx, entry) in self.entries.iter().enumerate() {
            let prov = &prov_arena
                [entry.prov_off as usize..entry.prov_off as usize + entry.prov_len as usize];
            let bucket = (hash_provider_uuid(prov, &entry.location_id) as usize) & mask;
            self.next[idx] = heads[bucket];
            heads[bucket] = idx as u32;
        }
        self.heads = heads;
    }

    fn insert(
        &mut self,
        prov_arena: &[u8],
        verified_arena: &[u8],
        item: GlobalBindingInsert,
    ) -> Result<(), &'static str> {
        let GlobalBindingInsert {
            prov_off,
            prov_len,
            location_id,
            loc_key_off,
            loc_key_len,
        } = item;
        let prov = &prov_arena[prov_off as usize..prov_off as usize + prov_len as usize];
        let hash = hash_provider_uuid(prov, &location_id);
        let mask = self.heads.len() - 1;
        let mut cursor = self.heads[(hash as usize) & mask];
        while cursor != EMPTY_SLOT {
            let entry = &self.entries[cursor as usize];
            if entry.prov_off == prov_off
                && entry.prov_len == prov_len
                && entry.location_id == location_id
            {
                let old_start = entry.loc_key_off as usize;
                let old_lk = &verified_arena[old_start..old_start + entry.loc_key_len as usize];
                let new_start = loc_key_off as usize;
                let new_lk = &verified_arena[new_start..new_start + loc_key_len as usize];
                if old_lk != new_lk {
                    return Err("office_collision");
                }
                return Ok(());
            }
            cursor = self.next[cursor as usize];
        }
        if self.entries.len() >= EMPTY_SLOT as usize {
            return Err("global binding capacity exceeded");
        }
        self.ensure_capacity(prov_arena);
        let idx = self.entries.len();
        self.entries.push(GlobalBindingEntry {
            prov_off,
            prov_len,
            location_id,
            loc_key_off,
            loc_key_len,
        });
        let mask = self.heads.len() - 1;
        let bucket = (hash as usize) & mask;
        self.next.push(self.heads[bucket]);
        self.heads[bucket] = idx as u32;
        Ok(())
    }

    fn drop_index(&mut self) {
        self.heads = Vec::new();
        self.next = Vec::new();
    }
}

struct BufferedGraphState {
    unapproved_pair_rows: i64,
    unapproved_reference_rows: i64,
    req_slots: Vec<u32>,
    ident_ids: Vec<u32>,
    location_ids: Vec<[u8; 16]>,
    ref_rows: Vec<i64>,
    span_offsets: Vec<u32>,
    span_local_set_ids: Vec<u32>,
    span_rows: Vec<i64>,
    local_sets: Vec<Box<[i32]>>,
    resident_bytes: usize,
}

enum BatchGraphSlot {
    Unpopulated,
    EmptyApproved,
    Buffered(BufferedGraphState),
    SpilledPass2 {
        candidate_office_count: usize,
        unapproved_pair_rows: i64,
        unapproved_reference_rows: i64,
        approved_pair_rows: i64,
        approved_reference_rows: i64,
        content_digest: [u8; 32],
    },
    Drained,
}

#[derive(Clone, Copy)]
enum VerifiedSlot {
    Unpopulated,
    Unmatched,
    Verified(VerifiedSpan),
}

pub struct GraphResolutionSummary {
    pub mapped_pair_rows: i64,
    pub mapped_reference_rows: i64,
    pub unapproved_pair_rows: i64,
    pub unapproved_reference_rows: i64,
    pub unmatched_office_pair_rows: i64,
    pub unmatched_office_reference_rows: i64,
    pub matched_offices: usize,
    pub missing_offices: usize,
}

/// Batch-wide single-pass office resolver shared across Pass 1, address lookup, and Phase 3 drain.
#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct TypedBatchOfficeResolver {
    resolver_id: u64,
    failed: bool,
    max_buffered_bytes: usize,
    buffered_graph_bytes: usize,
    buffered_count: usize,
    remaining_buffered: usize,
    spilled_count: usize,

    providers: BatchProviderArena,
    identities: BatchIdentityArena,
    requested_keys: Vec<RequestedOfficeKey>,
    requested_index: RequestedOfficeIndex,
    requested_lookup: Option<Arc<RequestedLookup>>,
    address_ordered_slots: Option<Vec<u32>>,
    req_export_cursor: usize,
    req_export_ordered_by_address: Option<bool>,

    graphs: Vec<BatchGraphSlot>,
    pass1_finished: bool,
    lookup_finished: bool,
    all_graphs_finished: bool,

    verified_slots: Vec<VerifiedSlot>,
    verified_arena: Vec<u8>,

    global_bindings: GlobalBindingTable,
    sorted_binding_indices: Vec<u32>,
    bindings_export_cursor: usize,

    pending_memberships: Vec<EmittedMembershipRow>,
    memberships_export_cursor: usize,
    group_buffers: FastHashMap<u32, Vec<EmittedMembershipRow>>,
}

impl TypedBatchOfficeResolver {
    pub fn new_inner(graph_count: usize, max_buffered_bytes: usize) -> Self {
        let mut graphs = Vec::with_capacity(graph_count);
        for _ in 0..graph_count {
            graphs.push(BatchGraphSlot::Unpopulated);
        }
        Self {
            resolver_id: NEXT_RESOLVER_ID.fetch_add(1, Ordering::Relaxed),
            failed: false,
            max_buffered_bytes,
            buffered_graph_bytes: 0,
            buffered_count: 0,
            remaining_buffered: 0,
            spilled_count: 0,
            providers: BatchProviderArena::new(),
            identities: BatchIdentityArena::new(),
            requested_keys: Vec::new(),
            requested_index: RequestedOfficeIndex::new(),
            requested_lookup: None,
            address_ordered_slots: None,
            req_export_cursor: 0,
            req_export_ordered_by_address: None,
            graphs,
            pass1_finished: false,
            lookup_finished: false,
            all_graphs_finished: false,
            verified_slots: Vec::new(),
            verified_arena: Vec::new(),
            global_bindings: GlobalBindingTable::new(),
            sorted_binding_indices: Vec::new(),
            bindings_export_cursor: 0,
            pending_memberships: Vec::new(),
            memberships_export_cursor: 0,
            group_buffers: FastHashMap::default(),
        }
    }

    fn intern_requested_key(
        &mut self,
        provider_bytes: &[u8],
        address_key: [u8; 16],
    ) -> Result<u32, &'static str> {
        let (provider_off, provider_len, provider_npi) = self.providers.intern(provider_bytes)?;
        let hash = hash_provider_uuid(provider_bytes, &address_key);
        if let Some(existing) = self.requested_index.find(
            &self.requested_keys,
            &self.providers.arena,
            provider_bytes,
            &address_key,
            hash,
        ) {
            return Ok(existing as u32);
        }
        if self.requested_keys.len() >= EMPTY_SLOT as usize {
            return Err("requested office key capacity exceeded");
        }
        self.requested_index
            .ensure_capacity(&self.requested_keys, &self.providers.arena);
        let slot_idx = self.requested_keys.len();
        self.requested_keys.push(RequestedOfficeKey {
            provider_npi,
            provider_off,
            provider_len,
            address_key,
        });
        self.requested_index.insert(slot_idx, hash);
        Ok(slot_idx as u32)
    }

    fn check_not_failed(&self) -> Result<(), &'static str> {
        if self.failed {
            return Err("batch office resolver failed on an earlier operation");
        }
        Ok(())
    }

    fn poison_on_err<T>(&mut self, res: Result<T, &'static str>) -> Result<T, &'static str> {
        if res.is_err() {
            self.failed = true;
        }
        res
    }

    pub fn mark_empty_approved_inner(&mut self, graph_idx: usize) -> Result<(), &'static str> {
        self.check_not_failed()?;
        if self.pass1_finished {
            return Err("batch office resolver Pass 1 already finalized");
        }
        let slot = self
            .graphs
            .get_mut(graph_idx)
            .ok_or("graph_idx out of bounds")?;
        if !matches!(slot, BatchGraphSlot::Unpopulated) {
            return Err("graph_idx already populated");
        }
        *slot = BatchGraphSlot::EmptyApproved;
        Ok(())
    }

    pub fn ingest_scanned_graph_inner(
        &mut self,
        graph_idx: usize,
        scanner: &mut TypedBatchGraphScanner,
    ) -> Result<bool, &'static str> {
        self.check_not_failed()?;
        if self.pass1_finished {
            return Err("batch office resolver Pass 1 already finalized");
        }
        if graph_idx >= self.graphs.len() {
            return Err("graph_idx out of bounds");
        }
        if !matches!(self.graphs[graph_idx], BatchGraphSlot::Unpopulated) {
            return Err("graph_idx already populated");
        }
        let res = self.ingest_scanned_graph_body(graph_idx, scanner);
        self.poison_on_err(res)
    }

    fn ingest_scanned_graph_body(
        &mut self,
        graph_idx: usize,
        scanner: &mut TypedBatchGraphScanner,
    ) -> Result<bool, &'static str> {
        let scan = scanner.take_prepared()?;
        let office_count = scan.office_count();
        let needed_graph_bytes = scan.buffered_heap_bytes();
        let base_bytes = self
            .buffered_graph_bytes
            .saturating_add(self.identities.resident_bytes())
            .saturating_add(needed_graph_bytes);
        let max_ident_upper = scan.ident_arena.len().saturating_add(
            scan.ident_spans
                .len()
                .saturating_mul(std::mem::size_of::<(u32, u32)>()),
        );
        let should_buffer = if office_count == 0
            || base_bytes.saturating_add(max_ident_upper) <= self.max_buffered_bytes
        {
            true
        } else {
            let needed_identity_bytes = self
                .identities
                .estimate_additional_bytes(&scan.ident_arena, &scan.ident_spans);
            base_bytes.saturating_add(needed_identity_bytes) <= self.max_buffered_bytes
        };

        if !should_buffer {
            let content_digest = scan.content_digest();
            for i in 0..office_count {
                let (p_off, p_len) = scan.prov_spans[i];
                let prov_bytes = &scan.prov_arena[p_off as usize..p_off as usize + p_len as usize];
                self.intern_requested_key(prov_bytes, scan.address_keys[i])?;
            }
            self.graphs[graph_idx] = BatchGraphSlot::SpilledPass2 {
                candidate_office_count: office_count,
                unapproved_pair_rows: scan.unapproved_pair_rows,
                unapproved_reference_rows: scan.unapproved_reference_rows,
                approved_pair_rows: scan.approved_pair_rows,
                approved_reference_rows: scan.approved_reference_rows,
                content_digest,
            };
            self.spilled_count += 1;
            return Ok(false);
        }

        let mut req_slots = Vec::with_capacity(office_count);
        let mut ident_ids = Vec::with_capacity(office_count);
        for i in 0..office_count {
            let (p_off, p_len) = scan.prov_spans[i];
            let prov_bytes = &scan.prov_arena[p_off as usize..p_off as usize + p_len as usize];
            let req_slot = self.intern_requested_key(prov_bytes, scan.address_keys[i])?;
            let (id_off, id_len) = scan.ident_spans[i];
            let ident_bytes = &scan.ident_arena[id_off as usize..id_off as usize + id_len as usize];
            let ident_id = self.identities.intern(ident_bytes)?;
            req_slots.push(req_slot);
            ident_ids.push(ident_id);
        }
        self.buffered_graph_bytes = self.buffered_graph_bytes.saturating_add(needed_graph_bytes);
        self.buffered_count += 1;
        self.remaining_buffered += 1;
        self.graphs[graph_idx] = BatchGraphSlot::Buffered(BufferedGraphState {
            unapproved_pair_rows: scan.unapproved_pair_rows,
            unapproved_reference_rows: scan.unapproved_reference_rows,
            req_slots,
            ident_ids,
            location_ids: scan.location_ids,
            ref_rows: scan.ref_rows,
            span_offsets: scan.span_offsets,
            span_local_set_ids: scan.span_local_set_ids,
            span_rows: scan.span_rows,
            local_sets: scan.local_sets,
            resident_bytes: needed_graph_bytes,
        });
        Ok(true)
    }

    pub fn finish_pass1_inner(&mut self) -> Result<(usize, usize, usize), &'static str> {
        self.check_not_failed()?;
        if self.pass1_finished {
            return Err("batch office resolver Pass 1 already finalized");
        }
        if self
            .graphs
            .iter()
            .any(|slot| matches!(slot, BatchGraphSlot::Unpopulated))
        {
            return Err("batch office resolver has unpopulated graphs");
        }
        let arena = self.providers.take_arena_and_drop_index();
        self.identities.drop_index();
        let keys = std::mem::take(&mut self.requested_keys);
        let req_count = keys.len();
        let index = std::mem::replace(&mut self.requested_index, RequestedOfficeIndex::new());
        self.requested_lookup = Some(Arc::new(RequestedLookup { arena, keys, index }));
        self.verified_slots = vec![VerifiedSlot::Unpopulated; req_count];
        self.pass1_finished = true;
        Ok((req_count, self.buffered_count, self.spilled_count))
    }

    pub fn requested_count_inner(&self) -> usize {
        self.requested_lookup
            .as_ref()
            .map_or(self.requested_keys.len(), |l| l.keys.len())
    }

    pub fn is_graph_empty_approved_inner(&self, graph_idx: usize) -> Result<bool, &'static str> {
        let slot = self
            .graphs
            .get(graph_idx)
            .ok_or("graph_idx out of bounds")?;
        Ok(matches!(slot, BatchGraphSlot::EmptyApproved))
    }

    pub fn is_graph_spilled_inner(&self, graph_idx: usize) -> Result<bool, &'static str> {
        let slot = self
            .graphs
            .get(graph_idx)
            .ok_or("graph_idx out of bounds")?;
        Ok(matches!(slot, BatchGraphSlot::SpilledPass2 { .. }))
    }

    fn ensure_address_ordered_slots(&mut self) -> Result<(), &'static str> {
        if self.address_ordered_slots.is_some() {
            return Ok(());
        }
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("Pass 1 must be finalized before ordering requested keys")?;
        let count = lookup.keys.len();
        let mut order: Vec<u32> = (0..count as u32).collect();
        if count > 1 {
            let keys = &lookup.keys;
            let arena = &lookup.arena;
            order.par_sort_unstable_by(|&l, &r| {
                let lk = &keys[l as usize];
                let rk = &keys[r as usize];
                lk.address_key.cmp(&rk.address_key).then_with(|| {
                    let lp = &arena[lk.provider_off as usize
                        ..lk.provider_off as usize + lk.provider_len as usize];
                    let rp = &arena[rk.provider_off as usize
                        ..rk.provider_off as usize + rk.provider_len as usize];
                    lp.cmp(rp)
                })
            });
        }
        self.address_ordered_slots = Some(order);
        Ok(())
    }

    pub fn reset_requested_export_inner(
        &mut self,
        start_pos: usize,
        ordered_by_address: bool,
    ) -> Result<(), &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished || self.lookup_finished {
            return Err("requested export is only valid during Phase 2 lookup");
        }
        if ordered_by_address {
            self.ensure_address_ordered_slots()?;
        }
        self.req_export_cursor = start_pos;
        self.req_export_ordered_by_address = Some(ordered_by_address);
        Ok(())
    }

    pub fn take_requested_copy_chunk_inner(
        &mut self,
        start_pos: usize,
        end_pos: usize,
        max_bytes: usize,
        with_seq: bool,
        ordered_by_address: bool,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished || self.lookup_finished {
            return Err("requested export is only valid during Phase 2 lookup");
        }
        if let Some(prev_ordered) = self.req_export_ordered_by_address
            && prev_ordered != ordered_by_address
        {
            return Err("requested export ordering changed; call reset_requested_export");
        }
        if self.req_export_cursor < start_pos {
            return Err("requested export cursor precedes start_pos; call reset_requested_export");
        }
        if ordered_by_address {
            self.ensure_address_ordered_slots()?;
        }
        self.req_export_ordered_by_address = Some(ordered_by_address);
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup not available")?;
        let capped_end = end_pos.min(lookup.keys.len());
        let order_slice = if ordered_by_address {
            self.address_ordered_slots.as_deref()
        } else {
            None
        };
        encode_requested_copy_chunk(
            lookup,
            order_slice,
            start_pos,
            capped_end,
            &mut self.req_export_cursor,
            max_bytes,
            with_seq,
        )
    }

    pub fn next_paged_request_arrays_inner(
        &mut self,
        cursor: usize,
        limit: usize,
    ) -> Result<PagedRequestArrays, &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished || self.lookup_finished {
            return Err("paged request arrays are only valid during Phase 2 lookup");
        }
        self.ensure_address_ordered_slots()?;
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup not available")?;
        let order = self
            .address_ordered_slots
            .as_deref()
            .ok_or("address order missing")?;
        let total = order.len();
        if cursor >= total || limit == 0 {
            return Ok((Vec::new(), Vec::new(), Vec::new(), cursor));
        }
        let end = cursor.saturating_add(limit).min(total);
        let batch_len = end - cursor;
        let mut npis = Vec::with_capacity(batch_len);
        let mut provs = Vec::with_capacity(batch_len);
        let mut akeys = Vec::with_capacity(batch_len);
        for &slot_u32 in &order[cursor..end] {
            let key = &lookup.keys[slot_u32 as usize];
            let prov = std::str::from_utf8(
                &lookup.arena[key.provider_off as usize
                    ..key.provider_off as usize + key.provider_len as usize],
            )
            .map_err(|_| "invalid UTF-8 provider_id")?;
            npis.push(key.provider_npi);
            provs.push(prov.to_owned());
            akeys.push(key.address_key);
        }
        Ok((npis, provs, akeys, end))
    }

    pub fn create_scan_verifier_inner(
        &self,
        start_slot: usize,
        end_slot: usize,
    ) -> Result<TypedOfficeMatchVerifier, &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished || self.lookup_finished {
            return Err("scan verifier creation is only valid during Phase 2 lookup");
        }
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup not available")?;
        if start_slot > end_slot || end_slot > lookup.keys.len() {
            return Err("scan partition slot range out of bounds");
        }
        let origin = (self.resolver_id, start_slot, end_slot);
        if start_slot == 0 && end_slot == lookup.keys.len() {
            return Ok(TypedOfficeMatchVerifier::from_shared_lookup(
                Arc::clone(lookup),
                origin,
            ));
        }
        let slice_len = end_slot - start_slot;
        let mut slice_arena = Vec::new();
        let mut slice_keys = Vec::with_capacity(slice_len);
        let mut slice_index = RequestedOfficeIndex::new();
        slice_index.reserve(slice_len);
        for (local_idx, key) in lookup.keys[start_slot..end_slot].iter().enumerate() {
            let prov = &lookup.arena
                [key.provider_off as usize..key.provider_off as usize + key.provider_len as usize];
            let off = u32::try_from(slice_arena.len())
                .map_err(|_| "partition requested arena capacity exceeded")?;
            slice_arena.extend_from_slice(prov);
            slice_index.ensure_capacity(&slice_keys, &slice_arena);
            slice_keys.push(RequestedOfficeKey {
                provider_npi: key.provider_npi,
                provider_off: off,
                provider_len: key.provider_len,
                address_key: key.address_key,
            });
            let hash = hash_provider_uuid(prov, &key.address_key);
            slice_index.insert(local_idx, hash);
        }
        let part_lookup = Arc::new(RequestedLookup {
            arena: slice_arena,
            keys: slice_keys,
            index: slice_index,
        });
        Ok(TypedOfficeMatchVerifier::from_shared_lookup(
            part_lookup,
            origin,
        ))
    }

    pub fn ingest_scan_verifier_inner(
        &mut self,
        verifier: &mut TypedOfficeMatchVerifier,
        start_slot: usize,
        end_slot: usize,
    ) -> Result<usize, &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished || self.lookup_finished {
            return Err("scan verifier ingestion is only valid during Phase 2 lookup");
        }
        if start_slot > end_slot || end_slot > self.verified_slots.len() {
            return Err("scan partition slot range out of bounds");
        }
        let res = self.ingest_scan_verifier_body(verifier, start_slot, end_slot);
        self.poison_on_err(res)
    }

    fn ingest_scan_verifier_body(
        &mut self,
        verifier: &mut TypedOfficeMatchVerifier,
        start_slot: usize,
        end_slot: usize,
    ) -> Result<usize, &'static str> {
        if self.verified_slots[start_slot..end_slot]
            .iter()
            .any(|slot| !matches!(slot, VerifiedSlot::Unpopulated))
        {
            return Err("overlapping or duplicate scan verifier slot range");
        }
        let expected_origin = (self.resolver_id, start_slot, end_slot);
        let (states, arena) = verifier.take_raw_scan_results(expected_origin)?;
        if states.len() != end_slot - start_slot {
            return Err("scan verifier slot count mismatch");
        }
        let mut verified_count = 0usize;
        if start_slot == 0
            && end_slot == self.verified_slots.len()
            && self.verified_arena.is_empty()
        {
            self.verified_arena = arena;
            for (slot_dst, state) in self.verified_slots.iter_mut().zip(states) {
                match state {
                    RequestedSlotState::Verified(span) => {
                        *slot_dst = VerifiedSlot::Verified(span);
                        verified_count += 1;
                    }
                    _ => {
                        *slot_dst = VerifiedSlot::Unmatched;
                    }
                }
            }
            return Ok(verified_count);
        }
        for (offset, state) in states.into_iter().enumerate() {
            match state {
                RequestedSlotState::Verified(span) => {
                    let loc_bytes = &arena
                        [span.loc_off as usize..span.loc_off as usize + span.loc_len as usize];
                    let ident_bytes = &arena[span.ident_off as usize
                        ..span.ident_off as usize + span.ident_len as usize];
                    let copied =
                        append_verified_span(&mut self.verified_arena, loc_bytes, ident_bytes)?;
                    self.verified_slots[start_slot + offset] = VerifiedSlot::Verified(copied);
                    verified_count += 1;
                }
                _ => {
                    self.verified_slots[start_slot + offset] = VerifiedSlot::Unmatched;
                }
            }
        }
        Ok(verified_count)
    }

    pub fn ingest_verified_copy_bytes_inner(
        &mut self,
        chunk: &[u8],
    ) -> Result<usize, &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished || self.lookup_finished {
            return Err("verified copy ingestion is only valid during Phase 2 lookup");
        }
        if chunk.is_empty() {
            return Ok(0);
        }
        let res = self.ingest_verified_copy_bytes_body(chunk);
        self.poison_on_err(res)
    }

    fn ingest_verified_copy_bytes_body(&mut self, chunk: &[u8]) -> Result<usize, &'static str> {
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup not available")?;
        let verified_slots = &mut self.verified_slots;
        let verified_arena = &mut self.verified_arena;
        let mut stream = CopyStreamState::default();
        let mut inserted = 0usize;
        stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 4 {
                    return Err("expected 4 columns in verified office COPY stream");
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
                let Some(canonical_identity) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let slot_idx = lookup
                    .find_slot(provider_id, &address_key)
                    .ok_or("verified office key not found in batch requested lookup")?;
                if !matches!(verified_slots[slot_idx], VerifiedSlot::Unpopulated) {
                    return Err("duplicate verified office key across lookup pages");
                }
                let span = append_verified_span(verified_arena, location_key, canonical_identity)?;
                verified_slots[slot_idx] = VerifiedSlot::Verified(span);
                inserted += 1;
            }
            Ok(())
        })?;
        stream.require_complete()?;
        Ok(inserted)
    }

    pub fn finish_address_lookup_inner(&mut self) -> Result<usize, &'static str> {
        self.check_not_failed()?;
        if !self.pass1_finished {
            return Err("Pass 1 must be finalized before finishing address lookup");
        }
        if self.lookup_finished {
            return Err("address lookup already finalized");
        }
        self.address_ordered_slots = None;
        if self.spilled_count == 0
            && let Some(lookup_mut) = self.requested_lookup.as_mut().and_then(Arc::get_mut)
        {
            lookup_mut.index.heads = Vec::new();
            lookup_mut.index.next = Vec::new();
        }
        self.lookup_finished = true;
        let total_verified = self
            .verified_slots
            .iter()
            .filter(|slot| matches!(slot, VerifiedSlot::Verified(_)))
            .count();
        Ok(total_verified)
    }

    pub fn resolve_buffered_graph_inner(
        &mut self,
        graph_idx: usize,
        interner: &mut FactoredNetworkSetInterner,
        group_id: Option<u32>,
    ) -> Result<GraphResolutionSummary, &'static str> {
        self.check_not_failed()?;
        if !self.lookup_finished || self.all_graphs_finished {
            return Err("address lookup must finish before resolving graphs");
        }
        if !self.pending_memberships.is_empty() {
            return Err("previous graph membership chunks were not fully drained");
        }
        let slot = self
            .graphs
            .get_mut(graph_idx)
            .ok_or("graph_idx out of bounds")?;
        let state = match std::mem::replace(slot, BatchGraphSlot::Drained) {
            BatchGraphSlot::Buffered(buf) => buf,
            other => {
                *slot = other;
                return Err("graph_idx is not a buffered graph");
            }
        };
        let res = self.resolve_buffered_graph_body(state, interner, group_id);
        self.poison_on_err(res)
    }

    fn resolve_buffered_graph_body(
        &mut self,
        state: BufferedGraphState,
        interner: &mut FactoredNetworkSetInterner,
        group_id: Option<u32>,
    ) -> Result<GraphResolutionSummary, &'static str> {
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup already released")?;
        let mut local_to_global = vec![0i32; state.local_sets.len()];
        let mut staged_group_rows: Vec<EmittedMembershipRow> = Vec::new();
        let out_rows = match group_id {
            Some(_) => &mut staged_group_rows,
            None => {
                self.memberships_export_cursor = 0;
                &mut self.pending_memberships
            }
        };

        let mut summary = GraphResolutionSummary {
            mapped_pair_rows: 0,
            mapped_reference_rows: 0,
            unapproved_pair_rows: state.unapproved_pair_rows,
            unapproved_reference_rows: state.unapproved_reference_rows,
            unmatched_office_pair_rows: 0,
            unmatched_office_reference_rows: 0,
            matched_offices: 0,
            missing_offices: 0,
        };

        let office_count = state.req_slots.len();
        let checked: Vec<(i64, Option<VerifiedSpan>)> = if office_count >= 8_192 {
            let identities = &self.identities;
            let verified_slots = &self.verified_slots;
            let verified_arena = &self.verified_arena;
            (0..office_count)
                .into_par_iter()
                .map(|i| -> Result<(i64, Option<VerifiedSpan>), &'static str> {
                    let req_slot = state.req_slots[i] as usize;
                    let span_start = state.span_offsets[i] as usize;
                    let span_end = state.span_offsets[i + 1] as usize;
                    let mut office_pair_rows = 0i64;
                    for &r in &state.span_rows[span_start..span_end] {
                        office_pair_rows = office_pair_rows
                            .checked_add(r)
                            .ok_or("office pair_rows overflow")?;
                    }
                    let cand_ident = identities.get(state.ident_ids[i]);
                    let verified_match = match verified_slots[req_slot] {
                        VerifiedSlot::Verified(vspan) => {
                            let v_ident = &verified_arena[vspan.ident_off as usize
                                ..vspan.ident_off as usize + vspan.ident_len as usize];
                            (v_ident == cand_ident).then_some(vspan)
                        }
                        VerifiedSlot::Unpopulated | VerifiedSlot::Unmatched => None,
                    };
                    Ok((office_pair_rows, verified_match))
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut v = Vec::with_capacity(office_count);
            for i in 0..office_count {
                let req_slot = state.req_slots[i] as usize;
                let span_start = state.span_offsets[i] as usize;
                let span_end = state.span_offsets[i + 1] as usize;
                let mut office_pair_rows = 0i64;
                for &r in &state.span_rows[span_start..span_end] {
                    office_pair_rows = office_pair_rows
                        .checked_add(r)
                        .ok_or("office pair_rows overflow")?;
                }
                let cand_ident = self.identities.get(state.ident_ids[i]);
                let verified_match = match self.verified_slots[req_slot] {
                    VerifiedSlot::Verified(vspan) => {
                        let v_ident = &self.verified_arena[vspan.ident_off as usize
                            ..vspan.ident_off as usize + vspan.ident_len as usize];
                        (v_ident == cand_ident).then_some(vspan)
                    }
                    VerifiedSlot::Unpopulated | VerifiedSlot::Unmatched => None,
                };
                v.push((office_pair_rows, verified_match));
            }
            v
        };

        for (i, (office_pair_rows, verified_match)) in checked.into_iter().enumerate() {
            let office_ref_rows = state.ref_rows[i];
            if let Some(vspan) = verified_match {
                let req_slot = state.req_slots[i] as usize;
                let span_start = state.span_offsets[i] as usize;
                let span_end = state.span_offsets[i + 1] as usize;
                let req_key = &lookup.keys[req_slot];
                let location_id = state.location_ids[i];
                self.global_bindings.insert(
                    &lookup.arena,
                    &self.verified_arena,
                    GlobalBindingInsert {
                        prov_off: req_key.provider_off,
                        prov_len: req_key.provider_len,
                        location_id,
                        loc_key_off: vspan.loc_off,
                        loc_key_len: vspan.loc_len,
                    },
                )?;
                for s in span_start..span_end {
                    let local_idx = state.span_local_set_ids[s] as usize;
                    let global_set_id = if local_to_global[local_idx] == 0 {
                        let gid = interner.intern_sorted_unique(&state.local_sets[local_idx])?;
                        local_to_global[local_idx] = gid;
                        gid
                    } else {
                        local_to_global[local_idx]
                    };
                    out_rows.push(EmittedMembershipRow {
                        prov_off: req_key.provider_off,
                        prov_len: req_key.provider_len,
                        location_id,
                        global_set_id,
                        membership_rows: state.span_rows[s],
                    });
                }
                summary.matched_offices += 1;
                summary.mapped_pair_rows = summary
                    .mapped_pair_rows
                    .checked_add(office_pair_rows)
                    .ok_or("mapped_pair_rows overflow")?;
                summary.mapped_reference_rows = summary
                    .mapped_reference_rows
                    .checked_add(office_ref_rows)
                    .ok_or("mapped_reference_rows overflow")?;
            } else {
                summary.missing_offices += 1;
                summary.unmatched_office_pair_rows = summary
                    .unmatched_office_pair_rows
                    .checked_add(office_pair_rows)
                    .ok_or("unmatched_office_pair_rows overflow")?;
                summary.unmatched_office_reference_rows = summary
                    .unmatched_office_reference_rows
                    .checked_add(office_ref_rows)
                    .ok_or("unmatched_office_reference_rows overflow")?;
            }
        }

        if let Some(gid) = group_id
            && !staged_group_rows.is_empty()
        {
            compact_group_rows_in_place(&lookup.arena, &mut staged_group_rows)?;
            let existing = self.group_buffers.entry(gid).or_default();
            if existing.is_empty() {
                *existing = staged_group_rows;
            } else {
                merge_sorted_group_rows(&lookup.arena, existing, &staged_group_rows)?;
            }
        }
        self.buffered_graph_bytes = self
            .buffered_graph_bytes
            .saturating_sub(state.resident_bytes);
        self.remaining_buffered = self.remaining_buffered.saturating_sub(1);
        if self.remaining_buffered == 0 {
            self.identities.clear_all();
        }
        Ok(summary)
    }

    pub fn resolve_spilled_graph_inner(
        &mut self,
        graph_idx: usize,
        scanner: &mut TypedBatchGraphScanner,
        interner: &mut FactoredNetworkSetInterner,
        group_id: Option<u32>,
    ) -> Result<GraphResolutionSummary, &'static str> {
        self.check_not_failed()?;
        if !self.lookup_finished || self.all_graphs_finished {
            return Err("address lookup must finish before resolving graphs");
        }
        if !self.pending_memberships.is_empty() {
            return Err("previous graph membership chunks were not fully drained");
        }
        let slot = self
            .graphs
            .get_mut(graph_idx)
            .ok_or("graph_idx out of bounds")?;
        let expected = match std::mem::replace(slot, BatchGraphSlot::Drained) {
            BatchGraphSlot::SpilledPass2 {
                candidate_office_count,
                unapproved_pair_rows,
                unapproved_reference_rows,
                approved_pair_rows,
                approved_reference_rows,
                content_digest,
            } => (
                candidate_office_count,
                unapproved_pair_rows,
                unapproved_reference_rows,
                approved_pair_rows,
                approved_reference_rows,
                content_digest,
            ),
            other => {
                *slot = other;
                return Err("graph_idx is not a spilled graph");
            }
        };
        let res = self.resolve_spilled_graph_body(expected, scanner, interner, group_id);
        self.poison_on_err(res)
    }

    fn resolve_spilled_graph_body(
        &mut self,
        expected: (usize, i64, i64, i64, i64, [u8; 32]),
        scanner: &mut TypedBatchGraphScanner,
        interner: &mut FactoredNetworkSetInterner,
        group_id: Option<u32>,
    ) -> Result<GraphResolutionSummary, &'static str> {
        let (exp_offices, exp_unapp_p, exp_unapp_r, exp_app_p, exp_app_r, exp_digest) = expected;
        let scan = scanner.take_prepared()?;
        if scan.office_count() != exp_offices
            || scan.unapproved_pair_rows != exp_unapp_p
            || scan.unapproved_reference_rows != exp_unapp_r
            || scan.approved_pair_rows != exp_app_p
            || scan.approved_reference_rows != exp_app_r
            || scan.content_digest() != exp_digest
        {
            return Err("spilled graph Pass-2 snapshot diverged from Pass 1");
        }
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup already released")?;
        let mut local_to_global = vec![0i32; scan.local_sets.len()];
        let mut staged_group_rows: Vec<EmittedMembershipRow> = Vec::new();
        let out_rows = match group_id {
            Some(_) => &mut staged_group_rows,
            None => {
                self.memberships_export_cursor = 0;
                &mut self.pending_memberships
            }
        };

        let mut summary = GraphResolutionSummary {
            mapped_pair_rows: 0,
            mapped_reference_rows: 0,
            unapproved_pair_rows: scan.unapproved_pair_rows,
            unapproved_reference_rows: scan.unapproved_reference_rows,
            unmatched_office_pair_rows: 0,
            unmatched_office_reference_rows: 0,
            matched_offices: 0,
            missing_offices: 0,
        };

        let office_count = scan.office_count();
        let checked: Vec<(usize, i64, Option<VerifiedSpan>)> = if office_count >= 8_192 {
            let verified_slots = &self.verified_slots;
            let verified_arena = &self.verified_arena;
            (0..office_count)
                .into_par_iter()
                .map(
                    |i| -> Result<(usize, i64, Option<VerifiedSpan>), &'static str> {
                        let (p_off, p_len) = scan.prov_spans[i];
                        let prov_bytes =
                            &scan.prov_arena[p_off as usize..p_off as usize + p_len as usize];
                        let req_slot = lookup
                            .find_slot(prov_bytes, &scan.address_keys[i])
                            .ok_or("spilled graph requested key missing from lookup")?;
                        let span_start = scan.span_offsets[i] as usize;
                        let span_end = scan.span_offsets[i + 1] as usize;
                        let mut office_pair_rows = 0i64;
                        for &r in &scan.span_rows[span_start..span_end] {
                            office_pair_rows = office_pair_rows
                                .checked_add(r)
                                .ok_or("office pair_rows overflow")?;
                        }
                        let (id_off, id_len) = scan.ident_spans[i];
                        let cand_ident =
                            &scan.ident_arena[id_off as usize..id_off as usize + id_len as usize];
                        let verified_match = match verified_slots[req_slot] {
                            VerifiedSlot::Verified(vspan) => {
                                let v_ident = &verified_arena[vspan.ident_off as usize
                                    ..vspan.ident_off as usize + vspan.ident_len as usize];
                                (v_ident == cand_ident).then_some(vspan)
                            }
                            VerifiedSlot::Unpopulated | VerifiedSlot::Unmatched => None,
                        };
                        Ok((req_slot, office_pair_rows, verified_match))
                    },
                )
                .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut v = Vec::with_capacity(office_count);
            for i in 0..office_count {
                let (p_off, p_len) = scan.prov_spans[i];
                let prov_bytes = &scan.prov_arena[p_off as usize..p_off as usize + p_len as usize];
                let req_slot = lookup
                    .find_slot(prov_bytes, &scan.address_keys[i])
                    .ok_or("spilled graph requested key missing from lookup")?;
                let span_start = scan.span_offsets[i] as usize;
                let span_end = scan.span_offsets[i + 1] as usize;
                let mut office_pair_rows = 0i64;
                for &r in &scan.span_rows[span_start..span_end] {
                    office_pair_rows = office_pair_rows
                        .checked_add(r)
                        .ok_or("office pair_rows overflow")?;
                }
                let (id_off, id_len) = scan.ident_spans[i];
                let cand_ident =
                    &scan.ident_arena[id_off as usize..id_off as usize + id_len as usize];
                let verified_match = match self.verified_slots[req_slot] {
                    VerifiedSlot::Verified(vspan) => {
                        let v_ident = &self.verified_arena[vspan.ident_off as usize
                            ..vspan.ident_off as usize + vspan.ident_len as usize];
                        (v_ident == cand_ident).then_some(vspan)
                    }
                    VerifiedSlot::Unpopulated | VerifiedSlot::Unmatched => None,
                };
                v.push((req_slot, office_pair_rows, verified_match));
            }
            v
        };

        for (i, (req_slot, office_pair_rows, verified_match)) in checked.into_iter().enumerate() {
            let office_ref_rows = scan.ref_rows[i];
            if let Some(vspan) = verified_match {
                let span_start = scan.span_offsets[i] as usize;
                let span_end = scan.span_offsets[i + 1] as usize;
                let req_key = &lookup.keys[req_slot];
                let location_id = scan.location_ids[i];
                self.global_bindings.insert(
                    &lookup.arena,
                    &self.verified_arena,
                    GlobalBindingInsert {
                        prov_off: req_key.provider_off,
                        prov_len: req_key.provider_len,
                        location_id,
                        loc_key_off: vspan.loc_off,
                        loc_key_len: vspan.loc_len,
                    },
                )?;
                for s in span_start..span_end {
                    let local_idx = scan.span_local_set_ids[s] as usize;
                    let global_set_id = if local_to_global[local_idx] == 0 {
                        let gid = interner.intern_sorted_unique(&scan.local_sets[local_idx])?;
                        local_to_global[local_idx] = gid;
                        gid
                    } else {
                        local_to_global[local_idx]
                    };
                    out_rows.push(EmittedMembershipRow {
                        prov_off: req_key.provider_off,
                        prov_len: req_key.provider_len,
                        location_id,
                        global_set_id,
                        membership_rows: scan.span_rows[s],
                    });
                }
                summary.matched_offices += 1;
                summary.mapped_pair_rows = summary
                    .mapped_pair_rows
                    .checked_add(office_pair_rows)
                    .ok_or("mapped_pair_rows overflow")?;
                summary.mapped_reference_rows = summary
                    .mapped_reference_rows
                    .checked_add(office_ref_rows)
                    .ok_or("mapped_reference_rows overflow")?;
            } else {
                summary.missing_offices += 1;
                summary.unmatched_office_pair_rows = summary
                    .unmatched_office_pair_rows
                    .checked_add(office_pair_rows)
                    .ok_or("unmatched_office_pair_rows overflow")?;
                summary.unmatched_office_reference_rows = summary
                    .unmatched_office_reference_rows
                    .checked_add(office_ref_rows)
                    .ok_or("unmatched_office_reference_rows overflow")?;
            }
        }
        if let Some(gid) = group_id
            && !staged_group_rows.is_empty()
        {
            compact_group_rows_in_place(&lookup.arena, &mut staged_group_rows)?;
            let existing = self.group_buffers.entry(gid).or_default();
            if existing.is_empty() {
                *existing = staged_group_rows;
            } else {
                merge_sorted_group_rows(&lookup.arena, existing, &staged_group_rows)?;
            }
        }
        Ok(summary)
    }

    pub fn flush_source_group_inner(&mut self, group_id: u32) -> Result<usize, &'static str> {
        self.check_not_failed()?;
        if !self.pending_memberships.is_empty() {
            return Err("pending membership rows must be drained before flushing source group");
        }
        let res = self.flush_source_group_body(group_id);
        self.poison_on_err(res)
    }

    fn flush_source_group_body(&mut self, group_id: u32) -> Result<usize, &'static str> {
        let Some(group_rows) = self.group_buffers.remove(&group_id) else {
            return Ok(0);
        };
        if group_rows.is_empty() {
            return Ok(0);
        }
        let _ = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup already released")?;
        let merged_len = group_rows.len();
        self.pending_memberships = group_rows;
        self.memberships_export_cursor = 0;
        Ok(merged_len)
    }

    pub fn take_memberships_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<(Vec<u8>, usize)>, &'static str> {
        self.check_not_failed()?;
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup already released")?;
        Ok(encode_memberships_copy_chunk(
            &lookup.arena,
            &mut self.pending_memberships,
            &mut self.memberships_export_cursor,
            max_bytes,
        ))
    }

    pub fn finish_all_graphs_inner(&mut self) -> Result<usize, &'static str> {
        self.check_not_failed()?;
        if !self.lookup_finished {
            return Err("address lookup must finish before finalizing graphs");
        }
        if self.all_graphs_finished {
            return Err("batch office resolver graphs already finalized");
        }
        if !self.pending_memberships.is_empty() || !self.group_buffers.is_empty() {
            return Err("undrained memberships or source groups remain");
        }
        if self.graphs.iter().any(|slot| {
            !matches!(
                slot,
                BatchGraphSlot::Drained | BatchGraphSlot::EmptyApproved
            )
        }) {
            return Err("unresolved graphs remain in batch office resolver");
        }
        self.verified_slots = Vec::new();
        self.identities.clear_all();
        self.global_bindings.drop_index();
        if let Some(lookup_mut) = self.requested_lookup.as_mut().and_then(Arc::get_mut) {
            lookup_mut.index.heads = Vec::new();
            lookup_mut.index.next = Vec::new();
            lookup_mut.keys = Vec::new();
        }
        let lookup = self
            .requested_lookup
            .as_ref()
            .ok_or("requested lookup already released")?;
        let arena = &lookup.arena;
        let entries = &self.global_bindings.entries;
        let binding_count = entries.len();
        if binding_count == 0 {
            self.sorted_binding_indices = Vec::new();
            self.global_bindings.entries = Vec::new();
            self.verified_arena = Vec::new();
            self.requested_lookup = None;
            self.bindings_export_cursor = 0;
            self.all_graphs_finished = true;
            return Ok(0);
        }
        let mut indices: Vec<u32> = (0..binding_count as u32).collect();
        if binding_count > 1 {
            indices.par_sort_unstable_by(|&l, &r| {
                let le = &entries[l as usize];
                let re = &entries[r as usize];
                let lp = &arena[le.prov_off as usize..le.prov_off as usize + le.prov_len as usize];
                let rp = &arena[re.prov_off as usize..re.prov_off as usize + re.prov_len as usize];
                lp.cmp(rp).then_with(|| le.location_id.cmp(&re.location_id))
            });
        }
        self.sorted_binding_indices = indices;
        self.bindings_export_cursor = 0;
        self.all_graphs_finished = true;
        Ok(binding_count)
    }

    pub fn take_global_bindings_copy_chunk_inner(
        &mut self,
        max_bytes: usize,
    ) -> Result<Option<(Vec<u8>, usize)>, &'static str> {
        self.check_not_failed()?;
        if !self.all_graphs_finished {
            return Err("finish_all_graphs must be called before taking global bindings chunks");
        }
        let Some(lookup) = self.requested_lookup.as_ref() else {
            return Ok(None);
        };
        let chunk = encode_global_bindings_copy_chunk(
            &lookup.arena,
            &self.verified_arena,
            &self.global_bindings.entries,
            &self.sorted_binding_indices,
            &mut self.bindings_export_cursor,
            max_bytes,
        );
        if self.bindings_export_cursor >= self.sorted_binding_indices.len() {
            self.sorted_binding_indices = Vec::new();
            self.global_bindings.entries = Vec::new();
            self.verified_arena = Vec::new();
            self.requested_lookup = None;
        }
        Ok(chunk)
    }
}

#[cfg(test)]
impl TypedBatchOfficeResolver {
    pub(super) fn identity_count_for_test(&self) -> usize {
        self.identities.spans.len()
    }

    pub(super) fn group_buffer_len_for_test(&self, group_id: u32) -> usize {
        self.group_buffers.get(&group_id).map_or(0, Vec::len)
    }
}
