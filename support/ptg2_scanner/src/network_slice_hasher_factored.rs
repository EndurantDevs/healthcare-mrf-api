// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Bucket-streaming factored v2 slice compiler for `NetworkSliceRefHasher`.
//!
//! Ingests `(network_set_id, network_ids[])` and `(location_key, network_set_id)`,
//! deduplicates per-office sets in memory at `O(offices)` footprint, and compiles
//! `network_office_dict(office_id, location_key, network_ids[])` and
//! `network_slice_ref(..., office_ids[])` one hash bucket at a time to bound peak RAM.

use crate::fhir_typed_mapping::factored_mapper::encode_pg_i32_array;
use crate::fhir_typed_mapping::{
    feed_copy_rows, next_field_slice, read_be_i64, require_i32_field, require_non_null_field,
    CopyStreamState,
};
use crate::network_slice_hasher::{
    deterministic_slice_uuid_v2, hex_digest, push_copy_header, push_copy_trailer, KeyInterner,
    NetworkSliceRefHasher, BUCKET_COUNT, MAX_KEY_BYTES,
};
use crate::network_stats::decode_pg_int4_array;
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Mutex;

type PreparedBucketSlot = Option<Vec<(u32, u32)>>;
const EMPTY_NET_SLOT: u32 = u32::MAX;
const DENSE_NET_SLOT_LIMIT: usize = 262_144;

enum NetSlotMap {
    Dense(Vec<u32>),
    Sparse(HashMap<u32, u32>),
}

impl NetSlotMap {
    fn new(dense_cap: usize) -> Self {
        if dense_cap > 0 {
            Self::Dense(vec![EMPTY_NET_SLOT; dense_cap])
        } else {
            Self::Sparse(HashMap::new())
        }
    }

    #[inline]
    fn push_slot(
        net_u32: u32,
        office_ids_by_slot: &mut Vec<Vec<i32>>,
        net_order: &mut Vec<(u32, u32)>,
    ) -> u32 {
        debug_assert!(office_ids_by_slot.len() < EMPTY_NET_SLOT as usize);
        let slot = office_ids_by_slot.len() as u32;
        office_ids_by_slot.push(Vec::new());
        net_order.push((net_u32, slot));
        slot
    }

    #[inline]
    fn get_or_insert(
        &mut self,
        net_u32: u32,
        office_ids_by_slot: &mut Vec<Vec<i32>>,
        net_order: &mut Vec<(u32, u32)>,
    ) -> usize {
        match self {
            Self::Dense(table) => {
                let idx = net_u32 as usize;
                if idx < table.len() {
                    let existing = table[idx];
                    if existing != EMPTY_NET_SLOT {
                        return existing as usize;
                    }
                    let slot = Self::push_slot(net_u32, office_ids_by_slot, net_order);
                    table[idx] = slot;
                    return slot as usize;
                }
                let mut map = HashMap::with_capacity(net_order.len() + 1);
                for &(seen_net, seen_slot) in net_order.iter() {
                    map.insert(seen_net, seen_slot);
                }
                let slot = Self::push_slot(net_u32, office_ids_by_slot, net_order);
                map.insert(net_u32, slot);
                *self = Self::Sparse(map);
                slot as usize
            }
            Self::Sparse(map) => {
                if let Some(&existing) = map.get(&net_u32) {
                    return existing as usize;
                }
                let slot = Self::push_slot(net_u32, office_ids_by_slot, net_order);
                map.insert(net_u32, slot);
                slot as usize
            }
        }
    }
}

pub(crate) struct FactoredSliceState {
    pub(crate) set_dict_stream: CopyStreamState,
    pub(crate) office_stream: CopyStreamState,
    pub(crate) office_shard_streams: Vec<CopyStreamState>,
    pub(crate) sharded_office_initialized: bool,
    pub(crate) sharded_office_finished: bool,
    pub(crate) sets: Vec<Option<Box<[i32]>>>,
    pub(crate) dense_net_cap: usize,
    pub(crate) key_buckets: Vec<u8>,
    pub(crate) buckets: Vec<Vec<(u32, u32)>>,
    prepared_buckets: Mutex<Vec<PreparedBucketSlot>>,
    bucket_edge_counts: [i64; BUCKET_COUNT],
    pub(crate) total_membership_rows: i64,
    pub(crate) invalid_memberships: i64,
    pub(crate) invalid_location_keys: i64,
    pub(crate) prepared: bool,
    pub(crate) released: bool,
}

impl FactoredSliceState {
    pub(crate) fn new() -> Self {
        Self {
            set_dict_stream: CopyStreamState::default(),
            office_stream: CopyStreamState::default(),
            office_shard_streams: Vec::new(),
            sharded_office_initialized: false,
            sharded_office_finished: false,
            sets: Vec::new(),
            dense_net_cap: 0,
            key_buckets: Vec::new(),
            buckets: (0..BUCKET_COUNT).map(|_| Vec::new()).collect(),
            prepared_buckets: Mutex::new(Vec::new()),
            bucket_edge_counts: [0; BUCKET_COUNT],
            total_membership_rows: 0,
            invalid_memberships: 0,
            invalid_location_keys: 0,
            prepared: false,
            released: false,
        }
    }

    pub(crate) fn is_any_stream_started(&self) -> bool {
        self.set_dict_stream.is_started()
            || self.office_stream.is_started()
            || self.sharded_office_initialized
    }
}

fn resolve_office_networks<'a>(
    run: &[(u32, u32)],
    sets: &'a [Option<Box<[i32]>>],
    scratch: &'a mut Vec<i32>,
) -> Result<&'a [i32], &'static str> {
    if run.len() == 1 {
        let set_id = run[0].1 as usize;
        return sets
            .get(set_id)
            .and_then(|s| s.as_deref())
            .ok_or("missing network_set_id in dictionary");
    }
    scratch.clear();
    for &(_, set_id) in run {
        let slice = sets
            .get(set_id as usize)
            .and_then(|s| s.as_deref())
            .ok_or("missing network_set_id in dictionary")?;
        scratch.extend_from_slice(slice);
    }
    scratch.sort_unstable();
    scratch.dedup();
    Ok(scratch.as_slice())
}

fn count_bucket_distinct_edges(
    entries: &[(u32, u32)],
    sets: &[Option<Box<[i32]>>],
) -> Result<i64, &'static str> {
    let mut total = 0i64;
    let mut scratch = Vec::new();
    let mut cursor = 0usize;
    while cursor < entries.len() {
        let rank = entries[cursor].0;
        let start = cursor;
        while cursor < entries.len() && entries[cursor].0 == rank {
            cursor += 1;
        }
        let ids = resolve_office_networks(&entries[start..cursor], sets, &mut scratch)?;
        total += ids.len() as i64;
    }
    Ok(total)
}

pub type CompiledBucketOutput = (Vec<Vec<u8>>, Vec<Vec<u8>>, i64, i64);
pub type CompiledBucketRawOutput = (Vec<Vec<u8>>, Vec<Vec<u8>>, i64, i64, i64);

struct CopyChunkWriter {
    chunks: Vec<Vec<u8>>,
    current: Vec<u8>,
    emitted: usize,
    budget: usize,
    raw_tuples: bool,
}

impl CopyChunkWriter {
    fn new(budget: usize, raw_tuples: bool) -> Self {
        Self {
            chunks: Vec::new(),
            current: Vec::new(),
            emitted: 0,
            budget,
            raw_tuples,
        }
    }

    fn prepare(&mut self, row_bytes: usize) {
        let trailer_bytes = if self.raw_tuples { 0 } else { 2 };
        if self.emitted > 0 && self.current.len() + row_bytes + trailer_bytes > self.budget {
            if !self.raw_tuples {
                push_copy_trailer(&mut self.current);
            }
            self.chunks.push(std::mem::take(&mut self.current));
            self.current = Vec::with_capacity(self.budget.min(4 * 1024 * 1024));
            if !self.raw_tuples {
                push_copy_header(&mut self.current);
            }
            self.emitted = 0;
        } else if self.emitted == 0 && self.current.is_empty() {
            self.current.reserve(self.budget.min(4 * 1024 * 1024));
            if !self.raw_tuples {
                push_copy_header(&mut self.current);
            }
        }
    }

    fn finish(mut self) -> Vec<Vec<u8>> {
        if self.emitted > 0 {
            if !self.raw_tuples {
                push_copy_trailer(&mut self.current);
            }
            self.chunks.push(self.current);
        }
        self.chunks
    }
}

struct RefRowInput<'a> {
    network_id: i32,
    office_bucket: i32,
    artifact_uuid: &'a [u8; 16],
    slice_id: &'a [u8; 16],
    row_count: i64,
    content_sha256: &'a str,
    office_ids: &'a [i32],
}

fn append_dict_row(
    writer: &mut CopyChunkWriter,
    office_id: i32,
    key_bytes: &[u8],
    net_ids: &[i32],
) {
    let array_bytes = 20 + 8 * net_ids.len();
    let row_bytes = 2 + 8 + 4 + key_bytes.len() + 4 + array_bytes;
    writer.prepare(row_bytes);
    writer.current.extend_from_slice(&3i16.to_be_bytes());
    writer.current.extend_from_slice(&4i32.to_be_bytes());
    writer.current.extend_from_slice(&office_id.to_be_bytes());
    writer
        .current
        .extend_from_slice(&(key_bytes.len() as i32).to_be_bytes());
    writer.current.extend_from_slice(key_bytes);
    encode_pg_i32_array(&mut writer.current, net_ids);
    writer.emitted += 1;
}

fn append_ref_row(writer: &mut CopyChunkWriter, row: RefRowInput<'_>) {
    let array_bytes = 20 + 8 * row.office_ids.len();
    let row_bytes = 2 + 8 + 8 + 20 + 20 + 12 + 4 + row.content_sha256.len() + 4 + array_bytes;
    writer.prepare(row_bytes);
    writer.current.extend_from_slice(&7i16.to_be_bytes());
    writer.current.extend_from_slice(&4i32.to_be_bytes());
    writer
        .current
        .extend_from_slice(&row.network_id.to_be_bytes());
    writer.current.extend_from_slice(&4i32.to_be_bytes());
    writer
        .current
        .extend_from_slice(&row.office_bucket.to_be_bytes());
    writer.current.extend_from_slice(&16i32.to_be_bytes());
    writer.current.extend_from_slice(row.artifact_uuid);
    writer.current.extend_from_slice(&16i32.to_be_bytes());
    writer.current.extend_from_slice(row.slice_id);
    writer.current.extend_from_slice(&8i32.to_be_bytes());
    writer
        .current
        .extend_from_slice(&row.row_count.to_be_bytes());
    let digest_bytes = row.content_sha256.as_bytes();
    writer
        .current
        .extend_from_slice(&(digest_bytes.len() as i32).to_be_bytes());
    writer.current.extend_from_slice(digest_bytes);
    encode_pg_i32_array(&mut writer.current, row.office_ids);
    writer.emitted += 1;
}

pub(crate) struct CheckedOfficeSink<'a> {
    pub(crate) interner: &'a mut KeyInterner,
    pub(crate) sets: &'a [Option<Box<[i32]>>],
    pub(crate) key_buckets: &'a mut Vec<u8>,
    pub(crate) buckets: &'a mut [Vec<(u32, u32)>],
    pub(crate) total_rows: &'a mut i64,
    pub(crate) invalid_memberships: &'a mut i64,
    pub(crate) invalid_location_keys: &'a mut i64,
}

fn decode_checked_office_row(
    buf: &[u8],
    pos: &mut usize,
    sink: &mut CheckedOfficeSink<'_>,
) -> Result<bool, &'static str> {
    let Some(maybe_key) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(set_id) = require_i32_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(membership_slice) = require_non_null_field(buf, pos)? else {
        return Ok(false);
    };
    if membership_slice.len() != 8 {
        return Err("expected 8-byte bigint in checked factored office COPY stream");
    }
    let membership_rows = read_be_i64(membership_slice, 0);
    *sink.total_rows = sink
        .total_rows
        .checked_add(membership_rows)
        .ok_or("factored office membership_rows overflow")?;
    let has_valid_set =
        set_id > 0 && (set_id as usize) < sink.sets.len() && sink.sets[set_id as usize].is_some();
    let Some(key_bytes) = maybe_key else {
        *sink.invalid_memberships = sink
            .invalid_memberships
            .checked_add(membership_rows)
            .ok_or("factored invalid_memberships overflow")?;
        return Ok(true);
    };
    if !has_valid_set {
        *sink.invalid_memberships = sink
            .invalid_memberships
            .checked_add(membership_rows)
            .ok_or("factored invalid_memberships overflow")?;
    }
    let key_chars = if key_bytes.is_ascii() {
        key_bytes.len()
    } else {
        std::str::from_utf8(key_bytes)
            .map_err(|_| "invalid UTF-8 location_key in factored office COPY stream")?
            .chars()
            .count()
    };
    if key_chars == 0 || key_chars > 64 {
        *sink.invalid_location_keys = sink
            .invalid_location_keys
            .checked_add(membership_rows)
            .ok_or("factored invalid_location_keys overflow")?;
        return Ok(true);
    }
    if !has_valid_set {
        return Ok(true);
    }
    if key_bytes.len() > MAX_KEY_BYTES {
        return Err("invalid location_key length in factored office COPY stream");
    }
    let prev_count = sink.interner.key_count();
    let key_id = sink.interner.intern(key_bytes)?;
    let bucket = if sink.interner.key_count() > prev_count {
        let digest = Sha256::digest(key_bytes);
        let b = digest[0] & 63;
        sink.key_buckets.push(b);
        b
    } else {
        sink.key_buckets[key_id as usize]
    };
    sink.buckets[bucket as usize].push((key_id, set_id as u32));
    Ok(true)
}

pub(crate) fn feed_checked_office_stream(
    stream: &mut CopyStreamState,
    chunk: &[u8],
    sink: &mut CheckedOfficeSink<'_>,
) -> Result<(), &'static str> {
    feed_copy_rows(
        stream,
        chunk,
        3,
        "expected 3 columns in checked factored office COPY stream",
        |buf, pos| decode_checked_office_row(buf, pos, sink),
    )
}

impl NetworkSliceRefHasher {
    pub(crate) fn ensure_factored_ingestion_allowed(&self) -> Result<(), &'static str> {
        if self.finished || self.factored.prepared || self.factored.released {
            return Err("slice ref hasher already finalized");
        }
        if self.is_flat_stream_started() {
            return Err("cannot mix flat and factored slice ingestion");
        }
        Ok(())
    }

    pub fn feed_network_set_dict_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        let sets = &mut self.factored.sets;
        let mut scratch = Vec::new();
        feed_copy_rows(
            &mut self.factored.set_dict_stream,
            chunk,
            2,
            "expected 2 columns in network_set_dict COPY stream",
            |buf, pos| {
                let Some(set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(arr_bytes) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                if set_id <= 0 {
                    return Err("network_set_id must be positive");
                }
                scratch.clear();
                decode_pg_int4_array(arr_bytes, &mut scratch)?;
                if scratch.is_empty() {
                    return Err("network_set_dict network_ids must not be empty");
                }
                let mut prev = 0i32;
                for &id in &scratch {
                    if id <= prev {
                        return Err("network_set_dict network_ids must be strictly increasing positive integers");
                    }
                    prev = id;
                }
                let idx = set_id as usize;
                if idx >= sets.len() {
                    sets.resize_with(idx + 1, || None);
                }
                if sets[idx].is_some() {
                    return Err("duplicate network_set_id in dictionary");
                }
                sets[idx] = Some(scratch.clone().into_boxed_slice());
                Ok(true)
            },
        )
    }

    pub fn feed_factored_office_bytes_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        if self.factored.sharded_office_initialized {
            return Err("cannot mix serial and sharded factored office ingestion");
        }
        let interner = &mut self.interner;
        let sets = &self.factored.sets;
        let key_buckets = &mut self.factored.key_buckets;
        let buckets = &mut self.factored.buckets;
        feed_copy_rows(
            &mut self.factored.office_stream,
            chunk,
            2,
            "expected 2 columns in factored office COPY stream",
            |buf, pos| {
                let Some(key_bytes) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                if key_bytes.is_empty() || key_bytes.len() > MAX_KEY_BYTES {
                    return Err("invalid location_key length in factored office COPY stream");
                }
                if set_id <= 0 || (set_id as usize) >= sets.len() || sets[set_id as usize].is_none()
                {
                    return Err("unknown network_set_id in factored office COPY stream");
                }
                let prev_count = interner.key_count();
                let key_id = interner.intern(key_bytes)?;
                let bucket = if interner.key_count() > prev_count {
                    let digest = Sha256::digest(key_bytes);
                    let b = digest[0] & 63;
                    key_buckets.push(b);
                    b
                } else {
                    key_buckets[key_id as usize]
                };
                buckets[bucket as usize].push((key_id, set_id as u32));
                Ok(true)
            },
        )
    }

    pub fn feed_factored_office_checked_bytes_inner(
        &mut self,
        chunk: &[u8],
    ) -> Result<(), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        if self.factored.sharded_office_initialized {
            return Err("cannot mix serial and sharded factored office ingestion");
        }
        let mut sink = CheckedOfficeSink {
            interner: &mut self.interner,
            sets: &self.factored.sets,
            key_buckets: &mut self.factored.key_buckets,
            buckets: &mut self.factored.buckets,
            total_rows: &mut self.factored.total_membership_rows,
            invalid_memberships: &mut self.factored.invalid_memberships,
            invalid_location_keys: &mut self.factored.invalid_location_keys,
        };
        feed_checked_office_stream(&mut self.factored.office_stream, chunk, &mut sink)
    }

    pub fn factored_binding_check_totals_inner(&self) -> (i64, i64, i64) {
        (
            self.factored.total_membership_rows,
            self.factored.invalid_memberships,
            self.factored.invalid_location_keys,
        )
    }

    pub fn prepare_v2_factored_inner(&mut self) -> Result<(i64, i64), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        if self.factored.sharded_office_initialized && !self.factored.sharded_office_finished {
            return Err("sharded factored office ingestion has not been finalized");
        }
        if self.factored.set_dict_stream.is_started() {
            self.factored.set_dict_stream.require_complete()?;
        }
        if self.factored.office_stream.is_started() {
            self.factored.office_stream.require_complete()?;
        }
        self.factored.prepared = true;
        self.finished = true;
        self.interner.drop_index();
        self.factored.key_buckets = Vec::new();

        let key_count = self.interner.key_count();
        if key_count >= i32::MAX as usize {
            return Err("slice office dictionary capacity exceeded");
        }
        let mut sorted_ids: Vec<u32> = (0..key_count as u32).collect();
        let arena = &self.interner.arena;
        let offsets = &self.interner.offsets;
        sorted_ids.par_sort_unstable_by(|&left, &right| {
            let left_idx = left as usize;
            let right_idx = right as usize;
            arena[offsets[left_idx]..offsets[left_idx + 1]]
                .cmp(&arena[offsets[right_idx]..offsets[right_idx + 1]])
        });

        let mut rank_by_old_id = vec![0u32; key_count];
        for (rank, &old_id) in sorted_ids.iter().enumerate() {
            rank_by_old_id[old_id as usize] = rank as u32;
        }

        let sets = &self.factored.sets;
        let bucket_counts: Result<Vec<i64>, &'static str> = self
            .factored
            .buckets
            .par_iter_mut()
            .map(|entries| {
                for entry in entries.iter_mut() {
                    entry.0 = rank_by_old_id[entry.0 as usize];
                }
                entries.sort_unstable();
                entries.dedup();
                count_bucket_distinct_edges(entries, sets)
            })
            .collect();
        let bucket_counts_vec = bucket_counts?;
        let mut distinct_memberships = 0i64;
        for (idx, &count) in bucket_counts_vec.iter().enumerate() {
            self.factored.bucket_edge_counts[idx] = count;
            distinct_memberships += count;
        }
        let prepared_slots: Vec<PreparedBucketSlot> = std::mem::take(&mut self.factored.buckets)
            .into_iter()
            .map(Some)
            .collect();
        *self
            .factored
            .prepared_buckets
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = prepared_slots;
        let max_net_id = self
            .factored
            .sets
            .iter()
            .flatten()
            .filter_map(|ids| ids.last().copied())
            .filter(|&id| id > 0)
            .map(|id| id as usize)
            .max()
            .unwrap_or(0);
        self.factored.dense_net_cap = if max_net_id > 0 && max_net_id < DENSE_NET_SLOT_LIMIT {
            max_net_id + 1
        } else {
            0
        };
        self.v2_sorted_ids = sorted_ids;
        Ok((distinct_memberships, key_count as i64))
    }

    pub fn v2_bucket_edge_counts_inner(&self) -> Result<Vec<i64>, &'static str> {
        if self.factored.released {
            return Err("slice ref hasher already released");
        }
        if !self.factored.prepared {
            return Err("factored slice compiler has not been prepared");
        }
        Ok(self.factored.bucket_edge_counts.to_vec())
    }

    pub fn compile_v2_bucket_inner(
        &self,
        bucket_idx: usize,
        domain: &[u8],
        artifact_uuid: [u8; 16],
        max_chunk_bytes: usize,
    ) -> Result<CompiledBucketOutput, &'static str> {
        let (dict_chunks, ref_chunks, _dict_rows, slice_count, edge_count) =
            self.compile_v2_bucket_core(bucket_idx, domain, artifact_uuid, max_chunk_bytes, false)?;
        Ok((dict_chunks, ref_chunks, slice_count, edge_count))
    }

    pub fn compile_v2_bucket_raw_inner(
        &self,
        bucket_idx: usize,
        domain: &[u8],
        artifact_uuid: [u8; 16],
        max_chunk_bytes: usize,
    ) -> Result<CompiledBucketRawOutput, &'static str> {
        self.compile_v2_bucket_core(bucket_idx, domain, artifact_uuid, max_chunk_bytes, true)
    }

    fn compile_v2_bucket_core(
        &self,
        bucket_idx: usize,
        domain: &[u8],
        artifact_uuid: [u8; 16],
        max_chunk_bytes: usize,
        raw_tuples: bool,
    ) -> Result<CompiledBucketRawOutput, &'static str> {
        if self.factored.released {
            return Err("slice ref hasher already released");
        }
        if !self.factored.prepared {
            return Err("factored slice compiler has not been prepared");
        }
        if bucket_idx >= BUCKET_COUNT {
            return Err("office_bucket out of bounds");
        }
        if artifact_uuid == [0u8; 16] {
            return Err("artifact_candidate_id must be non-nil");
        }
        let entries = {
            let mut guard = self
                .factored
                .prepared_buckets
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            guard
                .get_mut(bucket_idx)
                .and_then(Option::take)
                .ok_or("office_bucket already compiled")?
        };
        if entries.is_empty() {
            return Ok((Vec::new(), Vec::new(), 0, 0, 0));
        }

        let budget = max_chunk_bytes.max(256);
        let mut dict_writer = CopyChunkWriter::new(budget, raw_tuples);
        let mut dict_rows = 0i64;
        let mut scratch: Vec<i32> = Vec::new();
        let mut slot_map = NetSlotMap::new(self.factored.dense_net_cap);
        let mut office_ids_by_slot: Vec<Vec<i32>> = Vec::new();
        let mut net_order: Vec<(u32, u32)> = Vec::new();

        // Entries are sorted by rank ascending and each office's resolved network_ids are
        // strictly increasing and deduplicated, so scattering office_ids directly into
        // per-network vectors preserves strictly ascending order without sorting all edges.
        let mut prev_rank: Option<u32> = None;
        let mut cursor = 0usize;
        while cursor < entries.len() {
            let rank = entries[cursor].0;
            debug_assert!(prev_rank.is_none_or(|prev| rank > prev));
            prev_rank = Some(rank);
            let start = cursor;
            while cursor < entries.len() && entries[cursor].0 == rank {
                cursor += 1;
            }
            let net_ids = resolve_office_networks(
                &entries[start..cursor],
                &self.factored.sets,
                &mut scratch,
            )?;
            debug_assert!(net_ids.windows(2).all(|w| w[0] < w[1]));
            let old_id = self.v2_sorted_ids[rank as usize] as usize;
            let key_bytes = self.interner.key_slice(old_id);
            let office_id = (rank + 1) as i32;
            append_dict_row(&mut dict_writer, office_id, key_bytes, net_ids);
            dict_rows += 1;

            for &net_id in net_ids {
                let slot =
                    slot_map.get_or_insert(net_id as u32, &mut office_ids_by_slot, &mut net_order);
                office_ids_by_slot[slot].push(office_id);
            }
        }
        let dict_chunks = dict_writer.finish();
        drop(entries);
        drop(slot_map);
        drop(scratch);

        net_order.sort_unstable_by_key(|&(net_u32, _)| net_u32);

        let v2_sorted_ids = &self.v2_sorted_ids;
        let interner = &self.interner;
        let mut domain_hasher = Sha256::new();
        domain_hasher.update(domain);
        let mut ref_writer = CopyChunkWriter::new(budget, raw_tuples);
        let mut slice_count = 0i64;
        let mut edge_count = 0i64;

        if raw_tuples {
            // Concurrent bucket callers parallelize across buckets; reuse the domain-prefixed
            // hasher state per slice and free each office_ids vector as its row is encoded.
            for &(net_u32, slot_u32) in &net_order {
                let office_ids = std::mem::take(&mut office_ids_by_slot[slot_u32 as usize]);
                let mut hasher = domain_hasher.clone();
                for &office_id in &office_ids {
                    let rank = (office_id as u32).wrapping_sub(1) as usize;
                    let old_id = v2_sorted_ids[rank] as usize;
                    let key_bytes = interner.key_slice(old_id);
                    hasher.update((key_bytes.len() as u32).to_be_bytes());
                    hasher.update(key_bytes);
                }
                let digest = hasher.finalize();
                let row_count = office_ids.len() as i64;
                let slice_id = deterministic_slice_uuid_v2(
                    &artifact_uuid,
                    net_u32 as i32,
                    bucket_idx as i32,
                    &digest,
                );
                let content_sha256 = hex_digest(&digest);
                append_ref_row(
                    &mut ref_writer,
                    RefRowInput {
                        network_id: net_u32 as i32,
                        office_bucket: bucket_idx as i32,
                        artifact_uuid: &artifact_uuid,
                        slice_id: &slice_id,
                        row_count,
                        content_sha256: &content_sha256,
                        office_ids: &office_ids,
                    },
                );
                slice_count += 1;
                edge_count += row_count;
            }
        } else {
            struct CompiledBucketRow {
                network_id: i32,
                slice_id: [u8; 16],
                row_count: i64,
                content_sha256: String,
                slot_u32: u32,
            }

            for order_chunk in net_order.chunks(256) {
                let built_rows: Vec<CompiledBucketRow> = order_chunk
                    .par_iter()
                    .map(|&(net_u32, slot_u32)| {
                        let office_ids = &office_ids_by_slot[slot_u32 as usize];
                        let mut hasher = domain_hasher.clone();
                        for &office_id in office_ids {
                            let rank = (office_id as u32).wrapping_sub(1) as usize;
                            let old_id = v2_sorted_ids[rank] as usize;
                            let key_bytes = interner.key_slice(old_id);
                            hasher.update((key_bytes.len() as u32).to_be_bytes());
                            hasher.update(key_bytes);
                        }
                        let digest = hasher.finalize();
                        let row_count = office_ids.len() as i64;
                        let slice_id = deterministic_slice_uuid_v2(
                            &artifact_uuid,
                            net_u32 as i32,
                            bucket_idx as i32,
                            &digest,
                        );
                        CompiledBucketRow {
                            network_id: net_u32 as i32,
                            slice_id,
                            row_count,
                            content_sha256: hex_digest(&digest),
                            slot_u32,
                        }
                    })
                    .collect();
                for row in &built_rows {
                    let office_ids = std::mem::take(&mut office_ids_by_slot[row.slot_u32 as usize]);
                    append_ref_row(
                        &mut ref_writer,
                        RefRowInput {
                            network_id: row.network_id,
                            office_bucket: bucket_idx as i32,
                            artifact_uuid: &artifact_uuid,
                            slice_id: &row.slice_id,
                            row_count: row.row_count,
                            content_sha256: &row.content_sha256,
                            office_ids: &office_ids,
                        },
                    );
                    slice_count += 1;
                    edge_count += row.row_count;
                }
            }
        }
        let ref_chunks = ref_writer.finish();

        Ok((dict_chunks, ref_chunks, dict_rows, slice_count, edge_count))
    }

    pub fn release_v2_factored_inner(&mut self) {
        self.finished = true;
        self.factored.released = true;
        self.v2_sorted_ids = Vec::new();
        self.clear_flat_v2_outputs();
        self.interner = KeyInterner::default();
        self.factored.office_shard_streams = Vec::new();
        self.factored.key_buckets = Vec::new();
        self.factored.sets = Vec::new();
        self.factored.dense_net_cap = 0;
        self.factored.buckets = (0..BUCKET_COUNT).map(|_| Vec::new()).collect();
        *self
            .factored
            .prepared_buckets
            .get_mut()
            .unwrap_or_else(|err| err.into_inner()) = Vec::new();
        self.factored.bucket_edge_counts = [0; BUCKET_COUNT];
        self.factored.total_membership_rows = 0;
        self.factored.invalid_memberships = 0;
        self.factored.invalid_location_keys = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fhir_typed_mapping::{FactoredNetworkSetInterner, TypedHyperedgeMapper};

    fn encode_set_dict_stream(sets: &[(i32, &[i32])]) -> Vec<u8> {
        let mut out = Vec::new();
        push_copy_header(&mut out);
        for &(set_id, ids) in sets {
            out.extend_from_slice(&2i16.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&set_id.to_be_bytes());
            encode_pg_i32_array(&mut out, ids);
        }
        push_copy_trailer(&mut out);
        out
    }

    fn encode_factored_offices_stream(rows: &[(&str, i32)]) -> Vec<u8> {
        let mut out = Vec::new();
        push_copy_header(&mut out);
        for &(key, set_id) in rows {
            out.extend_from_slice(&2i16.to_be_bytes());
            out.extend_from_slice(&(key.len() as i32).to_be_bytes());
            out.extend_from_slice(key.as_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&set_id.to_be_bytes());
        }
        push_copy_trailer(&mut out);
        out
    }

    fn encode_flat_work_stream(rows: &[(i32, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        push_copy_header(&mut out);
        for &(net_id, key) in rows {
            let bucket = (Sha256::digest(key.as_bytes())[0] & 63) as i32;
            out.extend_from_slice(&3i16.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&net_id.to_be_bytes());
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&bucket.to_be_bytes());
            out.extend_from_slice(&(key.len() as i32).to_be_bytes());
            out.extend_from_slice(key.as_bytes());
        }
        push_copy_trailer(&mut out);
        out
    }

    fn decode_dict_chunks(chunks: &[Vec<u8>]) -> Vec<(i32, String, Vec<i32>)> {
        let mut rows = Vec::new();
        for chunk in chunks {
            let mut pos = 19usize;
            loop {
                let ncols = i16::from_be_bytes([chunk[pos], chunk[pos + 1]]);
                pos += 2;
                if ncols == -1 {
                    break;
                }
                assert_eq!(ncols, 3);
                assert_eq!(
                    i32::from_be_bytes(chunk[pos..pos + 4].try_into().unwrap()),
                    4
                );
                let oid = i32::from_be_bytes(chunk[pos + 4..pos + 8].try_into().unwrap());
                pos += 8;
                let klen = i32::from_be_bytes(chunk[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let key = std::str::from_utf8(&chunk[pos..pos + klen])
                    .unwrap()
                    .to_string();
                pos += klen;
                let alen = i32::from_be_bytes(chunk[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let mut ids = Vec::new();
                decode_pg_int4_array(&chunk[pos..pos + alen], &mut ids).unwrap();
                pos += alen;
                rows.push((oid, key, ids));
            }
            assert_eq!(pos, chunk.len());
        }
        rows
    }

    type DecodedRefRow = (i32, i32, [u8; 16], i64, String, Vec<i32>);

    fn decode_ref_chunks(chunks: &[Vec<u8>]) -> Vec<DecodedRefRow> {
        let mut rows = Vec::new();
        for chunk in chunks {
            let mut pos = 19usize;
            loop {
                let ncols = i16::from_be_bytes([chunk[pos], chunk[pos + 1]]);
                pos += 2;
                if ncols == -1 {
                    break;
                }
                assert_eq!(ncols, 7);
                let net_id = i32::from_be_bytes(chunk[pos + 4..pos + 8].try_into().unwrap());
                pos += 8;
                let bucket = i32::from_be_bytes(chunk[pos + 4..pos + 8].try_into().unwrap());
                pos += 8;
                pos += 20; // artifact_uuid
                let slice_id: [u8; 16] = chunk[pos + 4..pos + 20].try_into().unwrap();
                pos += 20;
                let row_count = i64::from_be_bytes(chunk[pos + 4..pos + 12].try_into().unwrap());
                pos += 12;
                let dlen = i32::from_be_bytes(chunk[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let digest = std::str::from_utf8(&chunk[pos..pos + dlen])
                    .unwrap()
                    .to_string();
                pos += dlen;
                let alen = i32::from_be_bytes(chunk[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let mut ids = Vec::new();
                decode_pg_int4_array(&chunk[pos..pos + alen], &mut ids).unwrap();
                pos += alen;
                rows.push((net_id, bucket, slice_id, row_count, digest, ids));
            }
            assert_eq!(pos, chunk.len());
        }
        rows
    }

    #[test]
    fn factored_v2_bucket_compiler_matches_flat_v2_bit_for_bit() {
        let domain = b"network-office-slice-v1\0";
        let artifact = [0x42u8; 16];
        let set_stream = encode_set_dict_stream(&[(1, &[10, 20]), (2, &[20, 30])]);
        let office_stream = encode_factored_offices_stream(&[
            ("loc-z", 1),
            ("loc-a", 1),
            ("loc-a", 2), // overlapping sets on same location_key -> [10, 20, 30]
            ("loc-b", 2),
        ]);
        let mut factored = NetworkSliceRefHasher::new_inner();
        for piece in set_stream.chunks(7) {
            factored.feed_network_set_dict_bytes_inner(piece).unwrap();
        }
        for piece in office_stream.chunks(5) {
            factored.feed_factored_office_bytes_inner(piece).unwrap();
        }
        let (distinct_edges, matched_locs) = factored.prepare_v2_factored_inner().unwrap();
        assert_eq!((distinct_edges, matched_locs), (7, 3));

        let mut f_dict = Vec::new();
        let mut f_refs = Vec::new();
        let mut total_slices = 0i64;
        let mut total_edges = 0i64;
        for b in 0..BUCKET_COUNT {
            let (dc, rc, sc, ec) = factored
                .compile_v2_bucket_inner(b, domain, artifact, 1)
                .unwrap();
            f_dict.extend(decode_dict_chunks(&dc));
            f_refs.extend(decode_ref_chunks(&rc));
            total_slices += sc;
            total_edges += ec;
        }
        factored.release_v2_factored_inner();
        assert_eq!(total_edges, distinct_edges);

        // Compare against flat finish_v2 over the exact expanded distinct pairs.
        let flat_payload = encode_flat_work_stream(&[
            (10, "loc-z"),
            (20, "loc-z"),
            (10, "loc-a"),
            (20, "loc-a"),
            (30, "loc-a"),
            (20, "loc-b"),
            (30, "loc-b"),
        ]);
        let mut flat = NetworkSliceRefHasher::new_inner();
        flat.feed_bytes_inner(&flat_payload).unwrap();
        let (flat_slices, flat_edges) = flat.finish_v2_inner(domain, artifact).unwrap();
        assert_eq!((total_slices, total_edges), (flat_slices, flat_edges));

        let mut flat_dict_chunks = Vec::new();
        while let Some(c) = flat.take_v2_dict_copy_chunk_inner(1).unwrap() {
            flat_dict_chunks.push(c);
        }
        let mut flat_ref_chunks = Vec::new();
        while let Some(c) = flat.take_v2_ref_copy_chunk_inner(1).unwrap() {
            flat_ref_chunks.push(c);
        }
        let mut e_dict = decode_dict_chunks(&flat_dict_chunks);
        let mut e_refs = decode_ref_chunks(&flat_ref_chunks);
        f_dict.sort_unstable();
        e_dict.sort_unstable();
        f_refs.sort_unstable();
        e_refs.sort_unstable();
        assert_eq!(f_dict, e_dict);
        assert_eq!(f_refs, e_refs);
    }

    #[test]
    fn factored_hyperedge_mapper_matches_flat_totals_and_merges_office_sets() {
        let mut interner = FactoredNetworkSetInterner::new_inner();
        let mut mapper = TypedHyperedgeMapper::new_inner("gen-1".to_string());
        let loc_a = [0x11u8; 16];
        let loc_b = [0x22u8; 16];

        // Approved bindings: net0 -> 100, net1 -> 200, net2 -> 100 (duplicate canonical net!)
        let mut approved = Vec::new();
        push_copy_header(&mut approved);
        for (k, id) in [("n0", 100i32), ("n1", 200), ("n2", 100)] {
            approved.extend_from_slice(&2i16.to_be_bytes());
            approved.extend_from_slice(&(k.len() as i32).to_be_bytes());
            approved.extend_from_slice(k.as_bytes());
            approved.extend_from_slice(&4i32.to_be_bytes());
            approved.extend_from_slice(&id.to_be_bytes());
        }
        push_copy_trailer(&mut approved);
        mapper.feed_approved_inner(&approved).unwrap();
        mapper.finish_approved_inner().unwrap();

        // Matched offices: only (1234567893, loc_a) matches; loc_b is unmatched.
        let mut offices = Vec::new();
        push_copy_header(&mut offices);
        offices.extend_from_slice(&2i16.to_be_bytes());
        offices.extend_from_slice(&10i32.to_be_bytes());
        offices.extend_from_slice(b"1234567893");
        offices.extend_from_slice(&16i32.to_be_bytes());
        offices.extend_from_slice(&loc_a);
        push_copy_trailer(&mut offices);
        mapper.feed_offices_inner(&offices).unwrap();
        mapper.finish_offices_inner().unwrap();

        // Dictionaries: networks [n0, n1, n2, unapp], locations [loc_a, loc_b],
        // net_sets: 0 -> [0, 3] (1 app + 1 unapp), 1 -> [1, 2] (2 app -> [100, 200])
        // loc_sets: 0 -> [0, 1] (1 matched + 1 unmatched)
        let mut nets = Vec::new();
        push_copy_header(&mut nets);
        for (seq, k) in [(0i32, "n0"), (1, "n1"), (2, "n2"), (3, "unapp")] {
            nets.extend_from_slice(&2i16.to_be_bytes());
            nets.extend_from_slice(&4i32.to_be_bytes());
            nets.extend_from_slice(&seq.to_be_bytes());
            nets.extend_from_slice(&(k.len() as i32).to_be_bytes());
            nets.extend_from_slice(k.as_bytes());
        }
        push_copy_trailer(&mut nets);
        mapper.feed_dictionary_inner("networks", &nets).unwrap();

        let mut locs = Vec::new();
        push_copy_header(&mut locs);
        for (seq, rid, uuid) in [(0i32, "L0", loc_a), (1, "L1", loc_b)] {
            locs.extend_from_slice(&3i16.to_be_bytes());
            locs.extend_from_slice(&4i32.to_be_bytes());
            locs.extend_from_slice(&seq.to_be_bytes());
            locs.extend_from_slice(&(rid.len() as i32).to_be_bytes());
            locs.extend_from_slice(rid.as_bytes());
            locs.extend_from_slice(&16i32.to_be_bytes());
            locs.extend_from_slice(&uuid);
        }
        push_copy_trailer(&mut locs);
        mapper.feed_dictionary_inner("locations", &locs).unwrap();

        let encode_i64_arr = |out: &mut Vec<u8>, vals: &[i64]| {
            let len = (20 + 12 * vals.len()) as i32;
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
            out.extend_from_slice(&0i32.to_be_bytes());
            out.extend_from_slice(&20i32.to_be_bytes());
            out.extend_from_slice(&(vals.len() as i32).to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
            for &v in vals {
                out.extend_from_slice(&8i32.to_be_bytes());
                out.extend_from_slice(&v.to_be_bytes());
            }
        };

        let mut net_sets = Vec::new();
        push_copy_header(&mut net_sets);
        for (sid, seqs, mults) in [
            (0i32, &[0i32, 3][..], &[2i64, 1][..]),
            (1, &[1, 2][..], &[1, 1][..]),
        ] {
            net_sets.extend_from_slice(&3i16.to_be_bytes());
            net_sets.extend_from_slice(&4i32.to_be_bytes());
            net_sets.extend_from_slice(&sid.to_be_bytes());
            encode_pg_i32_array(&mut net_sets, seqs);
            encode_i64_arr(&mut net_sets, mults);
        }
        push_copy_trailer(&mut net_sets);
        mapper
            .feed_dictionary_inner("network_sets", &net_sets)
            .unwrap();

        let mut loc_sets = Vec::new();
        push_copy_header(&mut loc_sets);
        loc_sets.extend_from_slice(&3i16.to_be_bytes());
        loc_sets.extend_from_slice(&4i32.to_be_bytes());
        loc_sets.extend_from_slice(&0i32.to_be_bytes());
        encode_pg_i32_array(&mut loc_sets, &[0, 1]);
        encode_i64_arr(&mut loc_sets, &[1, 1]);
        push_copy_trailer(&mut loc_sets);
        mapper
            .feed_dictionary_inner("location_sets", &loc_sets)
            .unwrap();
        mapper.finish_dictionaries_inner().unwrap();

        // Two roles on same (1234567893, loc_a): role1 uses net_set 0 (net 100), role2 uses net_set 1 (nets 100, 200)
        let mut roles = Vec::new();
        push_copy_header(&mut roles);
        for (rid, nsid) in [("R1", 0i32), ("R2", 1)] {
            roles.extend_from_slice(&5i16.to_be_bytes());
            roles.extend_from_slice(&10i32.to_be_bytes());
            roles.extend_from_slice(b"1234567893");
            roles.extend_from_slice(&1i32.to_be_bytes());
            roles.push(0u8);
            roles.extend_from_slice(&(rid.len() as i32).to_be_bytes());
            roles.extend_from_slice(rid.as_bytes());
            roles.extend_from_slice(&4i32.to_be_bytes());
            roles.extend_from_slice(&nsid.to_be_bytes());
            roles.extend_from_slice(&4i32.to_be_bytes());
            roles.extend_from_slice(&0i32.to_be_bytes());
        }
        push_copy_trailer(&mut roles);
        mapper.feed_roles_factored_inner(&roles).unwrap();
        mapper.finish_roles_factored_chunk_inner().unwrap();
        let office_count = mapper.finish_factored_inner(&mut interner).unwrap();
        // Net 100 appears twice (roles R1 & R2) and net 200 once (role R2), yielding two uniform-count rows.
        assert_eq!(office_count, 2);
        assert_eq!(interner.set_count_inner(), 2);
        // Role1: 1 app * 1 matched = 1 mapped (refs 2*1=2), 1 app * 1 unmatched = 1 (refs 2), 1 unapp * 2 locs = 2 (refs 1*2=2)
        // Role2: 2 app * 1 matched = 2 mapped (refs 2), 2 app * 1 unmatched = 2 (refs 2), 0 unapp
        assert_eq!(mapper.totals.mapped_pair_rows, 3);
        assert_eq!(mapper.totals.mapped_reference_rows, 4);
        assert_eq!(mapper.totals.unmatched_office_pair_rows, 3);
        assert_eq!(mapper.totals.unapproved_pair_rows, 2);

        let chunk = mapper
            .take_factored_office_copy_chunk_inner(4096)
            .unwrap()
            .unwrap();
        assert!(mapper
            .take_factored_office_copy_chunk_inner(4096)
            .unwrap()
            .is_none());
        let mut emitted_rows = Vec::new();
        let mut pos = 19usize;
        while i16::from_be_bytes([chunk[pos], chunk[pos + 1]]) == 5 {
            pos += 2;
            pos += 4 + 3; // "npi"
            pos += 4 + 10; // "1234567893"
            pos += 4 + 16; // loc_a
            let set_id = i32::from_be_bytes(chunk[pos + 4..pos + 8].try_into().unwrap());
            pos += 8;
            let rows = i64::from_be_bytes(chunk[pos + 4..pos + 12].try_into().unwrap());
            pos += 12;
            emitted_rows.push((set_id, rows));
        }
        assert_eq!(emitted_rows, vec![(1, 1), (2, 2)]);

        let set_chunk = interner
            .take_set_dict_copy_chunk_inner(4096)
            .unwrap()
            .unwrap();
        let mut emitted_sets = Vec::new();
        let mut spos = 19usize;
        while i16::from_be_bytes([set_chunk[spos], set_chunk[spos + 1]]) == 2 {
            spos += 2;
            let out_sid = i32::from_be_bytes(set_chunk[spos + 4..spos + 8].try_into().unwrap());
            spos += 8;
            let alen = i32::from_be_bytes(set_chunk[spos..spos + 4].try_into().unwrap()) as usize;
            spos += 4;
            let mut out_ids = Vec::new();
            decode_pg_int4_array(&set_chunk[spos..spos + alen], &mut out_ids).unwrap();
            spos += alen;
            emitted_sets.push((out_sid, out_ids));
        }
        assert_eq!(emitted_sets, vec![(1, vec![200]), (2, vec![100])]);
    }

    fn encode_checked_office_stream(rows: &[(Option<&str>, i32, i64)]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"PGCOPY\n\xff\r\n\x00");
        out.extend_from_slice(&0u32.to_be_bytes());
        out.extend_from_slice(&0u32.to_be_bytes());
        for &(key, set_id, membership_rows) in rows {
            out.extend_from_slice(&3i16.to_be_bytes());
            match key {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(k) => {
                    out.extend_from_slice(&(k.len() as i32).to_be_bytes());
                    out.extend_from_slice(k.as_bytes());
                }
            }
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&set_id.to_be_bytes());
            out.extend_from_slice(&8i32.to_be_bytes());
            out.extend_from_slice(&membership_rows.to_be_bytes());
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    #[test]
    fn checked_factored_stream_tracks_invalid_rows_and_matches_unchecked_buckets() {
        let mut checked = NetworkSliceRefHasher::new_inner();
        let set_stream = encode_set_dict_stream(&[(1, &[10, 20]), (2, &[30])]);
        checked
            .feed_network_set_dict_bytes_inner(&set_stream)
            .unwrap();
        let bad_rows = encode_checked_office_stream(&[
            (Some("loc_a"), 1, 2),
            (None, 1, 3),
            (Some("loc_b"), 99, 5),
            (Some(""), 2, 7),
            (Some(&"x".repeat(65)), 2, 11),
            (Some("loc_c"), 2, 1),
        ]);
        checked
            .feed_factored_office_checked_bytes_inner(&bad_rows)
            .unwrap();
        assert_eq!(checked.factored_binding_check_totals_inner(), (29, 8, 18));

        let net_ids: Vec<i32> = (1..=300).collect();
        let set_entries: Vec<(i32, &[i32])> = net_ids
            .iter()
            .enumerate()
            .map(|(idx, _)| ((idx + 1) as i32, &net_ids[idx..idx + 1]))
            .collect();
        let many_sets = encode_set_dict_stream(&set_entries);
        let keys: Vec<String> = (0..300).map(|i| format!("key_{i:04}")).collect();
        let mut checked_many = NetworkSliceRefHasher::new_inner();
        let mut plain_many = NetworkSliceRefHasher::new_inner();
        checked_many
            .feed_network_set_dict_bytes_inner(&many_sets)
            .unwrap();
        plain_many
            .feed_network_set_dict_bytes_inner(&many_sets)
            .unwrap();
        let checked_stream = encode_checked_office_stream(
            &(0..300)
                .map(|i| (Some(keys[i].as_str()), (i + 1) as i32, 1i64))
                .collect::<Vec<_>>(),
        );
        let plain_stream = encode_factored_offices_stream(
            &(0..300)
                .map(|i| (keys[i].as_str(), (i + 1) as i32))
                .collect::<Vec<_>>(),
        );
        checked_many
            .feed_factored_office_checked_bytes_inner(&checked_stream)
            .unwrap();
        plain_many
            .feed_factored_office_bytes_inner(&plain_stream)
            .unwrap();
        assert_eq!(
            checked_many.factored_binding_check_totals_inner(),
            (300, 0, 0)
        );
        assert_eq!(
            checked_many.prepare_v2_factored_inner().unwrap(),
            plain_many.prepare_v2_factored_inner().unwrap()
        );
        let domain = b"network-office-slice-v1\0";
        let artifact = [7u8; 16];
        for b in 0..BUCKET_COUNT {
            assert_eq!(
                checked_many
                    .compile_v2_bucket_inner(b, domain, artifact, 4096)
                    .unwrap(),
                plain_many
                    .compile_v2_bucket_inner(b, domain, artifact, 4096)
                    .unwrap()
            );
        }
        let mut single_bucket = NetworkSliceRefHasher::new_inner();
        let all_nets: Vec<i32> = (1..=300).collect();
        let single_set_stream = encode_set_dict_stream(&[(1, &all_nets)]);
        single_bucket
            .feed_network_set_dict_bytes_inner(&single_set_stream)
            .unwrap();
        let single_key_stream = encode_checked_office_stream(&[(Some("shared_loc"), 1, 300)]);
        single_bucket
            .feed_factored_office_checked_bytes_inner(&single_key_stream)
            .unwrap();
        assert_eq!(
            single_bucket.factored_binding_check_totals_inner(),
            (300, 0, 0)
        );
        assert_eq!(single_bucket.prepare_v2_factored_inner().unwrap(), (300, 1));
        let mut expected_hasher = Sha256::new();
        expected_hasher.update(domain);
        expected_hasher.update((10u32).to_be_bytes());
        expected_hasher.update(b"shared_loc");
        let expected_digest = expected_hasher.finalize();
        let expected_hex = hex_digest(&expected_digest);
        let shared_bucket = (Sha256::digest(b"shared_loc")[0] & 63) as usize;
        let (_dict_chunks, ref_chunks, slice_count, edge_count) = single_bucket
            .compile_v2_bucket_inner(shared_bucket, domain, artifact, 1024 * 1024)
            .unwrap();
        assert_eq!((slice_count, edge_count), (300, 300));
        let ref_blob: Vec<u8> = ref_chunks.into_iter().flatten().collect();
        let mut rpos = 19usize;
        let mut seen_nets = Vec::new();
        while i16::from_be_bytes([ref_blob[rpos], ref_blob[rpos + 1]]) == 7 {
            rpos += 2;
            let net_id = i32::from_be_bytes(ref_blob[rpos + 4..rpos + 8].try_into().unwrap());
            rpos += 8;
            let bucket_id = i32::from_be_bytes(ref_blob[rpos + 4..rpos + 8].try_into().unwrap());
            rpos += 8;
            rpos += 4 + 16; // artifact_uuid
            let slice_uuid = &ref_blob[rpos + 4..rpos + 20];
            rpos += 20;
            let row_cnt = i64::from_be_bytes(ref_blob[rpos + 4..rpos + 12].try_into().unwrap());
            rpos += 12;
            let dlen = i32::from_be_bytes(ref_blob[rpos..rpos + 4].try_into().unwrap()) as usize;
            rpos += 4;
            let got_hex = std::str::from_utf8(&ref_blob[rpos..rpos + dlen]).unwrap();
            rpos += dlen;
            let alen = i32::from_be_bytes(ref_blob[rpos..rpos + 4].try_into().unwrap()) as usize;
            rpos += 4 + alen;
            assert_eq!(bucket_id, shared_bucket as i32);
            assert_eq!(row_cnt, 1);
            assert_eq!(got_hex, expected_hex);
            let want_uuid =
                deterministic_slice_uuid_v2(&artifact, net_id, bucket_id, &expected_digest);
            assert_eq!(slice_uuid, &want_uuid);
            seen_nets.push(net_id);
        }
        assert_eq!(seen_nets, all_nets);
    }

    #[test]
    fn concurrent_raw_bucket_compile_matches_serial_and_rejects_double_compile() {
        let domain = b"network-slice-v1\0";
        let artifact = [9u8; 16];
        let set_stream = encode_set_dict_stream(&[(1, &[10, 20]), (2, &[20, 30, 40])]);
        let keys: Vec<String> = (0..400).map(|idx| format!("loc_par_{idx:04}")).collect();
        let rows: Vec<(&str, i32)> = keys
            .iter()
            .enumerate()
            .map(|(idx, key)| (key.as_str(), if idx % 2 == 0 { 1 } else { 2 }))
            .collect();
        let office_stream = encode_factored_offices_stream(&rows);

        let mut serial = NetworkSliceRefHasher::new_inner();
        serial
            .feed_network_set_dict_bytes_inner(&set_stream)
            .unwrap();
        serial
            .feed_factored_office_bytes_inner(&office_stream)
            .unwrap();
        let (ser_edges, ser_locs) = serial.prepare_v2_factored_inner().unwrap();

        let mut parallel = NetworkSliceRefHasher::new_inner();
        assert!(parallel.v2_bucket_edge_counts_inner().is_err());
        parallel
            .feed_network_set_dict_bytes_inner(&set_stream)
            .unwrap();
        parallel
            .feed_factored_office_bytes_inner(&office_stream)
            .unwrap();
        let (par_edges, par_locs) = parallel.prepare_v2_factored_inner().unwrap();
        assert_eq!((par_edges, par_locs), (ser_edges, ser_locs));
        let edge_counts = parallel.v2_bucket_edge_counts_inner().unwrap();
        assert_eq!(edge_counts.len(), BUCKET_COUNT);
        assert_eq!(edge_counts.iter().sum::<i64>(), par_edges);

        type BucketTestOutput = (usize, Vec<u8>, Vec<u8>, i64, i64, i64);
        let next_bucket = std::sync::atomic::AtomicUsize::new(0);
        let collected: Mutex<Vec<BucketTestOutput>> = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..6 {
                scope.spawn(|| loop {
                    let idx = next_bucket.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if idx >= BUCKET_COUNT {
                        break;
                    }
                    let (dict_raw, ref_raw, dict_rows, slices, edges) = parallel
                        .compile_v2_bucket_raw_inner(idx, domain, artifact, 512)
                        .unwrap();
                    let dict_flat: Vec<u8> = dict_raw.into_iter().flatten().collect();
                    let ref_flat: Vec<u8> = ref_raw.into_iter().flatten().collect();
                    collected
                        .lock()
                        .unwrap()
                        .push((idx, dict_flat, ref_flat, dict_rows, slices, edges));
                });
            }
        });
        assert!(parallel
            .compile_v2_bucket_raw_inner(0, domain, artifact, 512)
            .is_err());

        let mut results = collected.into_inner().unwrap();
        results.sort_by_key(|entry| entry.0);
        assert_eq!(results.len(), BUCKET_COUNT);
        let mut total_dict_rows = 0i64;
        for (idx, dict_raw, ref_raw, dict_rows, par_slices, par_bucket_edges) in results {
            let (ser_dict, ser_ref, ser_slices, ser_bucket_edges) = serial
                .compile_v2_bucket_inner(idx, domain, artifact, 1024 * 1024)
                .unwrap();
            assert_eq!(
                (par_slices, par_bucket_edges),
                (ser_slices, ser_bucket_edges)
            );
            assert_eq!(par_bucket_edges, edge_counts[idx]);
            total_dict_rows += dict_rows;
            if ser_slices == 0 {
                assert!(dict_raw.is_empty() && ref_raw.is_empty() && dict_rows == 0);
            } else {
                let mut wrapped_dict = Vec::new();
                push_copy_header(&mut wrapped_dict);
                wrapped_dict.extend_from_slice(&dict_raw);
                push_copy_trailer(&mut wrapped_dict);
                assert_eq!(
                    wrapped_dict,
                    ser_dict.into_iter().flatten().collect::<Vec<u8>>()
                );

                let mut wrapped_ref = Vec::new();
                push_copy_header(&mut wrapped_ref);
                wrapped_ref.extend_from_slice(&ref_raw);
                push_copy_trailer(&mut wrapped_ref);
                assert_eq!(
                    wrapped_ref,
                    ser_ref.into_iter().flatten().collect::<Vec<u8>>()
                );
            }
        }
        assert_eq!(total_dict_rows, ser_locs);
        parallel.release_v2_factored_inner();
        assert!(parallel.v2_bucket_edge_counts_inner().is_err());
    }

    #[test]
    fn sparse_and_boundary_network_ids_match_flat_v2_and_emission_order() {
        let domain = b"network-office-slice-v1\0";
        let artifact = [0x55u8; 16];
        let boundary_dense = (DENSE_NET_SLOT_LIMIT - 1) as i32;
        let boundary_sparse = DENSE_NET_SLOT_LIMIT as i32;
        // "loc-b" and "loc_shared" both hash to bucket 2, with "loc-b" < "loc_shared" bytewise.
        // Assign set1 (higher network IDs) to "loc-b" and set2 (lower network ID) to "loc_shared"
        // so first-seen network order inside bucket 2 is non-ascending, testing deterministic sort.
        let cases: &[(&[i32], &[i32], bool)] = &[
            (&[boundary_dense], &[1, boundary_dense], true),
            (&[boundary_sparse], &[1, boundary_sparse], false),
            (&[boundary_sparse, i32::MAX], &[1, boundary_sparse], false),
            (
                &[1_000_000_007, i32::MAX],
                &[500_000_001, 1_000_000_007],
                false,
            ),
        ];

        for &(set1, set2, expect_dense) in cases {
            let set_stream = encode_set_dict_stream(&[(1, set1), (2, set2)]);
            let office_stream = encode_factored_offices_stream(&[
                ("loc_shared", 2),
                ("loc-b", 1),
                ("loc_shared", 1),
                ("loc-alpha", 2),
            ]);
            let mut factored = NetworkSliceRefHasher::new_inner();
            factored
                .feed_network_set_dict_bytes_inner(&set_stream)
                .unwrap();
            factored
                .feed_factored_office_bytes_inner(&office_stream)
                .unwrap();
            let (distinct_edges, matched_locs) = factored.prepare_v2_factored_inner().unwrap();
            assert_eq!(matched_locs, 3);
            assert_eq!(factored.factored.dense_net_cap > 0, expect_dense);

            let mut factored_raw = NetworkSliceRefHasher::new_inner();
            factored_raw
                .feed_network_set_dict_bytes_inner(&set_stream)
                .unwrap();
            factored_raw
                .feed_factored_office_bytes_inner(&office_stream)
                .unwrap();
            assert_eq!(
                factored_raw.prepare_v2_factored_inner().unwrap(),
                (distinct_edges, matched_locs)
            );

            let mut f_dict = Vec::new();
            let mut f_refs = Vec::new();
            let mut total_slices = 0i64;
            let mut total_edges = 0i64;
            let mut saw_multi_office_bucket = false;
            for b in 0..BUCKET_COUNT {
                let (dc, rc, sc, ec) = factored
                    .compile_v2_bucket_inner(b, domain, artifact, 1)
                    .unwrap();
                let (rdc, rrc, _rrows, rsc, rec) = factored_raw
                    .compile_v2_bucket_raw_inner(b, domain, artifact, 1)
                    .unwrap();
                assert_eq!((rsc, rec), (sc, ec));
                let decoded_dict = decode_dict_chunks(&dc);
                let decoded_refs = decode_ref_chunks(&rc);
                if decoded_dict.len() >= 2 {
                    saw_multi_office_bucket = true;
                }
                assert!(decoded_refs
                    .windows(2)
                    .all(|w| (w[0].0 as u32) < (w[1].0 as u32)));
                for row in &decoded_refs {
                    assert!(row.5.windows(2).all(|w| w[0] < w[1]));
                }
                if sc > 0 {
                    let mut wrapped_dict = Vec::new();
                    push_copy_header(&mut wrapped_dict);
                    wrapped_dict.extend(rdc.into_iter().flatten());
                    push_copy_trailer(&mut wrapped_dict);
                    assert_eq!(decode_dict_chunks(&[wrapped_dict]), decoded_dict);

                    let mut wrapped_ref = Vec::new();
                    push_copy_header(&mut wrapped_ref);
                    wrapped_ref.extend(rrc.into_iter().flatten());
                    push_copy_trailer(&mut wrapped_ref);
                    assert_eq!(decode_ref_chunks(&[wrapped_ref]), decoded_refs);
                }
                f_dict.extend(decoded_dict);
                f_refs.extend(decoded_refs);
                total_slices += sc;
                total_edges += ec;
            }
            assert!(saw_multi_office_bucket);
            assert_eq!(total_edges, distinct_edges);

            let mut flat_pairs = Vec::new();
            for &id in set1 {
                flat_pairs.push((id, "loc-b"));
                flat_pairs.push((id, "loc_shared"));
            }
            for &id in set2 {
                flat_pairs.push((id, "loc_shared"));
                flat_pairs.push((id, "loc-alpha"));
            }
            flat_pairs.sort_unstable();
            flat_pairs.dedup();
            let flat_payload = encode_flat_work_stream(&flat_pairs);
            let mut flat = NetworkSliceRefHasher::new_inner();
            flat.feed_bytes_inner(&flat_payload).unwrap();
            let (flat_slices, flat_edges) = flat.finish_v2_inner(domain, artifact).unwrap();
            assert_eq!((total_slices, total_edges), (flat_slices, flat_edges));

            let mut flat_dict_chunks = Vec::new();
            while let Some(c) = flat.take_v2_dict_copy_chunk_inner(1).unwrap() {
                flat_dict_chunks.push(c);
            }
            let mut flat_ref_chunks = Vec::new();
            while let Some(c) = flat.take_v2_ref_copy_chunk_inner(1).unwrap() {
                flat_ref_chunks.push(c);
            }
            let mut e_dict = decode_dict_chunks(&flat_dict_chunks);
            let mut e_refs = decode_ref_chunks(&flat_ref_chunks);
            f_dict.sort_unstable();
            e_dict.sort_unstable();
            f_refs.sort_unstable();
            e_refs.sort_unstable();
            assert_eq!(f_dict, e_dict);
            assert_eq!(f_refs, e_refs);
        }
    }

    #[test]
    fn net_slot_map_dense_promotes_to_sparse_without_losing_slots() {
        let mut slot_map = NetSlotMap::new(8);
        let mut states = Vec::new();
        let mut net_order = Vec::new();
        let s1 = slot_map.get_or_insert(3, &mut states, &mut net_order);
        let s2 = slot_map.get_or_insert(7, &mut states, &mut net_order);
        assert_eq!(slot_map.get_or_insert(3, &mut states, &mut net_order), s1);
        let s3 = slot_map.get_or_insert(999_999, &mut states, &mut net_order);
        assert_eq!(slot_map.get_or_insert(7, &mut states, &mut net_order), s2);
        assert_eq!(
            slot_map.get_or_insert(999_999, &mut states, &mut net_order),
            s3
        );
        assert_eq!(net_order, vec![(3, 0), (7, 1), (999_999, 2)]);
    }
}
