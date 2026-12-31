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
use crate::network_slice_hasher_factored_shards::FactoredOfficeShard;
use crate::network_slice_hasher_ref_digest::{merge_and_hash_v2_slice_refs, CompactRefDigestEntry};
use crate::network_stats::decode_pg_int4_array;
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Mutex;
use xxhash_rust::xxh3::xxh3_64;

const EMPTY_BUCKET_SLOT: u32 = u32::MAX;
const INITIAL_BUCKET_HASH_CAP: usize = 256;
const PARALLEL_MERGE_MIN_KEYS: usize = 4096;
const PARALLEL_MERGE_PARTITIONS: usize = 64;
const NO_BUCKET: u8 = u8::MAX;
const EMPTY_NET_SLOT: u32 = u32::MAX;
const DENSE_NET_SLOT_LIMIT: usize = 262_144;

#[derive(Default)]
pub(crate) struct BucketInterner {
    pub(crate) arena: Vec<u8>,
    pub(crate) offsets: Vec<u32>,
    hash_heads: Vec<u32>,
    next_in_chain: Vec<u32>,
}

impl BucketInterner {
    #[inline]
    pub(crate) fn key_count(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub(crate) fn key_slice(&self, id: usize) -> &[u8] {
        &self.arena[self.offsets[id] as usize..self.offsets[id + 1] as usize]
    }

    fn rehash(&mut self) {
        let new_cap = (self.hash_heads.len() * 2).max(INITIAL_BUCKET_HASH_CAP);
        let mask = new_cap - 1;
        let mut heads = vec![EMPTY_BUCKET_SLOT; new_cap];
        for id in 0..self.key_count() {
            let slot = (xxh3_64(self.key_slice(id)) as usize) & mask;
            self.next_in_chain[id] = heads[slot];
            heads[slot] = id as u32;
        }
        self.hash_heads = heads;
    }

    pub(crate) fn intern_with_hash(
        &mut self,
        key: &[u8],
        hash64: u64,
    ) -> Result<u32, &'static str> {
        if self.hash_heads.is_empty() {
            self.offsets.push(0);
            self.hash_heads
                .resize(INITIAL_BUCKET_HASH_CAP, EMPTY_BUCKET_SLOT);
        }
        let mask = self.hash_heads.len() - 1;
        let mut cursor = self.hash_heads[(hash64 as usize) & mask];
        while cursor != EMPTY_BUCKET_SLOT {
            let idx = cursor as usize;
            if self.key_slice(idx) == key {
                return Ok(cursor);
            }
            cursor = self.next_in_chain[idx];
        }
        let next_id = self.key_count();
        if next_id >= EMPTY_BUCKET_SLOT as usize {
            return Err("slice location key capacity exceeded");
        }
        let new_arena_len = self
            .arena
            .len()
            .checked_add(key.len())
            .ok_or("slice location key arena capacity exceeded")?;
        if new_arena_len > u32::MAX as usize {
            return Err("slice location key arena capacity exceeded");
        }
        if (next_id + 1) * 10 > self.hash_heads.len() * 7 {
            self.rehash();
        }
        let mask = self.hash_heads.len() - 1;
        let slot = (hash64 as usize) & mask;
        self.arena.extend_from_slice(key);
        self.offsets.push(new_arena_len as u32);
        self.next_in_chain.push(self.hash_heads[slot]);
        let id = next_id as u32;
        self.hash_heads[slot] = id;
        Ok(id)
    }

    pub(crate) fn drop_index(&mut self) {
        self.hash_heads = Vec::new();
        self.next_in_chain = Vec::new();
    }
}

pub(crate) struct BucketAccumulator {
    pub(crate) interner: BucketInterner,
    pub(crate) entries: Vec<(u32, u32)>,
    last_hash64: u64,
    last_id: u32,
}

impl Default for BucketAccumulator {
    fn default() -> Self {
        Self {
            interner: BucketInterner::default(),
            entries: Vec::new(),
            last_hash64: 0,
            last_id: EMPTY_BUCKET_SLOT,
        }
    }
}

impl BucketAccumulator {
    #[inline]
    pub(crate) fn insert_prehashed(
        &mut self,
        key: &[u8],
        hash64: u64,
        set_id: u32,
    ) -> Result<(), &'static str> {
        let key_id = if self.last_id != EMPTY_BUCKET_SLOT
            && self.last_hash64 == hash64
            && self.interner.key_slice(self.last_id as usize) == key
        {
            self.last_id
        } else {
            let id = self.interner.intern_with_hash(key, hash64)?;
            self.last_hash64 = hash64;
            self.last_id = id;
            id
        };
        self.entries.push((key_id, set_id));
        Ok(())
    }
}

pub(crate) struct PreparedFactoredBucket {
    pub(crate) sorted_arena: Vec<u8>,
    pub(crate) sorted_offsets: Vec<u32>,
    pub(crate) global_office_ids: Vec<i32>,
    pub(crate) entries: Vec<(u32, u32)>,
}

impl PreparedFactoredBucket {
    fn empty() -> Self {
        Self {
            sorted_arena: Vec::new(),
            sorted_offsets: Vec::new(),
            global_office_ids: Vec::new(),
            entries: Vec::new(),
        }
    }

    #[inline]
    pub(crate) fn key_count(&self) -> usize {
        self.sorted_offsets.len().saturating_sub(1)
    }

    #[inline]
    pub(crate) fn framed_slice(&self, local_rank: usize) -> &[u8] {
        &self.sorted_arena
            [self.sorted_offsets[local_rank] as usize..self.sorted_offsets[local_rank + 1] as usize]
    }

    #[inline]
    pub(crate) fn key_slice(&self, local_rank: usize) -> &[u8] {
        &self.framed_slice(local_rank)[4..]
    }

    fn partition_point(&self, splitter: &[u8]) -> usize {
        let mut lo = 0usize;
        let mut hi = self.key_count();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.key_slice(mid) < splitter {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

type PreparedBucketSlot = Option<PreparedFactoredBucket>;

#[derive(Default)]
pub(crate) struct CheckedTotals {
    pub(crate) total_membership_rows: i64,
    pub(crate) invalid_memberships: i64,
    pub(crate) invalid_location_keys: i64,
}

fn new_bucket_accumulators() -> Box<[Mutex<BucketAccumulator>; BUCKET_COUNT]> {
    let vec: Vec<Mutex<BucketAccumulator>> = (0..BUCKET_COUNT)
        .map(|_| Mutex::new(BucketAccumulator::default()))
        .collect();
    vec.into_boxed_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!())
}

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
    pub(crate) office_shards: Vec<Mutex<FactoredOfficeShard>>,
    pub(crate) sharded_office_initialized: bool,
    pub(crate) sharded_office_finished: bool,
    pub(crate) sets: Vec<Option<Box<[i32]>>>,
    pub(crate) dense_net_cap: usize,
    pub(crate) bucket_accumulators: Box<[Mutex<BucketAccumulator>; BUCKET_COUNT]>,
    prepared_buckets: Mutex<Vec<PreparedBucketSlot>>,
    compiled_ref_digests: Mutex<Vec<Option<Vec<CompactRefDigestEntry>>>>,
    compiled_artifact_uuid: Mutex<Option<[u8; 16]>>,
    bucket_edge_counts: [i64; BUCKET_COUNT],
    pub(crate) checked_totals: Mutex<CheckedTotals>,
    serial_last_key: SerialLastKeyCache,
    pub(crate) prepared: bool,
    pub(crate) released: bool,
}

impl FactoredSliceState {
    pub(crate) fn new() -> Self {
        Self {
            set_dict_stream: CopyStreamState::default(),
            office_stream: CopyStreamState::default(),
            office_shards: Vec::new(),
            sharded_office_initialized: false,
            sharded_office_finished: false,
            sets: Vec::new(),
            dense_net_cap: 0,
            bucket_accumulators: new_bucket_accumulators(),
            prepared_buckets: Mutex::new(Vec::new()),
            compiled_ref_digests: Mutex::new(Vec::new()),
            compiled_artifact_uuid: Mutex::new(None),
            bucket_edge_counts: [0; BUCKET_COUNT],
            checked_totals: Mutex::new(CheckedTotals::default()),
            serial_last_key: SerialLastKeyCache::new(),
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

    #[inline]
    fn append_preencoded_row(&mut self, encoded: &[u8]) {
        self.prepare(encoded.len());
        self.current.extend_from_slice(encoded);
        self.emitted += 1;
    }
}

fn append_dict_row(
    writer: &mut CopyChunkWriter,
    office_id: i32,
    framed_key: &[u8],
    net_ids: &[i32],
) {
    let array_bytes = 20 + 8 * net_ids.len();
    let row_bytes = 2 + 8 + framed_key.len() + 4 + array_bytes;
    writer.prepare(row_bytes);
    writer.current.extend_from_slice(&3i16.to_be_bytes());
    writer.current.extend_from_slice(&4i32.to_be_bytes());
    writer.current.extend_from_slice(&office_id.to_be_bytes());
    writer.current.extend_from_slice(framed_key);
    encode_pg_i32_array(&mut writer.current, net_ids);
    writer.emitted += 1;
}

fn merge_partition_global_ids(
    prepared: &[PreparedFactoredBucket],
    start: &[usize; BUCKET_COUNT],
    end: &[usize; BUCKET_COUNT],
    mut next_office_id: i32,
    out_slices: &mut [&mut [i32]],
) {
    let mut pos = *start;
    let mut tree = [NO_BUCKET; 2 * BUCKET_COUNT];
    let pick_winner = |a: u8, b: u8, cur_pos: &[usize; BUCKET_COUNT]| -> u8 {
        if a == NO_BUCKET {
            return b;
        }
        if b == NO_BUCKET {
            return a;
        }
        let ka = prepared[a as usize].key_slice(cur_pos[a as usize]);
        let kb = prepared[b as usize].key_slice(cur_pos[b as usize]);
        if ka <= kb {
            a
        } else {
            b
        }
    };
    for b in 0..BUCKET_COUNT {
        tree[BUCKET_COUNT + b] = if pos[b] < end[b] { b as u8 } else { NO_BUCKET };
    }
    for node in (1..BUCKET_COUNT).rev() {
        tree[node] = pick_winner(tree[node << 1], tree[(node << 1) | 1], &pos);
    }
    while tree[1] != NO_BUCKET {
        let wb = tree[1] as usize;
        let local_off = pos[wb] - start[wb];
        out_slices[wb][local_off] = next_office_id;
        next_office_id += 1;
        pos[wb] += 1;
        if pos[wb] == end[wb] {
            tree[BUCKET_COUNT + wb] = NO_BUCKET;
        }
        let mut node = (BUCKET_COUNT + wb) >> 1;
        while node >= 1 {
            tree[node] = pick_winner(tree[node << 1], tree[(node << 1) | 1], &pos);
            node >>= 1;
        }
    }
}

fn assign_global_office_ids(prepared: &mut [PreparedFactoredBucket], total_keys: usize) {
    if total_keys == 0 {
        return;
    }
    let mut end_all = [0usize; BUCKET_COUNT];
    for (b, bucket) in prepared.iter().enumerate() {
        end_all[b] = bucket.key_count();
    }
    let cuts: Vec<[usize; BUCKET_COUNT]> = if total_keys < PARALLEL_MERGE_MIN_KEYS {
        vec![[0usize; BUCKET_COUNT], end_all]
    } else {
        let stride = (total_keys / 1024).max(1);
        let mut samples: Vec<&[u8]> = Vec::with_capacity(1100);
        for bucket in prepared.iter() {
            let len = bucket.key_count();
            let mut idx = 0usize;
            while idx < len {
                samples.push(bucket.key_slice(idx));
                idx += stride;
            }
        }
        samples.sort_unstable();
        let mut splitters: Vec<&[u8]> = Vec::with_capacity(PARALLEL_MERGE_PARTITIONS - 1);
        for p in 1..PARALLEL_MERGE_PARTITIONS {
            let cand = samples[(p * samples.len()) / PARALLEL_MERGE_PARTITIONS];
            if splitters.last().copied() != Some(cand) {
                splitters.push(cand);
            }
        }
        let mut computed_cuts = Vec::with_capacity(splitters.len() + 2);
        computed_cuts.push([0usize; BUCKET_COUNT]);
        for splitter in &splitters {
            let mut cut = [0usize; BUCKET_COUNT];
            for (b, bucket) in prepared.iter().enumerate() {
                cut[b] = bucket.partition_point(splitter);
            }
            computed_cuts.push(cut);
        }
        computed_cuts.push(end_all);
        computed_cuts
    };

    let num_parts = cuts.len() - 1;
    let mut global_ids_all: Vec<Vec<i32>> = prepared
        .iter()
        .map(|bucket| vec![0i32; bucket.key_count()])
        .collect();
    {
        let mut bucket_muts: Vec<&mut [i32]> =
            global_ids_all.iter_mut().map(Vec::as_mut_slice).collect();
        let mut part_slices: Vec<Vec<&mut [i32]>> = Vec::with_capacity(num_parts);
        for p in 0..num_parts {
            let mut slices_for_part = Vec::with_capacity(BUCKET_COUNT);
            for (b, slot) in bucket_muts.iter_mut().enumerate() {
                let len = cuts[p + 1][b] - cuts[p][b];
                let rest = std::mem::take(slot);
                let (head, tail) = rest.split_at_mut(len);
                *slot = tail;
                slices_for_part.push(head);
            }
            part_slices.push(slices_for_part);
        }
        let prepared_ref: &[PreparedFactoredBucket] = prepared;
        if num_parts == 1 {
            merge_partition_global_ids(prepared_ref, &cuts[0], &cuts[1], 1, &mut part_slices[0]);
        } else {
            part_slices
                .into_par_iter()
                .enumerate()
                .for_each(|(p, mut out_slices)| {
                    let base_rank = 1 + cuts[p].iter().sum::<usize>() as i32;
                    merge_partition_global_ids(
                        prepared_ref,
                        &cuts[p],
                        &cuts[p + 1],
                        base_rank,
                        &mut out_slices,
                    );
                });
        }
    }
    for (bucket, ids) in prepared.iter_mut().zip(global_ids_all) {
        bucket.global_office_ids = ids;
    }
}

struct SerialLastKeyCache {
    key: Vec<u8>,
    bucket: u8,
    hash64: u64,
}

impl SerialLastKeyCache {
    fn new() -> Self {
        Self {
            key: Vec::new(),
            bucket: 0,
            hash64: 0,
        }
    }

    #[inline]
    fn resolve(&mut self, key_bytes: &[u8]) -> (u8, u64) {
        if !self.key.is_empty() && self.key.as_slice() == key_bytes {
            return (self.bucket, self.hash64);
        }
        let bucket = Sha256::digest(key_bytes)[0] & 63;
        let hash64 = xxh3_64(key_bytes);
        self.key.clear();
        self.key.extend_from_slice(key_bytes);
        self.bucket = bucket;
        self.hash64 = hash64;
        (bucket, hash64)
    }
}

fn decode_checked_serial_office_row(
    buf: &[u8],
    pos: &mut usize,
    sets: &[Option<Box<[i32]>>],
    buckets: &mut [Mutex<BucketAccumulator>; BUCKET_COUNT],
    totals: &mut CheckedTotals,
    cache: &mut SerialLastKeyCache,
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
    totals.total_membership_rows = totals
        .total_membership_rows
        .checked_add(membership_rows)
        .ok_or("factored office membership_rows overflow")?;
    let has_valid_set =
        set_id > 0 && (set_id as usize) < sets.len() && sets[set_id as usize].is_some();
    let Some(key_bytes) = maybe_key else {
        totals.invalid_memberships = totals
            .invalid_memberships
            .checked_add(membership_rows)
            .ok_or("factored invalid_memberships overflow")?;
        return Ok(true);
    };
    if !has_valid_set {
        totals.invalid_memberships = totals
            .invalid_memberships
            .checked_add(membership_rows)
            .ok_or("factored invalid_memberships overflow")?;
    }
    if !cache.key.is_empty() && cache.key.as_slice() == key_bytes {
        if !has_valid_set {
            return Ok(true);
        }
        let acc = buckets[cache.bucket as usize]
            .get_mut()
            .unwrap_or_else(|err| err.into_inner());
        acc.insert_prehashed(key_bytes, cache.hash64, set_id as u32)?;
        return Ok(true);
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
        totals.invalid_location_keys = totals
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
    let (bucket, hash64) = cache.resolve(key_bytes);
    let acc = buckets[bucket as usize]
        .get_mut()
        .unwrap_or_else(|err| err.into_inner());
    acc.insert_prehashed(key_bytes, hash64, set_id as u32)?;
    Ok(true)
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
        let sets = &self.factored.sets;
        let buckets = &mut self.factored.bucket_accumulators;
        let cache = &mut self.factored.serial_last_key;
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
                let (bucket, hash64) = cache.resolve(key_bytes);
                let acc = buckets[bucket as usize]
                    .get_mut()
                    .unwrap_or_else(|err| err.into_inner());
                acc.insert_prehashed(key_bytes, hash64, set_id as u32)?;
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
        let sets = &self.factored.sets;
        let buckets = &mut self.factored.bucket_accumulators;
        let totals = self
            .factored
            .checked_totals
            .get_mut()
            .unwrap_or_else(|err| err.into_inner());
        let cache = &mut self.factored.serial_last_key;
        feed_copy_rows(
            &mut self.factored.office_stream,
            chunk,
            3,
            "expected 3 columns in checked factored office COPY stream",
            |buf, pos| decode_checked_serial_office_row(buf, pos, sets, buckets, totals, cache),
        )
    }

    pub fn factored_binding_check_totals_inner(&self) -> (i64, i64, i64) {
        let totals = self
            .factored
            .checked_totals
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        (
            totals.total_membership_rows,
            totals.invalid_memberships,
            totals.invalid_location_keys,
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
        self.finished = true;
        self.factored.serial_last_key = SerialLastKeyCache::new();

        // Drop all 64 hash indexes first to reclaim index memory before parallel compaction.
        let raw_buckets: Vec<BucketAccumulator> = self
            .factored
            .bucket_accumulators
            .iter_mut()
            .map(|slot| {
                let mut acc = std::mem::take(slot.get_mut().unwrap_or_else(|err| err.into_inner()));
                acc.interner.drop_index();
                acc
            })
            .collect();
        let total_keys: usize = raw_buckets
            .iter()
            .map(|bucket| bucket.interner.key_count())
            .sum();
        if total_keys >= i32::MAX as usize {
            return Err("slice office dictionary capacity exceeded");
        }

        let sets = &self.factored.sets;
        let compacted: Result<Vec<(PreparedFactoredBucket, i64)>, &'static str> = raw_buckets
            .into_par_iter()
            .map(|mut acc| {
                let key_count = acc.interner.key_count();
                if key_count == 0 {
                    return Ok((PreparedFactoredBucket::empty(), 0i64));
                }
                let mut sorted_old_ids: Vec<u32> = (0..key_count as u32).collect();
                {
                    let arena = &acc.interner.arena;
                    let offsets = &acc.interner.offsets;
                    sorted_old_ids.sort_unstable_by(|&left, &right| {
                        let li = left as usize;
                        let ri = right as usize;
                        arena[offsets[li] as usize..offsets[li + 1] as usize]
                            .cmp(&arena[offsets[ri] as usize..offsets[ri + 1] as usize])
                    });
                }
                let framed_cap = acc
                    .interner
                    .arena
                    .len()
                    .checked_add(
                        key_count
                            .checked_mul(4)
                            .ok_or("slice location key arena capacity exceeded")?,
                    )
                    .ok_or("slice location key arena capacity exceeded")?;
                if framed_cap > u32::MAX as usize {
                    return Err("slice location key arena capacity exceeded");
                }
                let mut sorted_arena = Vec::with_capacity(framed_cap);
                let mut sorted_offsets = Vec::with_capacity(key_count + 1);
                sorted_offsets.push(0u32);
                let mut rank_by_old = vec![0u32; key_count];
                for (local_rank, &old_id) in sorted_old_ids.iter().enumerate() {
                    let old_idx = old_id as usize;
                    rank_by_old[old_idx] = local_rank as u32;
                    let key_bytes = acc.interner.key_slice(old_idx);
                    sorted_arena.extend_from_slice(&(key_bytes.len() as u32).to_be_bytes());
                    sorted_arena.extend_from_slice(key_bytes);
                    sorted_offsets.push(sorted_arena.len() as u32);
                }
                drop(sorted_old_ids);
                drop(acc.interner);

                for entry in acc.entries.iter_mut() {
                    entry.0 = rank_by_old[entry.0 as usize];
                }
                drop(rank_by_old);
                acc.entries.sort_unstable();
                acc.entries.dedup();
                let edge_count = count_bucket_distinct_edges(&acc.entries, sets)?;
                Ok((
                    PreparedFactoredBucket {
                        sorted_arena,
                        sorted_offsets,
                        global_office_ids: Vec::new(),
                        entries: acc.entries,
                    },
                    edge_count,
                ))
            })
            .collect();
        let compacted_vec = compacted?;
        let mut prepared_buckets = Vec::with_capacity(BUCKET_COUNT);
        let mut distinct_memberships = 0i64;
        for (idx, (bucket, count)) in compacted_vec.into_iter().enumerate() {
            self.factored.bucket_edge_counts[idx] = count;
            distinct_memberships += count;
            prepared_buckets.push(bucket);
        }
        assign_global_office_ids(&mut prepared_buckets, total_keys);

        let prepared_slots: Vec<PreparedBucketSlot> =
            prepared_buckets.into_iter().map(Some).collect();
        *self
            .factored
            .prepared_buckets
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = prepared_slots;
        *self
            .factored
            .compiled_ref_digests
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = vec![None; BUCKET_COUNT];
        *self
            .factored
            .compiled_artifact_uuid
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = None;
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
        self.factored.prepared = true;
        Ok((distinct_memberships, total_keys as i64))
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
        {
            let mut uuid_guard = self
                .factored
                .compiled_artifact_uuid
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(existing) = *uuid_guard {
                if existing != artifact_uuid {
                    return Err("conflicting artifact_candidate_id across compiled buckets");
                }
            } else {
                *uuid_guard = Some(artifact_uuid);
            }
        }
        let mut bucket = {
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
        if bucket.entries.is_empty() {
            let mut digest_guard = self
                .factored
                .compiled_ref_digests
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(slot) = digest_guard.get_mut(bucket_idx) {
                *slot = Some(Vec::new());
            }
            return Ok((Vec::new(), Vec::new(), 0, 0, 0));
        }

        let budget = max_chunk_bytes.max(256);
        let mut dict_writer = CopyChunkWriter::new(budget, raw_tuples);
        let mut dict_rows = 0i64;
        let mut slot_map = NetSlotMap::new(self.factored.dense_net_cap);
        let mut office_ids_by_slot: Vec<Vec<i32>> = Vec::new();
        let mut net_order: Vec<(u32, u32)> = Vec::new();

        // Entries are sorted by local_rank ascending (matching global COLLATE "C" order) and each
        // office's resolved network_ids are strictly increasing and deduplicated, so scattering
        // local_rank into per-network vectors preserves ascending order without sorting all edges.
        if bucket.entries.len() >= 4_096 {
            let mut runs: Vec<(u32, usize, usize)> = Vec::with_capacity(bucket.key_count());
            let mut cursor = 0usize;
            while cursor < bucket.entries.len() {
                let local_rank = bucket.entries[cursor].0;
                let start = cursor;
                while cursor < bucket.entries.len() && bucket.entries[cursor].0 == local_rank {
                    cursor += 1;
                }
                runs.push((local_rank, start, cursor));
            }
            let sets_ref = &self.factored.sets;
            let entries_ref = &bucket.entries;
            let bucket_ref = &bucket;

            struct DictChunkOut {
                encoded_buf: Vec<u8>,
                row_ends: Vec<usize>,
                pairs: Vec<(u32, i32)>,
            }
            let chunk_outs: Vec<DictChunkOut> = runs
                .par_chunks(1_024)
                .map(|run_slice| -> Result<DictChunkOut, &'static str> {
                    let mut scratch: Vec<i32> = Vec::new();
                    let mut encoded_buf = Vec::with_capacity(run_slice.len() * 64);
                    let mut row_ends = Vec::with_capacity(run_slice.len());
                    let mut pairs = Vec::with_capacity(run_slice.len() * 4);
                    for &(local_rank, start, end) in run_slice {
                        let net_ids = resolve_office_networks(
                            &entries_ref[start..end],
                            sets_ref,
                            &mut scratch,
                        )?;
                        debug_assert!(net_ids.windows(2).all(|w| w[0] < w[1]));
                        let framed_key = bucket_ref.framed_slice(local_rank as usize);
                        let office_id = bucket_ref.global_office_ids[local_rank as usize];
                        encoded_buf.extend_from_slice(&3i16.to_be_bytes());
                        encoded_buf.extend_from_slice(&4i32.to_be_bytes());
                        encoded_buf.extend_from_slice(&office_id.to_be_bytes());
                        encoded_buf.extend_from_slice(framed_key);
                        encode_pg_i32_array(&mut encoded_buf, net_ids);
                        row_ends.push(encoded_buf.len());
                        for &net_id in net_ids {
                            pairs.push((net_id as u32, local_rank as i32));
                        }
                    }
                    Ok(DictChunkOut {
                        encoded_buf,
                        row_ends,
                        pairs,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;

            for out in chunk_outs {
                let mut prev = 0usize;
                for end in out.row_ends {
                    dict_writer.append_preencoded_row(&out.encoded_buf[prev..end]);
                    dict_rows += 1;
                    prev = end;
                }
                for (net_u32, rank_i32) in out.pairs {
                    let slot =
                        slot_map.get_or_insert(net_u32, &mut office_ids_by_slot, &mut net_order);
                    office_ids_by_slot[slot].push(rank_i32);
                }
            }
        } else {
            let mut scratch: Vec<i32> = Vec::new();
            let mut prev_rank: Option<u32> = None;
            let mut cursor = 0usize;
            while cursor < bucket.entries.len() {
                let local_rank = bucket.entries[cursor].0;
                debug_assert!(prev_rank.is_none_or(|prev| local_rank > prev));
                prev_rank = Some(local_rank);
                let start = cursor;
                while cursor < bucket.entries.len() && bucket.entries[cursor].0 == local_rank {
                    cursor += 1;
                }
                let net_ids = resolve_office_networks(
                    &bucket.entries[start..cursor],
                    &self.factored.sets,
                    &mut scratch,
                )?;
                debug_assert!(net_ids.windows(2).all(|w| w[0] < w[1]));
                let framed_key = bucket.framed_slice(local_rank as usize);
                let office_id = bucket.global_office_ids[local_rank as usize];
                append_dict_row(&mut dict_writer, office_id, framed_key, net_ids);
                dict_rows += 1;

                for &net_id in net_ids {
                    let slot = slot_map.get_or_insert(
                        net_id as u32,
                        &mut office_ids_by_slot,
                        &mut net_order,
                    );
                    office_ids_by_slot[slot].push(local_rank as i32);
                }
            }
        }
        let dict_chunks = dict_writer.finish();
        bucket.entries = Vec::new();
        drop(slot_map);

        net_order.sort_unstable_by_key(|&(net_u32, _)| net_u32);

        let mut domain_hasher = Sha256::new();
        domain_hasher.update(domain);
        let mut ref_writer = CopyChunkWriter::new(budget, raw_tuples);
        let mut slice_count = 0i64;
        let mut edge_count = 0i64;
        let mut digest_entries = Vec::with_capacity(net_order.len());

        let bucket_ref = &bucket;
        for order_chunk in net_order.chunks(2_048) {
            let batch: Vec<(u32, Vec<i32>)> = order_chunk
                .iter()
                .map(|&(net_u32, slot_u32)| {
                    (
                        net_u32,
                        std::mem::take(&mut office_ids_by_slot[slot_u32 as usize]),
                    )
                })
                .collect();
            struct RefBlockOut {
                encoded_buf: Vec<u8>,
                row_ends: Vec<usize>,
                digests: Vec<CompactRefDigestEntry>,
            }
            let block_size = (batch.len() / 16).clamp(16, 128);
            let blocks: Vec<RefBlockOut> = batch
                .into_par_iter()
                .chunks(block_size)
                .map(|items| {
                    let mut encoded_buf = Vec::with_capacity(items.len() * 256);
                    let mut row_ends = Vec::with_capacity(items.len());
                    let mut digests = Vec::with_capacity(items.len());
                    for (net_u32, mut office_ids) in items {
                        let mut hasher = domain_hasher.clone();
                        for slot_val in &mut office_ids {
                            let local_rank = *slot_val as usize;
                            hasher.update(bucket_ref.framed_slice(local_rank));
                            *slot_val = bucket_ref.global_office_ids[local_rank];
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
                        let digest_bytes = content_sha256.as_bytes();
                        encoded_buf.extend_from_slice(&7i16.to_be_bytes());
                        encoded_buf.extend_from_slice(&4i32.to_be_bytes());
                        encoded_buf.extend_from_slice(&(net_u32 as i32).to_be_bytes());
                        encoded_buf.extend_from_slice(&4i32.to_be_bytes());
                        encoded_buf.extend_from_slice(&(bucket_idx as i32).to_be_bytes());
                        encoded_buf.extend_from_slice(&16i32.to_be_bytes());
                        encoded_buf.extend_from_slice(&artifact_uuid);
                        encoded_buf.extend_from_slice(&16i32.to_be_bytes());
                        encoded_buf.extend_from_slice(&slice_id);
                        encoded_buf.extend_from_slice(&8i32.to_be_bytes());
                        encoded_buf.extend_from_slice(&row_count.to_be_bytes());
                        encoded_buf.extend_from_slice(&(digest_bytes.len() as i32).to_be_bytes());
                        encoded_buf.extend_from_slice(digest_bytes);
                        encode_pg_i32_array(&mut encoded_buf, &office_ids);
                        row_ends.push(encoded_buf.len());
                        let mut content_digest = [0u8; 32];
                        content_digest.copy_from_slice(&digest);
                        digests.push(CompactRefDigestEntry {
                            network_id: net_u32 as i32,
                            row_count,
                            slice_id,
                            content_digest,
                        });
                    }
                    RefBlockOut {
                        encoded_buf,
                        row_ends,
                        digests,
                    }
                })
                .collect();
            for block in blocks {
                let mut prev = 0usize;
                for (end, digest_entry) in block.row_ends.into_iter().zip(block.digests) {
                    ref_writer.append_preencoded_row(&block.encoded_buf[prev..end]);
                    slice_count += 1;
                    edge_count += digest_entry.row_count;
                    digest_entries.push(digest_entry);
                    prev = end;
                }
            }
        }
        {
            let mut digest_guard = self
                .factored
                .compiled_ref_digests
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(slot) = digest_guard.get_mut(bucket_idx) {
                *slot = Some(digest_entries);
            }
        }
        let ref_chunks = ref_writer.finish();

        Ok((dict_chunks, ref_chunks, dict_rows, slice_count, edge_count))
    }

    pub fn finish_v2_slice_ref_sha256_inner(
        &self,
        artifact_uuid: [u8; 16],
    ) -> Result<String, &'static str> {
        if self.factored.released {
            return Err("slice ref hasher already released");
        }
        if !self.factored.prepared {
            return Err("factored slice compiler has not been prepared");
        }
        if artifact_uuid == [0u8; 16] {
            return Err("artifact_candidate_id must be non-nil");
        }
        {
            let uuid_guard = self
                .factored
                .compiled_artifact_uuid
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(existing) = *uuid_guard
                && existing != artifact_uuid
            {
                return Err("artifact_candidate_id mismatch in compiled slice digest");
            }
        }
        let guard = self
            .factored
            .compiled_ref_digests
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        merge_and_hash_v2_slice_refs(&guard, &artifact_uuid)
    }

    pub fn release_v2_factored_inner(&mut self) {
        self.finished = true;
        self.factored.released = true;
        self.v2_sorted_ids = Vec::new();
        self.clear_flat_v2_outputs();
        self.interner = KeyInterner::default();
        self.factored.office_shards = Vec::new();
        self.factored.sets = Vec::new();
        self.factored.dense_net_cap = 0;
        self.factored.bucket_accumulators = new_bucket_accumulators();
        *self
            .factored
            .prepared_buckets
            .get_mut()
            .unwrap_or_else(|err| err.into_inner()) = Vec::new();
        *self
            .factored
            .compiled_ref_digests
            .get_mut()
            .unwrap_or_else(|err| err.into_inner()) = Vec::new();
        *self
            .factored
            .compiled_artifact_uuid
            .get_mut()
            .unwrap_or_else(|err| err.into_inner()) = None;
        self.factored.bucket_edge_counts = [0; BUCKET_COUNT];
        self.factored.serial_last_key = SerialLastKeyCache::new();
        *self
            .factored
            .checked_totals
            .get_mut()
            .unwrap_or_else(|err| err.into_inner()) = CheckedTotals::default();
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

    #[test]
    fn encode_pg_i32_array_and_multi_chunk_rayon_compile_match_flat() {
        for sample in [&[][..], &[0], &[-1, i32::MIN, 42, i32::MAX]] {
            let mut encoded = Vec::new();
            encode_pg_i32_array(&mut encoded, sample);
            let field_len = i32::from_be_bytes(encoded[0..4].try_into().unwrap()) as usize;
            assert_eq!(field_len + 4, encoded.len());
            let mut decoded = Vec::new();
            decode_pg_int4_array(&encoded[4..], &mut decoded).unwrap();
            assert_eq!(decoded.as_slice(), sample);
        }
        let nets: Vec<i32> = (1..=140).collect();
        let set_payload = encode_set_dict_stream(&[(1, &nets)]);
        let office_payload = encode_factored_offices_stream(&[("loc-a", 1), ("loc-b", 1)]);
        let domain = b"network-office-slice-v1\0";
        let artifact = [9u8; 16];
        let (mut f_raw, mut f_std) = (
            NetworkSliceRefHasher::new_inner(),
            NetworkSliceRefHasher::new_inner(),
        );
        for h in [&mut f_raw, &mut f_std] {
            h.feed_network_set_dict_bytes_inner(&set_payload).unwrap();
            h.feed_factored_office_bytes_inner(&office_payload).unwrap();
            assert_eq!(h.prepare_v2_factored_inner().unwrap(), (280, 2));
        }
        for b in 0..BUCKET_COUNT {
            let (rd, rr, _, rs, re) = f_raw
                .compile_v2_bucket_raw_inner(b, domain, artifact, 512)
                .unwrap();
            let (sd, sr, ss, se) = f_std
                .compile_v2_bucket_inner(b, domain, artifact, 512)
                .unwrap();
            assert_eq!((rs, re), (ss, se));
            if !rd.is_empty() {
                let (mut wd, mut wr) = (Vec::new(), Vec::new());
                push_copy_header(&mut wd);
                wd.extend(rd.into_iter().flatten());
                push_copy_trailer(&mut wd);
                push_copy_header(&mut wr);
                wr.extend(rr.into_iter().flatten());
                push_copy_trailer(&mut wr);
                assert_eq!(decode_dict_chunks(&[wd]), decode_dict_chunks(&sd));
                assert_eq!(decode_ref_chunks(&[wr]), decode_ref_chunks(&sr));
            }
        }
        assert_eq!(
            f_raw.finish_v2_slice_ref_sha256_inner(artifact).unwrap(),
            f_std.finish_v2_slice_ref_sha256_inner(artifact).unwrap()
        );
    }

    #[test]
    fn finish_v2_slice_ref_sha256_is_order_independent_and_fails_closed() {
        let domain = b"network-office-slice-v1\0";
        let artifact = [0x3cu8; 16];
        let set_payload = encode_set_dict_stream(&[(1, &[1, 7, 900]), (2, &[7, 42])]);
        let office_payload = encode_factored_offices_stream(&[
            ("loc-001", 1),
            ("loc-002", 2),
            ("loc-003", 1),
            ("loc-004", 2),
            ("loc-005", 1),
        ]);
        let (mut fwd, mut rev) = (
            NetworkSliceRefHasher::new_inner(),
            NetworkSliceRefHasher::new_inner(),
        );
        for hasher in [&mut fwd, &mut rev] {
            hasher
                .feed_network_set_dict_bytes_inner(&set_payload)
                .unwrap();
            hasher
                .feed_factored_office_bytes_inner(&office_payload)
                .unwrap();
            hasher.prepare_v2_factored_inner().unwrap();
        }
        assert!(fwd.finish_v2_slice_ref_sha256_inner(artifact).is_err());
        for bucket in 0..BUCKET_COUNT {
            fwd.compile_v2_bucket_inner(bucket, domain, artifact, 1024)
                .unwrap();
        }
        for bucket in (0..BUCKET_COUNT).rev() {
            rev.compile_v2_bucket_raw_inner(bucket, domain, artifact, 1024)
                .unwrap();
        }
        let digest_fwd = fwd.finish_v2_slice_ref_sha256_inner(artifact).unwrap();
        let digest_rev = rev.finish_v2_slice_ref_sha256_inner(artifact).unwrap();
        assert_eq!(digest_fwd, digest_rev);
        assert!(fwd.finish_v2_slice_ref_sha256_inner([0x99u8; 16]).is_err());
        assert!(fwd.finish_v2_slice_ref_sha256_inner([0u8; 16]).is_err());
        fwd.release_v2_factored_inner();
        assert!(fwd.finish_v2_slice_ref_sha256_inner(artifact).is_err());

        // Empty 0-office hasher still produces the exact 21-byte empty binary COPY SHA-256.
        let mut empty = NetworkSliceRefHasher::new_inner();
        empty.prepare_v2_factored_inner().unwrap();
        for bucket in 0..BUCKET_COUNT {
            empty
                .compile_v2_bucket_inner(bucket, domain, artifact, 1024)
                .unwrap();
        }
        let mut empty_stream = Vec::new();
        push_copy_header(&mut empty_stream);
        push_copy_trailer(&mut empty_stream);
        assert_eq!(
            empty.finish_v2_slice_ref_sha256_inner(artifact).unwrap(),
            hex_digest(&Sha256::digest(&empty_stream))
        );
    }
}
