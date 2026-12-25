// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Sharded checked factored office ingestion for `NetworkSliceRefHasher`.
//!
//! Allows multiple PostgreSQL binary COPY streams over disjoint `(provider_system, provider_id)`
//! ranges to populate one shared `NetworkSliceRefHasher` accumulator with independent COPY stream
//! parsers and unconditional shard-completeness verification.

use crate::fhir_typed_mapping::{
    feed_copy_rows, next_field_slice, read_be_i64, require_i32_field, require_non_null_field,
    CopyStreamState,
};
use crate::network_slice_hasher::{NetworkSliceRefHasher, BUCKET_COUNT, MAX_KEY_BYTES};
use sha2::{Digest, Sha256};
use std::sync::Mutex;
use xxhash_rust::xxh3::xxh3_64;

pub(crate) const MAX_FACTORED_OFFICE_SHARDS: usize = 1024;
const MAX_SHARD_SUBCHUNK_BYTES: usize = 4 * 1024 * 1024;

struct QueuedBucketRow {
    arena_off: u32,
    key_len: u16,
    set_id: u32,
    hash64: u64,
}

#[derive(Default)]
pub(crate) struct FactoredOfficeShard {
    pub(crate) stream: CopyStreamState,
    last_key: Vec<u8>,
    last_bucket: u8,
    last_hash64: u64,
    batch_arena: Vec<u8>,
    batch_by_bucket: Vec<Vec<QueuedBucketRow>>,
}

impl FactoredOfficeShard {
    fn clear_batch(&mut self) {
        self.batch_arena.clear();
        for rows in &mut self.batch_by_bucket {
            rows.clear();
        }
    }

    fn release_batch(&mut self) {
        self.batch_arena = Vec::new();
        self.batch_by_bucket = Vec::new();
        self.last_key = Vec::new();
    }

    fn ensure_batch_buckets(&mut self) {
        if self.batch_by_bucket.is_empty() {
            self.batch_by_bucket = (0..BUCKET_COUNT).map(|_| Vec::new()).collect();
        }
    }
}

#[derive(Default)]
struct CounterDelta {
    value: i64,
    max_excursion: i64,
    min_excursion: i64,
}

impl CounterDelta {
    #[inline]
    fn add(&mut self, delta: i64, err_msg: &'static str) -> Result<(), &'static str> {
        self.value = self.value.checked_add(delta).ok_or(err_msg)?;
        if self.value > self.max_excursion {
            self.max_excursion = self.value;
        }
        if self.value < self.min_excursion {
            self.min_excursion = self.value;
        }
        Ok(())
    }

    #[inline]
    fn checked_merge(&self, current: i64, err_msg: &'static str) -> Result<i64, &'static str> {
        current.checked_add(self.max_excursion).ok_or(err_msg)?;
        current.checked_add(self.min_excursion).ok_or(err_msg)?;
        current.checked_add(self.value).ok_or(err_msg)
    }

    #[inline]
    fn is_touched(&self) -> bool {
        self.value != 0 || self.max_excursion != 0 || self.min_excursion != 0
    }
}

#[derive(Default)]
struct ChunkDeltaTotals {
    total_membership_rows: CounterDelta,
    invalid_memberships: CounterDelta,
    invalid_location_keys: CounterDelta,
}

struct ChunkBatchContext<'a> {
    sets: &'a [Option<Box<[i32]>>],
    last_key: &'a mut Vec<u8>,
    last_bucket: &'a mut u8,
    last_hash64: &'a mut u64,
    batch_arena: &'a mut Vec<u8>,
    batch_by_bucket: &'a mut [Vec<QueuedBucketRow>],
    delta_totals: &'a mut ChunkDeltaTotals,
    last_batch_key_active: bool,
    last_batch_off: u32,
    last_batch_len: u16,
    last_batch_set_id: u32,
}

fn decode_sharded_checked_row(
    buf: &[u8],
    pos: &mut usize,
    ctx: &mut ChunkBatchContext<'_>,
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
    ctx.delta_totals
        .total_membership_rows
        .add(membership_rows, "factored office membership_rows overflow")?;
    let has_valid_set =
        set_id > 0 && (set_id as usize) < ctx.sets.len() && ctx.sets[set_id as usize].is_some();
    let Some(key_bytes) = maybe_key else {
        ctx.delta_totals
            .invalid_memberships
            .add(membership_rows, "factored invalid_memberships overflow")?;
        return Ok(true);
    };
    if !has_valid_set {
        ctx.delta_totals
            .invalid_memberships
            .add(membership_rows, "factored invalid_memberships overflow")?;
    }
    let set_u32 = set_id as u32;
    if !ctx.last_key.is_empty() && ctx.last_key.as_slice() == key_bytes {
        if !has_valid_set {
            return Ok(true);
        }
        let bucket = *ctx.last_bucket as usize;
        let hash64 = *ctx.last_hash64;
        if ctx.last_batch_key_active {
            if ctx.last_batch_set_id == set_u32 {
                return Ok(true);
            }
            ctx.batch_by_bucket[bucket].push(QueuedBucketRow {
                arena_off: ctx.last_batch_off,
                key_len: ctx.last_batch_len,
                set_id: set_u32,
                hash64,
            });
            ctx.last_batch_set_id = set_u32;
            return Ok(true);
        }
        let arena_off = u32::try_from(ctx.batch_arena.len())
            .map_err(|_| "factored office shard batch arena overflow")?;
        ctx.batch_arena.extend_from_slice(key_bytes);
        let key_len = key_bytes.len() as u16;
        ctx.batch_by_bucket[bucket].push(QueuedBucketRow {
            arena_off,
            key_len,
            set_id: set_u32,
            hash64,
        });
        ctx.last_batch_key_active = true;
        ctx.last_batch_off = arena_off;
        ctx.last_batch_len = key_len;
        ctx.last_batch_set_id = set_u32;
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
        ctx.delta_totals
            .invalid_location_keys
            .add(membership_rows, "factored invalid_location_keys overflow")?;
        return Ok(true);
    }
    if !has_valid_set {
        return Ok(true);
    }
    if key_bytes.len() > MAX_KEY_BYTES {
        return Err("invalid location_key length in factored office COPY stream");
    }
    let bucket = Sha256::digest(key_bytes)[0] & 63;
    let hash64 = xxh3_64(key_bytes);
    ctx.last_key.clear();
    ctx.last_key.extend_from_slice(key_bytes);
    *ctx.last_bucket = bucket;
    *ctx.last_hash64 = hash64;
    let arena_off = u32::try_from(ctx.batch_arena.len())
        .map_err(|_| "factored office shard batch arena overflow")?;
    ctx.batch_arena.extend_from_slice(key_bytes);
    let key_len = key_bytes.len() as u16;
    ctx.batch_by_bucket[bucket as usize].push(QueuedBucketRow {
        arena_off,
        key_len,
        set_id: set_u32,
        hash64,
    });
    ctx.last_batch_key_active = true;
    ctx.last_batch_off = arena_off;
    ctx.last_batch_len = key_len;
    ctx.last_batch_set_id = set_u32;
    Ok(true)
}

impl NetworkSliceRefHasher {
    /// Initialize sharded checked factored office ingestion for an exact positive shard count.
    pub fn init_factored_office_shards_inner(
        &mut self,
        shard_count: usize,
    ) -> Result<(), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        if shard_count == 0 || shard_count > MAX_FACTORED_OFFICE_SHARDS {
            return Err("factored office shard_count out of bounds");
        }
        if self.factored.sharded_office_initialized {
            return Err("factored office shards already initialized");
        }
        if self.factored.office_stream.is_started() {
            return Err("cannot mix serial and sharded factored office ingestion");
        }
        if !self.factored.set_dict_stream.is_started() {
            return Err("network_set_dict stream must complete before factored office shards");
        }
        self.factored.set_dict_stream.require_complete()?;
        self.factored.office_shards = (0..shard_count)
            .map(|_| Mutex::new(FactoredOfficeShard::default()))
            .collect();
        self.factored.sharded_office_initialized = true;
        self.factored.sharded_office_finished = false;
        Ok(())
    }

    fn feed_shard_subchunk(
        &self,
        shard_id: usize,
        shard: &mut FactoredOfficeShard,
        subchunk: &[u8],
    ) -> Result<(), &'static str> {
        shard.ensure_batch_buckets();
        shard.clear_batch();
        let mut delta_totals = ChunkDeltaTotals::default();
        let parse_res = {
            let mut ctx = ChunkBatchContext {
                sets: &self.factored.sets,
                last_key: &mut shard.last_key,
                last_bucket: &mut shard.last_bucket,
                last_hash64: &mut shard.last_hash64,
                batch_arena: &mut shard.batch_arena,
                batch_by_bucket: &mut shard.batch_by_bucket,
                delta_totals: &mut delta_totals,
                last_batch_key_active: false,
                last_batch_off: 0,
                last_batch_len: 0,
                last_batch_set_id: 0,
            };
            feed_copy_rows(
                &mut shard.stream,
                subchunk,
                3,
                "expected 3 columns in checked factored office COPY stream",
                |buf, pos| decode_sharded_checked_row(buf, pos, &mut ctx),
            )
        };
        if let Err(err) = parse_res {
            shard.clear_batch();
            return Err(err);
        }
        if delta_totals.total_membership_rows.is_touched()
            || delta_totals.invalid_memberships.is_touched()
            || delta_totals.invalid_location_keys.is_touched()
        {
            let mut totals = self
                .factored
                .checked_totals
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let new_total = delta_totals.total_membership_rows.checked_merge(
                totals.total_membership_rows,
                "factored office membership_rows overflow",
            );
            let new_inv_mem = delta_totals.invalid_memberships.checked_merge(
                totals.invalid_memberships,
                "factored invalid_memberships overflow",
            );
            let new_inv_lk = delta_totals.invalid_location_keys.checked_merge(
                totals.invalid_location_keys,
                "factored invalid_location_keys overflow",
            );
            match (new_total, new_inv_mem, new_inv_lk) {
                (Ok(t), Ok(im), Ok(ik)) => {
                    totals.total_membership_rows = t;
                    totals.invalid_memberships = im;
                    totals.invalid_location_keys = ik;
                }
                (Err(err), _, _) | (_, Err(err), _) | (_, _, Err(err)) => {
                    drop(totals);
                    shard.stream.poison();
                    shard.clear_batch();
                    return Err(err);
                }
            }
        }
        for off in 0..BUCKET_COUNT {
            let b = (shard_id.wrapping_mul(11) + off) & (BUCKET_COUNT - 1);
            let rows = &mut shard.batch_by_bucket[b];
            if rows.is_empty() {
                continue;
            }
            let mut bucket = self.factored.bucket_accumulators[b]
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            for row in rows.iter() {
                let start = row.arena_off as usize;
                let key = &shard.batch_arena[start..start + row.key_len as usize];
                if let Err(err) = bucket.insert_prehashed(key, row.hash64, row.set_id) {
                    drop(bucket);
                    shard.stream.poison();
                    shard.clear_batch();
                    return Err(err);
                }
            }
            rows.clear();
        }
        shard.batch_arena.clear();
        if shard.stream.require_complete().is_ok() {
            shard.release_batch();
        }
        Ok(())
    }

    /// Feed PostgreSQL binary COPY bytes for one declared shard concurrently via shared `&self`.
    pub fn feed_factored_office_checked_shard_bytes_inner(
        &self,
        shard_id: usize,
        chunk: &[u8],
    ) -> Result<(), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        if !self.factored.sharded_office_initialized {
            return Err("factored office shards have not been initialized");
        }
        if self.factored.sharded_office_finished {
            return Err("factored office shards already finalized");
        }
        let Some(shard_lock) = self.factored.office_shards.get(shard_id) else {
            return Err("factored office shard_id out of bounds");
        };
        let mut shard = shard_lock.lock().unwrap_or_else(|err| err.into_inner());
        if chunk.is_empty() {
            return self.feed_shard_subchunk(shard_id, &mut shard, chunk);
        }
        for subchunk in chunk.chunks(MAX_SHARD_SUBCHUNK_BYTES) {
            self.feed_shard_subchunk(shard_id, &mut shard, subchunk)?;
        }
        Ok(())
    }

    /// Verify every declared shard received a complete binary COPY stream (header through trailer).
    pub fn finish_factored_office_shards_inner(&mut self) -> Result<(), &'static str> {
        self.ensure_factored_ingestion_allowed()?;
        if !self.factored.sharded_office_initialized {
            return Err("factored office shards have not been initialized");
        }
        if self.factored.sharded_office_finished {
            return Err("factored office shards already finalized");
        }
        for shard_lock in &mut self.factored.office_shards {
            let shard = shard_lock.get_mut().unwrap_or_else(|err| err.into_inner());
            shard.stream.require_complete()?;
        }
        self.factored.sharded_office_finished = true;
        self.factored.office_shards = Vec::new();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fhir_typed_mapping::factored_mapper::encode_pg_i32_array;
    use crate::network_slice_hasher::{push_copy_header, push_copy_trailer, BUCKET_COUNT};

    fn encode_set_dict(sets: &[(i32, &[i32])]) -> Vec<u8> {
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

    fn encode_checked_rows(rows: &[(Option<&str>, i32, i64)]) -> Vec<u8> {
        let mut out = Vec::new();
        push_copy_header(&mut out);
        for &(key, set_id, membership_rows) in rows {
            out.extend_from_slice(&3i16.to_be_bytes());
            match key {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(val) => {
                    out.extend_from_slice(&(val.len() as i32).to_be_bytes());
                    out.extend_from_slice(val.as_bytes());
                }
            }
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&set_id.to_be_bytes());
            out.extend_from_slice(&8i32.to_be_bytes());
            out.extend_from_slice(&membership_rows.to_be_bytes());
        }
        push_copy_trailer(&mut out);
        out
    }

    fn feed_interleaved(
        hasher: &mut NetworkSliceRefHasher,
        streams: &[(usize, Vec<u8>)],
        step: usize,
    ) {
        let max_len = streams.iter().map(|(_, buf)| buf.len()).max().unwrap_or(0);
        let mut offset = 0usize;
        while offset < max_len {
            for (shard_id, buf) in streams {
                if offset < buf.len() {
                    let end = (offset + step).min(buf.len());
                    hasher
                        .feed_factored_office_checked_shard_bytes_inner(
                            *shard_id,
                            &buf[offset..end],
                        )
                        .unwrap();
                }
            }
            offset += step;
        }
    }

    #[test]
    fn sharded_interleaved_and_reversed_order_match_serial_bit_for_bit() {
        let sets = encode_set_dict(&[(1, &[10, 20]), (2, &[20, 30]), (3, &[40])]);
        let shard0_rows = vec![
            (Some("loc_shared"), 1, 2),
            (Some("loc_alpha"), 2, 1),
            (Some("café_utf8"), 3, 4),
        ];
        let shard1_rows: Vec<(Option<&str>, i32, i64)> = Vec::new();
        let shard2_rows = vec![
            (Some("loc_shared"), 2, 3),
            (Some("loc_zeta"), 1, 5),
            (Some("loc_alpha"), 2, 2),
        ];
        let mut all_rows = Vec::new();
        all_rows.extend_from_slice(&shard0_rows);
        all_rows.extend_from_slice(&shard1_rows);
        all_rows.extend_from_slice(&shard2_rows);

        let mut serial = NetworkSliceRefHasher::new_inner();
        serial.feed_network_set_dict_bytes_inner(&sets).unwrap();
        serial
            .feed_factored_office_checked_bytes_inner(&encode_checked_rows(&all_rows))
            .unwrap();

        let mut sharded_inter = NetworkSliceRefHasher::new_inner();
        sharded_inter
            .feed_network_set_dict_bytes_inner(&sets)
            .unwrap();
        sharded_inter.init_factored_office_shards_inner(3).unwrap();
        feed_interleaved(
            &mut sharded_inter,
            &[
                (2, encode_checked_rows(&shard2_rows)),
                (0, encode_checked_rows(&shard0_rows)),
                (1, encode_checked_rows(&shard1_rows)),
            ],
            7,
        );
        sharded_inter.finish_factored_office_shards_inner().unwrap();

        assert_eq!(
            sharded_inter.factored_binding_check_totals_inner(),
            serial.factored_binding_check_totals_inner()
        );
        assert_eq!(
            sharded_inter.prepare_v2_factored_inner().unwrap(),
            serial.prepare_v2_factored_inner().unwrap()
        );
        let domain = b"network-office-slice-v1\0";
        let artifact = [9u8; 16];
        for b in 0..BUCKET_COUNT {
            assert_eq!(
                sharded_inter
                    .compile_v2_bucket_inner(b, domain, artifact, 1024)
                    .unwrap(),
                serial
                    .compile_v2_bucket_inner(b, domain, artifact, 1024)
                    .unwrap()
            );
        }
    }

    #[test]
    fn sharded_checked_counters_match_serial_including_utf8_and_null_edges() {
        let sets = encode_set_dict(&[(1, &[10]), (2, &[20])]);
        let ok_utf8_64 = "é".repeat(64);
        let bad_utf8_65 = "é".repeat(65);
        let rows = vec![
            (Some(ok_utf8_64.as_str()), 1, 2),
            (Some(bad_utf8_65.as_str()), 1, 3),
            (None, 1, 5),
            (None, 99, 7),
            (Some("valid_k"), 99, 11),
            (Some(""), 99, 13),
            (Some(""), 2, 17),
        ];

        let mut serial = NetworkSliceRefHasher::new_inner();
        serial.feed_network_set_dict_bytes_inner(&sets).unwrap();
        serial
            .feed_factored_office_checked_bytes_inner(&encode_checked_rows(&rows))
            .unwrap();

        let mut sharded = NetworkSliceRefHasher::new_inner();
        sharded.feed_network_set_dict_bytes_inner(&sets).unwrap();
        sharded.init_factored_office_shards_inner(2).unwrap();
        sharded
            .feed_factored_office_checked_shard_bytes_inner(0, &encode_checked_rows(&rows[..3]))
            .unwrap();
        sharded
            .feed_factored_office_checked_shard_bytes_inner(1, &encode_checked_rows(&rows[3..]))
            .unwrap();
        sharded.finish_factored_office_shards_inner().unwrap();

        assert_eq!(
            sharded.factored_binding_check_totals_inner(),
            serial.factored_binding_check_totals_inner()
        );
        // total=58, invalid_memberships=5+7+11+13=36, invalid_location_keys=3+13+17=33
        assert_eq!(sharded.factored_binding_check_totals_inner(), (58, 36, 33));
    }

    #[test]
    fn sharded_lifecycle_rejects_missing_truncated_unfinalized_and_mixed_streams() {
        let sets = encode_set_dict(&[(1, &[10])]);
        let empty = encode_checked_rows(&[]);

        // Requires completed set dictionary first.
        let mut no_dict = NetworkSliceRefHasher::new_inner();
        assert!(no_dict.init_factored_office_shards_inner(2).is_err());
        no_dict
            .feed_network_set_dict_bytes_inner(&sets[..sets.len() - 2])
            .unwrap();
        assert!(no_dict.init_factored_office_shards_inner(2).is_err());

        // Bounds, missing shard, truncated shard, unfinalized prepare, post-finish feed.
        let mut h = NetworkSliceRefHasher::new_inner();
        h.feed_network_set_dict_bytes_inner(&sets).unwrap();
        assert!(h.init_factored_office_shards_inner(0).is_err());
        assert!(h
            .init_factored_office_shards_inner(MAX_FACTORED_OFFICE_SHARDS + 1)
            .is_err());
        h.init_factored_office_shards_inner(2).unwrap();
        assert!(h.init_factored_office_shards_inner(2).is_err());
        assert!(h.feed_factored_office_checked_bytes_inner(&empty).is_err());
        assert!(h
            .feed_factored_office_checked_shard_bytes_inner(2, &empty)
            .is_err());
        h.feed_factored_office_checked_shard_bytes_inner(0, &empty)
            .unwrap();
        // Shard 1 missing -> finish and prepare must fail.
        assert!(h.finish_factored_office_shards_inner().is_err());
        assert!(h.prepare_v2_factored_inner().is_err());
        // Truncated shard 1 (no trailer) -> finish must fail.
        h.feed_factored_office_checked_shard_bytes_inner(1, &empty[..empty.len() - 2])
            .unwrap();
        assert!(h.finish_factored_office_shards_inner().is_err());
        // Completing trailer succeeds; duplicate post-EOF bytes poison the stream so finish fails.
        h.feed_factored_office_checked_shard_bytes_inner(1, &empty[empty.len() - 2..])
            .unwrap();
        assert!(h
            .feed_factored_office_checked_shard_bytes_inner(1, &empty)
            .is_err());
        assert!(h.finish_factored_office_shards_inner().is_err());

        // Clean completion allows finish once, rejects double finish and feed-after-finish.
        let mut clean = NetworkSliceRefHasher::new_inner();
        clean.feed_network_set_dict_bytes_inner(&sets).unwrap();
        clean.init_factored_office_shards_inner(2).unwrap();
        clean
            .feed_factored_office_checked_shard_bytes_inner(0, &empty)
            .unwrap();
        clean
            .feed_factored_office_checked_shard_bytes_inner(1, &empty)
            .unwrap();
        clean.finish_factored_office_shards_inner().unwrap();
        assert!(clean.finish_factored_office_shards_inner().is_err());
        assert!(clean
            .feed_factored_office_checked_shard_bytes_inner(0, &empty)
            .is_err());
        assert_eq!(clean.prepare_v2_factored_inner().unwrap(), (0, 0));

        // Cannot initialize shards after serial office ingestion has started.
        let mut mixed = NetworkSliceRefHasher::new_inner();
        mixed.feed_network_set_dict_bytes_inner(&sets).unwrap();
        mixed
            .feed_factored_office_checked_bytes_inner(&empty)
            .unwrap();
        assert!(mixed.init_factored_office_shards_inner(2).is_err());
    }

    #[test]
    fn sharded_release_is_terminal_and_idempotent() {
        let sets = encode_set_dict(&[(1, &[10])]);
        let shard0 = encode_checked_rows(&[(Some("loc-a"), 1, 5)]);
        let mut h = NetworkSliceRefHasher::new_inner();
        h.feed_network_set_dict_bytes_inner(&sets).unwrap();
        h.init_factored_office_shards_inner(2).unwrap();
        h.feed_factored_office_checked_shard_bytes_inner(0, &shard0)
            .unwrap();
        h.release_v2_factored_inner();
        h.release_v2_factored_inner();
        assert_eq!(h.factored_binding_check_totals_inner(), (0, 0, 0));
        assert!(h.finish_factored_office_shards_inner().is_err());
        assert!(h.prepare_v2_factored_inner().is_err());
        assert!(h
            .feed_factored_office_checked_shard_bytes_inner(1, &shard0)
            .is_err());
        assert!(h.init_factored_office_shards_inner(1).is_err());
        assert!(h
            .compile_v2_bucket_inner(0, b"dom\0", [0x11u8; 16], 4096)
            .is_err());
    }

    #[test]
    fn mixing_flat_and_factored_streams_rejected_without_panic() {
        let mut flat_payload = Vec::new();
        push_copy_header(&mut flat_payload);
        flat_payload.extend_from_slice(&3i16.to_be_bytes());
        flat_payload.extend_from_slice(&4i32.to_be_bytes());
        flat_payload.extend_from_slice(&10i32.to_be_bytes());
        flat_payload.extend_from_slice(&4i32.to_be_bytes());
        flat_payload.extend_from_slice(&0i32.to_be_bytes());
        flat_payload.extend_from_slice(&5i32.to_be_bytes());
        flat_payload.extend_from_slice(b"loc-a");
        push_copy_trailer(&mut flat_payload);

        let sets = encode_set_dict(&[(1, &[10])]);
        let shard0 = encode_checked_rows(&[(Some("loc-a"), 1, 2)]);

        let mut flat_first = NetworkSliceRefHasher::new_inner();
        flat_first.feed_bytes_inner(&flat_payload).unwrap();
        assert!(flat_first.feed_network_set_dict_bytes_inner(&sets).is_err());
        assert!(flat_first.init_factored_office_shards_inner(1).is_err());
        assert!(flat_first
            .feed_factored_office_checked_bytes_inner(&shard0)
            .is_err());

        let mut factored_first = NetworkSliceRefHasher::new_inner();
        factored_first
            .feed_network_set_dict_bytes_inner(&sets)
            .unwrap();
        assert!(factored_first.feed_bytes_inner(&flat_payload).is_err());

        // Calling release_v2_factored_inner after flat finish_v2 must reject flat chunk readers.
        let mut flat_released = NetworkSliceRefHasher::new_inner();
        flat_released.feed_bytes_inner(&flat_payload).unwrap();
        flat_released
            .finish_v2_inner(b"dom\0", [0x11u8; 16])
            .unwrap();
        flat_released.release_v2_factored_inner();
        assert!(flat_released.take_v2_dict_copy_chunk_inner(4096).is_err());
        assert!(flat_released.take_v2_ref_copy_chunk_inner(4096).is_err());
    }

    #[test]
    fn sharded_invalid_utf8_and_overflow_poison_shard_and_reject_finalize() {
        let sets = encode_set_dict(&[(1, &[10])]);

        // Valid row followed by invalid UTF-8 location_key must fail and poison shard.
        let mut bad_utf8 = Vec::new();
        push_copy_header(&mut bad_utf8);
        bad_utf8.extend_from_slice(&3i16.to_be_bytes());
        bad_utf8.extend_from_slice(&5i32.to_be_bytes());
        bad_utf8.extend_from_slice(b"loc-a");
        bad_utf8.extend_from_slice(&4i32.to_be_bytes());
        bad_utf8.extend_from_slice(&1i32.to_be_bytes());
        bad_utf8.extend_from_slice(&8i32.to_be_bytes());
        bad_utf8.extend_from_slice(&1i64.to_be_bytes());
        bad_utf8.extend_from_slice(&3i16.to_be_bytes());
        bad_utf8.extend_from_slice(&2i32.to_be_bytes());
        bad_utf8.extend_from_slice(&[0xffu8, 0xfe]);
        bad_utf8.extend_from_slice(&4i32.to_be_bytes());
        bad_utf8.extend_from_slice(&1i32.to_be_bytes());
        bad_utf8.extend_from_slice(&8i32.to_be_bytes());
        bad_utf8.extend_from_slice(&1i64.to_be_bytes());
        push_copy_trailer(&mut bad_utf8);

        let mut h1 = NetworkSliceRefHasher::new_inner();
        h1.feed_network_set_dict_bytes_inner(&sets).unwrap();
        h1.init_factored_office_shards_inner(1).unwrap();
        assert!(h1
            .feed_factored_office_checked_shard_bytes_inner(0, &bad_utf8)
            .is_err());
        assert!(h1.finish_factored_office_shards_inner().is_err());
        assert!(h1.prepare_v2_factored_inner().is_err());

        // Checked i64 overflow across rows must fail and poison shard.
        let overflow = encode_checked_rows(&[(Some("loc-a"), 1, i64::MAX), (Some("loc-b"), 1, 1)]);
        let mut h2 = NetworkSliceRefHasher::new_inner();
        h2.feed_network_set_dict_bytes_inner(&sets).unwrap();
        h2.init_factored_office_shards_inner(1).unwrap();
        assert!(h2
            .feed_factored_office_checked_shard_bytes_inner(0, &overflow)
            .is_err());
        assert!(h2.finish_factored_office_shards_inner().is_err());
        assert!(h2.prepare_v2_factored_inner().is_err());
    }

    #[test]
    fn multithreaded_concurrent_lockfree_shards_match_serial_and_flat_bit_for_bit() {
        let sets = encode_set_dict(&[
            (1, &[10, 20]),
            (2, &[20, 30, 40]),
            (3, &[5, 40, 50]),
            (4, &[10, 50]),
        ]);
        let shard_count = 16usize;
        let mut per_shard_rows: Vec<Vec<(Option<String>, i32, i64)>> =
            (0..shard_count).map(|_| Vec::new()).collect();
        for idx in 0..8_000usize {
            let shard_id = idx % shard_count;
            let key = if idx % 17 == 0 {
                format!("shared_café_{:03}", idx % 40)
            } else if idx % 11 == 0 {
                format!("shared_ascii_{:04}", idx % 120)
            } else {
                format!("loc_{:06}_{:02}", idx, idx % 13)
            };
            let set_id = ((idx % 4) + 1) as i32;
            per_shard_rows[shard_id].push((Some(key.clone()), set_id, 2));
            // Consecutive duplicate (same key, same set_id) and (same key, different set_id).
            if idx % 3 == 0 {
                per_shard_rows[shard_id].push((Some(key.clone()), set_id, 3));
            }
            if idx % 5 == 0 {
                per_shard_rows[shard_id].push((Some(key), (((idx + 1) % 4) + 1) as i32, 1));
            }
            if idx % 200 == 0 {
                per_shard_rows[shard_id].push((None, 1, 4));
                per_shard_rows[shard_id].push((Some("bad_set_key".to_string()), 99, 5));
                per_shard_rows[shard_id].push((Some("".to_string()), 1, 6));
            }
        }
        let shard_streams: Vec<Vec<u8>> = per_shard_rows
            .iter()
            .map(|rows| {
                let refs: Vec<(Option<&str>, i32, i64)> = rows
                    .iter()
                    .map(|(k, s, m)| (k.as_deref(), *s, *m))
                    .collect();
                encode_checked_rows(&refs)
            })
            .collect();
        let all_serial_rows: Vec<(Option<&str>, i32, i64)> = per_shard_rows
            .iter()
            .flat_map(|rows| rows.iter().map(|(k, s, m)| (k.as_deref(), *s, *m)))
            .collect();

        let mut serial = NetworkSliceRefHasher::new_inner();
        serial.feed_network_set_dict_bytes_inner(&sets).unwrap();
        serial
            .feed_factored_office_checked_bytes_inner(&encode_checked_rows(&all_serial_rows))
            .unwrap();

        let mut parallel = NetworkSliceRefHasher::new_inner();
        parallel.feed_network_set_dict_bytes_inner(&sets).unwrap();
        parallel
            .init_factored_office_shards_inner(shard_count)
            .unwrap();

        // Feed concurrently across 8 OS threads through shared &self without external locking.
        let parallel_ref = &parallel;
        std::thread::scope(|scope| {
            for worker in 0..8usize {
                let streams_ref = &shard_streams;
                scope.spawn(move || {
                    for shard_id in (worker..shard_count).step_by(8) {
                        for piece in streams_ref[shard_id].chunks(313) {
                            parallel_ref
                                .feed_factored_office_checked_shard_bytes_inner(shard_id, piece)
                                .unwrap();
                        }
                    }
                });
            }
        });
        parallel.finish_factored_office_shards_inner().unwrap();

        assert_eq!(
            parallel.factored_binding_check_totals_inner(),
            serial.factored_binding_check_totals_inner()
        );
        let par_prep = parallel.prepare_v2_factored_inner().unwrap();
        let ser_prep = serial.prepare_v2_factored_inner().unwrap();
        assert_eq!(par_prep, ser_prep);
        assert!(par_prep.1 >= 4096); // Exercises parallel 64-way quantile-partitioned merge.
        assert_eq!(
            parallel.v2_bucket_edge_counts_inner().unwrap(),
            serial.v2_bucket_edge_counts_inner().unwrap()
        );

        let domain = b"network-office-slice-v1\0";
        let artifact = [0x77u8; 16];
        for b in 0..BUCKET_COUNT {
            assert_eq!(
                parallel
                    .compile_v2_bucket_raw_inner(b, domain, artifact, 4096)
                    .unwrap(),
                serial
                    .compile_v2_bucket_raw_inner(b, domain, artifact, 4096)
                    .unwrap()
            );
        }
    }

    #[test]
    fn cross_shard_concurrent_overflow_poisons_shard_and_rejects_finalize() {
        let sets = encode_set_dict(&[(1, &[10])]);
        let s0 = encode_checked_rows(&[(Some("loc_a"), 1, i64::MAX)]);
        let s1 = encode_checked_rows(&[(Some("loc_b"), 1, 1)]);

        let mut h = NetworkSliceRefHasher::new_inner();
        h.feed_network_set_dict_bytes_inner(&sets).unwrap();
        h.init_factored_office_shards_inner(2).unwrap();
        let h_ref = &h;
        let (r0, r1) = std::thread::scope(|scope| {
            let t0 = scope.spawn(|| h_ref.feed_factored_office_checked_shard_bytes_inner(0, &s0));
            let t1 = scope.spawn(|| h_ref.feed_factored_office_checked_shard_bytes_inner(1, &s1));
            (t0.join().unwrap(), t1.join().unwrap())
        });
        assert!(r0.is_err() || r1.is_err());
        assert!(h.finish_factored_office_shards_inner().is_err());
        assert!(h.prepare_v2_factored_inner().is_err());
    }

    #[test]
    fn parallel_quantile_merge_70k_keys_assigns_exact_global_c_order_and_drops_buckets() {
        let sets = encode_set_dict(&[(1, &[100, 200]), (2, &[200, 300])]);
        let key_count = 70_000usize;
        let keys: Vec<String> = (0..key_count)
            .map(|idx| format!("k_{:02x}_{:06}", (idx * 37) & 0xff, idx))
            .collect();
        let mut sorted_oracle = keys.clone();
        sorted_oracle.sort_unstable();
        let mut expected_id_by_key = std::collections::HashMap::with_capacity(key_count);
        for (rank, key) in sorted_oracle.iter().enumerate() {
            expected_id_by_key.insert(key.as_str(), (rank + 1) as i32);
        }

        let shard_count = 8usize;
        let shard_streams: Vec<Vec<u8>> = (0..shard_count)
            .map(|sid| {
                let rows: Vec<(Option<&str>, i32, i64)> = keys
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| idx % shard_count == sid)
                    .map(|(idx, k)| (Some(k.as_str()), if idx % 2 == 0 { 1 } else { 2 }, 1))
                    .collect();
                encode_checked_rows(&rows)
            })
            .collect();

        let mut h = NetworkSliceRefHasher::new_inner();
        h.feed_network_set_dict_bytes_inner(&sets).unwrap();
        h.init_factored_office_shards_inner(shard_count).unwrap();
        let h_ref = &h;
        std::thread::scope(|scope| {
            for (sid, stream) in shard_streams.iter().enumerate() {
                scope.spawn(move || {
                    h_ref
                        .feed_factored_office_checked_shard_bytes_inner(sid, stream)
                        .unwrap();
                });
            }
        });
        h.finish_factored_office_shards_inner().unwrap();
        let (edges, locs) = h.prepare_v2_factored_inner().unwrap();
        assert_eq!(locs, key_count as i64);
        assert_eq!(edges, (key_count * 2) as i64);

        let domain = b"network-office-slice-v1\0";
        let artifact = [0x33u8; 16];
        let mut seen = 0usize;
        for b in 0..BUCKET_COUNT {
            let (dict_raw, _ref_raw, dict_rows, _sc, _ec) = h
                .compile_v2_bucket_raw_inner(b, domain, artifact, 1024 * 1024)
                .unwrap();
            let flat: Vec<u8> = dict_raw.into_iter().flatten().collect();
            let mut pos = 0usize;
            let mut prev_oid = 0i32;
            let mut decoded_rows = 0i64;
            while pos < flat.len() {
                let ncols = i16::from_be_bytes([flat[pos], flat[pos + 1]]);
                assert_eq!(ncols, 3);
                pos += 2;
                let oid = i32::from_be_bytes(flat[pos + 4..pos + 8].try_into().unwrap());
                pos += 8;
                let klen = i32::from_be_bytes(flat[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let key = std::str::from_utf8(&flat[pos..pos + klen]).unwrap();
                pos += klen;
                let alen = i32::from_be_bytes(flat[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4 + alen;
                assert!(oid > prev_oid);
                assert_eq!(oid, expected_id_by_key[key]);
                prev_oid = oid;
                decoded_rows += 1;
                seen += 1;
            }
            assert_eq!(decoded_rows, dict_rows);
            // Slot was consumed and dropped; second compile must reject.
            assert!(h
                .compile_v2_bucket_raw_inner(b, domain, artifact, 4096)
                .is_err());
        }
        assert_eq!(seen, key_count);
    }
}
