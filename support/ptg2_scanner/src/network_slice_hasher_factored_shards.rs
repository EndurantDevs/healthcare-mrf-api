// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Sharded checked factored office ingestion for `NetworkSliceRefHasher`.
//!
//! Allows multiple PostgreSQL binary COPY streams over disjoint `(provider_system, provider_id)`
//! ranges to populate one shared `NetworkSliceRefHasher` accumulator with independent COPY stream
//! parsers and unconditional shard-completeness verification.

use crate::fhir_typed_mapping::CopyStreamState;
use crate::network_slice_hasher::NetworkSliceRefHasher;
use crate::network_slice_hasher_factored::{feed_checked_office_stream, CheckedOfficeSink};

pub(crate) const MAX_FACTORED_OFFICE_SHARDS: usize = 1024;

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
        self.factored.office_shard_streams = (0..shard_count)
            .map(|_| CopyStreamState::default())
            .collect();
        self.factored.sharded_office_initialized = true;
        self.factored.sharded_office_finished = false;
        Ok(())
    }

    /// Feed PostgreSQL binary COPY bytes for one declared shard into the shared checked accumulator.
    pub fn feed_factored_office_checked_shard_bytes_inner(
        &mut self,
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
        let Some(stream) = self.factored.office_shard_streams.get_mut(shard_id) else {
            return Err("factored office shard_id out of bounds");
        };
        let mut sink = CheckedOfficeSink {
            interner: &mut self.interner,
            sets: &self.factored.sets,
            key_buckets: &mut self.factored.key_buckets,
            buckets: &mut self.factored.buckets,
            total_rows: &mut self.factored.total_membership_rows,
            invalid_memberships: &mut self.factored.invalid_memberships,
            invalid_location_keys: &mut self.factored.invalid_location_keys,
        };
        feed_checked_office_stream(stream, chunk, &mut sink)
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
        for stream in &self.factored.office_shard_streams {
            stream.require_complete()?;
        }
        self.factored.sharded_office_finished = true;
        self.factored.office_shard_streams = Vec::new();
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
}
