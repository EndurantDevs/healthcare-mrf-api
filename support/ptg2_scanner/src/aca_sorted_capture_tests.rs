// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
use super::*;
use crate::native_provider_mapping::AcaBinaryDemuxer;

fn encode_compact_copy(rows: &[(i32, i64)]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(COPY_HEADER_FULL.len() + rows.len() * 22 + 2);
    buf.extend_from_slice(&COPY_HEADER_FULL);
    for &(ord, npi) in rows {
        buf.extend_from_slice(&2i16.to_be_bytes());
        buf.extend_from_slice(&4i32.to_be_bytes());
        buf.extend_from_slice(&ord.to_be_bytes());
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&npi.to_be_bytes());
    }
    buf.extend_from_slice(&COPY_TRAILER);
    buf
}

fn encode_ordered_oracle_copy(rows: &[(usize, &str, i64)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&COPY_HEADER_FULL);
    for &(slot, key, npi) in rows {
        let key_bytes = key.as_bytes();
        buf.extend_from_slice(&3i16.to_be_bytes());
        buf.extend_from_slice(&4i32.to_be_bytes());
        buf.extend_from_slice(&(slot as i32).to_be_bytes());
        buf.extend_from_slice(&(key_bytes.len() as i32).to_be_bytes());
        buf.extend_from_slice(key_bytes);
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&npi.to_be_bytes());
    }
    buf.extend_from_slice(&COPY_TRAILER);
    buf
}

fn run_oracle(
    slot_count: usize,
    sorted_unique: &[(usize, &str, i64)],
) -> (Vec<(usize, String)>, Vec<Vec<u8>>) {
    let mut oracle = AcaBinaryDemuxer::new_inner_with_mode(
        slot_count,
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        true,
    )
    .unwrap();
    let frame = encode_ordered_oracle_copy(sorted_unique);
    oracle.feed_bytes_inner(&frame).unwrap();
    let summaries = oracle.finish_inner().unwrap();
    let mut payloads = Vec::with_capacity(slot_count);
    for slot in 0..slot_count {
        let mut reader = oracle.take_slot_reader_inner(slot).unwrap();
        payloads.push(reader.read_all_inner().unwrap());
    }
    (summaries, payloads)
}

#[test]
fn aca_sorted_capture_matches_ordered_oracle_across_shards_and_byte_splits() {
    // Include ASCII punctuation / case order sensitive to COLLATE "C": '!' < '0' < 'A' < '_' < 'a'
    let slot_keys = vec![
        vec![
            "!tier".to_owned(),
            "A-tier".to_owned(),
            "_tier".to_owned(),
            "a-tier".to_owned(),
        ],
        vec![],
        vec!["ACATier/001".to_owned(), "ACATier/002".to_owned()],
    ];
    let expected_unique = vec![
        (0usize, "!tier", 1_000_000_000i64),
        (0usize, "!tier", 2_999_999_999i64),
        (0usize, "A-tier", 1_234_567_890i64),
        (0usize, "_tier", 1_234_567_890i64),
        (0usize, "a-tier", 1_111_111_111i64),
        (2usize, "ACATier/001", 1_555_555_555i64),
        (2usize, "ACATier/002", 1_555_555_555i64),
        (2usize, "ACATier/002", 2_000_000_000i64),
    ];
    let (oracle_summaries, oracle_payloads) = run_oracle(3, &expected_unique);

    let mut cap = AcaSortedCapture::new_inner(
        slot_keys,
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        1024,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let s0 = cap.open_shard_inner().unwrap();
    let s1 = cap.open_shard_inner().unwrap();
    // Reverse order + cross-shard duplicates
    let f0 = encode_compact_copy(&[
        (5, 2_000_000_000),
        (3, 1_111_111_111),
        (0, 2_999_999_999),
        (2, 1_234_567_890),
        (5, 1_555_555_555),
    ]);
    let f1 = encode_compact_copy(&[
        (0, 1_000_000_000),
        (5, 2_000_000_000),
        (4, 1_555_555_555),
        (1, 1_234_567_890),
        (0, 2_999_999_999),
    ]);
    // Feed shard 0 1 byte at a time to test partial framing splits
    for b in f0.chunks(1) {
        cap.feed_shard_bytes_inner(s0, b).unwrap();
    }
    assert_eq!(cap.finish_shard_inner(s0).unwrap(), 5);
    cap.feed_shard_bytes_inner(s1, &f1).unwrap();
    assert_eq!(cap.finish_shard_inner(s1).unwrap(), 5);

    let (summaries, input_rows, unique_rows) = cap.finish_inner().unwrap();
    assert_eq!(input_rows, 10);
    assert_eq!(unique_rows, 8);
    assert_eq!(summaries, oracle_summaries);
    for (slot, expected_payload) in oracle_payloads.iter().enumerate() {
        let mut reader = cap.take_slot_reader_inner(slot).unwrap();
        assert_eq!(reader.read_all_inner().unwrap(), *expected_payload);
        reader.reset_inner().unwrap();
        assert_eq!(reader.read_all_inner().unwrap(), *expected_payload);
    }
    cap.close_all_inner();
}

#[test]
fn aca_sorted_capture_external_spill_and_multipass_fanin_matches_oracle() {
    let slot_keys = vec![
        vec!["k0".to_owned(), "k1".to_owned()],
        vec!["k2".to_owned()],
        vec!["k3".to_owned(), "k4".to_owned()],
    ];
    let key_lookup = [(0usize, "k0"), (0, "k1"), (1, "k2"), (2, "k3"), (2, "k4")];
    let mut raw_rows: Vec<(i32, i64)> = Vec::new();
    let mut expected_set = std::collections::BTreeSet::new();
    // Generate > 20 spill runs with max_in_mem_rows = 4 to exercise >16-way multi-pass compaction!
    for i in (0..90i64).rev() {
        let ord = (i % 5) as i32;
        let npi = 1_000_000_000 + (i % 37) * 1000 + (ord as i64);
        raw_rows.push((ord, npi));
        raw_rows.push((ord, npi)); // duplicate within stream
        let (slot, key) = key_lookup[ord as usize];
        expected_set.insert((slot, key, npi));
    }
    let expected_unique: Vec<(usize, &str, i64)> = expected_set.into_iter().collect();
    let (oracle_summaries, oracle_payloads) = run_oracle(3, &expected_unique);

    let mut cap = AcaSortedCapture::new_inner(
        slot_keys,
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        4, // forces >20 spill runs!
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    // Feed small chunks across shards so >20 distinct spill runs are written (>MAX_MERGE_FANIN=16)
    for chunk in raw_rows.chunks(8) {
        let sid = cap.open_shard_inner().unwrap();
        let frame = encode_compact_copy(chunk);
        cap.feed_shard_bytes_inner(sid, &frame).unwrap();
        cap.finish_shard_inner(sid).unwrap();
    }
    assert!(cap.store.lock().unwrap().runs.len() > MAX_MERGE_FANIN);
    let (summaries, input_rows, unique_rows) = cap.finish_inner().unwrap();
    assert_eq!(input_rows, raw_rows.len() as u64);
    assert_eq!(unique_rows, expected_unique.len() as u64);
    assert_eq!(summaries, oracle_summaries);
    for (slot, expected_payload) in oracle_payloads.iter().enumerate() {
        let mut reader = cap.take_slot_reader_inner(slot).unwrap();
        assert_eq!(reader.read_all_inner().unwrap(), *expected_payload);
    }
}

#[test]
fn aca_sorted_capture_rejects_malformed_inputs_and_bounds() {
    // Non-strictly increasing keys rejected
    assert!(AcaSortedCapture::new_inner(
        vec![vec!["b".to_owned(), "a".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .is_err());

    // Out-of-range NPI rejected
    let cap = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let bad_npi = encode_compact_copy(&[(0, 999_999_999)]);
    assert_eq!(
        cap.feed_bytes_inner(&bad_npi).unwrap_err(),
        "registry_native_provider_copy_changed"
    );

    // Out-of-range ordinal rejected
    let cap2 = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let bad_ord = encode_compact_copy(&[(1, 1_000_000_000)]);
    assert_eq!(
        cap2.feed_bytes_inner(&bad_ord).unwrap_err(),
        "registry_native_provider_copy_changed"
    );

    // max_capture_bytes exceeded rejected
    let mut cap3 = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        COPY_HEADER_FULL.len() + COPY_TRAILER.len() + 5,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    cap3.feed_bytes_inner(&encode_compact_copy(&[(0, 1_000_000_000)]))
        .unwrap();
    assert_eq!(
        cap3.finish_inner().unwrap_err(),
        "registry_native_provider_copy_bounds"
    );

    // max_spill_bytes exceeded rejected
    let cap4 = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        2,
        16, // fits only 2 u64s
    )
    .unwrap();
    let sid0 = cap4.open_shard_inner().unwrap();
    cap4.feed_shard_bytes_inner(
        sid0,
        &encode_compact_copy(&[(0, 1_000_000_001), (0, 1_000_000_002)]),
    )
    .unwrap();
    cap4.finish_shard_inner(sid0).unwrap();
    let sid1 = cap4.open_shard_inner().unwrap();
    assert_eq!(
        cap4.feed_shard_bytes_inner(
            sid1,
            &encode_compact_copy(&[(0, 1_000_000_003), (0, 1_000_000_004)]),
        )
        .unwrap_err(),
        "registry_native_provider_copy_bounds"
    );
    // Sticky store failure: subsequent finish_inner must fail instead of returning Ok.
    let mut cap4_mut = cap4;
    assert!(cap4_mut.finish_inner().is_err());
}

#[test]
fn aca_sorted_capture_enforces_packet_invariant_ram_signed_ext_live_spill_and_poisoning() {
    // 1. Packet-boundary-invariant max_in_mem_rows enforcement (10 distinct rows with max=8, spill=0 fails identically for 1 chunk or split chunks).
    let rows10: Vec<(i32, i64)> = (0..10).map(|i| (0, 1_000_000_000 + i)).collect();
    let full_frame = encode_compact_copy(&rows10);
    for split_at in [full_frame.len(), 195usize, 100usize] {
        let mut cap = AcaSortedCapture::new_inner(
            vec![vec!["k".to_owned()]],
            DEFAULT_MAX_CAPTURE_BYTES,
            DEFAULT_SPOOL_THRESHOLD_BYTES,
            8,
            0,
        )
        .unwrap();
        let sid = cap.open_shard_inner().unwrap();
        let first = cap.feed_shard_bytes_inner(sid, &full_frame[..split_at]);
        let second = if first.is_ok() && split_at < full_frame.len() {
            cap.feed_shard_bytes_inner(sid, &full_frame[split_at..])
        } else {
            first
        };
        assert_eq!(second.unwrap_err(), "registry_native_provider_copy_bounds");
        assert!(cap.finish_shard_inner(sid).is_err());
        assert!(cap.finish_inner().is_err());
    }

    // 2. Signed negative header ext_len rejected immediately; positive ext_len skipped incrementally without retaining.
    let cap_neg = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let mut neg_hdr = Vec::new();
    neg_hdr.extend_from_slice(COPY_SIG_PREFIX);
    neg_hdr.extend_from_slice(&0u32.to_be_bytes());
    neg_hdr.extend_from_slice(&(-1i32).to_be_bytes());
    assert_eq!(
        cap_neg.feed_bytes_inner(&neg_hdr).unwrap_err(),
        "registry_native_provider_copy_changed"
    );

    let mut cap_ext = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let mut ext_frame = Vec::new();
    ext_frame.extend_from_slice(COPY_SIG_PREFIX);
    ext_frame.extend_from_slice(&0u32.to_be_bytes());
    ext_frame.extend_from_slice(&64i32.to_be_bytes());
    ext_frame.extend_from_slice(&[0x55u8; 64]);
    ext_frame
        .extend_from_slice(&encode_compact_copy(&[(0, 1_000_000_001)])[COPY_HEADER_FULL.len()..]);
    for chunk in ext_frame.chunks(7) {
        cap_ext.feed_bytes_inner(chunk).unwrap();
    }
    let (summaries, inp, uniq) = cap_ext.finish_inner().unwrap();
    assert_eq!((summaries[0].0, inp, uniq), (1, 1, 1));

    // 3. Multi-pass compaction strictly honors live max_spill_bytes (17 runs * 8B = 136B cannot compact inside 136B ceiling).
    let mut cap_tight = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        1,
        17 * 8,
    )
    .unwrap();
    for i in 0..17i64 {
        let sid = cap_tight.open_shard_inner().unwrap();
        cap_tight
            .feed_shard_bytes_inner(sid, &encode_compact_copy(&[(0, 1_000_000_000 + i)]))
            .unwrap();
        cap_tight.finish_shard_inner(sid).unwrap();
    }
    assert_eq!(
        cap_tight.finish_inner().unwrap_err(),
        "registry_native_provider_copy_bounds"
    );

    // 4. Trailing bytes after EOF poisons shard so finish_shard fails, and close_all is permanently terminal.
    let mut cap_poison = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let sid = cap_poison.open_shard_inner().unwrap();
    let mut bad_tail = encode_compact_copy(&[(0, 1_000_000_001)]);
    bad_tail.extend_from_slice(&[0x01, 0x02]);
    assert!(cap_poison.feed_shard_bytes_inner(sid, &bad_tail).is_err());
    assert!(cap_poison.finish_shard_inner(sid).is_err());
    cap_poison.close_all_inner();
    assert!(cap_poison.open_shard_inner().is_err());
    assert!(cap_poison.finish_inner().is_err());

    // 5. Feeding bytes after finish_shard poisons the shard so later finish_shard and finish_inner fail.
    let mut cap_post_finish = AcaSortedCapture::new_inner(
        vec![vec!["k".to_owned()]],
        DEFAULT_MAX_CAPTURE_BYTES,
        DEFAULT_SPOOL_THRESHOLD_BYTES,
        16,
        DEFAULT_ACA_MAX_SPILL_BYTES,
    )
    .unwrap();
    let sid_pf = cap_post_finish.open_shard_inner().unwrap();
    cap_post_finish
        .feed_shard_bytes_inner(sid_pf, &encode_compact_copy(&[(0, 1_000_000_001)]))
        .unwrap();
    assert_eq!(cap_post_finish.finish_shard_inner(sid_pf).unwrap(), 1);
    assert!(cap_post_finish
        .feed_shard_bytes_inner(sid_pf, b"bad")
        .is_err());
    assert!(cap_post_finish.finish_shard_inner(sid_pf).is_err());
    assert!(cap_post_finish.finish_inner().is_err());
}
