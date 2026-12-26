// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;
use crate::fhir_typed_mapping::{write_field, COPY_SIGNATURE};

fn encode_three_col_stream(entries: &[(i32, &str, i64)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&COPY_HEADER_FULL);
    for &(slot, key, npi) in entries {
        out.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut out, &slot.to_be_bytes());
        write_field(&mut out, key.as_bytes());
        write_field(&mut out, &npi.to_be_bytes());
    }
    out.extend_from_slice(&COPY_TRAILER);
    out
}

#[test]
fn demuxes_split_chunks_and_spills_with_exact_digest() {
    let stream = encode_three_col_stream(&[
        (0, "ACA/100/a", 1234567893),
        (1, "ACA/200/b", 1245319599),
        (0, "ACA/100/c", 1679576722),
    ]);
    let mut demux = AcaBinaryDemuxer::new_inner(2, 1024 * 1024, 32).unwrap();
    for chunk in stream.chunks(5) {
        demux.feed_bytes_inner(chunk).unwrap();
    }
    let summaries = demux.finish_inner().unwrap();
    assert_eq!(summaries.len(), 2);
    assert_eq!(summaries[0].0, 2);
    assert_eq!(summaries[1].0, 1);

    let mut slot0_reader = demux.take_slot_reader_inner(0).unwrap();
    let mut slot0_bytes = Vec::new();
    loop {
        let part = slot0_reader.read_chunk_inner(17).unwrap();
        if part.is_empty() {
            break;
        }
        slot0_bytes.extend_from_slice(&part);
    }
    let mut hasher = Sha256::new();
    hasher.update(CAPTURE_DIGEST_PREFIX);
    hasher.update(&slot0_bytes);
    let mut expected_hex = [0u8; 64];
    write_hex_digest(&mut expected_hex, &hasher.finalize());
    assert_eq!(summaries[0].1, std::str::from_utf8(&expected_hex).unwrap());

    slot0_reader.reset_inner().unwrap();
    let reread = slot0_reader.read_all_inner().unwrap();
    assert_eq!(reread, slot0_bytes);
    slot0_reader.close_inner();
    demux.close_all_inner();
}

#[test]
fn demuxer_enforces_bounds_and_framing_errors() {
    let stream = encode_three_col_stream(&[(0, "ACA/1/x", 1234567893)]);
    let mut tiny = AcaBinaryDemuxer::new_inner(1, 20, 64).unwrap();
    assert_eq!(
        tiny.feed_bytes_inner(&stream).unwrap_err(),
        "registry_native_provider_copy_bounds"
    );

    let mut bad_slot = AcaBinaryDemuxer::new_inner(1, 1024, 64).unwrap();
    let bad_stream = encode_three_col_stream(&[(2, "ACA/1/x", 1234567893)]);
    assert_eq!(
        bad_slot.feed_bytes_inner(&bad_stream).unwrap_err(),
        "registry_native_provider_copy_changed"
    );
}

#[test]
fn maps_valid_npis_and_matches_postgres_jsonb_sha256() {
    let gen_id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let key_with_escapes = "PTG\"key\\line\n\x01";
    let mut mapper = NativeProviderFactMapper::new_inner(true);
    mapper
        .register_binding_inner(0, key_with_escapes, 489, gen_id)
        .unwrap();

    // 1234567893 is Luhn-valid; 1234567890 fails Luhn; 9999999999 is out of range.
    let stream = encode_three_col_stream(&[
        (0, key_with_escapes, 1234567893),
        (0, key_with_escapes, 1234567890),
        (0, key_with_escapes, 9999999999),
        (0, "unmapped", 1234567893),
    ]);
    mapper.begin_stream_inner().unwrap();
    for chunk in stream.chunks(7) {
        mapper.feed_bytes_inner(chunk).unwrap();
    }
    let (copy_bytes, row_count) = mapper.drain_copy_bytes_inner().unwrap();
    assert_eq!(row_count, 1);

    let expected_json =
        format!("[\"{gen_id}\", \"PTG\\\"key\\\\line\\n\\u0001\", \"npi\", \"1234567893\", 489]");
    let mut expected_hex = [0u8; 64];
    write_hex_digest(&mut expected_hex, &Sha256::digest(expected_json.as_bytes()));

    // Inspect single 5-column tuple after 19-byte header.
    assert_eq!(&copy_bytes[..19], &COPY_HEADER_FULL);
    let mut pos = 19usize;
    assert_eq!(read_be_i16(&copy_bytes, pos), 5);
    pos += 2;
    assert_eq!(read_be_i32(&copy_bytes, pos), 4);
    assert_eq!(read_be_i32(&copy_bytes, pos + 4), 489);
    pos += 8;
    assert_eq!(read_be_i32(&copy_bytes, pos), 3);
    assert_eq!(&copy_bytes[pos + 4..pos + 7], b"npi");
    pos += 7;
    assert_eq!(read_be_i32(&copy_bytes, pos), 10);
    assert_eq!(&copy_bytes[pos + 4..pos + 14], b"1234567893");
    pos += 14;
    assert_eq!(read_be_i32(&copy_bytes, pos), 64);
    assert_eq!(&copy_bytes[pos + 4..pos + 68], &expected_hex);
    pos += 68;
    assert_eq!(read_be_i32(&copy_bytes, pos), 4);
    assert_eq!(read_be_i32(&copy_bytes, pos + 4), 0);
    pos += 8;
    assert_eq!(read_be_i16(&copy_bytes, pos), -1);
}

#[test]
fn spools_pending_facts_and_drains_in_bounded_batches() {
    let gen_id = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
    let mut mapper = NativeProviderFactMapper::with_spool_threshold_inner(true, 2);
    mapper.register_binding_inner(0, "K1", 10, gen_id).unwrap();
    mapper.register_binding_inner(0, "K2", 20, gen_id).unwrap();
    // 1234567893 and 1000000004 are Luhn-valid; 1234567890 and 1000000000 fail Luhn.
    let stream = encode_three_col_stream(&[
        (0, "K1", 1234567893),
        (0, "K1", 1234567890),
        (0, "K2", 1000000000),
        (0, "K2", 1234567890),
        (0, "K2", 1000000004),
    ]);
    mapper.begin_stream_inner().unwrap();
    mapper.feed_bytes_inner(&stream).unwrap();
    assert!(mapper.has_pending_inner());
    let mut total_rows = 0usize;
    let mut batches = 0usize;
    loop {
        let (bytes, count) = mapper.drain_copy_batch_inner(2).unwrap();
        if count == 0 {
            assert!(bytes.is_empty());
            break;
        }
        assert_eq!(&bytes[..19], &COPY_HEADER_FULL);
        total_rows += count;
        batches += 1;
    }
    assert_eq!(total_rows, 2);
    assert_eq!(batches, 2);
    assert!(!mapper.has_pending_inner());
}

#[test]
fn ordered_single_file_demuxer_matches_interleaved_and_concurrent_reads() {
    let entries = [
        (1, "ACA/101/a", 1234567893),
        (1, "ACA/101/b", 1245319599),
        (3, "ACA/303/c", 1679576722),
        (4, "ACA/404/d", 1000000004),
        (4, "ACA/404/e", 1999999984),
    ];
    let stream = encode_three_col_stream(&entries);

    let mut interleaved = AcaBinaryDemuxer::new_inner_with_mode(6, 1024 * 1024, 64, false).unwrap();
    let mut ordered = AcaBinaryDemuxer::new_inner_with_mode(6, 1024 * 1024, 64, true).unwrap();
    for chunk in stream.chunks(7) {
        interleaved.feed_bytes_inner(chunk).unwrap();
        ordered.feed_bytes_inner(chunk).unwrap();
    }
    let inter_summaries = interleaved.finish_inner().unwrap();
    let ord_summaries = ordered.finish_inner().unwrap();
    assert_eq!(ord_summaries, inter_summaries);
    assert_eq!(
        ord_summaries.iter().map(|(c, _)| *c).collect::<Vec<_>>(),
        vec![0, 2, 0, 1, 2, 0]
    );

    let mut expected_bytes = Vec::with_capacity(6);
    for slot in 0..6 {
        let mut r = interleaved.take_slot_reader_inner(slot).unwrap();
        expected_bytes.push(r.read_all_inner().unwrap());
    }

    let mut ord_readers: Vec<_> = (0..6)
        .map(|slot| ordered.take_slot_reader_inner(slot).unwrap())
        .collect();
    let concurrent_bytes: Vec<Vec<u8>> = std::thread::scope(|scope| {
        let handles: Vec<_> = ord_readers
            .iter_mut()
            .map(|reader| {
                scope.spawn(move || {
                    let mut out = Vec::new();
                    loop {
                        let part = reader.read_chunk_inner(13).unwrap();
                        if part.is_empty() {
                            break;
                        }
                        out.extend_from_slice(&part);
                    }
                    // Exercise rewind via reset_inner and verify exact second read.
                    reader.reset_inner().unwrap();
                    let second = reader.read_all_inner().unwrap();
                    assert_eq!(second, out);
                    out
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(concurrent_bytes, expected_bytes);

    // Zero-slot ordered demuxer succeeds on empty stream.
    let mut empty_demux = AcaBinaryDemuxer::new_inner_with_mode(0, 1024, 64, true).unwrap();
    empty_demux
        .feed_bytes_inner(&encode_three_col_stream(&[]))
        .unwrap();
    assert!(empty_demux.finish_inner().unwrap().is_empty());

    // Out-of-order slot must be rejected in ordered mode on Unix where single-file spool is active.
    #[cfg(unix)]
    {
        let bad_stream =
            encode_three_col_stream(&[(2, "ACA/2/a", 1234567893), (1, "ACA/1/b", 1245319599)]);
        let mut bad_demux =
            AcaBinaryDemuxer::new_inner_with_mode(3, 1024 * 1024, 64, true).unwrap();
        assert!(bad_demux.feed_bytes_inner(&bad_stream).is_err());
    }

    // Per-slot max_capture_bytes cap must still be enforced in ordered mode.
    let mut capped_demux = AcaBinaryDemuxer::new_inner_with_mode(2, 30, 16, true).unwrap();
    let capped_stream =
        encode_three_col_stream(&[(0, "ACA/100/very_long_key_exceeding_cap", 1234567893)]);
    assert!(capped_demux.feed_bytes_inner(&capped_stream).is_err());
}

fn encode_four_col_stream(entries: &[(i32, &str, &str, &str)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&COPY_HEADER_FULL);
    for &(net_id, sys, pid, ev_id) in entries {
        out.extend_from_slice(&4i16.to_be_bytes());
        write_field(&mut out, &net_id.to_be_bytes());
        write_field(&mut out, sys.as_bytes());
        write_field(&mut out, pid.as_bytes());
        write_field(&mut out, ev_id.as_bytes());
    }
    out.extend_from_slice(&COPY_TRAILER);
    out
}

fn decode_four_col_stream(bytes: &[u8]) -> Vec<(i32, String, String, String)> {
    assert_eq!(&bytes[..19], &COPY_HEADER_FULL);
    let mut pos = 19usize;
    let mut out = Vec::new();
    loop {
        let ncols = read_be_i16(bytes, pos);
        pos += 2;
        if ncols == -1 {
            assert_eq!(pos, bytes.len());
            break;
        }
        assert_eq!(ncols, 4);
        assert_eq!(read_be_i32(bytes, pos), 4);
        let net_id = read_be_i32(bytes, pos + 4);
        pos += 8;
        let sys_len = read_be_i32(bytes, pos) as usize;
        let sys = std::str::from_utf8(&bytes[pos + 4..pos + 4 + sys_len])
            .unwrap()
            .to_string();
        pos += 4 + sys_len;
        let pid_len = read_be_i32(bytes, pos) as usize;
        let pid = std::str::from_utf8(&bytes[pos + 4..pos + 4 + pid_len])
            .unwrap()
            .to_string();
        pos += 4 + pid_len;
        let ev_len = read_be_i32(bytes, pos) as usize;
        let ev = std::str::from_utf8(&bytes[pos + 4..pos + 4 + ev_len])
            .unwrap()
            .to_string();
        pos += 4 + ev_len;
        out.push((net_id, sys, pid, ev));
    }
    out
}

#[test]
fn sorted_spool_orders_compact_and_general_rows_matching_collate_c_across_spill_runs() {
    let gen_a = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let gen_b = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
    // Tiny spill threshold (3 rows) forces multiple sorted spill runs on disk.
    let mut spool = ProviderOnlySortedSpool::new_inner(3);
    spool.register_binding_inner(0, "K0", 20, gen_a).unwrap();
    spool.register_binding_inner(0, "K0", 10, gen_a).unwrap();
    spool.register_binding_inner(1, "K1", 10, gen_b).unwrap();
    spool.register_binding_inner(1, "K1", 30, gen_b).unwrap();

    // Valid Luhn NPIs spanning 1xxx..2xxx; 1234567890 fails Luhn.
    let stream_a = encode_three_col_stream(&[
        (0, "K0", 2999999990),
        (0, "K0", 1000000004),
        (0, "K0", 1234567890),
        (0, "K0", 1234567893),
    ]);
    let stream_b = encode_three_col_stream(&[
        (1, "K1", 1234567893),
        (1, "K1", 1000000004),
        (1, "K1", 1999999984),
        // Duplicate of stream_a binding? No, different gen_b, but repeat exact row to test dedup:
        (1, "K1", 1999999984),
    ]);
    let stream_a_dup = encode_three_col_stream(&[(0, "K0", 1000000004)]);

    let mut worker_a = spool.new_worker_mapper_inner();
    let mut worker_b = spool.new_worker_mapper_inner();
    let mut worker_c = spool.new_worker_mapper_inner();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            worker_a.begin_stream_inner().unwrap();
            for chunk in stream_a.chunks(11) {
                worker_a.feed_bytes_inner(chunk).unwrap();
            }
            worker_a.flush_into_spool_inner(true).unwrap();
        });
        scope.spawn(move || {
            worker_b.begin_stream_inner().unwrap();
            worker_b.feed_bytes_inner(&stream_b).unwrap();
            worker_b.flush_into_spool_inner(true).unwrap();
        });
        scope.spawn(move || {
            worker_c.begin_stream_inner().unwrap();
            worker_c.feed_bytes_inner(&stream_a_dup).unwrap();
            worker_c.flush_into_spool_inner(true).unwrap();
        });
    });

    // Feed 4-column FHIR provider-only rows: compact npi, provider_directory, non-10-digit, and hex edges.
    let hex_09 = "0909090909090909090909090909090909090909090909090909090909090909";
    let hex_af = "afafafafafafafafafafafafafafafafafafafafafafafafafafafafafafafaf";
    let dup_ev_bytes =
        native_provider_evidence_id(gen_a.as_bytes(), b"K0", b"1000000004", 10, &mut Vec::new());
    let dup_ev = std::str::from_utf8(&dup_ev_bytes).unwrap();
    let four_col = encode_four_col_stream(&[
        (10, "provider_directory", "dir-z", hex_af),
        (10, "provider_directory", "dir-a", hex_09),
        (10, "npi", "1000000004", dup_ev), // exact duplicate of native row
        (10, "npi", "1000000004", hex_09),
        (10, "npi", "1000000004", hex_af),
        (20, "npi", "custom-npi-id", hex_09),
        (20, "provider_directory", "dir-20", hex_af),
    ]);
    spool.begin_po_4col_stream_inner().unwrap();
    for chunk in four_col.chunks(13) {
        spool.feed_po_4col_bytes_inner(chunk).unwrap();
    }
    spool.finish_po_4col_stream_inner().unwrap();

    // Build expected deduplicated & COLLATE "C" sorted rows independently.
    let mut expected = Vec::new();
    let mut scratch = Vec::new();
    for &(npi, net_id, gen_id, key) in &[
        (2999999990u32, 20, gen_a, "K0"),
        (1000000004u32, 20, gen_a, "K0"),
        (1234567893u32, 20, gen_a, "K0"),
        (2999999990u32, 10, gen_a, "K0"),
        (1000000004u32, 10, gen_a, "K0"),
        (1234567893u32, 10, gen_a, "K0"),
        (1234567893u32, 10, gen_b, "K1"),
        (1000000004u32, 10, gen_b, "K1"),
        (1999999984u32, 10, gen_b, "K1"),
        (1234567893u32, 30, gen_b, "K1"),
        (1000000004u32, 30, gen_b, "K1"),
        (1999999984u32, 30, gen_b, "K1"),
    ] {
        let npi_str = npi.to_string();
        let ev = native_provider_evidence_id(
            gen_id.as_bytes(),
            key.as_bytes(),
            npi_str.as_bytes(),
            net_id,
            &mut scratch,
        );
        expected.push((
            net_id,
            "npi".to_string(),
            npi_str,
            std::str::from_utf8(&ev).unwrap().to_string(),
        ));
    }
    for &(net_id, sys, pid, ev) in &[
        (10, "provider_directory", "dir-z", hex_af),
        (10, "provider_directory", "dir-a", hex_09),
        (10, "npi", "1000000004", hex_09),
        (10, "npi", "1000000004", hex_af),
        (20, "npi", "custom-npi-id", hex_09),
        (20, "provider_directory", "dir-20", hex_af),
    ] {
        expected.push((net_id, sys.to_string(), pid.to_string(), ev.to_string()));
    }
    expected.sort();
    expected.dedup();

    // Verify coarse counts and distinct providers query.
    let coarse = spool.coarse_counts_by_network_inner().unwrap();
    assert!(coarse[&10] >= 6);
    assert!(coarse[&20] >= 5);
    assert!(coarse[&30] >= 3);

    let distinct_10_20 = spool
        .distinct_providers_for_networks_inner(&[20, 10, 20])
        .unwrap();
    let mut expected_distinct: Vec<(i32, String, String)> = expected
        .iter()
        .filter(|r| r.0 == 10 || r.0 == 20)
        .map(|r| (r.0, r.1.clone(), r.2.clone()))
        .collect();
    expected_distinct.sort();
    expected_distinct.dedup();
    assert_eq!(distinct_10_20, expected_distinct);

    // Drain in small 4-row batches and verify exact COLLATE "C" order & dedup.
    let mut drained = Vec::new();
    loop {
        let (bytes, count) = spool.drain_sorted_copy_batch_inner(4).unwrap();
        if count == 0 {
            assert!(bytes.is_empty());
            break;
        }
        let rows = decode_four_col_stream(&bytes);
        assert_eq!(rows.len(), count);
        drained.extend(rows);
    }
    assert_eq!(drained, expected);

    // Verify rewindability via begin_drain_inner().
    spool.begin_drain_inner().unwrap();
    let (all_bytes, all_count) = spool.drain_sorted_copy_batch_inner(100).unwrap();
    assert_eq!(all_count, expected.len());
    assert_eq!(decode_four_col_stream(&all_bytes), expected);

    // Exclude network 20 and verify exact removed unique row count and filtered outputs.
    let expected_removed = expected.iter().filter(|r| r.0 == 20).count();
    assert_eq!(
        spool.exclude_networks_inner(&[20, 20]).unwrap(),
        expected_removed
    );
    assert_eq!(spool.exclude_networks_inner(&[20]).unwrap(), 0);
    assert!(!spool
        .coarse_counts_by_network_inner()
        .unwrap()
        .contains_key(&20));

    let after_excl_expected: Vec<_> = expected.into_iter().filter(|r| r.0 != 20).collect();
    spool.begin_drain_inner().unwrap();
    let (filtered_bytes, filtered_count) = spool.drain_sorted_copy_batch_inner(100).unwrap();
    assert_eq!(filtered_count, after_excl_expected.len());
    assert_eq!(decode_four_col_stream(&filtered_bytes), after_excl_expected);

    // Point-in-time exclude_networks allows subsequent replacement rows for network 20 to survive.
    let replacement_rows = vec![
        (20, "npi", "1000000004", "44".repeat(32)),
        (20, "aaa", "0999999999", "55".repeat(32)),
        (20, "npi", "5000000000", "66".repeat(32)),
        (20, "npi", "9999999999", "77".repeat(32)),
        (20, "npi", "100000000", "88".repeat(32)),
        (20, "npi", "10000000040", "99".repeat(32)),
        (20, "npi", "caf\u{00e9}", "aa".repeat(32)),
    ];
    let replacement_refs: Vec<(i32, &str, &str, &str)> = replacement_rows
        .iter()
        .map(|(n, s, p, e)| (*n, *s, *p, e.as_str()))
        .collect();
    let repl_stream = encode_four_col_stream(&replacement_refs);
    spool.begin_po_4col_stream_inner().unwrap();
    spool.feed_po_4col_bytes_inner(&repl_stream).unwrap();
    // Unfinished 4-col stream must reject drain/query fail-closed.
    assert!(spool.begin_drain_inner().is_err());
    assert!(spool.coarse_counts_by_network_inner().is_err());
    spool.finish_po_4col_stream_inner().unwrap();
    assert_eq!(
        spool.coarse_counts_by_network_inner().unwrap().get(&20),
        Some(&(replacement_rows.len() as u64))
    );
    let distinct_20 = spool.distinct_providers_for_networks_inner(&[20]).unwrap();
    assert_eq!(distinct_20.len(), replacement_rows.len());

    let mut combined_expected = after_excl_expected;
    for (n, s, p, e) in replacement_rows {
        combined_expected.push((n, s.to_string(), p.to_string(), e));
    }
    combined_expected.sort();
    combined_expected.dedup();
    spool.begin_drain_inner().unwrap();
    let (combined_bytes, combined_count) = spool.drain_sorted_copy_batch_inner(100).unwrap();
    assert_eq!(combined_count, combined_expected.len());
    assert_eq!(decode_four_col_stream(&combined_bytes), combined_expected);

    // clear_bindings allows re-registering fresh bindings cleanly, and conflicting generation_id fails closed.
    spool.clear_bindings_inner().unwrap();
    spool
        .register_binding_inner(0, "k-new", 30, "gen-new")
        .unwrap();
    assert!(spool
        .register_binding_inner(0, "k-new", 30, "gen-other")
        .is_err());

    // Invalid 4-column hex evidence_id fails closed and poisons subsequent drains.
    let bad_four = encode_four_col_stream(&[(10, "npi", "1000000004", &"A".repeat(64))]);
    spool.begin_po_4col_stream_inner().unwrap();
    assert!(spool.feed_po_4col_bytes_inner(&bad_four).is_err());
    assert!(spool.begin_drain_inner().is_err());

    spool.close_inner();
    assert!(spool.begin_drain_inner().is_err());
    assert!(spool.coarse_counts_by_network_inner().is_err());
    assert!(spool.is_empty_inner().is_err());

    // Empty 0-byte streams fail closed on both 4-col spool and worker mapper.
    let mut empty_spool = ProviderOnlySortedSpool::new_inner(10);
    empty_spool.begin_po_4col_stream_inner().unwrap();
    assert!(empty_spool.finish_po_4col_stream_inner().is_err());
    let empty_spool2 = ProviderOnlySortedSpool::new_inner(10);
    let mut w_empty = empty_spool2.new_worker_mapper_inner();
    w_empty.begin_stream_inner().unwrap();
    assert!(w_empty.flush_into_spool_inner(true).is_err());
    assert!(empty_spool2.begin_drain_inner().is_err());

    // Non-UTF-8 provider_id fails closed during 4-col ingestion.
    let mut utf8_spool = ProviderOnlySortedSpool::new_inner(10);
    let mut bad_utf8 = Vec::new();
    bad_utf8.extend_from_slice(COPY_SIGNATURE);
    bad_utf8.extend_from_slice(&0u32.to_be_bytes());
    bad_utf8.extend_from_slice(&0u32.to_be_bytes());
    bad_utf8.extend_from_slice(&4i16.to_be_bytes());
    write_field(&mut bad_utf8, &10i32.to_be_bytes());
    write_field(&mut bad_utf8, b"provider_directory");
    write_field(&mut bad_utf8, &[0xff, 0xfe]);
    write_field(&mut bad_utf8, "ab".repeat(32).as_bytes());
    bad_utf8.extend_from_slice(&(-1i16).to_be_bytes());
    utf8_spool.begin_po_4col_stream_inner().unwrap();
    assert!(utf8_spool.feed_po_4col_bytes_inner(&bad_utf8).is_err());
}

#[test]
fn general_rows_spill_merge_query_exclude_and_replace_under_row_limit() {
    let mut spool = ProviderOnlySortedSpool::new_inner(3);
    let h1 = "11".repeat(32);
    let h2 = "22".repeat(32);
    let h3 = "33".repeat(32);
    let h4 = "44".repeat(32);
    let h5 = "55".repeat(32);
    let batch1 = vec![
        (30, "provider_directory", "prov-z", h1.as_str()),
        (10, "provider_directory", "prov-b", h2.as_str()),
        (20, "aaa", "0999999999", h3.as_str()),
        (20, "npi", "5000000000", h4.as_str()),
        (10, "provider_directory", "prov-a", h1.as_str()),
    ];
    let batch2 = vec![
        (20, "npi", "9999999999", h5.as_str()),
        (10, "provider_directory", "prov-b", h2.as_str()), // cross-run duplicate
        (10, "provider_directory", "prov-b", h3.as_str()),
        (20, "provider_directory", "caf\u{00e9}", h2.as_str()),
        (30, "provider_directory", "prov-a", h4.as_str()),
    ];
    for batch in [&batch1, &batch2] {
        let encoded = encode_four_col_stream(batch);
        spool.begin_po_4col_stream_inner().unwrap();
        spool.feed_po_4col_bytes_inner(&encoded).unwrap();
        spool.finish_po_4col_stream_inner().unwrap();
    }

    let mut expected: Vec<(i32, String, String, String)> = batch1
        .iter()
        .chain(batch2.iter())
        .map(|&(n, s, p, e)| (n, s.to_string(), p.to_string(), e.to_string()))
        .collect();
    expected.sort();
    expected.dedup();

    // Drain in 3-row batches across spilled general runs and verify exact COLLATE "C" order & dedup.
    let mut drained = Vec::new();
    loop {
        let (bytes, count) = spool.drain_sorted_copy_batch_inner(3).unwrap();
        if count == 0 {
            break;
        }
        let rows = decode_four_col_stream(&bytes);
        assert_eq!(rows.len(), count);
        drained.extend(rows);
    }
    assert_eq!(drained, expected);

    // Distinct providers across spilled general runs.
    let distinct_10_20 = spool
        .distinct_providers_for_networks_inner(&[20, 10])
        .unwrap();
    let mut exp_distinct: Vec<(i32, String, String)> = expected
        .iter()
        .filter(|r| r.0 == 10 || r.0 == 20)
        .map(|r| (r.0, r.1.clone(), r.2.clone()))
        .collect();
    exp_distinct.sort();
    exp_distinct.dedup();
    assert_eq!(distinct_10_20, exp_distinct);

    // Exclude network 20 across spilled general runs, verify exact unique removed count, then ingest replacement.
    let expected_removed = expected.iter().filter(|r| r.0 == 20).count();
    assert_eq!(
        spool.exclude_networks_inner(&[20, 20]).unwrap(),
        expected_removed
    );
    assert_eq!(spool.exclude_networks_inner(&[20]).unwrap(), 0);
    assert!(!spool
        .coarse_counts_by_network_inner()
        .unwrap()
        .contains_key(&20));

    let repl = vec![
        (20, "provider_directory", "prov-repl-1", h1.as_str()),
        (20, "provider_directory", "prov-repl-2", h2.as_str()),
        (20, "provider_directory", "prov-repl-3", h3.as_str()),
        (20, "provider_directory", "prov-repl-4", h4.as_str()),
    ];
    let repl_encoded = encode_four_col_stream(&repl);
    spool.begin_po_4col_stream_inner().unwrap();
    spool.feed_po_4col_bytes_inner(&repl_encoded).unwrap();
    spool.finish_po_4col_stream_inner().unwrap();

    let mut after_expected: Vec<_> = expected.into_iter().filter(|r| r.0 != 20).collect();
    for &(n, s, p, e) in &repl {
        after_expected.push((n, s.to_string(), p.to_string(), e.to_string()));
    }
    after_expected.sort();
    after_expected.dedup();

    spool.begin_drain_inner().unwrap();
    let (all_bytes, all_count) = spool.drain_sorted_copy_batch_inner(100).unwrap();
    assert_eq!(all_count, after_expected.len());
    assert_eq!(decode_four_col_stream(&all_bytes), after_expected);

    // Rewind verify after general spill replacement.
    spool.begin_drain_inner().unwrap();
    let (rewind_bytes, rewind_count) = spool.drain_sorted_copy_batch_inner(100).unwrap();
    assert_eq!(rewind_count, after_expected.len());
    assert_eq!(decode_four_col_stream(&rewind_bytes), after_expected);
    spool.close_inner();
}
