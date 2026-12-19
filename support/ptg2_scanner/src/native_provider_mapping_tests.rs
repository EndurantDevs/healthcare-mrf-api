// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;
use crate::fhir_typed_mapping::write_field;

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
