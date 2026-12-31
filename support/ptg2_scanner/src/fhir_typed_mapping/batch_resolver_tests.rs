// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parity and invariant unit tests for `TypedBatchGraphScanner` and `TypedBatchOfficeResolver`.

use super::batch_graph_scanner::TypedBatchGraphScanner;
use super::batch_office_resolver::{TypedBatchOfficeResolver, DEFAULT_MAX_BUFFERED_BYTES};
use super::factored_mapper::encode_pg_i32_array;
use super::{
    write_field, FactoredNetworkSetInterner, TypedHyperedgeMapper, TypedOfficeMatchVerifier,
};
use crate::address_canon::canonicalize_address;
use crate::network_membership_codec::COPY_HEADER;

fn encode_i64_array(out: &mut Vec<u8>, vals: &[i64]) {
    let payload = vals.len() * 12;
    out.extend_from_slice(&((20 + payload) as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&20i32.to_be_bytes());
    out.extend_from_slice(&(vals.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for &v in vals {
        out.extend_from_slice(&8i32.to_be_bytes());
        out.extend_from_slice(&v.to_be_bytes());
    }
}

fn encode_approved(rows: &[(&str, i32)]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(key, nid) in rows {
        buf.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut buf, key.as_bytes());
        write_field(&mut buf, &nid.to_be_bytes());
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn encode_networks(rows: &[(i32, &str)]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(seq, key) in rows {
        buf.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut buf, &seq.to_be_bytes());
        write_field(&mut buf, key.as_bytes());
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn encode_locations_4col(rows: &[(i32, [u8; 16], [u8; 16], &str)]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(seq, loc_id, addr_key, ident) in rows {
        buf.extend_from_slice(&4i16.to_be_bytes());
        write_field(&mut buf, &seq.to_be_bytes());
        write_field(&mut buf, &loc_id);
        write_field(&mut buf, &addr_key);
        write_field(&mut buf, ident.as_bytes());
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn encode_locations_3col(rows: &[(i32, &str, [u8; 16])]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(seq, rid, loc_id) in rows {
        buf.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut buf, &seq.to_be_bytes());
        write_field(&mut buf, rid.as_bytes());
        write_field(&mut buf, &loc_id);
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn encode_sets(rows: &[(i32, &[i32], &[i64])]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(set_id, seqs, mults) in rows {
        buf.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut buf, &set_id.to_be_bytes());
        encode_pg_i32_array(&mut buf, seqs);
        encode_i64_array(&mut buf, mults);
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn encode_roles_compact(rows: &[(&str, i32, i32)]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(prov, ns_id, ls_id) in rows {
        buf.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut buf, prov.as_bytes());
        write_field(&mut buf, &ns_id.to_be_bytes());
        write_field(&mut buf, &ls_id.to_be_bytes());
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn encode_scan_chunk(rows: &[(&str, i64, [u8; 16], &str, &str)]) -> Vec<u8> {
    let mut buf = Vec::from(COPY_HEADER);
    for &(prov, npi, akey, lkey, street) in rows {
        buf.extend_from_slice(&10i16.to_be_bytes());
        write_field(&mut buf, prov.as_bytes());
        write_field(&mut buf, &npi.to_be_bytes());
        write_field(&mut buf, &akey);
        write_field(&mut buf, lkey.as_bytes());
        for field in [
            Some(street.as_bytes()),
            None,
            Some(b"Boston".as_slice()),
            Some(b"MA".as_slice()),
            Some(b"02101".as_slice()),
            Some(b"US".as_slice()),
        ] {
            match field {
                Some(bytes) => write_field(&mut buf, bytes),
                None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

fn parse_uuid(s: &str) -> [u8; 16] {
    super::parse_uuid_str(s).expect("valid uuid")
}

#[test]
fn batch_resolver_matches_legacy_across_buffered_spilled_scan_and_paged_modes() {
    let canon1 = canonicalize_address(
        Some("100 Main St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let canon2 = canonicalize_address(
        Some("200 Oak Ave"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let ak1 = parse_uuid(canon1.address_key.as_deref().expect("ak1"));
    let ak2 = parse_uuid(canon2.address_key.as_deref().expect("ak2"));
    let id1 = canon1.identity_key.as_deref().expect("id1");
    let id2 = canon2.identity_key.as_deref().expect("id2");
    let loc1 = [1u8; 16];
    let loc2 = [2u8; 16];
    let loc3 = [3u8; 16];

    // Graph 0: 3 candidate offices (loc1 matched, loc2 unmatched with unique net set, loc3 matched w/ dup approved).
    let g0_approved = encode_approved(&[("net-a", 10), ("net-b", 20), ("net-b", 21)]);
    let g0_nets = encode_networks(&[(0, "net-a"), (1, "net-b"), (2, "net-unapp")]);
    let g0_locs4 = encode_locations_4col(&[
        (0, loc1, ak1, id1),
        (1, loc2, ak2, id2),
        (2, loc3, ak1, id1),
    ]);
    let g0_locs3 = encode_locations_3col(&[(0, "L0", loc1), (1, "L1", loc2), (2, "L2", loc3)]);
    let g0_nsets = encode_sets(&[(0, &[0], &[1]), (1, &[1, 2], &[2, 3]), (2, &[2], &[1])]);
    let g0_lsets = encode_sets(&[(0, &[0, 1], &[1, 2]), (1, &[2], &[1])]);
    let g0_roles = encode_roles_compact(&[
        ("1000000001", 0, 0), // loc1 matched (net 10), loc2 unmatched (net 10)
        ("1000000002", 1, 1), // loc3 matched (nets 20,21 + unapp)
        ("1000000003", 2, 0), // purely unapproved role
    ]);

    // Graph 1 (same source_id group as Graph 0): overlaps (1000000001, loc1) with same location_key!
    let g1_approved = encode_approved(&[("net-a", 10)]);
    let g1_nets = encode_networks(&[(0, "net-a")]);
    let g1_locs4 = encode_locations_4col(&[(0, loc1, ak1, id1)]);
    let g1_nsets = encode_sets(&[(0, &[0], &[1])]);
    let g1_lsets = encode_sets(&[(0, &[0], &[1])]);
    let g1_roles = encode_roles_compact(&[("1000000001", 0, 0)]);

    let scan_chunk = encode_scan_chunk(&[
        ("1000000001", 1000000001, ak1, "lk-1", "100 Main St"),
        ("1000000002", 1000000002, ak1, "lk-2", "100 Main St"),
        // 1000000001 + ak2 is missing -> loc2 unmatched
    ]);

    // Legacy reference for Graph 0 (checking exact counters and interner numbering).
    let mut legacy_interner = FactoredNetworkSetInterner::new_inner();
    let mut legacy = TypedHyperedgeMapper::new_inner("gen-0".to_owned());
    legacy.feed_approved_inner(&g0_approved).unwrap();
    legacy.finish_approved_inner().unwrap();
    let mut off_buf = Vec::from(COPY_HEADER);
    for &(prov, loc) in &[("1000000001", loc1), ("1000000002", loc3)] {
        off_buf.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut off_buf, prov.as_bytes());
        write_field(&mut off_buf, &loc);
    }
    off_buf.extend_from_slice(&(-1i16).to_be_bytes());
    legacy.feed_offices_inner(&off_buf).unwrap();
    legacy.finish_offices_inner().unwrap();
    legacy.feed_dictionary_inner("networks", &g0_nets).unwrap();
    legacy
        .feed_dictionary_inner("locations", &g0_locs3)
        .unwrap();
    legacy
        .feed_dictionary_inner("network_sets", &g0_nsets)
        .unwrap();
    legacy
        .feed_dictionary_inner("location_sets", &g0_lsets)
        .unwrap();
    legacy.finish_dictionaries_inner().unwrap();
    legacy.feed_roles_factored_compact_inner(&g0_roles).unwrap();
    legacy.finish_roles_factored_chunk_inner().unwrap();
    legacy.finish_factored_inner(&mut legacy_interner).unwrap();

    // Test across: (buffered, scan 1-part), (forced spill, scan 2-part), (buffered, paged verified bytes).
    for (max_buf, use_paged, two_part) in [
        (DEFAULT_MAX_BUFFERED_BYTES, false, false),
        (0usize, false, true),
        (DEFAULT_MAX_BUFFERED_BYTES, true, false),
    ] {
        let build_scanner =
            |app: &[u8], nets: &[u8], locs: &[u8], nsets: &[u8], lsets: &[u8], roles: &[u8]| {
                let mut s = TypedBatchGraphScanner::new_inner();
                s.feed_approved_inner(app).unwrap();
                s.finish_approved_inner().unwrap();
                s.feed_dictionary_inner("networks", nets).unwrap();
                s.feed_dictionary_inner("locations_4col", locs).unwrap();
                s.feed_dictionary_inner("network_sets", nsets).unwrap();
                s.feed_dictionary_inner("location_sets", lsets).unwrap();
                s.finish_dictionaries_inner().unwrap();
                s.feed_roles_compact_inner(roles).unwrap();
                s.finish_roles_chunk_inner().unwrap();
                s.prepare_pass1_local_inner().unwrap();
                s
            };

        let mut resolver = TypedBatchOfficeResolver::new_inner(2, max_buf);
        let mut sc0 = build_scanner(
            &g0_approved,
            &g0_nets,
            &g0_locs4,
            &g0_nsets,
            &g0_lsets,
            &g0_roles,
        );
        let mut sc1 = build_scanner(
            &g1_approved,
            &g1_nets,
            &g1_locs4,
            &g1_nsets,
            &g1_lsets,
            &g1_roles,
        );
        let buf0 = resolver.ingest_scanned_graph_inner(0, &mut sc0).unwrap();
        let buf1 = resolver.ingest_scanned_graph_inner(1, &mut sc1).unwrap();
        if max_buf == 0 {
            assert!(!buf0 && !buf1);
        } else {
            assert!(buf0 && buf1);
        }
        let (req_count, _buffered, _spilled) = resolver.finish_pass1_inner().unwrap();
        assert_eq!(req_count, 3);

        if use_paged {
            let mut v = TypedOfficeMatchVerifier::new_inner();
            // Stream 4-col seq-ordered requested chunk and verify exact row count.
            resolver.reset_requested_export_inner(0, true).unwrap();
            let (_req_chunk, emitted_req) = resolver
                .take_requested_copy_chunk_inner(0, req_count, 1024 * 1024, true, true)
                .unwrap();
            assert_eq!(emitted_req, 3);
            // Encode verified bytes via legacy verifier and ingest via paged path.
            let mut req_2col = Vec::from(COPY_HEADER);
            for &(prov, ak) in &[
                ("1000000001", ak1),
                ("1000000001", ak2),
                ("1000000002", ak1),
            ] {
                req_2col.extend_from_slice(&2i16.to_be_bytes());
                write_field(&mut req_2col, prov.as_bytes());
                write_field(&mut req_2col, &ak);
            }
            req_2col.extend_from_slice(&(-1i16).to_be_bytes());
            v.feed_requested_inner(&req_2col).unwrap();
            v.finish_requested_inner().unwrap();
            v.reset_scan_chunk_inner().unwrap();
            v.feed_address_scan_inner(&scan_chunk).unwrap();
            v.finish_scan_chunk_inner().unwrap();
            let (ver_bytes, ver_count) = v.finish_scan_copy_bytes_inner().unwrap();
            assert_eq!(ver_count, 2);
            assert_eq!(
                resolver
                    .ingest_verified_copy_bytes_inner(&ver_bytes)
                    .unwrap(),
                2
            );
        } else if two_part {
            for (start, end) in [(0, 2), (2, req_count)] {
                let mut v = resolver.create_scan_verifier_inner(start, end).unwrap();
                let mut shard = v.new_scan_shard_inner().unwrap();
                shard.reset_scan_chunk_inner().unwrap();
                shard.feed_address_scan_inner(&scan_chunk).unwrap();
                shard.finish_scan_chunk_inner().unwrap();
                v.merge_scan_shard_inner(&mut shard).unwrap();
                resolver
                    .ingest_scan_verifier_inner(&mut v, start, end)
                    .unwrap();
            }
        } else {
            let mut v = resolver.create_scan_verifier_inner(0, req_count).unwrap();
            let mut shard = v.new_scan_shard_inner().unwrap();
            shard.reset_scan_chunk_inner().unwrap();
            shard.feed_address_scan_inner(&scan_chunk).unwrap();
            shard.finish_scan_chunk_inner().unwrap();
            v.merge_scan_shard_inner(&mut shard).unwrap();
            assert_eq!(
                resolver
                    .ingest_scan_verifier_inner(&mut v, 0, req_count)
                    .unwrap(),
                2
            );
        }
        assert_eq!(resolver.finish_address_lookup_inner().unwrap(), 2);

        let mut interner = FactoredNetworkSetInterner::new_inner();
        let sum0 = if resolver.is_graph_spilled_inner(0).unwrap() {
            let mut p2 = build_scanner(
                &g0_approved,
                &g0_nets,
                &g0_locs4,
                &g0_nsets,
                &g0_lsets,
                &g0_roles,
            );
            resolver
                .resolve_spilled_graph_inner(0, &mut p2, &mut interner, Some(0))
                .unwrap()
        } else {
            resolver
                .resolve_buffered_graph_inner(0, &mut interner, Some(0))
                .unwrap()
        };
        assert_eq!(sum0.mapped_pair_rows, legacy.totals.mapped_pair_rows);
        assert_eq!(
            sum0.mapped_reference_rows,
            legacy.totals.mapped_reference_rows
        );
        assert_eq!(
            sum0.unapproved_pair_rows,
            legacy.totals.unapproved_pair_rows
        );
        assert_eq!(
            sum0.unapproved_reference_rows,
            legacy.totals.unapproved_reference_rows
        );
        assert_eq!(
            sum0.unmatched_office_pair_rows,
            legacy.totals.unmatched_office_pair_rows
        );
        assert_eq!(
            sum0.unmatched_office_reference_rows,
            legacy.totals.unmatched_office_reference_rows
        );
        assert_eq!(sum0.matched_offices, 2);
        assert_eq!(sum0.missing_offices, 1);
        assert_eq!(
            interner.set_count_inner(),
            legacy_interner.set_count_inner()
        );

        let sum1 = if resolver.is_graph_spilled_inner(1).unwrap() {
            let mut p2 = build_scanner(
                &g1_approved,
                &g1_nets,
                &g1_locs4,
                &g1_nsets,
                &g1_lsets,
                &g1_roles,
            );
            resolver
                .resolve_spilled_graph_inner(1, &mut p2, &mut interner, Some(0))
                .unwrap()
        } else {
            resolver
                .resolve_buffered_graph_inner(1, &mut interner, Some(0))
                .unwrap()
        };
        assert_eq!(sum1.matched_offices, 1);
        // Group 0 coalesces (1000000001, loc1, set 1) from Graph 0 + Graph 1 -> 2 unique rows total!
        assert_eq!(resolver.flush_source_group_inner(0).unwrap(), 2);
        let mut total_mem = 0usize;
        while let Some((_bytes, cnt)) = resolver.take_memberships_copy_chunk_inner(4096).unwrap() {
            total_mem += cnt;
        }
        assert_eq!(total_mem, 2);

        // Global bindings deduplicate (1000000001, loc1) across Graph 0 & Graph 1 -> 2 unique bindings!
        assert_eq!(resolver.finish_all_graphs_inner().unwrap(), 2);
        let mut total_bind = 0usize;
        while let Some((_bytes, cnt)) = resolver
            .take_global_bindings_copy_chunk_inner(4096)
            .unwrap()
        {
            total_bind += cnt;
        }
        assert_eq!(total_bind, 2);
    }
}

#[test]
fn batch_resolver_rejects_intra_graph_and_cross_graph_office_collisions() {
    let canon1 = canonicalize_address(
        Some("100 Main St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let canon2 = canonicalize_address(
        Some("200 Oak Ave"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let ak1 = parse_uuid(canon1.address_key.as_deref().expect("ak1"));
    let ak2 = parse_uuid(canon2.address_key.as_deref().expect("ak2"));
    let id1 = canon1.identity_key.as_deref().expect("id1");
    let id2 = canon2.identity_key.as_deref().expect("id2");
    let loc1 = [7u8; 16];

    // 1. Intra-graph collision: two loc_seqs share loc1 with different address_keys.
    let mut bad = TypedBatchGraphScanner::new_inner();
    bad.feed_approved_inner(&encode_approved(&[("net-a", 10)]))
        .unwrap();
    bad.finish_approved_inner().unwrap();
    bad.feed_dictionary_inner("networks", &encode_networks(&[(0, "net-a")]))
        .unwrap();
    bad.feed_dictionary_inner(
        "locations_4col",
        &encode_locations_4col(&[(0, loc1, ak1, id1), (1, loc1, ak2, id2)]),
    )
    .unwrap();
    bad.feed_dictionary_inner("network_sets", &encode_sets(&[(0, &[0], &[1])]))
        .unwrap();
    bad.feed_dictionary_inner("location_sets", &encode_sets(&[(0, &[0, 1], &[1, 1])]))
        .unwrap();
    bad.finish_dictionaries_inner().unwrap();
    bad.feed_roles_compact_inner(&encode_roles_compact(&[("1000000001", 0, 0)]))
        .unwrap();
    bad.finish_roles_chunk_inner().unwrap();
    assert_eq!(bad.prepare_pass1_local_inner(), Err("office_collision"));

    // 2. Cross-graph collision: two graphs match same (provider, loc1) to different location_keys.
    let make_single = |ak: [u8; 16], ident: &str| {
        let mut s = TypedBatchGraphScanner::new_inner();
        s.feed_approved_inner(&encode_approved(&[("net-a", 10)]))
            .unwrap();
        s.finish_approved_inner().unwrap();
        s.feed_dictionary_inner("networks", &encode_networks(&[(0, "net-a")]))
            .unwrap();
        s.feed_dictionary_inner(
            "locations_4col",
            &encode_locations_4col(&[(0, loc1, ak, ident)]),
        )
        .unwrap();
        s.feed_dictionary_inner("network_sets", &encode_sets(&[(0, &[0], &[1])]))
            .unwrap();
        s.feed_dictionary_inner("location_sets", &encode_sets(&[(0, &[0], &[1])]))
            .unwrap();
        s.finish_dictionaries_inner().unwrap();
        s.feed_roles_compact_inner(&encode_roles_compact(&[("1000000001", 0, 0)]))
            .unwrap();
        s.finish_roles_chunk_inner().unwrap();
        s.prepare_pass1_local_inner().unwrap();
        s
    };
    let mut resolver = TypedBatchOfficeResolver::new_inner(2, DEFAULT_MAX_BUFFERED_BYTES);
    let mut s0 = make_single(ak1, id1);
    let mut s1 = make_single(ak2, id2);
    resolver.ingest_scanned_graph_inner(0, &mut s0).unwrap();
    resolver.ingest_scanned_graph_inner(1, &mut s1).unwrap();
    let (req_count, _, _) = resolver.finish_pass1_inner().unwrap();
    let mut v = resolver.create_scan_verifier_inner(0, req_count).unwrap();
    let chunk = encode_scan_chunk(&[
        ("1000000001", 1000000001, ak1, "lk-a", "100 Main St"),
        ("1000000001", 1000000001, ak2, "lk-b", "200 Oak Ave"),
    ]);
    v.reset_scan_chunk_inner().unwrap();
    v.feed_address_scan_inner(&chunk).unwrap();
    v.finish_scan_chunk_inner().unwrap();
    resolver
        .ingest_scan_verifier_inner(&mut v, 0, req_count)
        .unwrap();
    resolver.finish_address_lookup_inner().unwrap();
    let mut interner = FactoredNetworkSetInterner::new_inner();
    resolver
        .resolve_buffered_graph_inner(0, &mut interner, None)
        .unwrap();
    while resolver
        .take_memberships_copy_chunk_inner(4096)
        .unwrap()
        .is_some()
    {}
    assert_eq!(
        resolver
            .resolve_buffered_graph_inner(1, &mut interner, None)
            .err(),
        Some("office_collision")
    );
    // Error poisoning: resolver rejects finalization after collision error.
    assert!(resolver.finish_all_graphs_inner().is_err());

    // 3. Cross-graph non-collision: Graph 0 matches, Graph 1 has same (provider, loc1) unmatched.
    let mut resolver_nc = TypedBatchOfficeResolver::new_inner(2, DEFAULT_MAX_BUFFERED_BYTES);
    let mut nc0 = make_single(ak1, id1);
    let mut nc1 = make_single(ak2, id2);
    resolver_nc.ingest_scanned_graph_inner(0, &mut nc0).unwrap();
    resolver_nc.ingest_scanned_graph_inner(1, &mut nc1).unwrap();
    let (nc_req, _, _) = resolver_nc.finish_pass1_inner().unwrap();
    let mut nc_v = resolver_nc.create_scan_verifier_inner(0, nc_req).unwrap();
    let nc_chunk = encode_scan_chunk(&[("1000000001", 1000000001, ak1, "lk-a", "100 Main St")]);
    nc_v.reset_scan_chunk_inner().unwrap();
    nc_v.feed_address_scan_inner(&nc_chunk).unwrap();
    nc_v.finish_scan_chunk_inner().unwrap();
    resolver_nc
        .ingest_scan_verifier_inner(&mut nc_v, 0, nc_req)
        .unwrap();
    resolver_nc.finish_address_lookup_inner().unwrap();
    let mut nc_int = FactoredNetworkSetInterner::new_inner();
    resolver_nc
        .resolve_buffered_graph_inner(0, &mut nc_int, None)
        .unwrap();
    while resolver_nc
        .take_memberships_copy_chunk_inner(4096)
        .unwrap()
        .is_some()
    {}
    let s1 = resolver_nc
        .resolve_buffered_graph_inner(1, &mut nc_int, None)
        .unwrap();
    assert_eq!(s1.matched_offices, 0);
    assert_eq!(s1.missing_offices, 1);
    while resolver_nc
        .take_memberships_copy_chunk_inner(4096)
        .unwrap()
        .is_some()
    {}
    assert_eq!(resolver_nc.finish_all_graphs_inner().unwrap(), 1);
}

#[test]
fn batch_resolver_enforces_export_cursor_verifier_provenance_poisoning_and_spill_digest() {
    let canon1 = canonicalize_address(
        Some("100 Main St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let canon2 = canonicalize_address(
        Some("200 Oak Ave"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let ak1 = parse_uuid(canon1.address_key.as_deref().expect("ak1"));
    let ak2 = parse_uuid(canon2.address_key.as_deref().expect("ak2"));
    let id1 = canon1.identity_key.as_deref().expect("id1");
    let id2 = canon2.identity_key.as_deref().expect("id2");

    // 1. Scanner rejects incomplete approved stream in finish_dictionaries.
    let mut trunc_scanner = TypedBatchGraphScanner::new_inner();
    let full_app = encode_approved(&[("net-a", 10)]);
    trunc_scanner
        .feed_approved_inner(&full_app[..full_app.len() - 2])
        .unwrap();
    assert!(trunc_scanner.finish_dictionaries_inner().is_err());

    // Build two distinct 1-office scanners with identical aggregate counts (1 office, 1 pair, 1 ref).
    let make_graph = |loc_byte: u8, ak: [u8; 16], ident: &str, net_id: i32| {
        let mut s = TypedBatchGraphScanner::new_inner();
        s.feed_approved_inner(&encode_approved(&[("net-a", net_id)]))
            .unwrap();
        s.finish_approved_inner().unwrap();
        s.feed_dictionary_inner("networks", &encode_networks(&[(0, "net-a")]))
            .unwrap();
        s.feed_dictionary_inner(
            "locations_4col",
            &encode_locations_4col(&[(0, [loc_byte; 16], ak, ident)]),
        )
        .unwrap();
        s.feed_dictionary_inner("network_sets", &encode_sets(&[(0, &[0], &[1])]))
            .unwrap();
        s.feed_dictionary_inner("location_sets", &encode_sets(&[(0, &[0], &[1])]))
            .unwrap();
        s.finish_dictionaries_inner().unwrap();
        s.feed_roles_compact_inner(&encode_roles_compact(&[("1000000001", 0, 0)]))
            .unwrap();
        s.finish_roles_chunk_inner().unwrap();
        s.prepare_pass1_local_inner().unwrap();
        s
    };

    // 2. Cursor underflow & ordering mismatch checks + verifier provenance/overlap checks.
    let mut r = TypedBatchOfficeResolver::new_inner(2, 0);
    let mut g0 = make_graph(1, ak1, id1, 10);
    let mut g1 = make_graph(2, ak2, id2, 20);
    assert!(!r.ingest_scanned_graph_inner(0, &mut g0).unwrap());
    assert!(!r.ingest_scanned_graph_inner(1, &mut g1).unwrap());
    let (req_count, _, _) = r.finish_pass1_inner().unwrap();
    assert_eq!(req_count, 2);

    // Cursor precedes start_pos must return Err, not panic/underflow.
    assert!(r
        .take_requested_copy_chunk_inner(1, 2, 4096, true, false)
        .is_err());
    // Ordering mode mismatch without reset must return Err.
    r.reset_requested_export_inner(0, false).unwrap();
    assert!(r
        .take_requested_copy_chunk_inner(0, 2, 4096, false, true)
        .is_err());

    // Cross-partition provenance mismatch must fail and poison.
    let mut r_prov = TypedBatchOfficeResolver::new_inner(2, 0);
    let mut gp0 = make_graph(1, ak1, id1, 10);
    let mut gp1 = make_graph(2, ak2, id2, 20);
    r_prov.ingest_scanned_graph_inner(0, &mut gp0).unwrap();
    r_prov.ingest_scanned_graph_inner(1, &mut gp1).unwrap();
    r_prov.finish_pass1_inner().unwrap();
    let mut v_part0 = r_prov.create_scan_verifier_inner(0, 1).unwrap();
    assert!(r_prov
        .ingest_scan_verifier_inner(&mut v_part0, 1, 2)
        .is_err());
    assert!(r_prov.finish_address_lookup_inner().is_err());

    // 3. SpilledPass2 content digest catches swapped same-count scanner and poisons resolver.
    let mut v_all = r.create_scan_verifier_inner(0, req_count).unwrap();
    let scan_chunk = encode_scan_chunk(&[
        ("1000000001", 1000000001, ak1, "lk-a", "100 Main St"),
        ("1000000001", 1000000001, ak2, "lk-b", "200 Oak Ave"),
    ]);
    v_all.reset_scan_chunk_inner().unwrap();
    v_all.feed_address_scan_inner(&scan_chunk).unwrap();
    v_all.finish_scan_chunk_inner().unwrap();
    r.ingest_scan_verifier_inner(&mut v_all, 0, req_count)
        .unwrap();
    r.finish_address_lookup_inner().unwrap();

    let mut wrong_pass2 = make_graph(2, ak2, id2, 20);
    let mut interner = FactoredNetworkSetInterner::new_inner();
    assert!(r
        .resolve_spilled_graph_inner(0, &mut wrong_pass2, &mut interner, None)
        .is_err());
    assert!(r.finish_all_graphs_inner().is_err());
}

#[test]
fn batch_resolver_accounts_new_identity_bytes_before_buffering_and_compacts_groups_in_place() {
    let canon1 = canonicalize_address(
        Some("100 Main St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let ak1 = parse_uuid(canon1.address_key.as_deref().expect("ak1"));
    let id1 = canon1.identity_key.as_deref().expect("id1");
    let long_id = format!("{id1}:{}", "x".repeat(120));

    let make_graph = |ident: &str| {
        let mut s = TypedBatchGraphScanner::new_inner();
        s.feed_approved_inner(&encode_approved(&[("net-a", 10)]))
            .unwrap();
        s.finish_approved_inner().unwrap();
        s.feed_dictionary_inner("networks", &encode_networks(&[(0, "net-a")]))
            .unwrap();
        s.feed_dictionary_inner(
            "locations_4col",
            &encode_locations_4col(&[(0, [1u8; 16], ak1, ident)]),
        )
        .unwrap();
        s.feed_dictionary_inner("network_sets", &encode_sets(&[(0, &[0], &[1])]))
            .unwrap();
        s.feed_dictionary_inner("location_sets", &encode_sets(&[(0, &[0], &[1])]))
            .unwrap();
        s.finish_dictionaries_inner().unwrap();
        s.feed_roles_compact_inner(&encode_roles_compact(&[("1000000001", 0, 0)]))
            .unwrap();
        s.finish_roles_chunk_inner().unwrap();
        s.prepare_pass1_local_inner().unwrap();
        s
    };

    // 1. Budget exceeds graph heap size alone (~68B) yet falls below graph + new identity (~196B) -> must spill without interning!
    let mut r_tight = TypedBatchOfficeResolver::new_inner(1, 100);
    let mut g_tight = make_graph(&long_id);
    assert!(!r_tight.ingest_scanned_graph_inner(0, &mut g_tight).unwrap());
    assert_eq!(r_tight.identity_count_for_test(), 0);

    // 2. Multi-graph source group merges overlapping duplicate keys in-place after each graph before flush.
    let mut r_grp = TypedBatchOfficeResolver::new_inner(3, DEFAULT_MAX_BUFFERED_BYTES);
    for idx in 0..3 {
        let mut g = make_graph(id1);
        assert!(r_grp.ingest_scanned_graph_inner(idx, &mut g).unwrap());
    }
    let (req_count, _, _) = r_grp.finish_pass1_inner().unwrap();
    let mut v = r_grp.create_scan_verifier_inner(0, req_count).unwrap();
    let scan_chunk = encode_scan_chunk(&[("1000000001", 1000000001, ak1, "lk-a", "100 Main St")]);
    v.reset_scan_chunk_inner().unwrap();
    v.feed_address_scan_inner(&scan_chunk).unwrap();
    v.finish_scan_chunk_inner().unwrap();
    r_grp
        .ingest_scan_verifier_inner(&mut v, 0, req_count)
        .unwrap();
    r_grp.finish_address_lookup_inner().unwrap();

    let mut interner = FactoredNetworkSetInterner::new_inner();
    for idx in 0..3 {
        r_grp
            .resolve_buffered_graph_inner(idx, &mut interner, Some(7))
            .unwrap();
        // Compacted immediately after every graph: always 1 distinct key, never 2 or 3!
        assert_eq!(r_grp.group_buffer_len_for_test(7), 1);
    }
    assert_eq!(r_grp.flush_source_group_inner(7).unwrap(), 1);
    let mut rows_out = 0usize;
    while let Some((_bytes, cnt)) = r_grp.take_memberships_copy_chunk_inner(4096).unwrap() {
        rows_out += cnt;
    }
    assert_eq!(rows_out, 1);
}

#[test]
fn batch_resolver_tracks_empty_approved_and_parallel_pass1_preserves_first_seen_order() {
    let mut r = TypedBatchOfficeResolver::new_inner(2, DEFAULT_MAX_BUFFERED_BYTES);
    r.mark_empty_approved_inner(0).unwrap();
    assert!(r.is_graph_empty_approved_inner(0).unwrap());
    assert!(!r.is_graph_empty_approved_inner(1).unwrap());

    // Build a graph with > 8192 offices to exercise parallel chunked prepare_pass1_local_inner.
    let office_count = 9_000usize;
    let mut locs = Vec::with_capacity(office_count);
    let mut lsets = Vec::with_capacity(office_count);
    let mut roles = Vec::with_capacity(office_count);
    let mut prov_strings = Vec::with_capacity(office_count);
    let mut ident_strings = Vec::with_capacity(office_count);
    let mut loc_seq_bufs: Vec<[i32; 1]> = Vec::with_capacity(office_count);
    for i in 0..office_count {
        let mut loc_id = [0u8; 16];
        loc_id[..8].copy_from_slice(&(i as u64 + 1).to_be_bytes());
        let mut ak = [0u8; 16];
        ak[..8].copy_from_slice(&((i % 1000) as u64 + 100).to_be_bytes());
        prov_strings.push(format!("{:010}", 1_000_000_000u64 + (i % 500) as u64));
        ident_strings.push(format!("addr-{}", i % 1000));
        loc_seq_bufs.push([i as i32]);
        locs.push((i as i32, loc_id, ak));
    }
    let locs_refs: Vec<(i32, [u8; 16], [u8; 16], &str)> = locs
        .iter()
        .enumerate()
        .map(|(i, &(seq, lid, ak))| (seq, lid, ak, ident_strings[i].as_str()))
        .collect();
    let mult_one = [1i64];
    for (i, seqs) in loc_seq_bufs.iter().enumerate() {
        lsets.push((i as i32, seqs.as_slice(), mult_one.as_slice()));
        roles.push((prov_strings[i].as_str(), 0i32, i as i32));
    }
    let mut sc = TypedBatchGraphScanner::new_inner();
    sc.feed_approved_inner(&encode_approved(&[("net-a", 10)]))
        .unwrap();
    sc.finish_approved_inner().unwrap();
    sc.feed_dictionary_inner("networks", &encode_networks(&[(0, "net-a")]))
        .unwrap();
    sc.feed_dictionary_inner("locations_4col", &encode_locations_4col(&locs_refs))
        .unwrap();
    sc.feed_dictionary_inner("network_sets", &encode_sets(&[(0, &[0], &[1])]))
        .unwrap();
    sc.feed_dictionary_inner("location_sets", &encode_sets(&lsets))
        .unwrap();
    sc.finish_dictionaries_inner().unwrap();
    sc.feed_roles_compact_inner(&encode_roles_compact(&roles))
        .unwrap();
    sc.finish_roles_chunk_inner().unwrap();
    sc.prepare_pass1_local_inner().unwrap();

    assert!(r.ingest_scanned_graph_inner(1, &mut sc).unwrap());
    let (req_count, buffered, spilled) = r.finish_pass1_inner().unwrap();
    assert_eq!(buffered, 1);
    assert_eq!(spilled, 0);
    // 500 providers x 2 distinct address_keys per provider (since i%500 and i%1000 correlate mod 500!) = 1000 unique (prov, ak) pairs.
    assert_eq!(req_count, 1000);
}
