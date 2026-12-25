// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::array_codec::{
    decode_pg_i32_array, decode_pg_i64_array, require_bool_field, write_bool_field,
    write_i32_array_field, write_i64_array_field,
};
use super::*;
use crate::network_membership_codec::COPY_HEADER;

fn write_opt_field(out: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        Some(bytes) => write_field(out, bytes),
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

fn encode_text_array(items: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&25i32.to_be_bytes());
    out.extend_from_slice(&(items.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for item in items {
        let bytes = item.as_bytes();
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
    }
    out
}

fn encode_subjects(rows: &[(&str, &str, &str)]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for (rtype, rid, npi) in rows {
        out.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut out, rtype.as_bytes());
        write_field(&mut out, rid.as_bytes());
        write_field(&mut out, npi.as_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn encode_networks(ids: &[&str]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for id in ids {
        out.extend_from_slice(&1i16.to_be_bytes());
        write_field(&mut out, id.as_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn encode_locations(rows: &[(&str, [u8; 16], [u8; 16], &str)]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for (rid, site_id, addr_key, ident) in rows {
        out.extend_from_slice(&4i16.to_be_bytes());
        write_field(&mut out, rid.as_bytes());
        write_field(&mut out, site_id);
        write_field(&mut out, addr_key);
        write_field(&mut out, ident.as_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

type RoleFixtureRow<'a> = (
    &'a str,
    &'a str,
    Option<&'a str>,
    &'a str,
    &'a [&'a str],
    &'a [&'a str],
);

fn encode_roles(rows: &[RoleFixtureRow<'_>]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for (rtype, rid, npi, subject_ref, net_refs, loc_refs) in rows {
        out.extend_from_slice(&6i16.to_be_bytes());
        write_field(&mut out, rtype.as_bytes());
        write_field(&mut out, rid.as_bytes());
        write_opt_field(&mut out, npi.map(str::as_bytes));
        write_field(&mut out, subject_ref.as_bytes());
        let nets = encode_text_array(net_refs);
        write_field(&mut out, &nets);
        let locs = encode_text_array(loc_refs);
        write_field(&mut out, &locs);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn encode_approved(rows: &[(&str, i32)]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for (key, net_id) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut out, key.as_bytes());
        write_field(&mut out, &net_id.to_be_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn encode_office_bindings(rows: &[(&str, [u8; 16])]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for (provider_id, loc_id) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut out, provider_id.as_bytes());
        write_field(&mut out, loc_id);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn strip_locations_to_3cols(loc_5col_copy: &[u8]) -> Vec<u8> {
    // Convert 5-column source_locations COPY stream into the 3-column dictionary stream expected by TypedHyperedgeMapper.
    let mut out = Vec::from(COPY_HEADER);
    let mut pos = COPY_HEADER.len();
    loop {
        let ncols = read_be_i16(loc_5col_copy, pos);
        pos += 2;
        if ncols == -1 {
            break;
        }
        assert_eq!(ncols, 5);
        let seq = require_non_null_field(loc_5col_copy, &mut pos)
            .unwrap()
            .unwrap();
        let rid = require_non_null_field(loc_5col_copy, &mut pos)
            .unwrap()
            .unwrap();
        let loc_id = require_non_null_field(loc_5col_copy, &mut pos)
            .unwrap()
            .unwrap();
        let _addr = require_non_null_field(loc_5col_copy, &mut pos)
            .unwrap()
            .unwrap();
        let _ident = require_non_null_field(loc_5col_copy, &mut pos)
            .unwrap()
            .unwrap();
        out.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut out, seq);
        write_field(&mut out, rid);
        write_field(&mut out, loc_id);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn decode_membership_rows(copy_bytes: &[u8]) -> Vec<(i32, String, [u8; 16], String)> {
    let mut rows = Vec::new();
    let mut pos = COPY_HEADER.len();
    loop {
        let ncols = read_be_i16(copy_bytes, pos);
        pos += 2;
        if ncols == -1 {
            break;
        }
        assert_eq!(ncols, 5);
        let net_id = require_i32_field(copy_bytes, &mut pos).unwrap().unwrap();
        let system = require_non_null_field(copy_bytes, &mut pos)
            .unwrap()
            .unwrap();
        assert_eq!(system, b"npi");
        let prov = std::str::from_utf8(
            require_non_null_field(copy_bytes, &mut pos)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
        .to_owned();
        let loc_id = require_uuid_field(copy_bytes, &mut pos).unwrap().unwrap();
        let ev = std::str::from_utf8(
            require_non_null_field(copy_bytes, &mut pos)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
        .to_owned();
        rows.push((net_id, prov, loc_id, ev));
    }
    rows
}

#[test]
fn array_codec_round_trips_bool_i32_and_i64_arrays_and_rejects_empty() {
    let mut buf = Vec::new();
    write_bool_field(&mut buf, true);
    write_bool_field(&mut buf, false);
    let mut pos = 0usize;
    assert_eq!(require_bool_field(&buf, &mut pos).unwrap(), Some(true));
    assert_eq!(require_bool_field(&buf, &mut pos).unwrap(), Some(false));
    assert_eq!(pos, buf.len());

    let mut i32_field = Vec::new();
    write_i32_array_field(&mut i32_field, &[0, 42, 7]).unwrap();
    let mut decoded_i32 = Vec::new();
    decode_pg_i32_array(&i32_field[4..], &mut decoded_i32).unwrap();
    assert_eq!(decoded_i32, vec![0, 42, 7]);
    assert!(write_i32_array_field(&mut Vec::new(), &[]).is_err());

    let mut i64_field = Vec::new();
    write_i64_array_field(&mut i64_field, &[1, 3, 9_000_000_000]).unwrap();
    let mut decoded_i64 = Vec::new();
    decode_pg_i64_array(&i64_field[4..], &mut decoded_i64).unwrap();
    assert_eq!(decoded_i64, vec![1, 3, 9_000_000_000]);
    assert!(write_i64_array_field(&mut Vec::new(), &[]).is_err());
}

#[test]
fn hyperedge_producer_and_mapper_preserve_counts_duplicates_and_bounded_batches() {
    let base_uri = "https://fhir.example.test/r4";
    let loc_a = [0x11u8; 16];
    let loc_b = [0x22u8; 16];
    let loc_c = [0x33u8; 16];
    let addr_a = [0xaau8; 16];
    let addr_b = [0xbbu8; 16];

    let mut producer = TypedHyperedgeProducer::new_inner(base_uri.to_owned(), true);
    producer
        .feed_subjects_bytes(&encode_subjects(&[
            ("Practitioner", "prac-1", "1234567893"),
            ("Organization", "org-1", "1000000004"),
        ]))
        .unwrap();
    assert_eq!(producer.finish_subjects_inner().unwrap(), 2);
    producer
        .feed_networks_bytes(&encode_networks(&["net-b", "net-a", "net-unapproved"]))
        .unwrap();
    assert_eq!(producer.finish_networks_inner().unwrap(), 3);
    producer
        .feed_locations_bytes(&encode_locations(&[
            ("loc-b", loc_b, addr_b, "b|street"),
            ("loc-a", loc_a, addr_a, "a|street"),
            ("loc-c", loc_c, addr_b, "c|street"),
        ]))
        .unwrap();
    assert_eq!(producer.finish_locations_inner().unwrap(), 3);

    let tier_key = format!("UHCPlanTier/{}", "a".repeat(64));
    let net_refs_role = [
        "Organization/net-b",
        "https://fhir.example.test/r4/Organization/net-a",
        "Organization/net-a",
        "Organization/net-unapproved",
        tier_key.as_str(),
    ];
    let loc_refs_role = [
        "Location/loc-b",
        "Location/loc-a",
        "Location/loc-a",
        "Location/loc-c",
    ];
    producer.reset_chunk_inner();
    producer
        .feed_roles_bytes(&encode_roles(&[
            (
                "PractitionerRole",
                "role-1",
                Some("1234567893"),
                "Practitioner/prac-1",
                &net_refs_role,
                &loc_refs_role,
            ),
            (
                "OrganizationAffiliation",
                "aff-1",
                None,
                "Organization/org-1",
                &["Organization/net-a"],
                &["Location/loc-a"],
            ),
        ]))
        .unwrap();
    assert_eq!(producer.finish_role_chunk_inner().unwrap(), 2);
    // role-1: 4 distinct nets (mults 2+1+1+1=5) x 3 distinct locs (mults 2+1+1=4) => 12 pairs, 20 refs
    // aff-1: 1 net (mult 1) x 1 loc (mult 1) => 1 pair, 1 ref
    let (pair_rows, ref_rows) = producer.finalize_inner().unwrap();
    assert_eq!((pair_rows, ref_rows), (13, 21));

    let (nets_bytes, nets_cnt) = producer.next_table_batch_bytes("networks", 100).unwrap();
    let (locs_bytes, locs_cnt) = producer.next_table_batch_bytes("locations", 100).unwrap();
    let (nsets_bytes, nsets_cnt) = producer
        .next_table_batch_bytes("network_sets", 100)
        .unwrap();
    let (lsets_bytes, lsets_cnt) = producer
        .next_table_batch_bytes("location_sets", 100)
        .unwrap();
    let (roles_bytes, roles_cnt) = producer.next_table_batch_bytes("roles", 100).unwrap();
    assert_eq!(
        (nets_cnt, locs_cnt, nsets_cnt, lsets_cnt, roles_cnt),
        (4, 3, 2, 2, 2)
    );

    // Feed produced streams directly into TypedHyperedgeMapper with duplicate approved ID for net-a and partial offices.
    let mut mapper = TypedHyperedgeMapper::new_inner("gen-1".to_owned());
    mapper
        .feed_approved_inner(&encode_approved(&[
            ("net-a", 10),
            ("net-a", 11),
            ("net-b", 20),
            (tier_key.as_str(), 30),
        ]))
        .unwrap();
    mapper.finish_approved_inner().unwrap();
    mapper
        .feed_offices_inner(&encode_office_bindings(&[
            ("1234567893", loc_a),
            ("1234567893", loc_b),
            ("1000000004", loc_a),
        ]))
        .unwrap();
    mapper.finish_offices_inner().unwrap();

    mapper
        .feed_dictionary_inner("networks", &nets_bytes)
        .unwrap();
    mapper
        .feed_dictionary_inner("locations", &strip_locations_to_3cols(&locs_bytes))
        .unwrap();
    mapper
        .feed_dictionary_inner("network_sets", &nsets_bytes)
        .unwrap();
    mapper
        .feed_dictionary_inner("location_sets", &lsets_bytes)
        .unwrap();
    mapper.finish_dictionaries_inner().unwrap();
    // Repeated finish_dictionaries must be idempotent without clearing evaluated sets.
    mapper.finish_dictionaries_inner().unwrap();
    assert!(mapper
        .feed_dictionary_inner("networks", &nets_bytes)
        .is_err());

    mapper.reset_chunk_inner();
    mapper.feed_roles_inner(&roles_bytes).unwrap();
    mapper.finish_roles_chunk_inner().unwrap();

    // Drain in tiny batches of 3 rows to exercise the mid-role cursor across approved nets x matched locs.
    let mut emitted_rows = Vec::new();
    let mut batch_counts = Vec::new();
    loop {
        let (batch_bytes, count) = mapper.next_membership_batch_bytes(3).unwrap();
        if count == 0 {
            break;
        }
        batch_counts.push(count);
        emitted_rows.extend(decode_membership_rows(&batch_bytes));
    }
    // Repeated finish_roles_chunk after draining must not rewind the cursor or double-count totals.
    mapper.finish_roles_chunk_inner().unwrap();
    let (_, after_repeat) = mapper.next_membership_batch_bytes(3).unwrap();
    assert_eq!(after_repeat, 0);
    // aff-1: net-a (2 approved IDs) x loc-a (1 matched) = 2 rows, 2 refs
    // role-1: approved IDs = net-a(2 IDs, mult 2 => 4 refs) + net-b(1 ID, mult 1 => 1 ref) + tier(1 ID, mult 1 => 1 ref) = 4 IDs, 6 refs
    //         matched locs = loc-a(mult 2) + loc-b(mult 1) = 2 locs, 3 refs => 8 mapped rows, 18 refs
    //         unmatched locs = loc-c(mult 1) = 1 loc, 1 ref => 4 unmatched rows, 6 refs
    //         unapproved nets = net-unapproved(1 net, mult 1) x 3 locs(mult 4) => 3 unapproved rows, 4 refs
    assert_eq!(batch_counts, vec![2, 3, 3, 2]);
    assert_eq!(emitted_rows.len(), 10);
    assert_eq!(mapper.totals.mapped_pair_rows, 10);
    assert_eq!(mapper.totals.mapped_reference_rows, 20);
    assert_eq!(mapper.totals.unapproved_pair_rows, 3);
    assert_eq!(mapper.totals.unapproved_reference_rows, 4);
    assert_eq!(mapper.totals.unmatched_office_pair_rows, 4);
    assert_eq!(mapper.totals.unmatched_office_reference_rows, 6);
}

#[test]
fn factored_compact_3col_roles_matches_5col_roles_byte_for_byte() {
    use super::factored_mapper::FactoredNetworkSetInterner;
    use super::write_field;

    let loc_a = [11u8; 16];
    let loc_b = [12u8; 16];
    let loc_c = [13u8; 16];
    let addr = [14u8; 16];
    let mut producer =
        TypedHyperedgeProducer::new_inner("https://example.test/fhir/".to_owned(), false);
    producer
        .feed_subjects_bytes(&encode_subjects(&[
            ("Practitioner", "prac-1", "1234567893"),
            ("Organization", "org-1", "1000000004"),
        ]))
        .unwrap();
    producer.finish_subjects_inner().unwrap();
    producer
        .feed_networks_bytes(&encode_networks(&["net-a", "net-b", "net-unapproved"]))
        .unwrap();
    producer.finish_networks_inner().unwrap();
    producer
        .feed_locations_bytes(&encode_locations(&[
            ("loc-a", loc_a, addr, "v2|a|street"),
            ("loc-b", loc_b, addr, "v2|b|street"),
            ("loc-c", loc_c, addr, "v2|c|street"),
        ]))
        .unwrap();
    producer.finish_locations_inner().unwrap();

    let roles = encode_roles(&[
        (
            "OrganizationAffiliation",
            "aff-1",
            Some("1000000004"),
            "Organization/org-1",
            &["Organization/net-a"],
            &["Location/loc-a"],
        ),
        (
            "PractitionerRole",
            "role-1",
            None,
            "Practitioner/prac-1",
            &[
                "Organization/net-a",
                "Organization/net-b",
                "Organization/net-unapproved",
            ],
            &["Location/loc-a", "Location/loc-b", "Location/loc-c"],
        ),
    ]);
    producer.reset_chunk_inner();
    producer.feed_roles_bytes(&roles).unwrap();
    producer.finish_role_chunk_inner().unwrap();
    producer.finalize_inner().unwrap();

    let (nets_bytes, _) = producer.next_table_batch_bytes("networks", 100).unwrap();
    let (locs_bytes, _) = producer.next_table_batch_bytes("locations", 100).unwrap();
    let (nsets_bytes, _) = producer
        .next_table_batch_bytes("network_sets", 100)
        .unwrap();
    let (lsets_bytes, _) = producer
        .next_table_batch_bytes("location_sets", 100)
        .unwrap();
    let (roles_5col, _) = producer.next_table_batch_bytes("roles", 100).unwrap();

    // Strip 5-col roles (provider_id, is_affiliation, resource_id, nsid, lsid) -> 3-col compact roles (provider_id, nsid, lsid).
    let mut roles_3col = Vec::from(COPY_HEADER);
    let mut pos = COPY_HEADER.len();
    loop {
        let ncols = i16::from_be_bytes([roles_5col[pos], roles_5col[pos + 1]]);
        pos += 2;
        if ncols == -1 {
            break;
        }
        assert_eq!(ncols, 5);
        let provider_id = require_non_null_field(&roles_5col, &mut pos)
            .unwrap()
            .unwrap();
        let _is_aff = require_bool_field(&roles_5col, &mut pos).unwrap().unwrap();
        let _rid = require_non_null_field(&roles_5col, &mut pos)
            .unwrap()
            .unwrap();
        let nsid = require_i32_field(&roles_5col, &mut pos).unwrap().unwrap();
        let lsid = require_i32_field(&roles_5col, &mut pos).unwrap().unwrap();
        roles_3col.extend_from_slice(&3i16.to_be_bytes());
        write_field(&mut roles_3col, provider_id);
        write_field(&mut roles_3col, &nsid.to_be_bytes());
        write_field(&mut roles_3col, &lsid.to_be_bytes());
    }
    roles_3col.extend_from_slice(&(-1i16).to_be_bytes());

    let approved = encode_approved(&[("net-a", 10), ("net-a", 11), ("net-b", 20)]);
    let offices = encode_office_bindings(&[
        ("1000000004", loc_a),
        ("1234567893", loc_a),
        ("1234567893", loc_b),
    ]);
    let locs_3col = strip_locations_to_3cols(&locs_bytes);

    let run_mapper = |compact: bool| {
        let mut mapper = TypedHyperedgeMapper::new_inner("gen-1".to_owned());
        mapper.feed_approved_inner(&approved).unwrap();
        mapper.finish_approved_inner().unwrap();
        mapper.feed_offices_inner(&offices).unwrap();
        mapper.finish_offices_inner().unwrap();
        mapper
            .feed_dictionary_inner("networks", &nets_bytes)
            .unwrap();
        mapper
            .feed_dictionary_inner("locations", &locs_3col)
            .unwrap();
        mapper
            .feed_dictionary_inner("network_sets", &nsets_bytes)
            .unwrap();
        mapper
            .feed_dictionary_inner("location_sets", &lsets_bytes)
            .unwrap();
        mapper.finish_dictionaries_inner().unwrap();
        if compact {
            for chunk in roles_3col.chunks(9) {
                mapper.feed_roles_factored_compact_inner(chunk).unwrap();
            }
        } else {
            for chunk in roles_5col.chunks(9) {
                mapper.feed_roles_factored_inner(chunk).unwrap();
            }
        }
        mapper.finish_roles_factored_chunk_inner().unwrap();
        let mut interner = FactoredNetworkSetInterner::new_inner();
        let count = mapper.finish_factored_inner(&mut interner).unwrap();
        let mut chunks = Vec::new();
        while let Some(c) = mapper.take_factored_office_copy_chunk_inner(256).unwrap() {
            chunks.push(c);
        }
        (mapper.totals, count, chunks)
    };

    let (t5, c5, chunks5) = run_mapper(false);
    let (t3, c3, chunks3) = run_mapper(true);
    assert_eq!(c3, c5);
    assert_eq!(t3.mapped_pair_rows, t5.mapped_pair_rows);
    assert_eq!(t3.mapped_reference_rows, t5.mapped_reference_rows);
    assert_eq!(t3.unapproved_pair_rows, t5.unapproved_pair_rows);
    assert_eq!(t3.unapproved_reference_rows, t5.unapproved_reference_rows);
    assert_eq!(t3.unmatched_office_pair_rows, t5.unmatched_office_pair_rows);
    assert_eq!(
        t3.unmatched_office_reference_rows,
        t5.unmatched_office_reference_rows
    );
    assert_eq!(chunks3, chunks5);
}

#[test]
fn factored_hyperedge_split_local_prep_matches_finish_bit_for_bit() {
    let loc_a = [0x11u8; 16];
    let loc_b = [0x22u8; 16];
    let addr_a = [0x33u8; 16];
    let addr_b = [0x44u8; 16];

    let build_graph = |approved_rows: &[(&str, i32)], only_unapproved_role: bool| {
        let mut prod = TypedHyperedgeProducer::new_inner("https://example.org/fhir".into(), false);
        prod.feed_subjects_bytes(&encode_subjects(&[
            ("Practitioner", "p1", "1234567893"),
            ("Organization", "o1", "1000000004"),
        ]))
        .unwrap();
        prod.finish_subjects_inner().unwrap();
        prod.feed_networks_bytes(&encode_networks(&["net-a", "net-b", "net-c"]))
            .unwrap();
        prod.finish_networks_inner().unwrap();
        prod.feed_locations_bytes(&encode_locations(&[
            ("loc-a", loc_a, addr_a, "123 MAIN ST"),
            ("loc-b", loc_b, addr_b, "456 OAK AVE"),
        ]))
        .unwrap();
        prod.finish_locations_inner().unwrap();
        if only_unapproved_role {
            prod.feed_roles_bytes(&encode_roles(&[(
                "PractitionerRole",
                "r-unapproved",
                None,
                "Practitioner/p1",
                &["Organization/net-c"],
                &["Location/loc-a"],
            )]))
            .unwrap();
            prod.finish_role_chunk_inner().unwrap();
        } else {
            prod.feed_roles_bytes(&encode_roles(&[
                (
                    "PractitionerRole",
                    "r1",
                    None,
                    "Practitioner/p1",
                    &["Organization/net-a", "Organization/net-b"],
                    &["Location/loc-a", "Location/loc-b"],
                ),
                (
                    "PractitionerRole",
                    "r2",
                    None,
                    "Practitioner/p1",
                    &["Organization/net-a"],
                    &["Location/loc-a"],
                ),
                (
                    "OrganizationAffiliation",
                    "a1",
                    None,
                    "Organization/o1",
                    &["Organization/net-b", "Organization/net-c"],
                    &["Location/loc-a"],
                ),
            ]))
            .unwrap();
            prod.finish_role_chunk_inner().unwrap();
        }
        prod.finalize_inner().unwrap();

        let (nets_bytes, _) = prod.next_table_batch_bytes("networks", 100).unwrap();
        let (locs_bytes, _) = prod.next_table_batch_bytes("locations", 100).unwrap();
        let (nsets_bytes, _) = prod.next_table_batch_bytes("network_sets", 100).unwrap();
        let (lsets_bytes, _) = prod.next_table_batch_bytes("location_sets", 100).unwrap();
        let (roles_5col, _) = prod.next_table_batch_bytes("roles", 100).unwrap();
        let locs_3col = strip_locations_to_3cols(&locs_bytes);

        let approved = encode_approved(approved_rows);
        let offices = encode_office_bindings(&[
            ("1000000004", loc_a),
            ("1234567893", loc_a),
            ("1234567893", loc_b),
        ]);
        let mut mapper = TypedHyperedgeMapper::new_inner("gen-1".to_owned());
        mapper.feed_approved_inner(&approved).unwrap();
        mapper.finish_approved_inner().unwrap();
        mapper.feed_offices_inner(&offices).unwrap();
        mapper.finish_offices_inner().unwrap();
        mapper
            .feed_dictionary_inner("networks", &nets_bytes)
            .unwrap();
        mapper
            .feed_dictionary_inner("locations", &locs_3col)
            .unwrap();
        mapper
            .feed_dictionary_inner("network_sets", &nsets_bytes)
            .unwrap();
        mapper
            .feed_dictionary_inner("location_sets", &lsets_bytes)
            .unwrap();
        mapper.finish_dictionaries_inner().unwrap();
        mapper.feed_roles_factored_inner(&roles_5col).unwrap();
        mapper.finish_roles_factored_chunk_inner().unwrap();
        mapper
    };

    let graphs_spec: [(&[(&str, i32)], bool); 3] = [
        (&[("net-a", 10), ("net-a", 11), ("net-b", 20)], false),
        (&[("net-b", 20), ("net-c", 30)], false),
        (&[("net-a", 10)], true),
    ];

    // Baseline: serial finish_factored in recipe order
    let mut serial_interner = FactoredNetworkSetInterner::new_inner();
    let mut serial_chunks = Vec::new();
    let mut serial_totals = Vec::new();
    for (spec, only_unapproved_role) in graphs_spec {
        let mut mapper = build_graph(spec, only_unapproved_role);
        mapper.finish_factored_inner(&mut serial_interner).unwrap();
        serial_totals.push((
            mapper.totals.mapped_pair_rows,
            mapper.totals.mapped_reference_rows,
            mapper.totals.unapproved_pair_rows,
            mapper.totals.unapproved_reference_rows,
            mapper.totals.unmatched_office_pair_rows,
            mapper.totals.unmatched_office_reference_rows,
        ));
        while let Some(c) = mapper.take_factored_office_copy_chunk_inner(256).unwrap() {
            serial_chunks.push(c);
        }
    }
    let serial_dict = serial_interner
        .take_set_dict_copy_chunk_inner(64 * 1024)
        .unwrap();

    // Split: prepare locally out-of-order (2, 1, 0), then intern in recipe order (0, 1, 2)
    let mut mappers: Vec<TypedHyperedgeMapper> = graphs_spec
        .iter()
        .map(|&(spec, only_unapproved_role)| build_graph(spec, only_unapproved_role))
        .collect();
    for idx in [2usize, 1, 0] {
        assert!(!mappers[idx].is_factored_locally_prepared_inner());
        mappers[idx].prepare_factored_local_inner().unwrap();
        assert!(mappers[idx].is_factored_locally_prepared_inner());
    }
    let mut split_interner = FactoredNetworkSetInterner::new_inner();
    let mut split_chunks = Vec::new();
    let mut split_totals = Vec::new();
    // Graph 0 uses intern_prepared_factored_inner; graph 1 exercises finish_factored_inner after prepare; graph 2 has 0 rows.
    mappers[0]
        .intern_prepared_factored_inner(&mut split_interner)
        .unwrap();
    mappers[1]
        .finish_factored_inner(&mut split_interner)
        .unwrap();
    assert_eq!(
        mappers[2]
            .intern_prepared_factored_inner(&mut split_interner)
            .unwrap(),
        0
    );
    for mapper in &mut mappers {
        assert!(!mapper.is_factored_locally_prepared_inner());
        split_totals.push((
            mapper.totals.mapped_pair_rows,
            mapper.totals.mapped_reference_rows,
            mapper.totals.unapproved_pair_rows,
            mapper.totals.unapproved_reference_rows,
            mapper.totals.unmatched_office_pair_rows,
            mapper.totals.unmatched_office_reference_rows,
        ));
        while let Some(c) = mapper.take_factored_office_copy_chunk_inner(256).unwrap() {
            split_chunks.push(c);
        }
    }
    let split_dict = split_interner
        .take_set_dict_copy_chunk_inner(64 * 1024)
        .unwrap();

    assert_eq!(split_totals, serial_totals);
    assert_eq!(split_dict, serial_dict);
    assert_eq!(split_chunks, serial_chunks);
}

#[test]
fn factored_hyperedge_state_machine_rejects_invalid_transitions_and_poisons_errors() {
    let loc_a = [0x11u8; 16];
    let addr_a = [0x33u8; 16];
    let mut prod = TypedHyperedgeProducer::new_inner("https://example.org/fhir".into(), false);
    prod.feed_subjects_bytes(&encode_subjects(&[("Practitioner", "p1", "1234567893")]))
        .unwrap();
    prod.finish_subjects_inner().unwrap();
    prod.feed_networks_bytes(&encode_networks(&["net-a"]))
        .unwrap();
    prod.finish_networks_inner().unwrap();
    prod.feed_locations_bytes(&encode_locations(&[("loc-a", loc_a, addr_a, "123 MAIN")]))
        .unwrap();
    prod.finish_locations_inner().unwrap();
    prod.feed_roles_bytes(&encode_roles(&[(
        "PractitionerRole",
        "r1",
        None,
        "Practitioner/p1",
        &["Organization/net-a"],
        &["Location/loc-a"],
    )]))
    .unwrap();
    prod.finish_role_chunk_inner().unwrap();
    prod.finalize_inner().unwrap();

    let (nets_bytes, _) = prod.next_table_batch_bytes("networks", 100).unwrap();
    let (locs_bytes, _) = prod.next_table_batch_bytes("locations", 100).unwrap();
    let (nsets_bytes, _) = prod.next_table_batch_bytes("network_sets", 100).unwrap();
    let (lsets_bytes, _) = prod.next_table_batch_bytes("location_sets", 100).unwrap();
    let (roles_5col, _) = prod.next_table_batch_bytes("roles", 100).unwrap();
    let locs_3col = strip_locations_to_3cols(&locs_bytes);
    let offices = encode_office_bindings(&[("1234567893", loc_a)]);

    // Valid transitions and rejections
    let mut mapper = TypedHyperedgeMapper::new_inner("gen-1".to_owned());
    mapper
        .feed_approved_inner(&encode_approved(&[("net-a", 10)]))
        .unwrap();
    mapper.finish_approved_inner().unwrap();
    mapper.feed_offices_inner(&offices).unwrap();
    mapper.finish_offices_inner().unwrap();
    mapper
        .feed_dictionary_inner("networks", &nets_bytes)
        .unwrap();
    mapper
        .feed_dictionary_inner("locations", &locs_3col)
        .unwrap();
    mapper
        .feed_dictionary_inner("network_sets", &nsets_bytes)
        .unwrap();
    mapper
        .feed_dictionary_inner("location_sets", &lsets_bytes)
        .unwrap();
    mapper.finish_dictionaries_inner().unwrap();
    mapper.feed_roles_factored_inner(&roles_5col).unwrap();
    mapper.finish_roles_factored_chunk_inner().unwrap();

    let mut interner = FactoredNetworkSetInterner::new_inner();
    assert!(mapper
        .intern_prepared_factored_inner(&mut interner)
        .is_err());
    assert!(mapper.take_factored_office_copy_chunk_inner(256).is_err());
    assert_eq!(mapper.prepare_factored_local_inner().unwrap(), 1);
    assert!(mapper.prepare_factored_local_inner().is_err());
    assert!(mapper.feed_roles_factored_inner(&roles_5col).is_err());
    assert!(mapper.finish_roles_factored_chunk_inner().is_err());
    assert!(mapper.feed_roles_inner(&roles_5col).is_err());
    assert!(mapper.next_membership_batch_bytes(10).is_err());
    assert!(mapper
        .feed_approved_inner(&encode_approved(&[("net-a", 10)]))
        .is_err());
    assert!(mapper.feed_offices_inner(&offices).is_err());
    assert!(mapper.take_factored_office_copy_chunk_inner(256).is_err());
    assert_eq!(
        mapper
            .intern_prepared_factored_inner(&mut interner)
            .unwrap(),
        1
    );
    assert!(mapper
        .intern_prepared_factored_inner(&mut interner)
        .is_err());
    assert!(mapper.finish_factored_inner(&mut interner).is_err());

    // Error during prepare_factored_local poisons state to Failed so retry never returns Ok(0)
    let mut bad = TypedHyperedgeMapper::new_inner("gen-bad".to_owned());
    bad.feed_approved_inner(&encode_approved(&[("net-a", 0)]))
        .unwrap();
    bad.finish_approved_inner().unwrap();
    bad.feed_offices_inner(&offices).unwrap();
    bad.finish_offices_inner().unwrap();
    bad.feed_dictionary_inner("networks", &nets_bytes).unwrap();
    bad.feed_dictionary_inner("locations", &locs_3col).unwrap();
    bad.feed_dictionary_inner("network_sets", &nsets_bytes)
        .unwrap();
    bad.feed_dictionary_inner("location_sets", &lsets_bytes)
        .unwrap();
    bad.finish_dictionaries_inner().unwrap();
    bad.feed_roles_factored_inner(&roles_5col).unwrap();
    bad.finish_roles_factored_chunk_inner().unwrap();
    assert!(bad.prepare_factored_local_inner().is_err());
    assert!(bad.prepare_factored_local_inner().is_err());
    assert!(bad.finish_factored_inner(&mut interner).is_err());
    assert!(bad.take_factored_office_copy_chunk_inner(256).is_err());
}
