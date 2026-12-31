// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;
use crate::address_canon::canonicalize_address;
use crate::network_membership_codec::COPY_HEADER;

fn write_opt_field(out: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        Some(bytes) => write_field(out, bytes),
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

fn encode_office_stream(rows: &[(&str, [u8; 16], [u8; 16], &str)]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for (prov, loc, addr, ident) in rows {
        out.extend_from_slice(&4i16.to_be_bytes());
        write_field(&mut out, prov.as_bytes());
        write_field(&mut out, loc);
        write_field(&mut out, addr);
        write_field(&mut out, ident.as_bytes());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

#[test]
fn strip_typed_ref_resolves_humana_legacy_prefix_for_gateway_base_only() {
    let gateway = b"https://apis.humana.com/v1/provider-directory-fhir/";
    let other = b"https://example.org/fhir/";
    assert_eq!(
        pair_producer::strip_typed_ref(
            b"https://fhir.humana.com/api/Organization/net-1",
            gateway,
            b"Organization/",
        ),
        Some(b"net-1".as_slice())
    );
    assert_eq!(
        pair_producer::strip_typed_ref(
            b"https://fhir.humana.com/api/Practitioner/prac-1",
            gateway,
            b"Practitioner/",
        ),
        Some(b"prac-1".as_slice())
    );
    assert_eq!(
        pair_producer::strip_typed_ref(
            b"https://fhir.humana.com/api/Location/loc-1",
            gateway,
            b"Location/",
        ),
        Some(b"loc-1".as_slice())
    );
    assert_eq!(
        pair_producer::strip_typed_ref(
            b"https://apis.humana.com/v1/provider-directory-fhir/Organization/net-2",
            gateway,
            b"Organization/",
        ),
        Some(b"net-2".as_slice())
    );
    assert_eq!(
        pair_producer::strip_typed_ref(
            b"https://foreign.example/api/Organization/net-1",
            gateway,
            b"Organization/",
        ),
        None
    );
    assert_eq!(
        pair_producer::strip_typed_ref(
            b"https://fhir.humana.com/api/Organization/net-1",
            other,
            b"Organization/",
        ),
        None
    );
}

#[test]
fn jsonb_text_array_escapes_control_chars_and_preserves_utf8() {
    let mut out = Vec::new();
    write_pg_jsonb_text_array(
        &mut out,
        &[
            b"simple",
            b"a\"b\\c/d",
            b"\x08\x0c\n\r\t\x01\x1f",
            "caf\u{00e9}".as_bytes(),
        ],
    );
    assert_eq!(
        std::str::from_utf8(&out).unwrap(),
        "[\"simple\", \"a\\\"b\\\\c/d\", \"\\b\\f\\n\\r\\t\\u0001\\u001f\", \"caf\u{00e9}\"]"
    );
}

#[test]
fn office_collector_deduplicates_sorts_and_rejects_collisions_across_chunk_splits() {
    let u1 = [1u8; 16];
    let u2 = [2u8; 16];
    let a1 = [10u8; 16];
    let a2 = [20u8; 16];
    let existing = encode_office_stream(&[("1234567893", u1, a1, "ident-a")]);
    let candidates = encode_office_stream(&[
        ("1999999984", u2, a2, "ident-b"),
        ("1234567893", u1, a1, "ident-a"),
        ("1000000004", u1, a1, "ident-c"),
    ]);

    let mut collector = TypedOfficeInputCollector::new_inner();
    for chunk in existing.chunks(3) {
        collector.feed_existing_inner(chunk).unwrap();
    }
    collector.finish_existing_inner().unwrap();
    for chunk in candidates.chunks(5) {
        collector.feed_candidate_inner(chunk).unwrap();
    }
    let (encoded, count) = collector.finish_copy_bytes_inner().unwrap();
    assert_eq!(count, 2);
    assert!(encoded.starts_with(COPY_HEADER));
    // Sorted by (provider_id, location_id): 1000000004 precedes 1999999984.
    let pos_first = encoded
        .windows(10)
        .position(|w| w == b"1000000004")
        .unwrap();
    let pos_second = encoded
        .windows(10)
        .position(|w| w == b"1999999984")
        .unwrap();
    assert!(pos_first < pos_second);

    // Collision against existing row rejects on finish without disrupting COPY stream framing.
    let mut colliding = TypedOfficeInputCollector::new_inner();
    colliding.feed_existing_inner(&existing).unwrap();
    colliding.finish_existing_inner().unwrap();
    let bad = encode_office_stream(&[("1234567893", u1, a2, "ident-a")]);
    colliding.feed_candidate_inner(&bad).unwrap();
    assert_eq!(
        colliding.finish_copy_bytes_inner().unwrap_err(),
        "office_collision"
    );
}

#[test]
fn office_verifier_handles_unique_ambiguous_and_mismatch_in_both_modes() {
    let canonical = canonicalize_address(
        Some("123 Example St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02110"),
        Some("US"),
    );
    let addr_uuid = parse_uuid_str(canonical.address_key.as_deref().unwrap()).unwrap();
    let other_uuid = [7u8; 16];

    // Page mode: unique good, ambiguous pair, wrong-address-key row.
    let mut page = Vec::from(COPY_HEADER);
    for (prov, akey, lkey, line1) in [
        ("1234567893", addr_uuid, "loc-good", Some("123 Example St")),
        ("1999999984", addr_uuid, "loc-amb-1", Some("123 Example St")),
        ("1999999984", addr_uuid, "loc-amb-2", Some("123 Example St")),
        ("1000000004", other_uuid, "loc-bad", Some("123 Example St")),
    ] {
        page.extend_from_slice(&9i16.to_be_bytes());
        write_field(&mut page, prov.as_bytes());
        write_field(&mut page, &akey);
        write_field(&mut page, lkey.as_bytes());
        write_opt_field(&mut page, line1.map(str::as_bytes));
        write_opt_field(&mut page, None);
        write_opt_field(&mut page, Some(b"Boston"));
        write_opt_field(&mut page, Some(b"MA"));
        write_opt_field(&mut page, Some(b"02110"));
        write_opt_field(&mut page, Some(b"US"));
    }
    page.extend_from_slice(&(-1i16).to_be_bytes());

    let mut verifier = TypedOfficeMatchVerifier::new_inner();
    for chunk in page.chunks(7) {
        verifier.feed_page_inner(chunk).unwrap();
    }
    let (encoded, accepted, raw) = verifier.finish_page_copy_bytes_inner().unwrap();
    assert_eq!((accepted, raw), (1, 4));
    assert!(encoded.windows(8).any(|w| w == b"loc-good"));

    // Scan mode: same rows split across two chunks.
    let mut req = Vec::from(COPY_HEADER);
    for (prov, akey) in [
        ("1234567893", addr_uuid),
        ("1999999984", addr_uuid),
        ("1000000004", other_uuid),
    ] {
        req.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut req, prov.as_bytes());
        write_field(&mut req, &akey);
    }
    req.extend_from_slice(&(-1i16).to_be_bytes());
    verifier.feed_requested_inner(&req).unwrap();
    verifier.finish_requested_inner().unwrap();

    let make_scan_chunk = |rows: &[(&str, i64, [u8; 16], &str)]| {
        let mut buf = Vec::from(COPY_HEADER);
        for (prov, npi, akey, lkey) in rows {
            buf.extend_from_slice(&10i16.to_be_bytes());
            write_field(&mut buf, prov.as_bytes());
            write_field(&mut buf, &npi.to_be_bytes());
            write_field(&mut buf, akey);
            write_field(&mut buf, lkey.as_bytes());
            write_opt_field(&mut buf, Some(b"123 Example St"));
            write_opt_field(&mut buf, None);
            write_opt_field(&mut buf, Some(b"Boston"));
            write_opt_field(&mut buf, Some(b"MA"));
            write_opt_field(&mut buf, Some(b"02110"));
            write_opt_field(&mut buf, Some(b"US"));
        }
        buf.extend_from_slice(&(-1i16).to_be_bytes());
        buf
    };
    let chunk1 = make_scan_chunk(&[
        ("1234567893", 1234567893, addr_uuid, "loc-good"),
        ("1999999984", 1999999984, addr_uuid, "loc-amb-1"),
        ("unrelated", 1234567893, addr_uuid, "loc-ignored"),
    ]);
    let chunk2 = make_scan_chunk(&[
        ("1999999984", 1999999984, addr_uuid, "loc-amb-2"),
        ("1000000004", 1000000004, other_uuid, "loc-bad"),
    ]);
    verifier.reset_scan_chunk_inner().unwrap();
    verifier.feed_address_scan_inner(&chunk1).unwrap();
    verifier.finish_scan_chunk_inner().unwrap();
    verifier.reset_scan_chunk_inner().unwrap();
    verifier.feed_address_scan_inner(&chunk2).unwrap();
    verifier.finish_scan_chunk_inner().unwrap();

    let (scan_encoded, scan_accepted) = verifier.finish_scan_copy_bytes_inner().unwrap();
    assert_eq!(scan_accepted, 1);
    assert_eq!(scan_encoded, encoded);
}

#[test]
fn review_guards_hash_full_tuple_sticky_copy_errors_and_phase_order() {
    use std::hash::{Hash, Hasher};

    // Xxh3Hasher retains earlier fields when hashing (provider_id, address_key).
    let shared_uuid = [9u8; 16];
    let mut h1 = Xxh3Hasher::default();
    (b"1234567893".as_slice(), shared_uuid).hash(&mut h1);
    let mut h2 = Xxh3Hasher::default();
    (b"1999999984".as_slice(), shared_uuid).hash(&mut h2);
    assert_ne!(h1.finish(), h2.finish());

    // Sticky COPY error after trailing byte prevents finalization until reset.
    let mut page_with_trailing = Vec::from(COPY_HEADER);
    page_with_trailing.extend_from_slice(&(-1i16).to_be_bytes());
    page_with_trailing.push(0x42);
    let mut verifier = TypedOfficeMatchVerifier::new_inner();
    assert!(verifier.feed_page_inner(&page_with_trailing).is_err());
    assert!(verifier.finish_page_copy_bytes_inner().is_err());
    verifier.reset_page_inner();
    let empty_stream = [COPY_HEADER, &(-1i16).to_be_bytes()].concat();
    verifier.feed_page_inner(&empty_stream).unwrap();
    assert_eq!(verifier.finish_page_copy_bytes_inner().unwrap().1, 0);

    // Collector rejects candidates before existing phase completes, and supports mark_existing_empty.
    let mut collector = TypedOfficeInputCollector::new_inner();
    let cand = encode_office_stream(&[("1234567893", [1u8; 16], [2u8; 16], "ident")]);
    assert!(collector.feed_candidate_inner(&cand).is_err());
    collector.mark_existing_empty_inner().unwrap();
    assert!(collector.feed_existing_inner(&empty_stream).is_err());
    collector.feed_candidate_inner(&cand).unwrap();
    assert_eq!(collector.finish_copy_bytes_inner().unwrap().1, 1);

    // Scan finalizer rejects incomplete requested or scan streams.
    let mut incomplete_verifier = TypedOfficeMatchVerifier::new_inner();
    assert!(incomplete_verifier.finish_scan_copy_bytes_inner().is_err());
    incomplete_verifier
        .feed_requested_inner(&empty_stream)
        .unwrap();
    incomplete_verifier.finish_requested_inner().unwrap();
    incomplete_verifier.reset_scan_chunk_inner().unwrap();
    incomplete_verifier
        .feed_address_scan_inner(COPY_HEADER)
        .unwrap();
    assert!(incomplete_verifier.finish_scan_copy_bytes_inner().is_err());
    assert!(incomplete_verifier.reset_scan_chunk_inner().is_err());
}

#[test]
fn pair_mapper_maps_counts_and_duplicates_identically() {
    let loc_match = [3u8; 16];
    let loc_miss = [4u8; 16];

    let mut mapper = TypedPairMapper::new_inner("gen-1".to_owned());
    let mut approved = Vec::from(COPY_HEADER);
    for (key, net_id) in [("net-a", 10i32), ("net-dup", 20i32), ("net-dup", 21i32)] {
        approved.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut approved, key.as_bytes());
        write_field(&mut approved, &net_id.to_be_bytes());
    }
    approved.extend_from_slice(&(-1i16).to_be_bytes());
    mapper.feed_approved_inner(&approved).unwrap();
    mapper.finish_approved_inner().unwrap();
    assert!(mapper.has_duplicate_approved);

    let mut offices = Vec::from(COPY_HEADER);
    offices.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut offices, b"1234567893");
    write_field(&mut offices, &loc_match);
    offices.extend_from_slice(&(-1i16).to_be_bytes());
    mapper.feed_offices_inner(&offices).unwrap();
    mapper.finish_offices_inner().unwrap();

    let mut pairs = Vec::from(COPY_HEADER);
    for (net_key, loc, refs) in [
        ("net-a", loc_match, 3i64),
        ("net-dup", loc_match, 2i64),
        ("net-a", loc_miss, 5i64),
        ("net-unapproved", loc_match, 7i64),
    ] {
        pairs.extend_from_slice(&9i16.to_be_bytes());
        write_field(&mut pairs, net_key.as_bytes());
        write_field(&mut pairs, b"npi");
        write_field(&mut pairs, b"1234567893");
        write_field(&mut pairs, &loc);
        write_field(&mut pairs, b"PractitionerRole");
        write_field(&mut pairs, b"role-1");
        write_field(&mut pairs, b"loc-1");
        write_field(&mut pairs, b"direct");
        write_field(&mut pairs, &refs.to_be_bytes());
    }
    pairs.extend_from_slice(&(-1i16).to_be_bytes());
    mapper.reset_chunk_inner();
    for chunk in pairs.chunks(11) {
        mapper.feed_pairs_inner(chunk).unwrap();
    }
    let (out, mapped) = mapper.finish_chunk_copy_bytes_inner().unwrap();
    assert_eq!(mapped, 3);
    assert!(out.starts_with(COPY_HEADER));
    assert_eq!(mapper.offices.len(), 1);
    assert_eq!(mapper.totals.mapped_pair_rows, 3);
    assert_eq!(mapper.totals.mapped_reference_rows, 7);
    assert_eq!(mapper.totals.unapproved_pair_rows, 1);
    assert_eq!(mapper.totals.unapproved_reference_rows, 7);
    assert_eq!(mapper.totals.unmatched_office_pair_rows, 1);
    assert_eq!(mapper.totals.unmatched_office_reference_rows, 5);
}

fn encode_pg_text_array(items: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    if items.is_empty() {
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&25i32.to_be_bytes());
        return out;
    }
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&25i32.to_be_bytes());
    out.extend_from_slice(&(items.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for item in items {
        write_field(&mut out, item);
    }
    out
}

fn encode_copy_stream(rows: &[Vec<Option<&[u8]>>]) -> Vec<u8> {
    let mut out = Vec::from(COPY_HEADER);
    for row in rows {
        out.extend_from_slice(&(row.len() as i16).to_be_bytes());
        for field in row {
            match field {
                Some(bytes) => write_field(&mut out, bytes),
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn decode_producer_pairs(bytes: &[u8]) -> Vec<(String, String, String, String, String, i64)> {
    let mut pos = COPY_HEADER.len();
    let mut decoded = Vec::new();
    while read_be_i16(bytes, pos) != -1 {
        assert_eq!(read_be_i16(bytes, pos), 11);
        pos += 2;
        let net = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let _sys = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let npi = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let _sid = require_uuid_field(bytes, &mut pos).unwrap().unwrap();
        let _ak = require_uuid_field(bytes, &mut pos).unwrap().unwrap();
        let _cid = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let rtype = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let rid = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let loc = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let _ev = require_non_null_field(bytes, &mut pos).unwrap().unwrap();
        let mult = require_i64_field(bytes, &mut pos).unwrap().unwrap();
        decoded.push((
            String::from_utf8(rtype.to_vec()).unwrap(),
            String::from_utf8(rid.to_vec()).unwrap(),
            String::from_utf8(net.to_vec()).unwrap(),
            String::from_utf8(loc.to_vec()).unwrap(),
            String::from_utf8(npi.to_vec()).unwrap(),
            mult,
        ));
    }
    decoded
}

#[test]
fn pair_producer_expands_sorted_pairs_and_multiplicities() {
    let site = [1u8; 16];
    let addr = [2u8; 16];
    let tier_key = format!("UHCPlanTier/{}", "a".repeat(64));
    let mut producer = TypedPairProducer::new_inner("https://example.test/fhir/".to_owned(), true);
    let subjects = encode_copy_stream(&[
        vec![Some(b"Practitioner"), Some(b"prac-1"), Some(b"1234567893")],
        vec![Some(b"Organization"), Some(b"org-1"), Some(b"1000000004")],
    ]);
    for chunk in subjects.chunks(7) {
        producer.feed_subjects_bytes(chunk).unwrap();
    }
    producer.finish_subjects_inner().unwrap();

    let networks = encode_copy_stream(&[vec![Some(b"net-b")], vec![Some(b"net-a")]]);
    producer.feed_networks_bytes(&networks).unwrap();
    producer.finish_networks_inner().unwrap();

    let locations = encode_copy_stream(&[
        vec![
            Some(b"loc-2"),
            Some(&site),
            Some(&addr),
            Some(b"v2|l2|street"),
        ],
        vec![
            Some(b"loc-1"),
            Some(&site),
            Some(&addr),
            Some(b"v2|l1|street"),
        ],
    ]);
    producer.feed_locations_bytes(&locations).unwrap();
    producer.finish_locations_inner().unwrap();

    let net_arr = encode_pg_text_array(&[
        b"Organization/net-b",
        b"https://example.test/fhir/Organization/net-b",
        b"Organization/net-a",
        b"Organization/missing",
        tier_key.as_bytes(),
    ]);
    let loc_arr = encode_pg_text_array(&[
        b"Location/loc-2",
        b"https://example.test/fhir/Location/loc-1",
        b"Location/loc-1",
    ]);
    let roles = encode_copy_stream(&[
        vec![
            Some(b"OrganizationAffiliation"),
            Some(b"aff-1"),
            Some(b"1000000004"),
            Some(b"Organization/org-1"),
            Some(&encode_pg_text_array(&[b"Organization/net-a"])),
            Some(&encode_pg_text_array(&[b"Location/loc-1"])),
        ],
        vec![
            Some(b"PractitionerRole"),
            Some(b"role-1"),
            None,
            Some(b"https://example.test/fhir/Practitioner/prac-1"),
            Some(&net_arr),
            Some(&loc_arr),
        ],
        vec![
            Some(b"PractitionerRole"),
            Some(b"role-mismatch-npi"),
            Some(b"1000000004"),
            Some(b"Practitioner/prac-1"),
            Some(&net_arr),
            Some(&loc_arr),
        ],
    ]);
    producer.reset_chunk_inner();
    for chunk in roles.chunks(13) {
        producer.feed_roles_bytes(chunk).unwrap();
    }
    producer.finish_roles_inner().unwrap();
    let (bytes, count) = producer.next_batch_bytes(250_000).unwrap();
    assert_eq!(count, 7);
    assert!(bytes.starts_with(COPY_HEADER));
    assert!(bytes.ends_with(&(-1i16).to_be_bytes()));
    assert_eq!(producer.next_batch_bytes(250_000).unwrap(), (Vec::new(), 0));
    assert_eq!(
        decode_producer_pairs(&bytes),
        vec![
            (
                "OrganizationAffiliation".to_owned(),
                "aff-1".to_owned(),
                "net-a".to_owned(),
                "loc-1".to_owned(),
                "1000000004".to_owned(),
                1,
            ),
            (
                "PractitionerRole".to_owned(),
                "role-1".to_owned(),
                tier_key.clone(),
                "loc-1".to_owned(),
                "1234567893".to_owned(),
                2,
            ),
            (
                "PractitionerRole".to_owned(),
                "role-1".to_owned(),
                tier_key,
                "loc-2".to_owned(),
                "1234567893".to_owned(),
                1,
            ),
            (
                "PractitionerRole".to_owned(),
                "role-1".to_owned(),
                "net-a".to_owned(),
                "loc-1".to_owned(),
                "1234567893".to_owned(),
                2,
            ),
            (
                "PractitionerRole".to_owned(),
                "role-1".to_owned(),
                "net-a".to_owned(),
                "loc-2".to_owned(),
                "1234567893".to_owned(),
                1,
            ),
            (
                "PractitionerRole".to_owned(),
                "role-1".to_owned(),
                "net-b".to_owned(),
                "loc-1".to_owned(),
                "1234567893".to_owned(),
                4,
            ),
            (
                "PractitionerRole".to_owned(),
                "role-1".to_owned(),
                "net-b".to_owned(),
                "loc-2".to_owned(),
                "1234567893".to_owned(),
                2,
            ),
        ]
    );
}

#[test]
fn pair_producer_ignores_plan_tier_refs_when_disabled() {
    let site = [1u8; 16];
    let addr = [2u8; 16];
    let tier_key = format!("UHCPlanTier/{}", "b".repeat(64));
    let mut producer = TypedPairProducer::new_inner("https://example.test/fhir".to_owned(), false);
    producer
        .feed_subjects_bytes(&encode_copy_stream(&[vec![
            Some(b"Practitioner"),
            Some(b"prac-1"),
            Some(b"1234567893"),
        ]]))
        .unwrap();
    producer.finish_subjects_inner().unwrap();
    producer
        .feed_networks_bytes(&encode_copy_stream(&[vec![Some(b"net-a")]]))
        .unwrap();
    producer.finish_networks_inner().unwrap();
    producer
        .feed_locations_bytes(&encode_copy_stream(&[vec![
            Some(b"loc-1"),
            Some(&site),
            Some(&addr),
            Some(b"v2|l1|street"),
        ]]))
        .unwrap();
    producer.finish_locations_inner().unwrap();
    let roles = encode_copy_stream(&[vec![
        Some(b"PractitionerRole"),
        Some(b"role-1"),
        None,
        Some(b"Practitioner/prac-1"),
        Some(&encode_pg_text_array(&[tier_key.as_bytes()])),
        Some(&encode_pg_text_array(&[b"Location/loc-1"])),
    ]]);
    producer.reset_chunk_inner();
    producer.feed_roles_bytes(&roles).unwrap();
    producer.finish_roles_inner().unwrap();
    let (bytes, count) = producer.next_batch_bytes(250_000).unwrap();
    assert_eq!(count, 0);
    assert!(bytes.is_empty());
}

#[test]
fn pair_producer_streams_single_high_fanout_role_in_bounded_batches() {
    let site = [5u8; 16];
    let addr = [6u8; 16];
    let mut producer = TypedPairProducer::new_inner("https://example.test/fhir".to_owned(), false);
    producer
        .feed_subjects_bytes(&encode_copy_stream(&[vec![
            Some(b"Practitioner"),
            Some(b"prac-1"),
            Some(b"1234567893"),
        ]]))
        .unwrap();
    producer.finish_subjects_inner().unwrap();

    let net_ids: Vec<String> = (0..10).map(|idx| format!("net-{idx:02}")).collect();
    let loc_ids: Vec<String> = (0..10).map(|idx| format!("loc-{idx:02}")).collect();
    let net_rows: Vec<Vec<Option<&[u8]>>> =
        net_ids.iter().map(|id| vec![Some(id.as_bytes())]).collect();
    producer
        .feed_networks_bytes(&encode_copy_stream(&net_rows))
        .unwrap();
    producer.finish_networks_inner().unwrap();

    let loc_rows: Vec<Vec<Option<&[u8]>>> = loc_ids
        .iter()
        .map(|id| {
            vec![
                Some(id.as_bytes()),
                Some(&site[..]),
                Some(&addr[..]),
                Some(b"v2|addr|street"),
            ]
        })
        .collect();
    producer
        .feed_locations_bytes(&encode_copy_stream(&loc_rows))
        .unwrap();
    producer.finish_locations_inner().unwrap();

    let net_refs: Vec<String> = net_ids
        .iter()
        .map(|id| format!("Organization/{id}"))
        .collect();
    let loc_refs: Vec<String> = loc_ids.iter().map(|id| format!("Location/{id}")).collect();
    let net_slices: Vec<&[u8]> = net_refs.iter().map(String::as_bytes).collect();
    let loc_slices: Vec<&[u8]> = loc_refs.iter().map(String::as_bytes).collect();
    let roles = encode_copy_stream(&[vec![
        Some(b"PractitionerRole"),
        Some(b"role-high-fanout"),
        None,
        Some(b"Practitioner/prac-1"),
        Some(&encode_pg_text_array(&net_slices)),
        Some(&encode_pg_text_array(&loc_slices)),
    ]]);
    producer.reset_chunk_inner();
    producer.feed_roles_bytes(&roles).unwrap();
    producer.finish_roles_inner().unwrap();

    let mut batch_counts = Vec::new();
    let mut all_decoded = Vec::new();
    loop {
        let (bytes, count) = producer.next_batch_bytes(17).unwrap();
        if count == 0 {
            assert!(bytes.is_empty());
            break;
        }
        assert!(count <= 17);
        assert!(bytes.starts_with(COPY_HEADER));
        assert!(bytes.ends_with(&(-1i16).to_be_bytes()));
        batch_counts.push(count);
        all_decoded.extend(decode_producer_pairs(&bytes));
    }
    assert_eq!(batch_counts, vec![17, 17, 17, 17, 17, 15]);
    assert_eq!(all_decoded.len(), 100);
    let mut expected = Vec::new();
    for net in &net_ids {
        for loc in &loc_ids {
            expected.push((
                "PractitionerRole".to_owned(),
                "role-high-fanout".to_owned(),
                net.clone(),
                loc.clone(),
                "1234567893".to_owned(),
                1,
            ));
        }
    }
    assert_eq!(all_decoded, expected);
}

#[test]
fn office_verifier_chunked_scan_matches_single_buffer_and_handles_edge_cases() {
    let canonical = canonicalize_address(
        Some("123 Example St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02110"),
        Some("US"),
    );
    let real_uuid = parse_uuid_str(canonical.address_key.as_deref().unwrap()).unwrap();
    let other_uuid = [0x22u8; 16];
    let make_scan = |rows: &[(&str, i64, [u8; 16], &str, &str)]| {
        let mut buf = Vec::from(COPY_HEADER);
        for &(prov, npi, akey, lkey, street) in rows {
            buf.extend_from_slice(&10i16.to_be_bytes());
            write_field(&mut buf, prov.as_bytes());
            write_field(&mut buf, &npi.to_be_bytes());
            write_field(&mut buf, &akey);
            write_field(&mut buf, lkey.as_bytes());
            write_opt_field(&mut buf, Some(street.as_bytes()));
            write_opt_field(&mut buf, None);
            write_opt_field(&mut buf, Some(b"Boston"));
            write_opt_field(&mut buf, Some(b"MA"));
            write_opt_field(&mut buf, Some(b"02110"));
            write_opt_field(&mut buf, Some(b"US"));
        }
        buf.extend_from_slice(&(-1i16).to_be_bytes());
        buf
    };
    let mut req_real = Vec::from(COPY_HEADER);
    for (prov, akey) in [
        ("1234567893", real_uuid),
        ("1245319599", real_uuid),
        ("1999999984", real_uuid),  // late duplicate -> rejected
        ("1679576722", real_uuid),  // rejected-first duplicate -> rejected
        ("1000000004", other_uuid), // never matched
    ] {
        req_real.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut req_real, prov.as_bytes());
        write_field(&mut req_real, &akey);
    }
    req_real.extend_from_slice(&(-1i16).to_be_bytes());

    let scan_chunk = make_scan(&[
        (
            "1234567893",
            1234567893,
            real_uuid,
            "loc-1",
            "123 Example St",
        ),
        (
            "1245319599",
            1245319599,
            real_uuid,
            "loc-2",
            "123 Example St",
        ),
        (
            "1999999984",
            1999999984,
            real_uuid,
            "loc-dup-1",
            "123 Example St",
        ),
        (
            "1999999984",
            1999999984,
            real_uuid,
            "loc-dup-2",
            "123 Example St",
        ),
        (
            "1679576722",
            1679576722,
            real_uuid,
            "loc-rej-1",
            "999 Different Rd",
        ),
        (
            "1679576722",
            1679576722,
            real_uuid,
            "loc-rej-2",
            "123 Example St",
        ),
    ]);

    let run_single = || {
        let mut v = TypedOfficeMatchVerifier::new_inner();
        v.reserve_requested_inner(5).unwrap();
        v.feed_requested_inner(&req_real).unwrap();
        v.finish_requested_inner().unwrap();
        v.reset_scan_chunk_inner().unwrap();
        v.feed_address_scan_inner(&scan_chunk).unwrap();
        v.finish_scan_chunk_inner().unwrap();
        v.finish_scan_copy_bytes_inner().unwrap()
    };
    let (single_bytes, single_count) = run_single();
    assert_eq!(single_count, 2);

    let mut chunked = TypedOfficeMatchVerifier::new_inner();
    chunked.reserve_requested_inner(5).unwrap();
    chunked.feed_requested_inner(&req_real).unwrap();
    chunked.finish_requested_inner().unwrap();
    // Taking chunks before finish_scan_inner must fail.
    assert!(chunked.take_scan_copy_chunk_inner(64).is_err());
    chunked.reset_scan_chunk_inner().unwrap();
    chunked.feed_address_scan_inner(&scan_chunk).unwrap();
    chunked.finish_scan_chunk_inner().unwrap();
    assert_eq!(chunked.finish_scan_inner().unwrap(), 2);

    let mut chunk_rows = Vec::new();
    let mut chunk_count = 0usize;
    loop {
        // Tiny budget forces 1 row per chunk even when single row exceeds budget.
        let (bytes, count) = chunked.take_scan_copy_chunk_inner(1).unwrap();
        if count == 0 {
            assert!(bytes.is_empty());
            break;
        }
        assert_eq!(count, 1);
        chunk_count += 1;
        // Strip COPY header/trailer to verify raw tuple concatenation matches single-shot!
        assert!(bytes.starts_with(COPY_HEADER));
        assert!(bytes.ends_with(&(-1i16).to_be_bytes()));
        chunk_rows.extend_from_slice(&bytes[COPY_HEADER.len()..bytes.len() - 2]);
    }
    assert_eq!(chunk_count, 2);
    assert_eq!(
        chunk_rows,
        &single_bytes[COPY_HEADER.len()..single_bytes.len() - 2]
    );
    // Repeated EOF call after arena release stays clean and empty.
    assert_eq!(
        chunked.take_scan_copy_chunk_inner(1024).unwrap(),
        (Vec::new(), 0)
    );

    // Empty match set finalizes to 0 and returns empty chunk immediately.
    let mut empty_v = TypedOfficeMatchVerifier::new_inner();
    let empty_stream = [COPY_HEADER, &(-1i16).to_be_bytes()].concat();
    empty_v.feed_requested_inner(&empty_stream).unwrap();
    empty_v.finish_requested_inner().unwrap();
    assert_eq!(empty_v.finish_scan_inner().unwrap(), 0);
    assert_eq!(
        empty_v.take_scan_copy_chunk_inner(1024).unwrap(),
        (Vec::new(), 0)
    );
}

#[test]
fn office_verifier_bounded_scan_flush_preserves_cross_batch_ambiguity() {
    let real_canon = canonicalize_address(
        Some("123 Main St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let real_uuid = parse_uuid_str(real_canon.address_key.as_deref().unwrap()).unwrap();

    let mut req_bytes = Vec::from(COPY_HEADER);
    for (prov, akey) in [
        ("1234567890", real_uuid),
        ("1245319599", real_uuid),
        ("1679576722", real_uuid),
        ("1558345678", real_uuid),
    ] {
        req_bytes.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut req_bytes, prov.as_bytes());
        write_field(&mut req_bytes, &akey);
    }
    req_bytes.extend_from_slice(&(-1i16).to_be_bytes());

    let mut scan_bytes = Vec::from(COPY_HEADER);
    for &(prov, npi, akey, lkey, street) in &[
        (
            "1234567890",
            1234567890i64,
            real_uuid,
            "loc-uniq-1",
            "123 Main St",
        ),
        (
            "1245319599",
            1245319599i64,
            real_uuid,
            "loc-amb-1",
            "123 Main St",
        ),
        (
            "1679576722",
            1679576722i64,
            real_uuid,
            "loc-rej-1",
            "999 Different Rd",
        ),
        (
            "1558345678",
            1558345678i64,
            real_uuid,
            "loc-uniq-2",
            "123 Main St",
        ),
        // Duplicates arriving after intermediate flushes must still mark slots Ambiguous,
        // including when a previously rejected key later sees a matching address.
        (
            "1245319599",
            1245319599i64,
            real_uuid,
            "loc-amb-2",
            "123 Main St",
        ),
        (
            "1679576722",
            1679576722i64,
            real_uuid,
            "loc-rej-2",
            "123 Main St",
        ),
    ] {
        scan_bytes.extend_from_slice(&10i16.to_be_bytes());
        write_field(&mut scan_bytes, prov.as_bytes());
        write_field(&mut scan_bytes, &npi.to_be_bytes());
        write_field(&mut scan_bytes, &akey);
        write_field(&mut scan_bytes, lkey.as_bytes());
        write_opt_field(&mut scan_bytes, Some(street.as_bytes()));
        write_opt_field(&mut scan_bytes, None);
        write_opt_field(&mut scan_bytes, Some(b"Boston"));
        write_opt_field(&mut scan_bytes, Some(b"MA"));
        write_opt_field(&mut scan_bytes, Some(b"02101"));
        write_opt_field(&mut scan_bytes, Some(b"US"));
    }
    scan_bytes.extend_from_slice(&(-1i16).to_be_bytes());

    let run = |flush_bytes: Option<usize>| {
        let mut verifier = TypedOfficeMatchVerifier::new_inner();
        if let Some(limit) = flush_bytes {
            verifier.set_scan_flush_bytes_for_test(limit);
        }
        verifier.reserve_requested_inner(4).unwrap();
        verifier.feed_requested_inner(&req_bytes).unwrap();
        verifier.finish_requested_inner().unwrap();
        verifier.reset_scan_chunk_inner().unwrap();
        verifier.feed_address_scan_inner(&scan_bytes).unwrap();
        if flush_bytes.is_some() {
            assert_eq!(verifier.scan_arena_len_for_test(), 0);
        }
        verifier.finish_scan_chunk_inner().unwrap();
        verifier.finish_scan_copy_bytes_inner().unwrap()
    };

    let (unflushed_bytes, unflushed_count) = run(None);
    let (flushed_bytes, flushed_count) = run(Some(1));
    assert_eq!(unflushed_count, 2);
    assert_eq!(flushed_count, unflushed_count);
    assert_eq!(flushed_bytes, unflushed_bytes);
}

#[test]
fn office_verifier_parallel_scan_shards_match_sequential_and_reject_invalid_merges() {
    let real_canon = canonicalize_address(
        Some("123 Main St"),
        None,
        Some("Boston"),
        Some("MA"),
        Some("02101"),
        Some("US"),
    );
    let real_uuid = parse_uuid_str(real_canon.address_key.as_deref().unwrap()).unwrap();

    let mut req_bytes = Vec::from(COPY_HEADER);
    for (prov, akey) in [
        ("1234567890", real_uuid), // unique in shard 1
        ("1245319599", real_uuid), // verified in shard 1 + verified in shard 2 -> ambiguous
        ("1679576722", real_uuid), // rejected in shard 1 + verified in shard 2 -> ambiguous
        ("1558345678", real_uuid), // verified in shard 1 + rejected in shard 2 -> ambiguous
        ("1999999999", real_uuid), // unique in shard 2
        ("1888888888", real_uuid), // intra-shard duplicate -> ambiguous
    ] {
        req_bytes.extend_from_slice(&2i16.to_be_bytes());
        write_field(&mut req_bytes, prov.as_bytes());
        write_field(&mut req_bytes, &akey);
    }
    req_bytes.extend_from_slice(&(-1i16).to_be_bytes());

    let encode_scan_chunk = |rows: &[(&str, i64, [u8; 16], &str, &str)]| {
        let mut buf = Vec::from(COPY_HEADER);
        for &(prov, npi, akey, lkey, street) in rows {
            buf.extend_from_slice(&10i16.to_be_bytes());
            write_field(&mut buf, prov.as_bytes());
            write_field(&mut buf, &npi.to_be_bytes());
            write_field(&mut buf, &akey);
            write_field(&mut buf, lkey.as_bytes());
            write_opt_field(&mut buf, Some(street.as_bytes()));
            write_opt_field(&mut buf, None);
            write_opt_field(&mut buf, Some(b"Boston"));
            write_opt_field(&mut buf, Some(b"MA"));
            write_opt_field(&mut buf, Some(b"02101"));
            write_opt_field(&mut buf, Some(b"US"));
        }
        buf.extend_from_slice(&(-1i16).to_be_bytes());
        buf
    };

    let chunk_a = encode_scan_chunk(&[
        ("1234567890", 1234567890, real_uuid, "loc-u1", "123 Main St"),
        (
            "1245319599",
            1245319599,
            real_uuid,
            "loc-vv1",
            "123 Main St",
        ),
        (
            "1679576722",
            1679576722,
            real_uuid,
            "loc-rv1",
            "999 Other Rd",
        ),
        (
            "1558345678",
            1558345678,
            real_uuid,
            "loc-vr1",
            "123 Main St",
        ),
        (
            "1888888888",
            1888888888,
            real_uuid,
            "loc-dup1",
            "123 Main St",
        ),
        (
            "1888888888",
            1888888888,
            real_uuid,
            "loc-dup2",
            "123 Main St",
        ),
    ]);
    let chunk_b = encode_scan_chunk(&[
        (
            "1245319599",
            1245319599,
            real_uuid,
            "loc-vv2",
            "123 Main St",
        ),
        (
            "1679576722",
            1679576722,
            real_uuid,
            "loc-rv2",
            "123 Main St",
        ),
        (
            "1558345678",
            1558345678,
            real_uuid,
            "loc-vr2",
            "999 Other Rd",
        ),
        ("1999999999", 1999999999, real_uuid, "loc-u2", "123 Main St"),
    ]);

    // Sequential reference across both chunks.
    let mut seq = TypedOfficeMatchVerifier::new_inner();
    seq.feed_requested_inner(&req_bytes).unwrap();
    seq.finish_requested_inner().unwrap();
    for chunk in [&chunk_a, &chunk_b] {
        seq.reset_scan_chunk_inner().unwrap();
        seq.feed_address_scan_inner(chunk).unwrap();
        seq.finish_scan_chunk_inner().unwrap();
    }
    let (seq_bytes, seq_count) = seq.finish_scan_copy_bytes_inner().unwrap();
    assert_eq!(seq_count, 2);

    // Parallel shards merged in both forward and reverse order with forced 1-byte shard flush.
    for reverse in [false, true] {
        let mut par = TypedOfficeMatchVerifier::new_inner();
        par.feed_requested_inner(&req_bytes).unwrap();
        par.finish_requested_inner().unwrap();
        let mut s1 = par.new_scan_shard_inner().unwrap();
        let mut s2 = par.new_scan_shard_inner().unwrap();
        s1.set_scan_flush_bytes_for_test(1);
        s2.set_scan_flush_bytes_for_test(1);
        s1.reset_scan_chunk_inner().unwrap();
        s1.feed_address_scan_inner(&chunk_a).unwrap();
        s1.finish_scan_chunk_inner().unwrap();
        s2.reset_scan_chunk_inner().unwrap();
        s2.feed_address_scan_inner(&chunk_b).unwrap();
        s2.finish_scan_chunk_inner().unwrap();
        if reverse {
            par.merge_scan_shard_inner(&mut s2).unwrap();
            par.merge_scan_shard_inner(&mut s1).unwrap();
        } else {
            par.merge_scan_shard_inner(&mut s1).unwrap();
            par.merge_scan_shard_inner(&mut s2).unwrap();
        }
        // Double merge is rejected.
        assert!(par.merge_scan_shard_inner(&mut s1).is_err());
        let (par_bytes, par_count) = par.finish_scan_copy_bytes_inner().unwrap();
        assert_eq!(par_count, seq_count);
        assert_eq!(par_bytes, seq_bytes);
    }

    // Valid empty 0-row shard merges cleanly alongside populated shards.
    let empty_chunk = encode_scan_chunk(&[]);
    let mut v_empty = TypedOfficeMatchVerifier::new_inner();
    v_empty.feed_requested_inner(&req_bytes).unwrap();
    v_empty.finish_requested_inner().unwrap();
    let mut s_empty = v_empty.new_scan_shard_inner().unwrap();
    s_empty.reset_scan_chunk_inner().unwrap();
    s_empty.feed_address_scan_inner(&empty_chunk).unwrap();
    s_empty.finish_scan_chunk_inner().unwrap();
    v_empty.merge_scan_shard_inner(&mut s_empty).unwrap();
    assert_eq!(v_empty.finish_scan_inner().unwrap(), 0);

    // Wrong-verifier, un-scanned, reset-only, unfinished, and unmerged shards are rejected.
    let mut v1 = TypedOfficeMatchVerifier::new_inner();
    v1.feed_requested_inner(&req_bytes).unwrap();
    v1.finish_requested_inner().unwrap();
    let mut v2 = TypedOfficeMatchVerifier::new_inner();
    v2.feed_requested_inner(&req_bytes).unwrap();
    v2.finish_requested_inner().unwrap();
    let mut foreign_shard = v2.new_scan_shard_inner().unwrap();
    foreign_shard.reset_scan_chunk_inner().unwrap();
    foreign_shard.feed_address_scan_inner(&chunk_a).unwrap();
    foreign_shard.finish_scan_chunk_inner().unwrap();
    assert!(v1.merge_scan_shard_inner(&mut foreign_shard).is_err());

    let mut unscanned = v1.new_scan_shard_inner().unwrap();
    assert!(v1.merge_scan_shard_inner(&mut unscanned).is_err());

    let mut reset_only = v1.new_scan_shard_inner().unwrap();
    reset_only.reset_scan_chunk_inner().unwrap();
    assert!(v1.merge_scan_shard_inner(&mut reset_only).is_err());

    let mut unfinished = v1.new_scan_shard_inner().unwrap();
    unfinished.reset_scan_chunk_inner().unwrap();
    unfinished.feed_address_scan_inner(&chunk_a[..20]).unwrap();
    assert!(v1.merge_scan_shard_inner(&mut unfinished).is_err());
    assert!(v1.finish_scan_inner().is_err());
}
