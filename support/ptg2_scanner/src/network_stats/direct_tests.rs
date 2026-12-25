// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::dict::{
    parse_five_digit_opt, parse_office_zip5, parse_po_npi_ascii, pg_btrim_spaces, NO_FIVE_DIGIT,
};
use super::state_code::{canonical_us_state_code, parse_primary_taxonomy_switch};
use super::tests::{build_copy_stream, encode_int4_array, parse_copy_tuples};
use super::*;
use crate::fhir_typed_mapping::read_be_i32;

#[test]
fn canonicalizes_us_state_codes_and_primary_switches_matching_postgres() {
    assert_eq!(canonical_us_state_code(b"ca"), Some(&b"CA"[..]));
    assert_eq!(canonical_us_state_code(b"  Ny  "), Some(&b"NY"[..]));
    assert_eq!(canonical_us_state_code(b"California"), Some(&b"CA"[..]));
    assert_eq!(
        canonical_us_state_code(b"  district of columbia "),
        Some(&b"DC"[..])
    );
    assert_eq!(
        canonical_us_state_code(b"Commonwealth of the Northern Mariana Islands"),
        Some(&b"MP"[..])
    );
    assert_eq!(
        canonical_us_state_code(b"U.S. Virgin Islands"),
        Some(&b"VI"[..])
    );
    assert_eq!(
        canonical_us_state_code(b"US Virgin Islands"),
        Some(&b"VI"[..])
    );
    assert_eq!(canonical_us_state_code(b"Virgin Islands"), Some(&b"VI"[..]));
    for invalid in [
        &b""[..],
        b"   ",
        b"\tCA",
        b"CA\n",
        b"ZZ",
        b"ON",
        b"AA",
        b"FM",
        b"New  York",
        "Californiá".as_bytes(),
    ] {
        assert_eq!(canonical_us_state_code(invalid), None);
    }

    assert!(parse_primary_taxonomy_switch(b"Y"));
    assert!(parse_primary_taxonomy_switch(b"  y  "));
    for falsy in [
        &b""[..],
        b" ",
        b"N",
        b"n",
        b"YES",
        b"\ty",
        b"y\n",
        b"yy",
        "ÿ".as_bytes(),
    ] {
        assert!(!parse_primary_taxonomy_switch(falsy));
    }
}

#[test]
fn parses_po_npi_zip5_and_btrim_matching_postgres() {
    assert_eq!(parse_po_npi_ascii(b"0"), Some(0));
    assert_eq!(parse_po_npi_ascii(b"000123"), Some(123));
    assert_eq!(
        parse_po_npi_ascii(b"999999999999999999"),
        Some(999_999_999_999_999_999)
    );
    for invalid in [
        &b""[..],
        b"0000000000000000001",
        b"1234567890123456789",
        b" 123",
        b"123 ",
        b"+123",
        b"-123",
        b"123\n",
        "１２３".as_bytes(),
    ] {
        assert_eq!(parse_po_npi_ascii(invalid), None);
    }

    assert_eq!(pg_btrim_spaces(b"  01234  "), b"01234");
    assert_eq!(pg_btrim_spaces(b"\t01234 "), b"\t01234");
    assert_eq!(parse_five_digit_opt(pg_btrim_spaces(b" 06037 ")), 6037);
    assert_eq!(
        parse_five_digit_opt(pg_btrim_spaces(b"06037\t")),
        NO_FIVE_DIGIT
    );

    assert_eq!(parse_office_zip5(Some(b" 01234 "), Some(b"99999")), 1234);
    assert_eq!(parse_office_zip5(None, Some(b"12345-6789")), 12345);
    assert_eq!(parse_office_zip5(Some(b"   "), Some(b"123456789")), 12345);
    // Non-empty invalid zip5 suppresses postal_code fallback.
    assert_eq!(
        parse_office_zip5(Some(b"12x45"), Some(b"12345")),
        NO_FIVE_DIGIT
    );
    assert_eq!(
        parse_office_zip5(Some(b"123456"), Some(b"12345")),
        NO_FIVE_DIGIT
    );
    assert_eq!(parse_office_zip5(None, Some("12345é".as_bytes())), 12345);
    assert_eq!(
        parse_office_zip5(None, Some("1234é".as_bytes())),
        NO_FIVE_DIGIT
    );
    assert_eq!(
        parse_office_zip5(Some(b"12345\t"), Some(b"12345")),
        NO_FIVE_DIGIT
    );
}

struct DirectFixtureStreams {
    tax_full: Vec<u8>,
    npi_entity: Vec<u8>,
    npi_tax: Vec<u8>,
    office_raw: Vec<u8>,
    po_text: Vec<u8>,
}

fn direct_fixture_streams() -> DirectFixtureStreams {
    let addr_a = [0xAAu8; 16];
    let addr_b = [0xBBu8; 16];
    let tax_full = build_copy_stream(vec![
        vec![
            Some(100i32.to_be_bytes().to_vec()),
            Some(b"207Q00000X".to_vec()),
            Some(encode_int4_array(&[Some(1), Some(20001)])),
        ],
        vec![
            None,
            Some(b"NULLINT00X".to_vec()),
            Some(encode_int4_array(&[Some(2), Some(20003)])),
        ],
    ]);
    let npi_entity = build_copy_stream(vec![
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(1i16.to_be_bytes().to_vec()),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(2i16.to_be_bytes().to_vec()),
        ],
        // Non-candidate NPI 888888 must be ignored by lookup-only entity streaming.
        vec![
            Some(888888i64.to_be_bytes().to_vec()),
            Some(1i16.to_be_bytes().to_vec()),
        ],
    ]);
    // Interleaved & duplicate taxonomy rows, spaces around code, non-candidate & unknown codes skipped.
    let npi_tax = build_copy_stream(vec![
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(b" 207Q00000X ".to_vec()),
            Some(vec![1u8]),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(b"NULLINT00X".to_vec()),
            Some(vec![0u8]),
        ],
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(b"NULLINT00X".to_vec()),
            Some(vec![0u8]),
        ],
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(b"207Q00000X".to_vec()),
            Some(vec![0u8]),
        ],
        vec![
            Some(888888i64.to_be_bytes().to_vec()),
            Some(b"207Q00000X".to_vec()),
            Some(vec![1u8]),
        ],
        vec![
            Some(9999i64.to_be_bytes().to_vec()),
            Some(b"UNKNOWN00X".to_vec()),
            Some(vec![1u8]),
        ],
    ]);
    let office_raw = build_copy_stream(vec![
        vec![
            Some(b"loc_ca".to_vec()),
            Some(1001i64.to_be_bytes().to_vec()),
            Some(addr_a.to_vec()),
            Some(b"CA".to_vec()),
            Some(b" 90001 ".to_vec()),
            Some(b"99999".to_vec()),
            Some(b" 06037 ".to_vec()),
            Some(encode_int4_array(&[Some(100), Some(0), None])),
        ],
        vec![
            Some(b"loc_bad_zip".to_vec()),
            None,
            Some(addr_b.to_vec()),
            None,
            Some(b"BAD".to_vec()),
            Some(b"90210".to_vec()),
            Some(b"06037\t".to_vec()),
            Some(encode_int4_array(&[])),
        ],
    ]);
    let po_text = build_copy_stream(vec![
        vec![Some(10i32.to_be_bytes().to_vec()), Some(b"001001".to_vec())],
        vec![Some(10i32.to_be_bytes().to_vec()), Some(b"1001".to_vec())],
        vec![Some(10i32.to_be_bytes().to_vec()), Some(b"1002".to_vec())],
        vec![Some(40i32.to_be_bytes().to_vec()), Some(b"notnum".to_vec())],
        vec![
            Some(0i32.to_be_bytes().to_vec()),
            Some(b"1234567890123456789".to_vec()),
        ],
        vec![Some(30i32.to_be_bytes().to_vec()), Some(b"1002".to_vec())],
    ]);
    DirectFixtureStreams {
        tax_full,
        npi_entity,
        npi_tax,
        office_raw,
        po_text,
    }
}

#[test]
fn direct_v2_streaming_matches_batched_and_stays_candidate_bounded() {
    let art_id = "11111111-1111-4111-8111-111111111111";
    let DirectFixtureStreams {
        tax_full,
        npi_entity,
        npi_tax,
        office_raw,
        po_text,
    } = direct_fixture_streams();
    let dict_stream = build_copy_stream(vec![
        vec![Some(1i32.to_be_bytes().to_vec()), Some(b"loc_ca".to_vec())],
        vec![
            Some(2i32.to_be_bytes().to_vec()),
            Some(b"loc_bad_zip".to_vec()),
        ],
    ]);
    let slice_v2_all = build_copy_stream(vec![
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(1), Some(2)])),
        ],
        vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[])),
        ],
    ]);

    let mut single = NetworkStatsAggregator::new_inner(&[art_id.to_owned()]).unwrap();
    for chunk in tax_full.chunks(3) {
        single.feed_tax_full_inner(chunk).unwrap();
    }
    for chunk in office_raw.chunks(7) {
        single.feed_office_raw_inner(chunk).unwrap();
    }
    for chunk in dict_stream.chunks(3) {
        single.feed_office_dict_inner(chunk).unwrap();
    }
    assert_eq!(single.offices.lookup(b"loc_ca"), None);
    for chunk in po_text.chunks(2) {
        single.feed_po_text_inner(chunk).unwrap();
    }
    let po_counts = single.finalize_po_inner().unwrap();
    assert_eq!(po_counts, vec![(10, 2), (30, 1)]);
    // Candidate has only NPIs 1001 and 1002; non-candidate 888888 must not grow NpiDict.
    assert_eq!(single.distinct_npi_count_inner(), 2);
    for chunk in npi_entity.chunks(5) {
        single.feed_npi_entity_inner(chunk).unwrap();
    }
    for chunk in npi_tax.chunks(4) {
        single.feed_npi_tax_inner(chunk).unwrap();
    }
    assert_eq!(single.distinct_npi_count_inner(), 2);
    single.finalize_npi_refs_inner().unwrap();
    single.load_po_batch_inner(1, i32::MAX).unwrap();
    assert_eq!(single.remaining_po_entries_inner(), 0);
    single.feed_slice_v2_inner(&slice_v2_all).unwrap();
    let expected = single.finish_inner().unwrap();

    let summaries = parse_copy_tuples(&expected.summary_copy);
    assert_eq!(summaries.len(), 3);
    assert_eq!(read_be_i32(&summaries[0][0], 0), 10);
    assert_eq!(read_be_i32(&summaries[1][0], 0), 20);
    assert_eq!(read_be_i32(&summaries[2][0], 0), 30);
    assert_eq!(read_be_i32(&summaries[2][3], 0), 1);

    // Multi-batch with three disjoint ranges (10, 20, 30) must match single-pass byte-for-byte.
    let mut batched = NetworkStatsAggregator::new_inner(&[art_id.to_owned()]).unwrap();
    batched.feed_tax_full_inner(&tax_full).unwrap();
    batched.feed_office_raw_inner(&office_raw).unwrap();
    batched.feed_office_dict_inner(&dict_stream).unwrap();
    batched.feed_po_text_inner(&po_text).unwrap();
    assert_eq!(batched.finalize_po_inner().unwrap(), vec![(10, 2), (30, 1)]);
    batched.feed_npi_entity_inner(&npi_entity).unwrap();
    batched.feed_npi_tax_inner(&npi_tax).unwrap();
    batched.finalize_npi_refs_inner().unwrap();

    let batch_slices = [
        (
            10i32,
            build_copy_stream(vec![vec![
                Some(10i32.to_be_bytes().to_vec()),
                Some(encode_int4_array(&[Some(1), Some(2)])),
            ]]),
        ),
        (
            20i32,
            build_copy_stream(vec![vec![
                Some(20i32.to_be_bytes().to_vec()),
                Some(encode_int4_array(&[])),
            ]]),
        ),
        (30i32, build_copy_stream(vec![])),
    ];
    let mut batched_summaries = Vec::new();
    let mut batched_specs = Vec::new();
    for (net_id, slice_stream) in batch_slices {
        batched.load_po_batch_inner(net_id, net_id).unwrap();
        batched.feed_slice_v2_inner(&slice_stream).unwrap();
        let out = batched.finish_batch_inner().unwrap();
        batched_summaries.extend(parse_copy_tuples(&out.summary_copy));
        batched_specs.extend(parse_copy_tuples(&out.specialty_copy));
    }
    assert_eq!(batched.remaining_po_entries_inner(), 0);
    assert_eq!(batched_summaries, summaries);
    assert_eq!(batched_specs, parse_copy_tuples(&expected.specialty_copy));
}

#[test]
fn direct_mode_enforces_idempotency_atomicity_and_ordering_guards() {
    let mut agg = NetworkStatsAggregator::new_inner(&[]).unwrap();
    let empty_stream = build_copy_stream(vec![]);
    assert!(agg.feed_office_raw_inner(&empty_stream).is_err());
    assert!(agg.feed_npi_entity_inner(&empty_stream).is_err());
    assert!(agg.feed_npi_tax_inner(&empty_stream).is_err());
    agg.feed_tax_full_inner(&empty_stream).unwrap();
    agg.feed_office_raw_inner(&empty_stream).unwrap();
    agg.feed_office_dict_inner(&empty_stream).unwrap();
    // Second dict feed after key index drop must fail explicitly.
    assert!(agg.feed_office_dict_inner(&empty_stream).is_err());

    let po_stream = build_copy_stream(vec![
        vec![Some(10i32.to_be_bytes().to_vec()), Some(b"1001".to_vec())],
        vec![Some(20i32.to_be_bytes().to_vec()), Some(b"1002".to_vec())],
    ]);
    agg.feed_po_text_inner(&po_stream).unwrap();
    assert_eq!(agg.finalize_po_inner().unwrap(), vec![(10, 1), (20, 1)]);
    // Repeated finalize_po must fail instead of wiping po_nets_sorted.
    assert!(agg.finalize_po_inner().is_err());
    agg.finalize_npi_refs_inner().unwrap();
    // Repeated finalize_npi_refs and late entity/tax feeds must fail.
    assert!(agg.finalize_npi_refs_inner().is_err());
    assert!(agg.feed_npi_entity_inner(&empty_stream).is_err());
    assert!(agg.feed_npi_tax_inner(&empty_stream).is_err());

    // Consume network 20, then reject overlapping range 10..=20 atomically without consuming 10.
    agg.load_po_batch_inner(20, 20).unwrap();
    assert!(agg.load_po_batch_inner(10, 20).is_err());
    assert_eq!(agg.remaining_po_entries_inner(), 1);
    // finish() must reject while network 10 remains unconsumed.
    agg.feed_slice_v2_inner(&empty_stream).unwrap();
    assert!(agg.finish_inner().is_err());
    // Consuming network 10 now succeeds cleanly.
    agg.load_po_batch_inner(10, 10).unwrap();
    assert_eq!(agg.remaining_po_entries_inner(), 0);
}

#[test]
fn direct_v2_single_pass_collects_fallbacks_and_matches_v1_byte_for_byte() {
    let art_id = "11111111-1111-4111-8111-111111111111";
    let addr_a = [0xAAu8; 16];
    let addr_b = [0xBBu8; 16];
    let tax_known_only = build_copy_stream(vec![vec![
        Some(100i32.to_be_bytes().to_vec()),
        Some(b"207Q00000X".to_vec()),
        Some(encode_int4_array(&[Some(1), Some(20001)])),
    ]]);
    let tax_with_fallbacks = build_copy_stream(vec![
        vec![
            Some(100i32.to_be_bytes().to_vec()),
            Some(b"207Q00000X".to_vec()),
            Some(encode_int4_array(&[Some(1), Some(20001)])),
        ],
        vec![
            Some(777i32.to_be_bytes().to_vec()),
            Some(b"777".to_vec()),
            Some(encode_int4_array(&[Some(2)])),
        ],
        vec![
            Some(888i32.to_be_bytes().to_vec()),
            Some(b"888".to_vec()),
            Some(encode_int4_array(&[Some(3)])),
        ],
    ]);
    let office_v1 = build_copy_stream(vec![
        vec![
            Some(b"loc_ca".to_vec()),
            Some(1001i64.to_be_bytes().to_vec()),
            Some(addr_a.to_vec()),
            Some(b"CA".to_vec()),
            Some(b" 90001 ".to_vec()),
            None,
            Some(b"06037".to_vec()),
            Some(encode_int4_array(&[
                Some(100),
                Some(777),
                Some(777),
                Some(0),
            ])),
        ],
        vec![
            Some(b"loc_vi".to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
            Some(addr_b.to_vec()),
            Some(b"VI".to_vec()),
            None,
            Some(b"00802-1234".to_vec()),
            None,
            Some(encode_int4_array(&[Some(888)])),
        ],
    ]);
    let office_v2 = build_copy_stream(vec![
        vec![
            Some(vec![1u8]),
            Some(b"loc_ca".to_vec()),
            Some(1001i64.to_be_bytes().to_vec()),
            Some(addr_a.to_vec()),
            Some(b"  california ".to_vec()),
            Some(b" 90001 ".to_vec()),
            None,
            Some(b"06037".to_vec()),
            Some(encode_int4_array(&[
                Some(100),
                Some(777),
                Some(777),
                Some(0),
            ])),
        ],
        vec![
            Some(vec![0u8]),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(encode_int4_array(&[Some(888), Some(999)])),
        ],
        vec![
            Some(vec![1u8]),
            Some(b"loc_vi".to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
            Some(addr_b.to_vec()),
            Some(b"U.S. Virgin Islands".to_vec()),
            None,
            Some(b"00802-1234".to_vec()),
            None,
            Some(encode_int4_array(&[Some(888)])),
        ],
    ]);
    let dict_stream = build_copy_stream(vec![
        vec![Some(1i32.to_be_bytes().to_vec()), Some(b"loc_ca".to_vec())],
        vec![Some(2i32.to_be_bytes().to_vec()), Some(b"loc_vi".to_vec())],
    ]);
    let npi_entity = build_copy_stream(vec![
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(1i16.to_be_bytes().to_vec()),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(2i16.to_be_bytes().to_vec()),
        ],
    ]);
    let npi_tax_bool = build_copy_stream(vec![
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(b"207Q00000X".to_vec()),
            Some(vec![1u8]),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(b"888".to_vec()),
            Some(vec![1u8]),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(b"777".to_vec()),
            Some(vec![0u8]),
        ],
    ]);
    let npi_tax_raw = build_copy_stream(vec![
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(b"207Q00000X".to_vec()),
            Some(b" y ".to_vec()),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(b"888".to_vec()),
            Some(b"Y".to_vec()),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(b"777".to_vec()),
            Some(b"N".to_vec()),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(b"999".to_vec()),
            None,
        ],
    ]);
    let slice_v2 = build_copy_stream(vec![vec![
        Some(10i32.to_be_bytes().to_vec()),
        Some(encode_int4_array(&[Some(1), Some(2)])),
    ]]);

    let mut v1 = NetworkStatsAggregator::new_inner(&[art_id.to_owned()]).unwrap();
    v1.feed_tax_full_inner(&tax_with_fallbacks).unwrap();
    v1.feed_office_raw_inner(&office_v1).unwrap();
    v1.feed_office_dict_inner(&dict_stream).unwrap();
    v1.feed_npi_entity_inner(&npi_entity).unwrap();
    v1.feed_npi_tax_inner(&npi_tax_bool).unwrap();
    v1.finalize_npi_refs_inner().unwrap();
    v1.feed_slice_v2_inner(&slice_v2).unwrap();
    let expected = v1.finish_inner().unwrap();

    let mut v2 = NetworkStatsAggregator::new_inner(&[art_id.to_owned()]).unwrap();
    v2.feed_tax_full_inner(&tax_known_only).unwrap();
    for chunk in office_v2.chunks(5) {
        v2.feed_office_raw_v2_inner(chunk).unwrap();
    }
    assert_eq!(
        v2.missing_geo_tax_codes_inner().unwrap(),
        vec![777, 888, 999]
    );
    // Must reject npi_tax / finalize before missing fallbacks are applied.
    assert!(v2.feed_npi_tax_raw_inner(&npi_tax_raw).is_err());
    assert!(v2.finalize_npi_refs_inner().is_err());
    // Incomplete fallback list must fail atomically without mutating state.
    assert!(v2.apply_fallback_tax_specs_inner(&[(777, 2)]).is_err());
    v2.apply_fallback_tax_specs_inner(&[(777, 2), (888, 3), (999, 4)])
        .unwrap();
    assert!(v2.missing_geo_tax_codes_inner().is_err());
    assert!(v2.apply_fallback_tax_specs_inner(&[]).is_err());
    v2.feed_office_dict_inner(&dict_stream).unwrap();
    v2.feed_npi_entity_inner(&npi_entity).unwrap();
    for chunk in npi_tax_raw.chunks(4) {
        v2.feed_npi_tax_raw_inner(chunk).unwrap();
    }
    v2.finalize_npi_refs_inner().unwrap();
    v2.feed_slice_v2_inner(&slice_v2).unwrap();
    let actual = v2.finish_inner().unwrap();

    assert_eq!(actual.summary_copy, expected.summary_copy);
    assert_eq!(actual.state_copy, expected.state_copy);
    assert_eq!(actual.specialty_copy, expected.specialty_copy);
    assert_eq!(actual.state_specialty_copy, expected.state_specialty_copy);
}
