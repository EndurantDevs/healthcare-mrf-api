// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Unit tests for single-pass indexed office v2 streaming and split primary/PO NPI taxonomy streams.

use super::NetworkStatsAggregator;
use crate::fhir_typed_mapping::factored_mapper::encode_pg_i32_array;
use crate::network_slice_hasher::{push_copy_header, push_copy_trailer};

fn push_opt_bytes(out: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(bytes) => {
            out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
            out.extend_from_slice(bytes);
        }
    }
}

fn push_opt_i32(out: &mut Vec<u8>, value: Option<i32>) {
    match value {
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(val) => {
            out.extend_from_slice(&4i32.to_be_bytes());
            out.extend_from_slice(&val.to_be_bytes());
        }
    }
}

fn push_opt_i64(out: &mut Vec<u8>, value: Option<i64>) {
    match value {
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(val) => {
            out.extend_from_slice(&8i32.to_be_bytes());
            out.extend_from_slice(&val.to_be_bytes());
        }
    }
}

fn encode_tax_full(rows: &[(Option<i32>, &str, &[i32])]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(int_code, code_key, specs) in rows {
        out.extend_from_slice(&3i16.to_be_bytes());
        push_opt_i32(&mut out, int_code);
        push_opt_bytes(&mut out, Some(code_key.as_bytes()));
        encode_pg_i32_array(&mut out, specs);
    }
    push_copy_trailer(&mut out);
    out
}

type RawV2OfficeRow<'a> = (
    bool,
    Option<&'a str>,
    Option<i64>,
    Option<[u8; 16]>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a [i32]>,
);

type IndexedV2OfficeRow<'a> = (
    bool,
    Option<i32>,
    Option<i64>,
    Option<[u8; 16]>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a [i32]>,
);

fn encode_office_raw_v2(rows: &[RawV2OfficeRow<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for row in rows {
        out.extend_from_slice(&9i16.to_be_bytes());
        push_opt_bytes(&mut out, Some(&[u8::from(row.0)]));
        push_opt_bytes(&mut out, row.1.map(str::as_bytes));
        push_opt_i64(&mut out, row.2);
        push_opt_bytes(&mut out, row.3.as_ref().map(|u| u.as_slice()));
        push_opt_bytes(&mut out, row.4.map(str::as_bytes));
        push_opt_bytes(&mut out, row.5.map(str::as_bytes));
        push_opt_bytes(&mut out, row.6.map(str::as_bytes));
        push_opt_bytes(&mut out, row.7.map(str::as_bytes));
        match row.8 {
            None => push_opt_bytes(&mut out, None),
            Some(arr) => encode_pg_i32_array(&mut out, arr),
        }
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_office_indexed_v2(rows: &[IndexedV2OfficeRow<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for row in rows {
        out.extend_from_slice(&9i16.to_be_bytes());
        push_opt_bytes(&mut out, Some(&[u8::from(row.0)]));
        push_opt_i32(&mut out, row.1);
        push_opt_i64(&mut out, row.2);
        push_opt_bytes(&mut out, row.3.as_ref().map(|u| u.as_slice()));
        push_opt_bytes(&mut out, row.4.map(str::as_bytes));
        push_opt_bytes(&mut out, row.5.map(str::as_bytes));
        push_opt_bytes(&mut out, row.6.map(str::as_bytes));
        push_opt_bytes(&mut out, row.7.map(str::as_bytes));
        match row.8 {
            None => push_opt_bytes(&mut out, None),
            Some(arr) => encode_pg_i32_array(&mut out, arr),
        }
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_office_dict(rows: &[(i32, &str)]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(oid, lk) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        push_opt_i32(&mut out, Some(oid));
        push_opt_bytes(&mut out, Some(lk.as_bytes()));
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_po_text(rows: &[(i32, &str)]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(net_id, pid) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        push_opt_i32(&mut out, Some(net_id));
        push_opt_bytes(&mut out, Some(pid.as_bytes()));
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_npi_entity(rows: &[(i64, i16)]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(npi, et) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        push_opt_i64(&mut out, Some(npi));
        out.extend_from_slice(&2i32.to_be_bytes());
        out.extend_from_slice(&et.to_be_bytes());
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_npi_tax_raw(rows: &[(i64, Option<&str>, Option<&str>)]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(npi, code, sw) in rows {
        out.extend_from_slice(&3i16.to_be_bytes());
        push_opt_i64(&mut out, Some(npi));
        push_opt_bytes(&mut out, code.map(str::as_bytes));
        push_opt_bytes(&mut out, sw.map(str::as_bytes));
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_npi_tax_2col(rows: &[(i64, Option<&str>)]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(npi, code) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        push_opt_i64(&mut out, Some(npi));
        push_opt_bytes(&mut out, code.map(str::as_bytes));
    }
    push_copy_trailer(&mut out);
    out
}

fn encode_slice_v2(rows: &[(i32, &[i32])]) -> Vec<u8> {
    let mut out = Vec::new();
    push_copy_header(&mut out);
    for &(net_id, oids) in rows {
        out.extend_from_slice(&2i16.to_be_bytes());
        push_opt_i32(&mut out, Some(net_id));
        encode_pg_i32_array(&mut out, oids);
    }
    push_copy_trailer(&mut out);
    out
}

#[test]
fn indexed_office_v2_and_split_npi_tax_match_raw_v2_bit_for_bit() {
    let art = vec!["00000000-0000-4000-8000-000000000001".to_string()];
    let tax_bytes = encode_tax_full(&[
        (Some(101), "207Q00000X", &[1, 10001, 20001]),
        (Some(102), "207R00000X", &[2, 10001]),
        (None, "NULLINT00X", &[3, 20003]),
    ]);
    let u1 = [1u8; 16];
    let u2 = [2u8; 16];
    let u3 = [3u8; 16];

    // Baseline raw_v2 + dict + full npi_tax_raw
    let mut baseline = NetworkStatsAggregator::new_inner(&art).unwrap();
    baseline.feed_tax_full_inner(&tax_bytes).unwrap();
    let raw_offices = encode_office_raw_v2(&[
        (
            true,
            Some("lk1"),
            Some(1001),
            Some(u1),
            Some("CA"),
            Some("90001"),
            None,
            Some("06037"),
            Some(&[101, 888]),
        ),
        (
            true,
            Some("lk2"),
            Some(1002),
            Some(u2),
            Some("NY"),
            None,
            Some("10001-1234"),
            Some("36061"),
            Some(&[102]),
        ),
        (
            false,
            Some("lk_bill"),
            Some(1001),
            Some(u3),
            Some("CA"),
            Some("90002"),
            None,
            None,
            Some(&[999]),
        ),
        (
            true,
            Some("lk_orphan"),
            Some(9999),
            Some(u3),
            Some("TX"),
            Some("75001"),
            None,
            None,
            Some(&[777]),
        ),
    ]);
    baseline.feed_office_raw_v2_inner(&raw_offices).unwrap();
    assert_eq!(
        baseline.missing_geo_tax_codes_inner().unwrap(),
        vec![777, 888, 999]
    );
    baseline
        .apply_fallback_tax_specs_inner(&[(777, 50), (888, 51), (999, 52)])
        .unwrap();
    baseline
        .feed_office_dict_inner(&encode_office_dict(&[
            (1, "lk1"),
            (2, "lk2"),
            (3, "lk_bill"),
        ]))
        .unwrap();
    baseline
        .feed_po_text_inner(&encode_po_text(&[
            (10, "1002"),
            (10, "2001"),
            (20, "00002002"),
        ]))
        .unwrap();
    let base_po_pairs = baseline.finalize_po_inner().unwrap();
    let npi_ent = encode_npi_entity(&[(1001, 1), (1002, 2), (2001, 1), (2002, 2)]);
    baseline.feed_npi_entity_inner(&npi_ent).unwrap();
    // Office-only NPI 1001 has primary 207Q + non-primary 207R.
    // Dual office+PO NPI 1002 has primary 207R + non-primary NULLINT00X.
    // PO-only NPI 2001 has non-primary 207Q + primary NULLINT00X.
    // PO-only NPI 2002 has only non-primary 888 (fallback code!).
    baseline
        .feed_npi_tax_raw_inner(&encode_npi_tax_raw(&[
            (1001, Some(" 207Q00000X "), Some(" y ")),
            (1001, Some("207R00000X"), Some("N")),
            (1002, Some("207R00000X"), Some("Y")),
            (1002, Some("NULLINT00X"), Some("N")),
            (2001, Some("207Q00000X"), None),
            (2001, Some("NULLINT00X"), Some("Y")),
            (2002, Some("888"), Some("N")),
        ]))
        .unwrap();
    baseline.finalize_npi_refs_inner().unwrap();
    baseline.load_po_batch_inner(1, i32::MAX).unwrap();
    let slices = encode_slice_v2(&[(10, &[1, 2, 3]), (20, &[2]), (30, &[3])]);
    baseline.feed_slice_v2_inner(&slices).unwrap();
    let expected = baseline.finish_inner().unwrap();

    // New v3 path: reserve_capacities + feed_office_indexed_v2 + split primary/PO npi_tax + reserve_network_edges
    let mut fast = NetworkStatsAggregator::new_inner(&art).unwrap();
    fast.reserve_capacities_inner(16, 16, false).unwrap();
    fast.feed_tax_full_inner(&tax_bytes).unwrap();
    let indexed_offices = encode_office_indexed_v2(&[
        (
            true,
            Some(1),
            Some(1001),
            Some(u1),
            Some("CA"),
            Some("90001"),
            None,
            Some("06037"),
            Some(&[101, 888]),
        ),
        (
            true,
            Some(2),
            Some(1002),
            Some(u2),
            Some("NY"),
            None,
            Some("10001-1234"),
            Some("36061"),
            Some(&[102]),
        ),
        (
            false,
            Some(3),
            Some(1001),
            Some(u3),
            Some("CA"),
            Some("90002"),
            None,
            None,
            Some(&[999]),
        ),
        (
            true,
            None,
            Some(9999),
            Some(u3),
            Some("TX"),
            Some("75001"),
            None,
            None,
            Some(&[777]),
        ),
    ]);
    fast.feed_office_indexed_v2_inner(&indexed_offices).unwrap();
    assert_eq!(
        fast.missing_geo_tax_codes_inner().unwrap(),
        vec![777, 888, 999]
    );
    fast.apply_fallback_tax_specs_inner(&[(777, 50), (888, 51), (999, 52)])
        .unwrap();
    fast.feed_po_text_inner(&encode_po_text(&[
        (10, "1002"),
        (10, "2001"),
        (20, "00002002"),
    ]))
    .unwrap();
    assert_eq!(fast.finalize_po_inner().unwrap(), base_po_pairs);
    // Orphan office NPI 9999 was not interned because office_id was None.
    assert_eq!(
        fast.distinct_npis_sorted_inner().unwrap(),
        vec![1001, 1002, 2001, 2002]
    );
    assert_eq!(
        fast.distinct_po_npis_sorted_inner().unwrap(),
        vec![1002, 2001, 2002]
    );
    fast.feed_npi_entity_inner(&npi_ent).unwrap();
    // Primary-only stream (includes 1001, 1002, 2001; intentionally omits 1001's non-primary 207R!)
    fast.feed_npi_tax_primary_inner(&encode_npi_tax_2col(&[
        (1001, Some(" 207Q00000X ")),
        (1002, Some("207R00000X")),
        (2001, Some("NULLINT00X")),
    ]))
    .unwrap();
    // Non-primary PO-only stream (ONLY for PO NPIs 1002, 2001, 2002!)
    fast.feed_npi_tax_nonprimary_po_inner(&encode_npi_tax_2col(&[
        (1002, Some("NULLINT00X")),
        (2001, Some("207Q00000X")),
        (2002, Some("888")),
    ]))
    .unwrap();
    fast.finalize_npi_refs_inner().unwrap();
    fast.load_po_batch_inner(1, i32::MAX).unwrap();
    fast.reserve_network_edges_inner(&[(10, 3), (20, 1), (30, 1)])
        .unwrap();
    fast.feed_slice_v2_inner(&slices).unwrap();
    let actual = fast.finish_inner().unwrap();

    assert_eq!(actual.summary_copy, expected.summary_copy);
    assert_eq!(actual.state_copy, expected.state_copy);
    assert_eq!(actual.specialty_copy, expected.specialty_copy);
    assert_eq!(actual.state_specialty_copy, expected.state_specialty_copy);
}

#[test]
fn indexed_office_v2_and_split_npi_tax_validation_guards() {
    let art = vec!["00000000-0000-4000-8000-000000000001".to_string()];
    let tax_bytes = encode_tax_full(&[(Some(101), "207Q00000X", &[1])]);

    // Duplicate office_id fails closed
    let mut dup_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    dup_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    let dup_bytes = encode_office_indexed_v2(&[
        (
            true,
            Some(5),
            Some(1001),
            None,
            Some("CA"),
            None,
            None,
            None,
            None,
        ),
        (
            true,
            Some(5),
            Some(1002),
            None,
            Some("CA"),
            None,
            None,
            None,
            None,
        ),
    ]);
    assert!(dup_agg.feed_office_indexed_v2_inner(&dup_bytes).is_err());

    // Mixing office_indexed_v2 with office_dict fails closed
    let mut mix_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    mix_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    let one_office = encode_office_indexed_v2(&[(
        true,
        Some(1),
        Some(1001),
        None,
        Some("CA"),
        None,
        None,
        None,
        None,
    )]);
    mix_agg.feed_office_indexed_v2_inner(&one_office).unwrap();
    assert!(mix_agg
        .feed_office_dict_inner(&encode_office_dict(&[(1, "lk1")]))
        .is_err());

    // Missing nonprimary_po stream when PO NPIs exist fails closed in finalize_npi_refs
    let mut split_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    split_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    split_agg.feed_office_indexed_v2_inner(&one_office).unwrap();
    split_agg
        .feed_po_text_inner(&encode_po_text(&[(10, "2001")]))
        .unwrap();
    split_agg.finalize_po_inner().unwrap();
    split_agg
        .feed_npi_tax_primary_inner(&encode_npi_tax_2col(&[(1001, Some("207Q00000X"))]))
        .unwrap();
    assert!(split_agg.finalize_npi_refs_inner().is_err());

    // Distinct NPIs rejected after finalize_npi_refs drops lookup index
    let mut fin_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    fin_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    fin_agg.feed_office_indexed_v2_inner(&one_office).unwrap();
    assert_eq!(
        fin_agg.distinct_po_npis_sorted_inner().unwrap(),
        Vec::<i64>::new()
    );
    fin_agg
        .feed_npi_tax_primary_inner(&encode_npi_tax_2col(&[(1001, Some("207Q00000X"))]))
        .unwrap();
    fin_agg.finalize_npi_refs_inner().unwrap();
    assert!(fin_agg.distinct_npis_sorted_inner().is_err());
    assert!(fin_agg.distinct_po_npis_sorted_inner().is_err());

    // Huge office_id above MAX_INDEXED_OFFICE_ID fails closed without multi-GB allocation.
    let mut huge_oid_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    huge_oid_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    let huge_oid_bytes = encode_office_indexed_v2(&[(
        true,
        Some(200_000_000),
        Some(1001),
        None,
        Some("CA"),
        None,
        None,
        None,
        None,
    )]);
    assert!(huge_oid_agg
        .feed_office_indexed_v2_inner(&huge_oid_bytes)
        .is_err());

    // load_po_batch before finalize_npi_refs fails closed in direct mode.
    let mut early_po_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    early_po_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    early_po_agg
        .feed_office_indexed_v2_inner(&one_office)
        .unwrap();
    early_po_agg
        .feed_po_text_inner(&encode_po_text(&[(10, "2001")]))
        .unwrap();
    early_po_agg.finalize_po_inner().unwrap();
    assert!(early_po_agg.load_po_batch_inner(1, 100).is_err());
}

#[test]
fn reserve_network_edges_is_lazy_atomic_and_never_emits_phantom_networks() {
    let art = vec!["00000000-0000-4000-8000-000000000001".to_string()];
    let tax_bytes = encode_tax_full(&[(Some(101), "207Q00000X", &[1])]);
    let offices = encode_office_indexed_v2(&[(
        true,
        Some(1),
        Some(1001),
        None,
        Some("CA"),
        Some("90001"),
        None,
        Some("06037"),
        Some(&[101]),
    )]);
    let mut agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    agg.feed_tax_full_inner(&tax_bytes).unwrap();
    agg.feed_office_indexed_v2_inner(&offices).unwrap();
    agg.finalize_npi_refs_inner().unwrap();

    // Non-positive network_id is rejected atomically without mutating hints.
    assert!(agg.reserve_network_edges_inner(&[(10, 5), (0, 5)]).is_err());
    assert!(agg.edge_reserve_hints.is_empty());

    // Reserving for networks 10 and 20 up-front while feeding only network 10 in batch 1
    // must match an unreserved single-network batch byte-for-byte (no phantom row for 20).
    agg.reserve_network_edges_inner(&[(10, 100), (20, 100)])
        .unwrap();
    agg.feed_slice_v2_inner(&encode_slice_v2(&[(10, &[1])]))
        .unwrap();
    let batch1 = agg.finish_batch_inner().unwrap();

    let mut ref_agg = NetworkStatsAggregator::new_inner(&art).unwrap();
    ref_agg.feed_tax_full_inner(&tax_bytes).unwrap();
    ref_agg.feed_office_indexed_v2_inner(&offices).unwrap();
    ref_agg.finalize_npi_refs_inner().unwrap();
    ref_agg
        .feed_slice_v2_inner(&encode_slice_v2(&[(10, &[1])]))
        .unwrap();
    let expected1 = ref_agg.finish_inner().unwrap();
    assert_eq!(batch1.summary_copy, expected1.summary_copy);
    assert_eq!(batch1.state_copy, expected1.state_copy);
    assert_eq!(batch1.specialty_copy, expected1.specialty_copy);
    assert_eq!(batch1.state_specialty_copy, expected1.state_specialty_copy);

    // Batch 2 can subsequently emit network 20 cleanly with zero PK collision.
    agg.reserve_network_edges_inner(&[(20, 50)]).unwrap();
    agg.feed_slice_v2_inner(&encode_slice_v2(&[(20, &[1])]))
        .unwrap();
    let batch2 = agg.finish_inner().unwrap();
    assert!(!batch2.summary_copy.is_empty());
}
