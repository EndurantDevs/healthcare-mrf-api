// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::office_copy_stream::{OfficeKeyCopyPlannerCore, PlannerBackendMode};
use crate::fhir_typed_mapping::{consume_copy_header, next_field_slice, read_be_i16, read_be_i64};
use crate::network_membership_codec::COPY_HEADER;

fn encode_text_array(items: &[Option<&str>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&25i32.to_be_bytes());
    out.extend_from_slice(&(items.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for item in items {
        match item {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(text) => {
                out.extend_from_slice(&(text.len() as i32).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
    out
}

fn push_opt_field(out: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(slice) => {
            out.extend_from_slice(&(slice.len() as i32).to_be_bytes());
            out.extend_from_slice(slice);
        }
    }
}

struct RowSpec<'a> {
    npi: i64,
    pk: [u8; 16],
    ak: [u8; 16],
    lk: &'a str,
    entity_type: Option<&'a str>,
    row_type: &'a str,
    precision: Option<&'a str>,
    l1: &'a str,
    l2: &'a str,
    fmt_len: i32,
    conf_score: Option<i16>,
    eff_score: Option<i16>,
    src_cnt: i32,
    payer_cnt: i32,
    fhir_cnt: i32,
    srid_cnt: i32,
    srids: Option<Vec<Option<&'a str>>>,
    is_pmb: bool,
    is_inferred: bool,
    conflict: bool,
    vis_elig: bool,
}

fn build_candidate_stream(rows: &[RowSpec<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(COPY_HEADER);
    for row in rows {
        out.extend_from_slice(&21i16.to_be_bytes());
        push_opt_field(&mut out, Some(&row.npi.to_be_bytes()));
        push_opt_field(&mut out, Some(&row.pk));
        push_opt_field(&mut out, Some(&row.ak));
        push_opt_field(&mut out, Some(row.lk.as_bytes()));
        push_opt_field(&mut out, row.entity_type.map(str::as_bytes));
        push_opt_field(&mut out, Some(row.row_type.as_bytes()));
        push_opt_field(&mut out, row.precision.map(str::as_bytes));
        push_opt_field(&mut out, Some(row.l1.as_bytes()));
        push_opt_field(&mut out, Some(row.l2.as_bytes()));
        push_opt_field(&mut out, Some(&row.fmt_len.to_be_bytes()));
        let conf_bytes = row.conf_score.map(i16::to_be_bytes);
        push_opt_field(&mut out, conf_bytes.as_ref().map(|b| &b[..]));
        let eff_bytes = row.eff_score.map(i16::to_be_bytes);
        push_opt_field(&mut out, eff_bytes.as_ref().map(|b| &b[..]));
        push_opt_field(&mut out, Some(&row.src_cnt.to_be_bytes()));
        push_opt_field(&mut out, Some(&row.payer_cnt.to_be_bytes()));
        push_opt_field(&mut out, Some(&row.fhir_cnt.to_be_bytes()));
        push_opt_field(&mut out, Some(&row.srid_cnt.to_be_bytes()));
        let srid_buf = row.srids.as_ref().map(|items| encode_text_array(items));
        push_opt_field(&mut out, srid_buf.as_deref());
        push_opt_field(&mut out, Some(&[u8::from(row.is_pmb)]));
        push_opt_field(&mut out, Some(&[u8::from(row.is_inferred)]));
        push_opt_field(&mut out, Some(&[u8::from(row.conflict)]));
        push_opt_field(&mut out, Some(&[u8::from(row.vis_elig)]));
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn parse_output_rows(buf: &[u8]) -> Vec<(i64, [u8; 16], [u8; 16])> {
    let mut pos = consume_copy_header(buf).unwrap().unwrap();
    let mut rows = Vec::new();
    while pos < buf.len() {
        let ncols = read_be_i16(buf, pos);
        pos += 2;
        if ncols == -1 {
            break;
        }
        assert_eq!(ncols, 4);
        let npi_bytes = next_field_slice(buf, &mut pos).unwrap().unwrap().unwrap();
        let ak_bytes = next_field_slice(buf, &mut pos).unwrap().unwrap().unwrap();
        let ok_bytes = next_field_slice(buf, &mut pos).unwrap().unwrap().unwrap();
        let _lks = next_field_slice(buf, &mut pos).unwrap().unwrap().unwrap();
        let mut ak = [0u8; 16];
        ak.copy_from_slice(ak_bytes);
        let mut ok = [0u8; 16];
        ok.copy_from_slice(ok_bytes);
        rows.push((read_be_i64(npi_bytes, 0), ak, ok));
    }
    rows
}

fn uuid_seed(seed: u8) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[0] = 0x10;
    out[15] = seed;
    out
}

#[test]
fn streams_split_chunks_merges_bare_and_suite_and_routes_non_ascii_fallback() {
    let pk1 = uuid_seed(1);
    let ak_bare = pk1;
    let ak_ste = uuid_seed(3);
    let pk2 = uuid_seed(4);
    let ak_u1 = pk2;
    let ak_u2 = uuid_seed(6);

    let stream = build_candidate_stream(&[
        RowSpec {
            npi: 1001,
            pk: pk1,
            ak: ak_bare,
            lk: "lk-bare-92",
            entity_type: Some("npi"),
            row_type: "practice",
            precision: Some("street"),
            l1: "100 Main St",
            l2: "",
            fmt_len: 11,
            conf_score: Some(92),
            eff_score: Some(92),
            src_cnt: 3,
            payer_cnt: 2,
            fhir_cnt: 1,
            srid_cnt: 2,
            srids: Some(vec![Some("s1"), Some("s1")]),
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: true,
        },
        RowSpec {
            npi: 1001,
            pk: pk1,
            ak: ak_bare,
            lk: "lk-bare-34",
            entity_type: Some("npi"),
            row_type: "practice",
            precision: Some("street"),
            l1: "100 Main St",
            l2: "",
            fmt_len: 11,
            conf_score: Some(34),
            eff_score: Some(34),
            src_cnt: 1,
            payer_cnt: 1,
            fhir_cnt: 0,
            srid_cnt: 1,
            srids: None,
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: false,
        },
        RowSpec {
            npi: 1001,
            pk: pk1,
            ak: ak_ste,
            lk: "lk-ste-92",
            entity_type: Some("npi"),
            row_type: "practice",
            precision: Some("street"),
            l1: "100 Main St",
            l2: "Suite 100",
            fmt_len: 21,
            conf_score: Some(92),
            eff_score: Some(92),
            src_cnt: 4,
            payer_cnt: 2,
            fhir_cnt: 1,
            srid_cnt: 1,
            srids: None,
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: true,
        },
        RowSpec {
            npi: 1002,
            pk: pk2,
            ak: ak_u1,
            lk: "lk-u1",
            entity_type: Some("npi"),
            row_type: "primary",
            precision: Some("street"),
            l1: "100 Café Rd",
            l2: "",
            fmt_len: 12,
            conf_score: Some(85),
            eff_score: Some(85),
            src_cnt: 2,
            payer_cnt: 1,
            fhir_cnt: 1,
            srid_cnt: 1,
            srids: None,
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: true,
        },
        RowSpec {
            npi: 1002,
            pk: pk2,
            ak: ak_u2,
            lk: "lk-u2",
            entity_type: Some("npi"),
            row_type: "primary",
            precision: Some("street"),
            l1: "100 Café Rd",
            l2: "Ste 2",
            fmt_len: 18,
            conf_score: Some(85),
            eff_score: Some(85),
            src_cnt: 2,
            payer_cnt: 1,
            fhir_cnt: 1,
            srid_cnt: 1,
            srids: None,
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: true,
        },
    ]);

    let mut planner = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
    let mut streamed_bytes = Vec::new();
    for chunk in stream.chunks(11) {
        planner.feed_bytes(chunk).unwrap();
        streamed_bytes.extend_from_slice(&planner.take_output_bytes().unwrap());
    }
    let fallbacks = planner.finalize_native_phase().unwrap();
    assert_eq!(fallbacks.len(), 1);
    assert_eq!(fallbacks[0].meta.npi, 1002);

    let (tail_bytes, stats) = planner.complete_output().unwrap();
    streamed_bytes.extend_from_slice(&tail_bytes);
    assert_eq!(stats.input_rows, 5);
    assert_eq!(stats.candidate_site_count, 2);
    assert_eq!(stats.merged_cluster_count, 1);
    assert_eq!(stats.mapped_identity_count, 2);

    let out_rows = parse_output_rows(&streamed_bytes);
    assert_eq!(out_rows.len(), 2);
    assert_eq!(out_rows[0], (1001, ak_ste, ak_ste));
    assert_eq!(out_rows[1], (1001, ak_bare, ak_ste));
    assert!(planner.complete_output().is_err());
}

fn default_row<'a>(npi: i64, pk: [u8; 16], ak: [u8; 16], lk: &'a str, l2: &'a str) -> RowSpec<'a> {
    RowSpec {
        npi,
        pk,
        ak,
        lk,
        entity_type: Some("npi"),
        row_type: "primary",
        precision: Some("street"),
        l1: "1 Main St",
        l2,
        fmt_len: 10 + l2.len() as i32,
        conf_score: Some(80),
        eff_score: Some(80),
        src_cnt: 1,
        payer_cnt: 1,
        fhir_cnt: 0,
        srid_cnt: 1,
        srids: None,
        is_pmb: false,
        is_inferred: false,
        conflict: false,
        vis_elig: true,
    }
}

#[test]
fn preserves_nil_uuid_ambiguity_control_whitespace_and_negative_counters() {
    let pk = uuid_seed(20);
    let ak_ste1 = uuid_seed(21);
    let zero = [0u8; 16];

    // Nil-UUID hidden competing suite must veto bare+suite merge across all modes.
    let mut amb_row = default_row(3001, pk, zero, "lk-amb", "Suite 2");
    amb_row.conf_score = Some(30);
    amb_row.eff_score = Some(30);
    amb_row.vis_elig = false;
    let veto_stream = build_candidate_stream(&[
        default_row(3001, pk, pk, "lk-bare", ""),
        default_row(3001, pk, ak_ste1, "lk-ste1", "Suite 1"),
        amb_row,
    ]);
    for mode in [PlannerBackendMode::Auto, PlannerBackendMode::Rust] {
        let mut planner = OfficeKeyCopyPlannerCore::new(mode, 45);
        planner.feed_bytes(&veto_stream).unwrap();
        assert!(planner.finalize_native_phase().unwrap().is_empty());
        let (_out, stats) = planner.complete_output().unwrap();
        assert_eq!(stats.mapped_identity_count, 0);
    }

    // Control-char whitespace (U+001C..=U+001F) matches Python str.strip().
    let mut fac_row = default_row(3002, pk, ak_ste1, "lk-fac", "Suite 1");
    fac_row.entity_type = Some("facility_anchor\u{1c}");
    let mut city_zip_amb = default_row(3003, pk, uuid_seed(22), "lk-cz", "Suite 2");
    city_zip_amb.precision = Some("city_zip\u{1f}");
    city_zip_amb.conf_score = Some(30);
    city_zip_amb.eff_score = Some(30);
    city_zip_amb.vis_elig = false;
    let ws_stream = build_candidate_stream(&[
        default_row(3002, pk, pk, "lk-bare2", ""),
        fac_row,
        default_row(3003, pk, pk, "lk-bare3", ""),
        default_row(3003, pk, ak_ste1, "lk-ste3", "Suite 1"),
        city_zip_amb,
    ]);
    let mut ws_planner = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
    ws_planner.feed_bytes(&ws_stream).unwrap();
    assert!(ws_planner.finalize_native_phase().unwrap().is_empty());
    let (ws_out, ws_stats) = ws_planner.complete_output().unwrap();
    assert_eq!(ws_stats.mapped_identity_count, 2);
    assert!(parse_output_rows(&ws_out)
        .iter()
        .all(|(npi, _, _)| *npi == 3003));

    // Negative distinct_fhir_payer_count (-1 vs 0) breaks ties in favor of 0.
    let ak_neg = uuid_seed(23);
    let ak_zero = uuid_seed(24);
    let mut neg_row = default_row(3004, pk, ak_neg, "lk-a", "Suite 10");
    neg_row.fhir_cnt = -1;
    let mut zero_row = default_row(3004, pk, ak_zero, "lk-b", "Ste 10");
    zero_row.fhir_cnt = 0;
    let neg_stream = build_candidate_stream(&[neg_row, zero_row]);
    let mut neg_planner = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
    neg_planner.feed_bytes(&neg_stream).unwrap();
    assert!(neg_planner.finalize_native_phase().unwrap().is_empty());
    let (neg_out, _) = neg_planner.complete_output().unwrap();
    let neg_rows = parse_output_rows(&neg_out);
    assert_eq!(neg_rows.len(), 2);
    assert!(neg_rows.iter().all(|(_, _, ok)| *ok == ak_zero));
}

#[test]
fn rejects_invalid_array_headers_and_poisons_failed_planner() {
    let pk = uuid_seed(30);
    let ak1 = uuid_seed(31);
    let ak2 = uuid_seed(32);

    // Unsorted NPI poisons the planner so subsequent finish() cannot return partial results.
    let unsorted_stream = build_candidate_stream(&[
        default_row(4002, pk, pk, "lk-1", ""),
        default_row(4002, pk, ak1, "lk-2", "Ste 1"),
        default_row(4001, pk, ak2, "lk-3", "Ste 2"),
    ]);
    let mut failed_planner = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
    assert!(failed_planner.feed_bytes(&unsorted_stream).is_err());
    assert!(failed_planner.finalize_native_phase().is_err());
    assert!(failed_planner.complete_output().is_err());
    assert!(failed_planner.take_output_bytes().is_err());

    // Invalid PostgreSQL array flags (2) and dimensionality (7 > MAXDIM=6) are rejected.
    let mut bad_flags_arr = Vec::new();
    bad_flags_arr.extend_from_slice(&0i32.to_be_bytes());
    bad_flags_arr.extend_from_slice(&2i32.to_be_bytes());
    bad_flags_arr.extend_from_slice(&25i32.to_be_bytes());

    let mut bad_dim_arr = Vec::new();
    bad_dim_arr.extend_from_slice(&7i32.to_be_bytes());
    bad_dim_arr.extend_from_slice(&0i32.to_be_bytes());
    bad_dim_arr.extend_from_slice(&25i32.to_be_bytes());
    for _ in 0..7 {
        bad_dim_arr.extend_from_slice(&1i32.to_be_bytes());
        bad_dim_arr.extend_from_slice(&1i32.to_be_bytes());
    }
    bad_dim_arr.extend_from_slice(&1i32.to_be_bytes());
    bad_dim_arr.extend_from_slice(b"x");

    for bad_arr in [bad_flags_arr, bad_dim_arr] {
        let mut raw = Vec::new();
        raw.extend_from_slice(COPY_HEADER);
        raw.extend_from_slice(&21i16.to_be_bytes());
        push_opt_field(&mut raw, Some(&5001i64.to_be_bytes()));
        push_opt_field(&mut raw, Some(&pk));
        push_opt_field(&mut raw, Some(&ak1));
        push_opt_field(&mut raw, Some(b"lk-bad"));
        push_opt_field(&mut raw, Some(b"npi"));
        push_opt_field(&mut raw, Some(b"primary"));
        push_opt_field(&mut raw, Some(b"street"));
        push_opt_field(&mut raw, Some(b"1 Main St"));
        push_opt_field(&mut raw, Some(b""));
        push_opt_field(&mut raw, Some(&9i32.to_be_bytes()));
        push_opt_field(&mut raw, Some(&80i16.to_be_bytes()));
        push_opt_field(&mut raw, Some(&80i16.to_be_bytes()));
        push_opt_field(&mut raw, Some(&1i32.to_be_bytes()));
        push_opt_field(&mut raw, Some(&1i32.to_be_bytes()));
        push_opt_field(&mut raw, Some(&0i32.to_be_bytes()));
        push_opt_field(&mut raw, Some(&1i32.to_be_bytes()));
        push_opt_field(&mut raw, Some(&bad_arr));
        push_opt_field(&mut raw, Some(&[0u8]));
        push_opt_field(&mut raw, Some(&[0u8]));
        push_opt_field(&mut raw, Some(&[0u8]));
        push_opt_field(&mut raw, Some(&[1u8]));
        raw.extend_from_slice(&(-1i16).to_be_bytes());
        let mut p = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
        assert!(p.feed_bytes(&raw).is_err());
        assert!(p.finalize_native_phase().is_err());
    }
}

#[test]
fn rejects_truncated_stream_and_unsorted_npis() {
    let pk = uuid_seed(10);
    let ak1 = uuid_seed(11);
    let ak2 = uuid_seed(12);
    let full = build_candidate_stream(&[
        RowSpec {
            npi: 2002,
            pk,
            ak: ak1,
            lk: "lk-1",
            entity_type: None,
            row_type: "primary",
            precision: None,
            l1: "10 Oak St",
            l2: "",
            fmt_len: 9,
            conf_score: Some(80),
            eff_score: Some(80),
            src_cnt: 1,
            payer_cnt: 1,
            fhir_cnt: 0,
            srid_cnt: 0,
            srids: None,
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: true,
        },
        RowSpec {
            npi: 2001,
            pk,
            ak: ak2,
            lk: "lk-2",
            entity_type: None,
            row_type: "primary",
            precision: None,
            l1: "10 Oak St",
            l2: "Ste 1",
            fmt_len: 15,
            conf_score: Some(80),
            eff_score: Some(80),
            src_cnt: 1,
            payer_cnt: 1,
            fhir_cnt: 0,
            srid_cnt: 0,
            srids: None,
            is_pmb: false,
            is_inferred: false,
            conflict: false,
            vis_elig: true,
        },
    ]);
    let mut unsorted = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
    assert!(unsorted.feed_bytes(&full).is_err());

    let mut trunc = OfficeKeyCopyPlannerCore::new(PlannerBackendMode::Auto, 45);
    trunc.feed_bytes(&full[..25]).unwrap();
    assert!(trunc.finalize_native_phase().is_err());
}
