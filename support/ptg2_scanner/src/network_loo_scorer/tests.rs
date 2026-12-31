// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Unit tests for `network_loo_scorer`.

use super::codec::{PG_INT2_OID, PG_INT4_OID};
use super::*;
use crate::fhir_typed_mapping::{read_be_i16, read_be_i32};
use crate::network_slice_hasher::{push_copy_header, push_copy_trailer};

struct TestStagedRow<'a> {
    location_key: Option<&'a str>,
    networks: Option<&'a [Option<i32>]>,
    confidence_score: Option<i32>,
    precision_code: i16,
    row_anchor_fallback: bool,
    low_payer_count: bool,
    global_logit: Option<f32>,
    has_building_key: bool,
    logits_json: Option<&'a str>,
}

fn encode_int4_array(elems: &[Option<i32>]) -> Vec<u8> {
    let mut out = Vec::new();
    if elems.is_empty() {
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&PG_INT4_OID.to_be_bytes());
        return out;
    }
    let has_null = if elems.iter().any(Option::is_none) {
        1i32
    } else {
        0i32
    };
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&has_null.to_be_bytes());
    out.extend_from_slice(&PG_INT4_OID.to_be_bytes());
    out.extend_from_slice(&(elems.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for elem in elems {
        match elem {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(val) => {
                out.extend_from_slice(&4i32.to_be_bytes());
                out.extend_from_slice(&val.to_be_bytes());
            }
        }
    }
    out
}

fn append_staged_row(buf: &mut Vec<u8>, row: &TestStagedRow<'_>) {
    buf.extend_from_slice(&9i16.to_be_bytes());
    match row.location_key {
        None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(key) => {
            buf.extend_from_slice(&(key.len() as i32).to_be_bytes());
            buf.extend_from_slice(key.as_bytes());
        }
    }
    match row.networks {
        None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(elems) => {
            let encoded = encode_int4_array(elems);
            buf.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
            buf.extend_from_slice(&encoded);
        }
    }
    match row.confidence_score {
        None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(conf) => {
            buf.extend_from_slice(&4i32.to_be_bytes());
            buf.extend_from_slice(&conf.to_be_bytes());
        }
    }
    buf.extend_from_slice(&2i32.to_be_bytes());
    buf.extend_from_slice(&row.precision_code.to_be_bytes());
    buf.extend_from_slice(&1i32.to_be_bytes());
    buf.push(u8::from(row.row_anchor_fallback));
    buf.extend_from_slice(&1i32.to_be_bytes());
    buf.push(u8::from(row.low_payer_count));
    match row.global_logit {
        None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(val) => {
            buf.extend_from_slice(&4i32.to_be_bytes());
            buf.extend_from_slice(&val.to_bits().to_be_bytes());
        }
    }
    buf.extend_from_slice(&1i32.to_be_bytes());
    buf.push(u8::from(row.has_building_key));
    match row.logits_json {
        None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(json) => {
            buf.extend_from_slice(&((json.len() + 1) as i32).to_be_bytes());
            buf.push(1u8);
            buf.extend_from_slice(json.as_bytes());
        }
    }
}

fn decode_emitted_rows(chunks: &[Vec<u8>]) -> Vec<(String, Vec<i16>, i16)> {
    let mut flat = Vec::new();
    for chunk in chunks {
        flat.extend_from_slice(chunk);
    }
    let mut pos = 0usize;
    let mut rows = Vec::new();
    while pos < flat.len() {
        let ncols = read_be_i16(&flat, pos);
        assert_eq!(ncols, 3);
        pos += 2;
        let lk_len = read_be_i32(&flat, pos) as usize;
        pos += 4;
        let lk = std::str::from_utf8(&flat[pos..pos + lk_len])
            .unwrap()
            .to_string();
        pos += lk_len;
        let arr_len = read_be_i32(&flat, pos) as usize;
        pos += 4;
        let arr = &flat[pos..pos + arr_len];
        pos += arr_len;
        assert_eq!(read_be_i32(arr, 0), 1);
        assert_eq!(read_be_i32(arr, 8), PG_INT2_OID);
        let count = read_be_i32(arr, 12) as usize;
        let mut scores = Vec::with_capacity(count);
        let mut apos = 20;
        for _ in 0..count {
            assert_eq!(read_be_i32(arr, apos), 2);
            scores.push(read_be_i16(arr, apos + 4));
            apos += 6;
        }
        assert_eq!(apos, arr.len());
        assert_eq!(read_be_i32(&flat, pos), 2);
        pos += 4;
        let max_score = read_be_i16(&flat, pos);
        pos += 2;
        rows.push((lk, scores, max_score));
    }
    rows
}

#[test]
fn json_numeric_one_matches_pg_numeric_containment() {
    for ok in [
        "1", "1.0", "1.000", "1e0", "1E+0", "10e-1", "0.1e1", "0.01e+2", "100.0e-2",
    ] {
        assert!(is_json_numeric_one(ok), "expected true for {ok}");
    }
    for bad in [
        "\"1\"",
        "true",
        "false",
        "null",
        "0",
        "-1",
        "2",
        "1.0000000000000000000001",
        "1e1",
        "1e-1",
        "+1",
        "",
    ] {
        assert!(!is_json_numeric_one(bad), "expected false for {bad}");
    }
}

#[test]
fn parse_json_finite_f64_rejects_underflow_and_subnormals_while_accepting_true_zero() {
    assert_eq!(parse_json_finite_f64("0"), Some(0.0));
    assert_eq!(parse_json_finite_f64("-0.0"), Some(-0.0));
    assert_eq!(parse_json_finite_f64("0.0e-500"), Some(0.0));
    assert_eq!(parse_json_finite_f64("1e-400"), None);
    assert_eq!(parse_json_finite_f64("-1e-400"), None);
    assert_eq!(parse_json_finite_f64("1e-320"), None);
    assert_eq!(parse_json_finite_f64("1e400"), None);
    assert_eq!(parse_json_finite_f64("\"1.0\""), None);
    assert_eq!(parse_json_finite_f64("true"), None);
}

#[test]
fn scores_null_credit_pivotal_raw_logit_negative_conf_and_null_network_elements() {
    let lookup = Arc::new(
        LooParentLookupInner::build(
            vec![
                ("PARENT_A".into(), vec![10, 20]),
                ("PARENT_B".into(), vec![20, 30, 40]),
            ],
            vec![("PARENT_B".into(), vec![10, 20])],
        )
        .unwrap(),
    );
    let mut stream = Vec::new();
    push_copy_header(&mut stream);
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_null_credit"),
            networks: Some(&[Some(10), None, Some(99)]),
            confidence_score: None,
            precision_code: 2,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(1.0),
            has_building_key: true,
            logits_json: Some(r#"{"PARENT_A": null}"#),
        },
    );
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_null_pivotal"),
            networks: Some(&[Some(10)]),
            confidence_score: Some(95),
            precision_code: 2,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(2.0),
            has_building_key: true,
            logits_json: Some(r#"{"PARENT_A": null, "_suite_pivotal_parent": "PARENT_A"}"#),
        },
    );
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_raw_null"),
            networks: Some(&[Some(10)]),
            confidence_score: Some(99),
            precision_code: 2,
            row_anchor_fallback: false,
            low_payer_count: true,
            global_logit: Some(0.0),
            has_building_key: true,
            logits_json: Some(r#"{"PARENT_A": 5.0, "_raw_logit": null}"#),
        },
    );
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_neg_conf"),
            networks: Some(&[Some(10)]),
            confidence_score: Some(-7),
            precision_code: 2,
            row_anchor_fallback: true,
            low_payer_count: false,
            global_logit: Some(2.0),
            has_building_key: true,
            logits_json: Some(r#"{"PARENT_A": 0.5}"#),
        },
    );
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_fb_wins"),
            networks: Some(&[Some(10), Some(10)]),
            confidence_score: Some(90),
            precision_code: 2,
            row_anchor_fallback: true,
            low_payer_count: false,
            global_logit: Some(0.0),
            has_building_key: true,
            logits_json: Some(r#"{"PARENT_B": 0.0}"#),
        },
    );
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_unmapped_arr"),
            networks: Some(&[Some(99)]),
            confidence_score: Some(80),
            precision_code: 2,
            row_anchor_fallback: true,
            low_payer_count: false,
            global_logit: Some(2.0),
            has_building_key: true,
            logits_json: Some("[]"),
        },
    );
    push_copy_trailer(&mut stream);

    let mut core = LooShardCore::new(lookup, true, 16 * 1024, 1024 * 1024);
    for slice in stream.chunks(7) {
        assert!(!core.feed_bytes(slice).unwrap());
    }
    let (chunks, scanned, emitted, fallback, forbidden_legacy) = core.finish().unwrap();
    assert!(!fallback && !forbidden_legacy);
    assert_eq!((scanned, emitted), (6, 5));
    let rows = decode_emitted_rows(&chunks);
    assert_eq!(rows[0], ("lk_null_credit".into(), vec![100, 0, 0], 100));
    assert_eq!(rows[1], ("lk_null_pivotal".into(), vec![44], 44));
    assert_eq!(rows[2], ("lk_raw_null".into(), vec![50], 50));
    assert_eq!(rows[3], ("lk_neg_conf".into(), vec![-7], -7));
    assert_eq!(rows[4], ("lk_fb_wins".into(), vec![50, 50], 50));
}

#[test]
fn triggers_fallback_on_mapped_non_object_underflow_overflow_and_boundary() {
    let lookup =
        Arc::new(LooParentLookupInner::build(vec![("PARENT_A".into(), vec![10])], vec![]).unwrap());
    let z_boundary = (44.5_f64 / 55.5_f64).ln();
    let boundary_json = format!(r#"{{"PARENT_A": {:.17}}}"#, -z_boundary);
    let cases = [
        (1.0_f32, "[]"),
        (1.0_f32, r#"{"PARENT_A": 1e-400}"#),
        (1.0_f32, r#"{"PARENT_A": -1e308, "_raw_logit": 1e308}"#),
        (0.0_f32, boundary_json.as_str()),
    ];
    for (global_logit, json_str) in cases {
        let mut stream = Vec::new();
        push_copy_header(&mut stream);
        append_staged_row(
            &mut stream,
            &TestStagedRow {
                location_key: Some("lk_case"),
                networks: Some(&[Some(10)]),
                confidence_score: Some(99),
                precision_code: 2,
                row_anchor_fallback: true,
                low_payer_count: false,
                global_logit: Some(global_logit),
                has_building_key: true,
                logits_json: Some(json_str),
            },
        );
        push_copy_trailer(&mut stream);
        let mut core = LooShardCore::new(Arc::clone(&lookup), false, 8192, 1024 * 1024);
        assert!(
            core.feed_bytes(&stream).unwrap(),
            "expected fallback for {json_str}"
        );
        let (chunks, scanned, emitted, fallback, _) = core.finish().unwrap();
        assert!(fallback && chunks.is_empty() && scanned == 1 && emitted == 0);
    }

    // Malformed array header claiming huge length is rejected before allocation.
    let mut bad_arr = Vec::new();
    bad_arr.extend_from_slice(&1i32.to_be_bytes());
    bad_arr.extend_from_slice(&0i32.to_be_bytes());
    bad_arr.extend_from_slice(&PG_INT4_OID.to_be_bytes());
    bad_arr.extend_from_slice(&i32::MAX.to_be_bytes());
    bad_arr.extend_from_slice(&1i32.to_be_bytes());
    let mut out = Vec::new();
    assert!(decode_pg_nullable_int4_array(&bad_arr, &mut out).is_err());

    // Forbidden legacy NULL-logit row still detected even after fallback.
    let mut s3 = Vec::new();
    push_copy_header(&mut s3);
    append_staged_row(
        &mut s3,
        &TestStagedRow {
            location_key: Some("lk_bad"),
            networks: Some(&[Some(10)]),
            confidence_score: Some(80),
            precision_code: 2,
            row_anchor_fallback: true,
            low_payer_count: false,
            global_logit: Some(1.0),
            has_building_key: true,
            logits_json: Some("[]"),
        },
    );
    append_staged_row(
        &mut s3,
        &TestStagedRow {
            location_key: Some("lk_leg"),
            networks: Some(&[Some(10)]),
            confidence_score: Some(80),
            precision_code: 2,
            row_anchor_fallback: true,
            low_payer_count: false,
            global_logit: Some(1.0),
            has_building_key: true,
            logits_json: None,
        },
    );
    push_copy_trailer(&mut s3);
    let mut c3 = LooShardCore::new(lookup, true, 8192, 1024 * 1024);
    c3.feed_bytes(&s3).unwrap();
    let (_, scanned, _, fallback, forbidden) = c3.finish().unwrap();
    assert!(fallback && forbidden && scanned == 2);
}

#[test]
fn unmatched_score_handles_all_five_v14_regression_cases() {
    let lookup = Arc::new(
        LooParentLookupInner::build(vec![("PARENT_CAPT".into(), vec![10])], vec![]).unwrap(),
    );
    let mut stream = Vec::new();
    push_copy_header(&mut stream);
    // 1. No mapped networks on row, _unmatched_score reduces fallback from 72 to 30.
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_unmapped_net"),
            networks: Some(&[Some(99)]),
            confidence_score: Some(72),
            precision_code: 2,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(0.95),
            has_building_key: true,
            logits_json: Some(r#"{"_unmatched_score": 30}"#),
        },
    );
    // 2. Mapped network present, zero matching credits in JSON, _unmatched_score reduces fallback.
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_zero_credits"),
            networks: Some(&[Some(10)]),
            confidence_score: Some(68),
            precision_code: 2,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(0.75),
            has_building_key: true,
            logits_json: Some(r#"{"OTHER_PARENT": 0.5, "_unmatched_score": 25}"#),
        },
    );
    // 3. Matched parent + unmatched network mix: matched keeps cap_conf (80), unmatched gets 30.
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_mix"),
            networks: Some(&[Some(10), Some(99)]),
            confidence_score: Some(80),
            precision_code: 2,
            row_anchor_fallback: true,
            low_payer_count: false,
            global_logit: Some(1.4),
            has_building_key: true,
            logits_json: Some(
                r#"{"PARENT_CAPT": 0.1, "_complete_debit": 1, "_unmatched_score": 30}"#,
            ),
        },
    );
    // 4a. Precision clamp city_zip (1 -> min 10) reduces unmatched from 40 to 10; conf=10 so no-op (not emitted).
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_city_noop"),
            networks: Some(&[Some(99)]),
            confidence_score: Some(10),
            precision_code: 1,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(0.5),
            has_building_key: true,
            logits_json: Some(r#"{"_unmatched_score": 40}"#),
        },
    );
    // 4b. Precision clamp city_zip (1) with _unmatched_score=6 < conf=10 emits 6.
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_city_emit"),
            networks: Some(&[Some(99)]),
            confidence_score: Some(10),
            precision_code: 1,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(0.5),
            has_building_key: true,
            logits_json: Some(r#"{"_unmatched_score": 6}"#),
        },
    );
    // 4c. Precision unknown (0 -> 0) with conf=5 emits 0.
    append_staged_row(
        &mut stream,
        &TestStagedRow {
            location_key: Some("lk_unknown_emit"),
            networks: Some(&[Some(99)]),
            confidence_score: Some(5),
            precision_code: 0,
            row_anchor_fallback: false,
            low_payer_count: false,
            global_logit: Some(0.5),
            has_building_key: true,
            logits_json: Some(r#"{"_unmatched_score": 40}"#),
        },
    );
    push_copy_trailer(&mut stream);

    let mut core = LooShardCore::new(Arc::clone(&lookup), true, 16 * 1024, 1024 * 1024);
    assert!(!core.feed_bytes(&stream).unwrap());
    let (chunks, scanned, emitted, fallback, forbidden) = core.finish().unwrap();
    assert!(!fallback && !forbidden && scanned == 6 && emitted == 5);
    let rows = decode_emitted_rows(&chunks);
    assert_eq!(rows[0], ("lk_unmapped_net".into(), vec![30], 30));
    assert_eq!(rows[1], ("lk_zero_credits".into(), vec![25], 25));
    assert_eq!(rows[2], ("lk_mix".into(), vec![79, 30], 79));
    assert_eq!(rows[3], ("lk_city_emit".into(), vec![6], 6));
    assert_eq!(rows[4], ("lk_unknown_emit".into(), vec![0], 0));

    // 5. Malformed, null, float, negative, or >100 _unmatched_score forces SQL fallback.
    for bad_json in [
        r#"{"_unmatched_score": null}"#,
        r#"{"_unmatched_score": "30"}"#,
        r#"{"_unmatched_score": 30.5}"#,
        r#"{"_unmatched_score": -1}"#,
        r#"{"_unmatched_score": 101}"#,
        r#"{"_unmatched_score": true}"#,
    ] {
        let mut bad_stream = Vec::new();
        push_copy_header(&mut bad_stream);
        append_staged_row(
            &mut bad_stream,
            &TestStagedRow {
                location_key: Some("lk_bad_unmatched"),
                networks: Some(&[Some(99)]),
                confidence_score: Some(70),
                precision_code: 2,
                row_anchor_fallback: false,
                low_payer_count: false,
                global_logit: Some(1.0),
                has_building_key: true,
                logits_json: Some(bad_json),
            },
        );
        push_copy_trailer(&mut bad_stream);
        let mut bad_core = LooShardCore::new(Arc::clone(&lookup), true, 8192, 1024 * 1024);
        assert!(
            bad_core.feed_bytes(&bad_stream).unwrap(),
            "expected SQL fallback for {bad_json}"
        );
    }
}
