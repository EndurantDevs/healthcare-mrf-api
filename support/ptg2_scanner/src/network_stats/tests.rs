// Licensed under the HealthPorta Non-Commercial License (see LICENSE).

use super::*;
use crate::fhir_typed_mapping::{read_be_i16, read_be_i32, write_field, COPY_SIGNATURE};

fn copy_header(out: &mut Vec<u8>) {
    out.extend_from_slice(COPY_SIGNATURE);
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
}

fn copy_trailer(out: &mut Vec<u8>) {
    out.extend_from_slice(&(-1i16).to_be_bytes());
}

pub(super) fn encode_int4_array(vals: &[Option<i32>]) -> Vec<u8> {
    let mut buf = Vec::new();
    if vals.is_empty() {
        buf.extend_from_slice(&0i32.to_be_bytes());
        buf.extend_from_slice(&0i32.to_be_bytes());
        buf.extend_from_slice(&23i32.to_be_bytes());
        return buf;
    }
    let has_null = i32::from(vals.iter().any(Option::is_none));
    buf.extend_from_slice(&1i32.to_be_bytes());
    buf.extend_from_slice(&has_null.to_be_bytes());
    buf.extend_from_slice(&23i32.to_be_bytes());
    buf.extend_from_slice(&(vals.len() as i32).to_be_bytes());
    buf.extend_from_slice(&1i32.to_be_bytes());
    for opt in vals {
        match opt {
            None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(v) => {
                buf.extend_from_slice(&4i32.to_be_bytes());
                buf.extend_from_slice(&v.to_be_bytes());
            }
        }
    }
    buf
}

fn push_opt_bytes(out: &mut Vec<u8>, opt: Option<&[u8]>) {
    match opt {
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(bytes) => write_field(out, bytes),
    }
}

fn decode_text_array(slice: &[u8]) -> Vec<String> {
    let ndim = read_be_i32(slice, 0);
    assert_eq!(read_be_i32(slice, 8), 25);
    if ndim == 0 {
        return Vec::new();
    }
    assert_eq!(ndim, 1);
    let len = read_be_i32(slice, 12) as usize;
    let mut pos = 20usize;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        let flen = read_be_i32(slice, pos) as usize;
        pos += 4;
        out.push(String::from_utf8(slice[pos..pos + flen].to_vec()).unwrap());
        pos += flen;
    }
    assert_eq!(pos, slice.len());
    out
}

pub(super) fn parse_copy_tuples(buf: &[u8]) -> Vec<Vec<Vec<u8>>> {
    assert_eq!(&buf[..11], COPY_SIGNATURE);
    let mut pos = 19usize;
    let mut tuples = Vec::new();
    loop {
        let ncols = read_be_i16(buf, pos);
        pos += 2;
        if ncols == -1 {
            break;
        }
        let mut cols = Vec::with_capacity(ncols as usize);
        for _ in 0..ncols {
            let flen = read_be_i32(buf, pos);
            pos += 4;
            assert!(flen >= 0);
            let ulen = flen as usize;
            cols.push(buf[pos..pos + ulen].to_vec());
            pos += ulen;
        }
        tuples.push(cols);
    }
    assert_eq!(pos, buf.len());
    tuples
}

#[test]
fn aggregates_summary_state_and_specialties_across_split_chunks() {
    let art_id = "11111111-1111-1111-1111-111111111111";
    let art_uuid = parse_uuid_str(art_id).unwrap();
    let slice_1 = [0x01u8; 16];
    let slice_2 = [0x02u8; 16];
    let addr_a = [0xAAu8; 16];
    let addr_b = [0xBBu8; 16];

    let mut tax_buf = Vec::new();
    copy_header(&mut tax_buf);
    tax_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut tax_buf, &100i32.to_be_bytes());
    write_field(&mut tax_buf, &encode_int4_array(&[Some(1), Some(20001)]));
    tax_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut tax_buf, &200i32.to_be_bytes());
    write_field(&mut tax_buf, &encode_int4_array(&[Some(2), Some(20003)]));
    copy_trailer(&mut tax_buf);

    let mut npi_buf = Vec::new();
    copy_header(&mut npi_buf);
    // NPI 1001: individual, npi_specs=[1, 20001, 2], primary=[1, 20001]
    npi_buf.extend_from_slice(&4i16.to_be_bytes());
    write_field(&mut npi_buf, &1001i64.to_be_bytes());
    write_field(&mut npi_buf, &1i16.to_be_bytes());
    write_field(
        &mut npi_buf,
        &encode_int4_array(&[Some(1), Some(2), Some(20001)]),
    );
    write_field(&mut npi_buf, &encode_int4_array(&[Some(1), Some(20001)]));
    // NPI 1002: organization, npi_specs=[2, 20003], primary=[]
    npi_buf.extend_from_slice(&4i16.to_be_bytes());
    write_field(&mut npi_buf, &1002i64.to_be_bytes());
    write_field(&mut npi_buf, &2i16.to_be_bytes());
    write_field(&mut npi_buf, &encode_int4_array(&[Some(2), Some(20003)]));
    write_field(&mut npi_buf, &encode_int4_array(&[]));
    copy_trailer(&mut npi_buf);

    let mut office_buf = Vec::new();
    copy_header(&mut office_buf);
    // loc_ca: NPI 1001, addr_a, CA, 90001, 06037, tax=[100, 0, NULL]
    office_buf.extend_from_slice(&7i16.to_be_bytes());
    write_field(&mut office_buf, b"loc_ca");
    push_opt_bytes(&mut office_buf, Some(&1001i64.to_be_bytes()));
    push_opt_bytes(&mut office_buf, Some(&addr_a));
    push_opt_bytes(&mut office_buf, Some(b"CA"));
    push_opt_bytes(&mut office_buf, Some(b"90001"));
    push_opt_bytes(&mut office_buf, Some(b"06037"));
    let tax_ca = encode_int4_array(&[Some(100), Some(0), None]);
    push_opt_bytes(&mut office_buf, Some(&tax_ca));
    // loc_null_state: NULL NPI, addr_b, NULL state, NULL zip, NULL county, tax=[200]
    office_buf.extend_from_slice(&7i16.to_be_bytes());
    write_field(&mut office_buf, b"loc_null_state");
    push_opt_bytes(&mut office_buf, None);
    push_opt_bytes(&mut office_buf, Some(&addr_b));
    push_opt_bytes(&mut office_buf, None);
    push_opt_bytes(&mut office_buf, None);
    push_opt_bytes(&mut office_buf, None);
    let tax_null = encode_int4_array(&[Some(200)]);
    push_opt_bytes(&mut office_buf, Some(&tax_null));
    copy_trailer(&mut office_buf);

    let mut ref_buf = Vec::new();
    copy_header(&mut ref_buf);
    // Network 10 -> slice_1; Network 20 -> slice_2 (zero matching offices!)
    ref_buf.extend_from_slice(&3i16.to_be_bytes());
    write_field(&mut ref_buf, &10i32.to_be_bytes());
    write_field(&mut ref_buf, &art_uuid);
    write_field(&mut ref_buf, &slice_1);
    ref_buf.extend_from_slice(&3i16.to_be_bytes());
    write_field(&mut ref_buf, &20i32.to_be_bytes());
    write_field(&mut ref_buf, &art_uuid);
    write_field(&mut ref_buf, &slice_2);
    copy_trailer(&mut ref_buf);

    let mut po_buf = Vec::new();
    copy_header(&mut po_buf);
    // Network 10 has NPI 1001 (dual role!) and NPI 1002 (PO-only!)
    po_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut po_buf, &10i32.to_be_bytes());
    write_field(&mut po_buf, &1001i64.to_be_bytes());
    po_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut po_buf, &10i32.to_be_bytes());
    write_field(&mut po_buf, &1002i64.to_be_bytes());
    copy_trailer(&mut po_buf);

    let mut edge_buf = Vec::new();
    copy_header(&mut edge_buf);
    edge_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut edge_buf, &slice_1);
    write_field(&mut edge_buf, b"loc_ca");
    edge_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut edge_buf, &slice_1);
    write_field(&mut edge_buf, b"loc_null_state");
    // Unmatched office on slice_2 -> network 20 must still get a zeroed summary row.
    edge_buf.extend_from_slice(&2i16.to_be_bytes());
    write_field(&mut edge_buf, &slice_2);
    write_field(&mut edge_buf, b"loc_filtered_out");
    copy_trailer(&mut edge_buf);

    let mut agg = NetworkStatsAggregator::new_inner(&[art_id.to_owned()]).unwrap();
    for chunk in tax_buf.chunks(5) {
        agg.feed_tax_map_inner(chunk).unwrap();
    }
    for chunk in npi_buf.chunks(7) {
        agg.feed_npi_inner(chunk).unwrap();
    }
    for chunk in office_buf.chunks(11) {
        agg.feed_office_inner(chunk).unwrap();
    }
    for chunk in ref_buf.chunks(9) {
        agg.feed_slice_ref_inner(chunk).unwrap();
    }
    for chunk in po_buf.chunks(4) {
        agg.feed_po_inner(chunk).unwrap();
    }
    agg.begin_edge_artifact_inner(0).unwrap();
    for chunk in edge_buf.chunks(6) {
        agg.feed_edge_inner(chunk).unwrap();
    }
    agg.finish_edge_artifact_inner().unwrap();

    let outputs = agg.finish_inner().unwrap();

    let summaries = parse_copy_tuples(&outputs.summary_copy);
    assert_eq!(summaries.len(), 2);
    // Network 10: total=2, office=1, po=1, ind=1, org=1, addrs=2, locs=2, states=[CA], core=[CA]
    assert_eq!(read_be_i32(&summaries[0][0], 0), 10);
    assert_eq!(read_be_i32(&summaries[0][1], 0), 2);
    assert_eq!(read_be_i32(&summaries[0][2], 0), 1);
    assert_eq!(read_be_i32(&summaries[0][3], 0), 1);
    assert_eq!(read_be_i32(&summaries[0][4], 0), 1);
    assert_eq!(read_be_i32(&summaries[0][5], 0), 1);
    assert_eq!(read_be_i32(&summaries[0][6], 0), 2);
    assert_eq!(read_be_i32(&summaries[0][7], 0), 2);
    assert_eq!(read_be_i16(&summaries[0][8], 0), 1);
    assert_eq!(decode_text_array(&summaries[0][9]), vec!["CA"]);
    assert_eq!(read_be_i16(&summaries[0][10], 0), 1);
    assert_eq!(decode_text_array(&summaries[0][11]), vec!["CA"]);
    assert_eq!(read_be_i32(&summaries[0][12], 0), 1);
    assert_eq!(read_be_i32(&summaries[0][13], 0), 1);

    // Network 20: all zeros
    assert_eq!(read_be_i32(&summaries[1][0], 0), 20);
    assert_eq!(read_be_i32(&summaries[1][1], 0), 0);
    assert_eq!(read_be_i32(&summaries[1][7], 0), 0);
    assert_eq!(decode_text_array(&summaries[1][9]), Vec::<String>::new());

    // Specialties for network 10:
    // spec 1: total=1 (1001), office=1, primary=1, addrs=1, locs=1, states=1
    // spec 2: total=2 (1001 via PO + 1002 via PO), office=0, primary=0, addrs=1 (loc_null_state), locs=1, states=0!
    // spec 20001: total=1, office=1, primary=1, addrs=1, locs=1, states=1
    // spec 20003: total=1 (1002 via PO), office=0, primary=0, addrs=1 (loc_null_state), locs=1, states=0!
    let specs = parse_copy_tuples(&outputs.specialty_copy);
    assert_eq!(specs.len(), 4);
    assert_eq!(read_be_i32(&specs[0][1], 0), 1);
    assert_eq!(read_be_i32(&specs[0][2], 0), 1);
    assert_eq!(read_be_i32(&specs[0][3], 0), 1);
    assert_eq!(read_be_i32(&specs[0][4], 0), 1);
    assert_eq!(read_be_i16(&specs[0][7], 0), 1);

    assert_eq!(read_be_i32(&specs[1][1], 0), 2);
    assert_eq!(read_be_i32(&specs[1][2], 0), 2);
    assert_eq!(read_be_i32(&specs[1][3], 0), 0);
    assert_eq!(read_be_i32(&specs[1][5], 0), 1);
    assert_eq!(read_be_i32(&specs[1][6], 0), 1);
    assert_eq!(read_be_i16(&specs[1][7], 0), 0);

    // State rows for network 10: CA is core with 1 office NPI, 1 individual, 0 org, 1 addr, 1 loc, 1 county, 1 zip.
    let states = parse_copy_tuples(&outputs.state_copy);
    assert_eq!(states.len(), 1);
    assert_eq!(read_be_i32(&states[0][0], 0), 10);
    assert_eq!(states[0][1], b"CA");
    assert_eq!(states[0][2], vec![1]);
    assert_eq!(read_be_i32(&states[0][3], 0), 1);

    // State specialties for network 10: only CA with specs 1 and 20001.
    let st_specs = parse_copy_tuples(&outputs.state_specialty_copy);
    assert_eq!(st_specs.len(), 2);
    assert_eq!(st_specs[0][1], b"CA");
    assert_eq!(read_be_i32(&st_specs[0][2], 0), 1);
    assert_eq!(read_be_i32(&st_specs[1][2], 0), 20001);
}

#[test]
fn rejects_incomplete_stream_and_invalid_arrays() {
    let mut out = Vec::new();
    assert!(decode_pg_int4_array(&[0, 0, 0, 0], &mut out).is_err());
    let mut bad_oid = Vec::new();
    bad_oid.extend_from_slice(&0i32.to_be_bytes());
    bad_oid.extend_from_slice(&0i32.to_be_bytes());
    bad_oid.extend_from_slice(&25i32.to_be_bytes());
    assert!(decode_pg_int4_array(&bad_oid, &mut out).is_err());

    // Truncated 1D int4[] declaring 1_000_000 elements with zero payload bytes must fail before reserve.
    let mut inflated = Vec::new();
    inflated.extend_from_slice(&1i32.to_be_bytes());
    inflated.extend_from_slice(&0i32.to_be_bytes());
    inflated.extend_from_slice(&23i32.to_be_bytes());
    inflated.extend_from_slice(&1_000_000i32.to_be_bytes());
    inflated.extend_from_slice(&1i32.to_be_bytes());
    assert!(decode_pg_int4_array(&inflated, &mut out).is_err());

    // State counts exceeding i16::MAX must be rejected before COPY encoding.
    let states_over: Vec<&[u8]> = vec![b"CA"; (i16::MAX as usize) + 1];
    let err = super::encode::encode_summary_row(&super::encode::SummaryMetrics {
        network_id: 1,
        total_npis: 0,
        office_npis: 0,
        po_only_npis: 0,
        individual_npis: 0,
        organization_npis: 0,
        unique_addrs: 0,
        unique_locs: 0,
        states_ordered: &states_over,
        core_states_ordered: &[],
        county_count: 0,
        zip5_count: 0,
    });
    assert!(err.is_err());
    let states_max: Vec<&[u8]> = vec![b"CA"; i16::MAX as usize];
    assert!(
        super::encode::encode_summary_row(&super::encode::SummaryMetrics {
            network_id: 1,
            total_npis: 0,
            office_npis: 0,
            po_only_npis: 0,
            individual_npis: 0,
            organization_npis: 0,
            unique_addrs: 0,
            unique_locs: 0,
            states_ordered: &states_max,
            core_states_ordered: &states_max,
            county_count: 0,
            zip5_count: 0,
        })
        .is_ok()
    );

    let mut agg = NetworkStatsAggregator::new_inner(&[]).unwrap();
    assert!(agg.finish_inner().is_err());
}

pub(super) fn build_copy_stream(rows: Vec<Vec<Option<Vec<u8>>>>) -> Vec<u8> {
    let mut out = Vec::new();
    copy_header(&mut out);
    for row in rows {
        out.extend_from_slice(&(row.len() as i16).to_be_bytes());
        for field in row {
            push_opt_bytes(&mut out, field.as_deref());
        }
    }
    copy_trailer(&mut out);
    out
}

#[test]
fn multi_batch_aggregation_matches_single_pass_across_shared_slices() {
    let art_id = "11111111-1111-4111-8111-111111111111";
    let art_bytes = parse_uuid_str(art_id).unwrap();
    let shared_slice = parse_uuid_str("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa").unwrap();
    let addr1 = parse_uuid_str("00000000-0000-4000-8000-000000000001").unwrap();

    let tax_stream = build_copy_stream(vec![vec![
        Some(100i32.to_be_bytes().to_vec()),
        Some(encode_int4_array(&[Some(1)])),
    ]]);
    let npi_stream = build_copy_stream(vec![vec![
        Some(1001i64.to_be_bytes().to_vec()),
        Some(1i16.to_be_bytes().to_vec()),
        Some(encode_int4_array(&[Some(1)])),
        Some(encode_int4_array(&[Some(1)])),
    ]]);
    let office_stream = build_copy_stream(vec![vec![
        Some(b"loc_shared".to_vec()),
        Some(1001i64.to_be_bytes().to_vec()),
        Some(addr1.to_vec()),
        Some(b"NY".to_vec()),
        Some(b"10001".to_vec()),
        Some(b"36061".to_vec()),
        Some(encode_int4_array(&[Some(100)])),
    ]]);
    let edge_stream = build_copy_stream(vec![vec![
        Some(shared_slice.to_vec()),
        Some(b"loc_shared".to_vec()),
    ]]);

    // Single pass with networks 10 and 20 sharing the same slice.
    let mut single = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    single.feed_tax_map_inner(&tax_stream).unwrap();
    single.feed_npi_inner(&npi_stream).unwrap();
    single.feed_office_inner(&office_stream).unwrap();
    single
        .feed_slice_ref_inner(&build_copy_stream(vec![
            vec![
                Some(10i32.to_be_bytes().to_vec()),
                Some(art_bytes.to_vec()),
                Some(shared_slice.to_vec()),
            ],
            vec![
                Some(20i32.to_be_bytes().to_vec()),
                Some(art_bytes.to_vec()),
                Some(shared_slice.to_vec()),
            ],
        ]))
        .unwrap();
    single.begin_edge_artifact_inner(0).unwrap();
    single.feed_edge_inner(&edge_stream).unwrap();
    single.finish_edge_artifact_inner().unwrap();
    let expected = single.finish_inner().unwrap();

    // Two disjoint batches reusing loaded references via finish_batch_inner.
    let mut batched = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    batched.feed_tax_map_inner(&tax_stream).unwrap();
    batched.feed_npi_inner(&npi_stream).unwrap();
    batched.feed_office_inner(&office_stream).unwrap();

    let mut summary_rows = Vec::new();
    let mut state_rows = Vec::new();
    let mut spec_rows = Vec::new();
    let mut st_spec_rows = Vec::new();
    for net_id in [10i32, 20i32] {
        batched
            .feed_slice_ref_inner(&build_copy_stream(vec![vec![
                Some(net_id.to_be_bytes().to_vec()),
                Some(art_bytes.to_vec()),
                Some(shared_slice.to_vec()),
            ]]))
            .unwrap();
        batched.begin_edge_artifact_inner(0).unwrap();
        batched.feed_edge_inner(&edge_stream).unwrap();
        batched.finish_edge_artifact_inner().unwrap();
        let batch_out = batched.finish_batch_inner().unwrap();
        summary_rows.extend(parse_copy_tuples(&batch_out.summary_copy));
        state_rows.extend(parse_copy_tuples(&batch_out.state_copy));
        spec_rows.extend(parse_copy_tuples(&batch_out.specialty_copy));
        st_spec_rows.extend(parse_copy_tuples(&batch_out.state_specialty_copy));
    }
    assert_eq!(summary_rows, parse_copy_tuples(&expected.summary_copy));
    assert_eq!(state_rows, parse_copy_tuples(&expected.state_copy));
    assert_eq!(spec_rows, parse_copy_tuples(&expected.specialty_copy));
    assert_eq!(
        st_spec_rows,
        parse_copy_tuples(&expected.state_specialty_copy)
    );
}

#[test]
fn v2_office_dict_and_slice_arrays_match_v1_outputs() {
    let art_id = "00000000-0000-4000-8000-000000000001";
    let art_bytes = crate::fhir_typed_mapping::parse_uuid_str(art_id).unwrap();
    let shared_slice =
        crate::fhir_typed_mapping::parse_uuid_str("22222222-2222-4222-8222-222222222222").unwrap();
    let tax_stream = build_copy_stream(vec![vec![
        Some(101i32.to_be_bytes().to_vec()),
        Some(encode_int4_array(&[Some(1), Some(20001)])),
    ]]);
    let npi_stream = build_copy_stream(vec![vec![
        Some(1_000_000_001i64.to_be_bytes().to_vec()),
        Some(1i16.to_be_bytes().to_vec()),
        Some(encode_int4_array(&[Some(1), Some(20001)])),
        Some(encode_int4_array(&[Some(1)])),
    ]]);
    let office_stream = build_copy_stream(vec![vec![
        Some(b"loc_shared".to_vec()),
        Some(1_000_000_001i64.to_be_bytes().to_vec()),
        Some([0x55u8; 16].to_vec()),
        Some(b"CA".to_vec()),
        Some(b"90210".to_vec()),
        Some(b"06037".to_vec()),
        Some(encode_int4_array(&[Some(101)])),
    ]]);
    let edge_stream = build_copy_stream(vec![vec![
        Some(shared_slice.to_vec()),
        Some(b"loc_shared".to_vec()),
    ]]);

    let mut v1 = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    v1.feed_tax_map_inner(&tax_stream).unwrap();
    v1.feed_npi_inner(&npi_stream).unwrap();
    v1.feed_office_inner(&office_stream).unwrap();
    v1.feed_slice_ref_inner(&build_copy_stream(vec![
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(art_bytes.to_vec()),
            Some(shared_slice.to_vec()),
        ],
        vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(art_bytes.to_vec()),
            Some(shared_slice.to_vec()),
        ],
    ]))
    .unwrap();
    v1.begin_edge_artifact_inner(0).unwrap();
    v1.feed_edge_inner(&edge_stream).unwrap();
    v1.finish_edge_artifact_inner().unwrap();
    let expected = v1.finish_inner().unwrap();

    // v2 single pass + multi-batch pass using office dictionary + int4[] slice arrays.
    let dict_stream = build_copy_stream(vec![
        vec![
            Some(1i32.to_be_bytes().to_vec()),
            Some(b"loc_shared".to_vec()),
        ],
        vec![
            Some(2i32.to_be_bytes().to_vec()),
            Some(b"loc_unlisted".to_vec()),
        ],
    ]);
    let mut v2 = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    v2.feed_tax_map_inner(&tax_stream).unwrap();
    v2.feed_npi_inner(&npi_stream).unwrap();
    v2.feed_office_inner(&office_stream).unwrap();
    v2.feed_office_dict_inner(&dict_stream).unwrap();
    v2.feed_slice_v2_inner(&build_copy_stream(vec![
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(1), Some(2)])),
        ],
        vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(1)])),
        ],
    ]))
    .unwrap();
    let actual_v2 = v2.finish_inner().unwrap();
    assert_eq!(actual_v2.summary_copy, expected.summary_copy);
    assert_eq!(actual_v2.state_copy, expected.state_copy);
    assert_eq!(actual_v2.specialty_copy, expected.specialty_copy);
    assert_eq!(
        actual_v2.state_specialty_copy,
        expected.state_specialty_copy
    );

    let mut v2_batched = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    v2_batched.feed_tax_map_inner(&tax_stream).unwrap();
    v2_batched.feed_npi_inner(&npi_stream).unwrap();
    v2_batched.feed_office_inner(&office_stream).unwrap();
    v2_batched.feed_office_dict_inner(&dict_stream).unwrap();
    let mut summary_rows = Vec::new();
    for net_id in [10i32, 20i32] {
        v2_batched
            .feed_slice_v2_inner(&build_copy_stream(vec![vec![
                Some(net_id.to_be_bytes().to_vec()),
                Some(encode_int4_array(&[Some(1)])),
            ]]))
            .unwrap();
        let batch_out = v2_batched.finish_batch_inner().unwrap();
        summary_rows.extend(parse_copy_tuples(&batch_out.summary_copy));
    }
    assert_eq!(summary_rows, parse_copy_tuples(&expected.summary_copy));
}

#[test]
fn small_stamp_tracker_resets_cleanly_at_u16_max() {
    use super::aggregate::SmallStampTracker;

    let mut tracker = SmallStampTracker::new(8);
    let first_stamp = tracker.next_stamp();
    assert_eq!(first_stamp, 1);
    assert!(tracker.mark_if_unseen(5, first_stamp));
    assert!(!tracker.mark_if_unseen(5, first_stamp));
    let mut last_stamp = first_stamp;
    for _ in 1..u16::MAX {
        last_stamp = tracker.next_stamp();
    }
    assert_eq!(last_stamp, u16::MAX);
    assert!(tracker.mark_if_unseen(3, last_stamp));
    assert!(!tracker.mark_if_unseen(3, last_stamp));

    // Wrapping past u16::MAX clears prior stamp-1 entries and restarts at stamp 1.
    let wrapped = tracker.next_stamp();
    assert_eq!(wrapped, 1);
    assert!(tracker.mark_if_unseen(5, wrapped));
    assert!(!tracker.mark_if_unseen(5, wrapped));
    assert!(tracker.mark_if_unseen(3, wrapped));
    assert!(tracker.mark_if_unseen(7, wrapped));
}

#[test]
fn unsorted_multi_state_v2_and_po_only_networks_match_v1_and_reset_batches() {
    let art_id = "00000000-0000-4000-8000-000000000002";
    let art_bytes = parse_uuid_str(art_id).unwrap();
    let slice_a = parse_uuid_str("33333333-3333-4333-8333-333333333333").unwrap();
    let slice_b = parse_uuid_str("44444444-4444-4444-8444-444444444444").unwrap();

    let tax_stream = build_copy_stream(vec![
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(7), Some(2)])),
        ],
        vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(9)])),
        ],
        vec![
            Some(30i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(2), Some(9)])),
        ],
    ]);
    let npi_stream = build_copy_stream(vec![
        vec![
            Some(1001i64.to_be_bytes().to_vec()),
            Some(1i16.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(2), Some(7)])),
            Some(encode_int4_array(&[Some(2)])),
        ],
        vec![
            Some(1002i64.to_be_bytes().to_vec()),
            Some(2i16.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(7), Some(9)])),
            Some(encode_int4_array(&[Some(7)])),
        ],
    ]);
    // Offices spanning TX, CA, NY with distinct specialty sets to verify order-independent output.
    let office_stream = build_copy_stream(vec![
        vec![
            Some(b"loc_tx".to_vec()),
            Some(1001i64.to_be_bytes().to_vec()),
            Some([1u8; 16].to_vec()),
            Some(b"TX".to_vec()),
            Some(b"75001".to_vec()),
            Some(b"48113".to_vec()),
            Some(encode_int4_array(&[Some(10)])),
        ],
        vec![
            Some(b"loc_ca".to_vec()),
            Some(1001i64.to_be_bytes().to_vec()),
            Some([2u8; 16].to_vec()),
            Some(b"CA".to_vec()),
            Some(b"90001".to_vec()),
            Some(b"06037".to_vec()),
            Some(encode_int4_array(&[Some(20)])),
        ],
        vec![
            Some(b"loc_ny".to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
            Some([3u8; 16].to_vec()),
            Some(b"NY".to_vec()),
            Some(b"10001".to_vec()),
            Some(b"36061".to_vec()),
            Some(encode_int4_array(&[Some(30)])),
        ],
    ]);
    let po_stream = build_copy_stream(vec![
        // Duplicate PO rows for net 30 (PO-only) and net 10 (mixed) in unsorted order.
        vec![
            Some(30i32.to_be_bytes().to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
        ],
        vec![
            Some(30i32.to_be_bytes().to_vec()),
            Some(1001i64.to_be_bytes().to_vec()),
        ],
        vec![
            Some(30i32.to_be_bytes().to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
        ],
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
        ],
    ]);

    // Build v1 reference (network 20 fed before network 10, state order TX/CA/NY unsorted).
    let mut v1 = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    v1.feed_tax_map_inner(&tax_stream).unwrap();
    v1.feed_npi_inner(&npi_stream).unwrap();
    v1.feed_office_inner(&office_stream).unwrap();
    v1.feed_slice_ref_inner(&build_copy_stream(vec![
        vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(art_bytes.to_vec()),
            Some(slice_b.to_vec()),
        ],
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(art_bytes.to_vec()),
            Some(slice_a.to_vec()),
        ],
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(art_bytes.to_vec()),
            Some(slice_b.to_vec()),
        ],
    ]))
    .unwrap();
    v1.feed_po_inner(&po_stream).unwrap();
    v1.begin_edge_artifact_inner(0).unwrap();
    v1.feed_edge_inner(&build_copy_stream(vec![
        vec![Some(slice_a.to_vec()), Some(b"loc_tx".to_vec())],
        vec![Some(slice_b.to_vec()), Some(b"loc_ca".to_vec())],
        vec![Some(slice_b.to_vec()), Some(b"loc_ny".to_vec())],
    ]))
    .unwrap();
    v1.finish_edge_artifact_inner().unwrap();
    let expected = v1.finish_inner().unwrap();

    // Build v2 in reverse slice/network order and verify exact binary parity.
    let dict_stream = build_copy_stream(vec![
        vec![Some(1i32.to_be_bytes().to_vec()), Some(b"loc_tx".to_vec())],
        vec![Some(2i32.to_be_bytes().to_vec()), Some(b"loc_ca".to_vec())],
        vec![Some(3i32.to_be_bytes().to_vec()), Some(b"loc_ny".to_vec())],
    ]);
    let mut v2 = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    v2.feed_tax_map_inner(&tax_stream).unwrap();
    v2.feed_npi_inner(&npi_stream).unwrap();
    v2.feed_office_inner(&office_stream).unwrap();
    v2.feed_office_dict_inner(&dict_stream).unwrap();
    v2.feed_slice_v2_inner(&build_copy_stream(vec![
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(3), Some(2)])),
        ],
        vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(3), Some(2)])),
        ],
        vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(1)])),
        ],
    ]))
    .unwrap();
    v2.feed_po_inner(&po_stream).unwrap();
    let actual = v2.finish_inner().unwrap();

    assert_eq!(actual.summary_copy, expected.summary_copy);
    assert_eq!(actual.state_copy, expected.state_copy);
    assert_eq!(actual.specialty_copy, expected.specialty_copy);
    assert_eq!(actual.state_specialty_copy, expected.state_specialty_copy);

    // Also verify batch-1 (with unsorted PO) -> batch-2 (without PO) resets cleanly.
    let mut batched = NetworkStatsAggregator::new_inner(&[art_id.to_string()]).unwrap();
    batched.feed_tax_map_inner(&tax_stream).unwrap();
    batched.feed_npi_inner(&npi_stream).unwrap();
    batched.feed_office_inner(&office_stream).unwrap();
    batched.feed_office_dict_inner(&dict_stream).unwrap();
    batched
        .feed_slice_v2_inner(&build_copy_stream(vec![vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(1), Some(2), Some(3)])),
        ]]))
        .unwrap();
    batched
        .feed_po_inner(&build_copy_stream(vec![vec![
            Some(10i32.to_be_bytes().to_vec()),
            Some(1002i64.to_be_bytes().to_vec()),
        ]]))
        .unwrap();
    let batch1 = batched.finish_batch_inner().unwrap();
    batched
        .feed_slice_v2_inner(&build_copy_stream(vec![vec![
            Some(20i32.to_be_bytes().to_vec()),
            Some(encode_int4_array(&[Some(2), Some(3)])),
        ]]))
        .unwrap();
    let batch2 = batched.finish_batch_inner().unwrap();
    batched
        .feed_slice_v2_inner(&build_copy_stream(vec![]))
        .unwrap();
    batched
        .feed_po_inner(&build_copy_stream(vec![
            vec![
                Some(30i32.to_be_bytes().to_vec()),
                Some(1002i64.to_be_bytes().to_vec()),
            ],
            vec![
                Some(30i32.to_be_bytes().to_vec()),
                Some(1001i64.to_be_bytes().to_vec()),
            ],
        ]))
        .unwrap();
    let batch3 = batched.finish_batch_inner().unwrap();

    let mut combined_summaries = parse_copy_tuples(&batch1.summary_copy);
    combined_summaries.extend(parse_copy_tuples(&batch2.summary_copy));
    combined_summaries.extend(parse_copy_tuples(&batch3.summary_copy));
    assert_eq!(
        combined_summaries,
        parse_copy_tuples(&expected.summary_copy)
    );
}
