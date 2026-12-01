// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PostgreSQL binary COPY row encoders for precomputed network statistics tables.

use crate::fhir_typed_mapping::{write_field, COPY_SIGNATURE};

const PG_TEXT_OID: i32 = 25;

pub struct StatsCopyOutputs {
    pub summary_copy: Vec<u8>,
    pub state_copy: Vec<u8>,
    pub specialty_copy: Vec<u8>,
    pub state_specialty_copy: Vec<u8>,
}

pub(crate) struct SummaryMetrics<'a> {
    pub(crate) network_id: i32,
    pub(crate) total_npis: i32,
    pub(crate) office_npis: i32,
    pub(crate) po_only_npis: i32,
    pub(crate) individual_npis: i32,
    pub(crate) organization_npis: i32,
    pub(crate) unique_addrs: i32,
    pub(crate) unique_locs: i32,
    pub(crate) states_ordered: &'a [&'a [u8]],
    pub(crate) core_states_ordered: &'a [&'a [u8]],
    pub(crate) county_count: i32,
    pub(crate) zip5_count: i32,
}

pub(crate) struct StateRowMetrics<'a> {
    pub(crate) network_id: i32,
    pub(crate) state_code: &'a [u8],
    pub(crate) is_core: bool,
    pub(crate) office_npi_count: i32,
    pub(crate) individual_npi_count: i32,
    pub(crate) organization_npi_count: i32,
    pub(crate) unique_address_count: i32,
    pub(crate) unique_location_count: i32,
    pub(crate) county_count: i32,
    pub(crate) zip5_count: i32,
}

#[inline]
fn write_i16_field(out: &mut Vec<u8>, num: i16) {
    out.extend_from_slice(&2i32.to_be_bytes());
    out.extend_from_slice(&num.to_be_bytes());
}

#[inline]
fn write_i32_field(out: &mut Vec<u8>, num: i32) {
    out.extend_from_slice(&4i32.to_be_bytes());
    out.extend_from_slice(&num.to_be_bytes());
}

#[inline]
fn write_bool_field(out: &mut Vec<u8>, flag: bool) {
    out.extend_from_slice(&1i32.to_be_bytes());
    out.push(u8::from(flag));
}

fn write_text_array_field(out: &mut Vec<u8>, entries: &[&[u8]]) {
    if entries.is_empty() {
        out.extend_from_slice(&12i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&PG_TEXT_OID.to_be_bytes());
        return;
    }
    let body_len: usize = 20 + entries.iter().map(|entry| 4 + entry.len()).sum::<usize>();
    out.extend_from_slice(&(body_len as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&PG_TEXT_OID.to_be_bytes());
    out.extend_from_slice(&(entries.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for entry in entries {
        write_field(out, entry);
    }
}

pub(crate) fn encode_summary_row(metrics: &SummaryMetrics<'_>) -> Result<Vec<u8>, &'static str> {
    let state_count = i16::try_from(metrics.states_ordered.len())
        .map_err(|_| "network state_count exceeds i16::MAX")?;
    let core_state_count = i16::try_from(metrics.core_states_ordered.len())
        .map_err(|_| "network core_state_count exceeds i16::MAX")?;
    let mut out = Vec::with_capacity(160);
    out.extend_from_slice(&14i16.to_be_bytes());
    write_i32_field(&mut out, metrics.network_id);
    write_i32_field(&mut out, metrics.total_npis);
    write_i32_field(&mut out, metrics.office_npis);
    write_i32_field(&mut out, metrics.po_only_npis);
    write_i32_field(&mut out, metrics.individual_npis);
    write_i32_field(&mut out, metrics.organization_npis);
    write_i32_field(&mut out, metrics.unique_addrs);
    write_i32_field(&mut out, metrics.unique_locs);
    write_i16_field(&mut out, state_count);
    write_text_array_field(&mut out, metrics.states_ordered);
    write_i16_field(&mut out, core_state_count);
    write_text_array_field(&mut out, metrics.core_states_ordered);
    write_i32_field(&mut out, metrics.county_count);
    write_i32_field(&mut out, metrics.zip5_count);
    Ok(out)
}

pub(crate) fn write_state_row(out: &mut Vec<u8>, metrics: &StateRowMetrics<'_>) {
    out.extend_from_slice(&10i16.to_be_bytes());
    write_i32_field(out, metrics.network_id);
    write_field(out, metrics.state_code);
    write_bool_field(out, metrics.is_core);
    write_i32_field(out, metrics.office_npi_count);
    write_i32_field(out, metrics.individual_npi_count);
    write_i32_field(out, metrics.organization_npi_count);
    write_i32_field(out, metrics.unique_address_count);
    write_i32_field(out, metrics.unique_location_count);
    write_i32_field(out, metrics.county_count);
    write_i32_field(out, metrics.zip5_count);
}

pub(crate) fn write_specialty_row(
    out: &mut Vec<u8>,
    network_id: i32,
    spec_id: i32,
    counts: [i32; 5],
    state_count: i16,
) {
    out.extend_from_slice(&8i16.to_be_bytes());
    write_i32_field(out, network_id);
    write_i32_field(out, spec_id);
    for count in counts {
        write_i32_field(out, count);
    }
    write_i16_field(out, state_count);
}

pub(crate) fn write_state_specialty_row(
    out: &mut Vec<u8>,
    network_id: i32,
    state_code: &[u8],
    spec_id: i32,
    counts: [i32; 4],
) {
    out.extend_from_slice(&7i16.to_be_bytes());
    write_i32_field(out, network_id);
    write_field(out, state_code);
    write_i32_field(out, spec_id);
    for count in counts {
        write_i32_field(out, count);
    }
}

pub(crate) fn finish_copy_stream(
    total_body_bytes: usize,
    parts: impl Iterator<Item = impl AsRef<[u8]>>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(19 + total_body_bytes + 2);
    out.extend_from_slice(COPY_SIGNATURE);
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
    for part in parts {
        out.extend_from_slice(part.as_ref());
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}
