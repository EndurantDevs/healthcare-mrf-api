// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Direct candidate-bounded reference, raw office, and single-pass PO COPY ingestion for network stats.

use super::dict::{
    parse_five_digit_opt, parse_office_zip5, parse_po_npi_ascii, pg_btrim_spaces, AddrInterner,
    NpiDict, OfficeAttrs, OfficeDict, SpecIdMap, SpecSetInterner, StateDict, TaxMap,
    EMPTY_SPEC_SET, NO_ADDR, NO_FIVE_DIGIT, NO_NPI, NO_STATE,
};
use super::{ensure_net_slot, NetworkStatsAggregator, NO_OFFICE_IDX, PG_INT4_OID};
use crate::fhir_typed_mapping::{
    next_field_slice, read_be_i16, read_be_i32, read_be_i64, require_i16_field, require_i32_field,
    require_i64_field, require_non_null_field, FastHashMap,
};
use rayon::prelude::*;

pub(crate) fn decode_pg_int4_array(slice: &[u8], out: &mut Vec<i32>) -> Result<(), &'static str> {
    out.clear();
    if slice.len() < 12 {
        return Err("truncated PostgreSQL int4[] header in binary COPY stream");
    }
    let ndim = read_be_i32(slice, 0);
    let _has_null = read_be_i32(slice, 4);
    let elem_oid = read_be_i32(slice, 8);
    if elem_oid != PG_INT4_OID {
        return Err("unexpected PostgreSQL array element OID (expected int4)");
    }
    if ndim == 0 {
        if slice.len() != 12 {
            return Err("trailing bytes in empty PostgreSQL int4[] value");
        }
        return Ok(());
    }
    if ndim != 1 {
        return Err("unsupported multidimensional PostgreSQL int4[] value");
    }
    if slice.len() < 20 {
        return Err("truncated PostgreSQL 1D int4[] dimension header");
    }
    let dim_len = read_be_i32(slice, 12);
    if dim_len < 0 {
        return Err("invalid negative PostgreSQL int4[] length");
    }
    let count = dim_len as usize;
    if count > (slice.len() - 20) / 4 {
        return Err("truncated PostgreSQL int4[] element payload");
    }
    let mut pos = 20usize;
    out.reserve(count);
    for _ in 0..count {
        if slice.len() - pos < 4 {
            return Err("truncated PostgreSQL int4[] element length");
        }
        let elem_len = read_be_i32(slice, pos);
        pos += 4;
        if elem_len == -1 {
            continue;
        }
        if elem_len != 4 || slice.len() - pos < 4 {
            return Err("invalid PostgreSQL int4[] element payload");
        }
        out.push(read_be_i32(slice, pos));
        pos += 4;
    }
    if pos != slice.len() {
        return Err("trailing bytes in PostgreSQL int4[] payload");
    }
    Ok(())
}

fn intern_office_tax_set(
    tax_opt: Option<&[u8]>,
    tax_map: &TaxMap,
    spec_sets: &mut SpecSetInterner,
    int_scratch: &mut Vec<i32>,
    dense_scratch: &mut Vec<u16>,
) -> Result<u32, &'static str> {
    let Some(slice) = tax_opt else {
        return Ok(EMPTY_SPEC_SET);
    };
    decode_pg_int4_array(slice, int_scratch)?;
    dense_scratch.clear();
    for &raw_code in int_scratch.iter() {
        if raw_code != 0
            && let Some(mapped) = tax_map.get(raw_code)
        {
            dense_scratch.extend_from_slice(mapped);
        }
    }
    if dense_scratch.is_empty() {
        return Ok(EMPTY_SPEC_SET);
    }
    dense_scratch.sort_unstable();
    dense_scratch.dedup();
    spec_sets.intern_sorted_unique(dense_scratch)
}

pub(super) fn require_bool_field(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<bool>, &'static str> {
    let Some(field) = next_field_slice(buf, pos)? else {
        return Ok(None);
    };
    let Some(bytes) = field else {
        return Err("unexpected NULL boolean in PostgreSQL binary COPY stream");
    };
    if bytes.len() != 1 || bytes[0] > 1 {
        return Err("invalid 1-byte boolean in PostgreSQL binary COPY stream");
    }
    Ok(Some(bytes[0] != 0))
}

/// Fast single-pass decoder for non-null 1D PostgreSQL int4[] office_ids arrays.
pub(crate) fn decode_v2_office_ids_into_net(
    ids_raw: &[u8],
    office_idx_by_dict_id: &[u32],
    out: &mut Vec<u32>,
    int_scratch: &mut Vec<i32>,
) -> Result<(), &'static str> {
    if ids_raw.len() >= 20
        && read_be_i32(ids_raw, 0) == 1
        && read_be_i32(ids_raw, 4) == 0
        && read_be_i32(ids_raw, 8) == PG_INT4_OID
    {
        let dim_len = read_be_i32(ids_raw, 12);
        if dim_len >= 0 && ids_raw.len() == 20 + (dim_len as usize) * 8 {
            return push_dense_v2_ids(&ids_raw[20..], dim_len as usize, office_idx_by_dict_id, out);
        }
    }
    decode_pg_int4_array(ids_raw, int_scratch)?;
    out.reserve(int_scratch.len());
    for &office_id in int_scratch.iter() {
        push_one_v2_id(office_id, office_idx_by_dict_id, out)?;
    }
    Ok(())
}

#[inline]
fn push_one_v2_id(
    office_id: i32,
    office_idx_by_dict_id: &[u32],
    out: &mut Vec<u32>,
) -> Result<(), &'static str> {
    if office_id <= 0 {
        return Err("invalid office_id in network_slice_ref office_ids array");
    }
    let office_idx = office_idx_by_dict_id
        .get(office_id as usize)
        .copied()
        .unwrap_or(NO_OFFICE_IDX);
    if office_idx != NO_OFFICE_IDX {
        out.push(office_idx);
    }
    Ok(())
}

fn push_dense_v2_ids(
    elem_bytes: &[u8],
    count: usize,
    office_idx_by_dict_id: &[u32],
    out: &mut Vec<u32>,
) -> Result<(), &'static str> {
    out.reserve(count);
    let (chunks, _) = elem_bytes.as_chunks::<8>();
    for elem in chunks {
        if read_be_i32(elem, 0) != 4 {
            return Err("invalid PostgreSQL int4[] element payload");
        }
        let office_id = read_be_i32(elem, 4);
        push_one_v2_id(office_id, office_idx_by_dict_id, out)?;
    }
    Ok(())
}

fn decode_tax_full_tuple(
    buf: &[u8],
    pos: &mut usize,
    spec_ids: &mut SpecIdMap,
    tax_map: &mut TaxMap,
    int_scratch: &mut Vec<i32>,
    dense_scratch: &mut Vec<u16>,
) -> Result<bool, &'static str> {
    let Some(int_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(code_key) = require_non_null_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(arr_slice) = require_non_null_field(buf, pos)? else {
        return Ok(false);
    };
    decode_pg_int4_array(arr_slice, int_scratch)?;
    dense_scratch.clear();
    for &spec_id in int_scratch.iter() {
        dense_scratch.push(spec_ids.intern(spec_id)?);
    }
    if let Some(int_bytes) = int_opt {
        if int_bytes.len() != 4 {
            return Err("expected 4-byte int_code in full tax_map COPY stream");
        }
        tax_map.insert_codes(read_be_i32(int_bytes, 0), dense_scratch);
    }
    tax_map.insert_code_key(code_key, dense_scratch)?;
    Ok(true)
}

fn decode_npi_tax_tuple(
    buf: &[u8],
    pos: &mut usize,
    tax_map: &TaxMap,
    npis: &NpiDict,
    entries: &mut Vec<u64>,
) -> Result<bool, &'static str> {
    let Some(npi) = require_i64_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(code_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(is_primary) = require_bool_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(npi_idx) = npis.lookup(npi)? else {
        return Ok(true);
    };
    let Some(code_raw) = code_opt else {
        return Ok(true);
    };
    let Some(code_idx) = tax_map.lookup_code_idx(pg_btrim_spaces(code_raw)) else {
        return Ok(true);
    };
    let packed = ((npi_idx as u64) << 32) | ((code_idx as u64) << 1) | u64::from(is_primary);
    entries.push(packed);
    Ok(true)
}

pub(super) fn decode_office_npi(
    npi_opt: Option<&[u8]>,
    npis: &mut NpiDict,
) -> Result<u32, &'static str> {
    let Some(slice) = npi_opt else {
        return Ok(NO_NPI);
    };
    if slice.len() != 8 {
        return Err("expected 8-byte effective_npi in office COPY stream");
    }
    npis.get_or_insert_unknown(read_be_i64(slice, 0))
}

pub(super) fn decode_office_addr(
    addr_opt: Option<&[u8]>,
    addrs: &mut AddrInterner,
) -> Result<u32, &'static str> {
    let Some(slice) = addr_opt else {
        return Ok(NO_ADDR);
    };
    if slice.len() != 16 {
        return Err("expected 16-byte address_key UUID in office COPY stream");
    }
    let mut uuid = [0u8; 16];
    uuid.copy_from_slice(slice);
    addrs.intern(uuid)
}

struct OfficeRawRefs<'a> {
    tax_map: &'a TaxMap,
    spec_sets: &'a mut SpecSetInterner,
    npis: &'a mut NpiDict,
    states: &'a mut StateDict,
    addrs: &'a mut AddrInterner,
    offices: &'a mut OfficeDict,
    int_scratch: &'a mut Vec<i32>,
    dense_scratch: &'a mut Vec<u16>,
}

fn decode_office_raw_tuple(
    buf: &[u8],
    pos: &mut usize,
    refs: &mut OfficeRawRefs<'_>,
) -> Result<bool, &'static str> {
    let Some(loc_key) = require_non_null_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(npi_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(addr_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(state_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(zip_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(postal_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(county_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(tax_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let state_idx = match state_opt {
        None => NO_STATE,
        Some(slice) => refs.states.intern(slice)?,
    };
    let attrs = OfficeAttrs {
        npi_idx: decode_office_npi(npi_opt, refs.npis)?,
        addr_idx: decode_office_addr(addr_opt, refs.addrs)?,
        any_spec_set: intern_office_tax_set(
            tax_opt,
            refs.tax_map,
            refs.spec_sets,
            refs.int_scratch,
            refs.dense_scratch,
        )?,
        zip5: parse_office_zip5(zip_opt, postal_opt),
        county_fips: county_opt
            .map(pg_btrim_spaces)
            .map(parse_five_digit_opt)
            .unwrap_or(NO_FIVE_DIGIT),
        state_idx,
    };
    refs.offices.insert(loc_key, attrs)?;
    Ok(true)
}

fn decode_po_text_tuple(
    buf: &[u8],
    pos: &mut usize,
    npis: &mut NpiDict,
    po_by_net: &mut FastHashMap<i32, Vec<u32>>,
) -> Result<bool, &'static str> {
    let Some(network_id) = require_i32_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(provider_opt) = next_field_slice(buf, pos)? else {
        return Ok(false);
    };
    let Some(provider_bytes) = provider_opt else {
        return Ok(true);
    };
    let Some(npi) = parse_po_npi_ascii(provider_bytes) else {
        return Ok(true);
    };
    if network_id <= 0 {
        return Err("invalid non-positive network_id in network stats stream");
    }
    let npi_idx = npis.get_or_insert_unknown(npi)?;
    let net_npis = po_by_net.entry(network_id).or_default();
    if net_npis.last() != Some(&npi_idx) {
        net_npis.push(npi_idx);
    }
    Ok(true)
}

pub(super) fn feed_fixed_width_tuples<F>(
    stream: &mut crate::fhir_typed_mapping::CopyStreamState,
    chunk: &[u8],
    expected_cols: i16,
    col_err: &'static str,
    mut decode_tuple: F,
) -> Result<(), &'static str>
where
    F: FnMut(&[u8], &mut usize) -> Result<bool, &'static str>,
{
    stream.feed(chunk, |buf, pos, eof| {
        while !*eof {
            if buf.len() - *pos < 2 {
                break;
            }
            let start = *pos;
            let field_count = read_be_i16(buf, start);
            if field_count == -1 {
                *pos += 2;
                *eof = true;
                break;
            }
            if field_count != expected_cols {
                return Err(col_err);
            }
            *pos += 2;
            if !decode_tuple(buf, pos)? {
                *pos = start;
                break;
            }
        }
        Ok(())
    })
}

impl NetworkStatsAggregator {
    pub fn feed_tax_full_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.tax_stream.is_started() {
            return Err("cannot mix legacy and direct tax_map COPY streams");
        }
        if self.npi_refs_finalized {
            return Err("tax_map COPY stream fed after finalize_npi_refs");
        }
        self.uses_direct_mode = true;
        let spec_ids = &mut self.spec_ids;
        let tax_map = &mut self.tax_map;
        let int_scratch = &mut self.int_scratch;
        let dense_scratch = &mut self.dense_scratch;
        feed_fixed_width_tuples(
            &mut self.tax_full_stream,
            chunk,
            3,
            "expected 3 columns in full tax_map COPY stream",
            |buf, pos| {
                decode_tax_full_tuple(buf, pos, spec_ids, tax_map, int_scratch, dense_scratch)
            },
        )
    }

    pub(crate) fn require_direct_office_complete(&self) -> Result<(), &'static str> {
        if self.office_raw_stream.require_complete().is_ok()
            || self.office_raw_v2_stream.require_complete().is_ok()
            || self.office_indexed_v2_stream.require_complete().is_ok()
        {
            return Ok(());
        }
        Err("direct office COPY stream must complete before dependent streams")
    }

    pub fn feed_office_raw_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.office_stream.is_started() {
            return Err("cannot mix legacy and direct office COPY streams");
        }
        if self.office_raw_v2_stream.is_started() || self.office_indexed_v2_stream.is_started() {
            return Err("cannot mix v1 and v2 raw office COPY streams");
        }
        if self.npi_refs_finalized {
            return Err("raw office COPY stream fed after finalize_npi_refs");
        }
        self.tax_full_stream.require_complete()?;
        self.uses_direct_mode = true;
        let mut refs = OfficeRawRefs {
            tax_map: &self.tax_map,
            spec_sets: &mut self.spec_sets,
            npis: &mut self.npis,
            states: &mut self.states,
            addrs: &mut self.addrs,
            offices: &mut self.offices,
            int_scratch: &mut self.int_scratch,
            dense_scratch: &mut self.dense_scratch,
        };
        feed_fixed_width_tuples(
            &mut self.office_raw_stream,
            chunk,
            8,
            "expected 8 columns in raw office COPY stream",
            |buf, pos| decode_office_raw_tuple(buf, pos, &mut refs),
        )?;
        if self.office_raw_stream.require_complete().is_ok() {
            self.addrs.clear();
            self.tax_map.clear_int_codes();
        }
        Ok(())
    }

    pub fn feed_po_text_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.po_stream.is_started() {
            return Err("cannot mix legacy and direct provider_only COPY streams");
        }
        if self.po_finalized {
            return Err("provider_only text COPY stream fed after finalize_po_inputs");
        }
        if self.npi_refs_finalized {
            return Err("provider_only text COPY stream fed after finalize_npi_refs");
        }
        self.uses_direct_mode = true;
        let npis = &mut self.npis;
        let po_by_net = &mut self.po_by_net;
        feed_fixed_width_tuples(
            &mut self.po_text_stream,
            chunk,
            2,
            "expected 2 columns in provider_only text COPY stream",
            |buf, pos| decode_po_text_tuple(buf, pos, npis, po_by_net),
        )
    }

    pub fn finalize_po_inner(&mut self) -> Result<Vec<(i32, i64)>, &'static str> {
        self.require_not_finished()?;
        if self.po_finalized {
            return Err("finalize_po_inputs already called");
        }
        self.po_text_stream.require_complete()?;
        let mut nets_list: Vec<(i32, Vec<u32>)> =
            std::mem::take(&mut self.po_by_net).into_iter().collect();
        nets_list.sort_unstable_by_key(|(net_id, _)| *net_id);
        nets_list.par_iter_mut().for_each(|(_, npis_vec)| {
            npis_vec.sort_unstable();
            npis_vec.dedup();
            npis_vec.shrink_to_fit();
        });
        let counts: Vec<(i32, i64)> = nets_list
            .iter()
            .map(|(net_id, npis_vec)| (*net_id, npis_vec.len() as i64))
            .collect();
        self.po_nets_sorted = nets_list;
        self.po_finalized = true;
        Ok(counts)
    }

    pub fn distinct_npi_count_inner(&self) -> usize {
        self.npis.len()
    }

    pub fn feed_npi_entity_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.npi_stream.is_started() {
            return Err("cannot mix legacy and direct NPI COPY streams");
        }
        if self.npi_refs_finalized {
            return Err("npi_entity COPY stream fed after finalize_npi_refs");
        }
        self.require_direct_office_complete()?;
        self.uses_direct_mode = true;
        let npis = &mut self.npis;
        feed_fixed_width_tuples(
            &mut self.npi_entity_stream,
            chunk,
            2,
            "expected 2 columns in npi_entity COPY stream",
            |buf, pos| {
                let Some(npi) = require_i64_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(entity_raw) = require_i16_field(buf, pos)? else {
                    return Ok(false);
                };
                if !(0..=2).contains(&entity_raw) {
                    return Err("invalid entity_type in npi_entity COPY stream");
                }
                npis.update_known_entity(npi, entity_raw as u8)?;
                Ok(true)
            },
        )
    }

    pub fn feed_npi_tax_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.npi_stream.is_started() {
            return Err("cannot mix legacy and direct NPI COPY streams");
        }
        if self.npi_tax_raw_stream.is_started() {
            return Err("cannot mix boolean and raw npi_tax COPY streams");
        }
        if self.npi_tax_primary_stream.is_started()
            || self.npi_tax_nonprimary_po_stream.is_started()
        {
            return Err("cannot mix full and split npi_tax COPY streams");
        }
        self.tax_full_stream.require_complete()?;
        self.require_direct_office_complete()?;
        if !self.unknown_geo_tax_codes.is_empty() {
            return Err("missing geo fallback taxonomy codes must be applied before npi_tax");
        }
        if self.npi_refs_finalized {
            return Err("npi_tax COPY stream fed after finalize_npi_refs");
        }
        self.uses_direct_mode = true;
        let tax_map = &self.tax_map;
        let npis = &self.npis;
        let entries = &mut self.npi_tax_entries;
        feed_fixed_width_tuples(
            &mut self.npi_tax_stream,
            chunk,
            3,
            "expected 3 columns in npi_tax COPY stream",
            |buf, pos| decode_npi_tax_tuple(buf, pos, tax_map, npis, entries),
        )
    }

    pub fn finalize_npi_refs_inner(&mut self) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.npi_refs_finalized {
            return Err("finalize_npi_refs already called");
        }
        self.tax_full_stream.require_complete()?;
        self.require_direct_office_complete()?;
        if !self.unknown_geo_tax_codes.is_empty() {
            return Err(
                "missing geo fallback taxonomy codes must be applied before finalize_npi_refs",
            );
        }
        if self.npi_entity_stream.is_started() || self.npi_entity_stream.is_failed() {
            self.npi_entity_stream.require_complete()?;
        }
        if self.npi_tax_stream.is_started() || self.npi_tax_stream.is_failed() {
            self.npi_tax_stream.require_complete()?;
        }
        if self.npi_tax_raw_stream.is_started() || self.npi_tax_raw_stream.is_failed() {
            self.npi_tax_raw_stream.require_complete()?;
        }
        self.require_split_npi_tax_streams_ready()?;
        let mut entries = std::mem::take(&mut self.npi_tax_entries);
        entries.par_sort_unstable();
        entries.dedup();
        let mut any_buf = Vec::new();
        let mut prim_buf = Vec::new();
        let mut cursor = 0usize;
        while cursor < entries.len() {
            let npi_idx = (entries[cursor] >> 32) as u32;
            any_buf.clear();
            prim_buf.clear();
            while cursor < entries.len() && ((entries[cursor] >> 32) as u32) == npi_idx {
                let low = (entries[cursor] & 0xFFFF_FFFF) as u32;
                let specs = self.tax_map.code_specs(low >> 1);
                any_buf.extend_from_slice(specs);
                if (low & 1) != 0 {
                    prim_buf.extend_from_slice(specs);
                }
                cursor += 1;
            }
            any_buf.sort_unstable();
            any_buf.dedup();
            let any_set = self.spec_sets.intern_sorted_unique(&any_buf)?;
            let prim_set = intern_optional_sorted(&mut prim_buf, &mut self.spec_sets)?;
            self.npis.set_spec_sets(npi_idx, any_set, prim_set);
        }
        self.tax_map.clear();
        self.spec_sets.drop_lookup_index();
        self.npis.drop_lookup_index();
        self.npi_refs_finalized = true;
        Ok(())
    }

    pub fn load_po_batch_inner(
        &mut self,
        min_net_id: i32,
        max_net_id: i32,
    ) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if !self.po_finalized {
            return Err("finalize_po_inputs must complete before load_po_batch");
        }
        if self.uses_direct_mode && !self.npi_refs_finalized {
            return Err("finalize_npi_refs must complete before load_po_batch");
        }
        if min_net_id > max_net_id {
            return Err("invalid inverted PO batch network_id range");
        }
        let lo = self
            .po_nets_sorted
            .partition_point(|(net_id, _)| *net_id < min_net_id);
        let hi = self
            .po_nets_sorted
            .partition_point(|(net_id, _)| *net_id <= max_net_id);
        // Validate the whole slice before mutating any state so rejected ranges stay atomic.
        for (_, npis_vec) in &self.po_nets_sorted[lo..hi] {
            if npis_vec.is_empty() {
                return Err("overlapping or duplicate PO batch range");
            }
        }
        for (net_id, npis_vec) in &mut self.po_nets_sorted[lo..hi] {
            let owned = std::mem::take(npis_vec);
            debug_assert!(owned.windows(2).all(|w| w[0] < w[1]));
            let net_idx = self.nets.intern(*net_id)?;
            let slot = ensure_net_slot(&mut self.po_by_net_idx, net_idx);
            if slot.is_empty() {
                *slot = owned;
            } else {
                slot.extend_from_slice(&owned);
                self.po_needs_sort = true;
            }
        }
        Ok(())
    }

    pub fn remaining_po_entries_inner(&self) -> usize {
        self.po_nets_sorted
            .iter()
            .map(|(_, npis_vec)| npis_vec.len())
            .sum()
    }
}

fn intern_optional_sorted(
    buf: &mut Vec<u16>,
    spec_sets: &mut SpecSetInterner,
) -> Result<u32, &'static str> {
    if buf.is_empty() {
        return Ok(EMPTY_SPEC_SET);
    }
    buf.sort_unstable();
    buf.dedup();
    spec_sets.intern_sorted_unique(buf)
}
