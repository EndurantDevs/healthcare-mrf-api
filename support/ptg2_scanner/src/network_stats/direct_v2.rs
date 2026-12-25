// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Single-pass raw office v2 streaming, deferred fallback taxonomy resolution, and raw NPI tax parsing.

use super::dict::{
    parse_five_digit_opt, parse_office_zip5, pg_btrim_spaces, AddrInterner, NpiDict, OfficeAttrs,
    OfficeDict, SpecSetInterner, StateDict, TaxMap, EMPTY_SPEC_SET, NO_FIVE_DIGIT, NO_STATE,
};
use super::direct::{
    decode_office_addr, decode_office_npi, decode_pg_int4_array, feed_fixed_width_tuples,
    require_bool_field,
};
use super::state_code::{canonical_us_state_code, parse_primary_taxonomy_switch};
use super::NetworkStatsAggregator;
use crate::fhir_typed_mapping::{next_field_slice, require_i64_field, FastHashMap};

fn decode_npi_tax_raw_tuple(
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
    let Some(switch_opt) = next_field_slice(buf, pos)? else {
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
    let is_primary = switch_opt.is_some_and(parse_primary_taxonomy_switch);
    let packed = ((npi_idx as u64) << 32) | ((code_idx as u64) << 1) | u64::from(is_primary);
    entries.push(packed);
    Ok(true)
}

struct OfficeRawV2Refs<'a> {
    tax_map: &'a TaxMap,
    spec_sets: &'a mut SpecSetInterner,
    npis: &'a mut NpiDict,
    states: &'a mut StateDict,
    addrs: &'a mut AddrInterner,
    offices: &'a mut OfficeDict,
    unknown_geo_tax_codes: &'a mut FastHashMap<i32, ()>,
    pending_fallback_office_codes: &'a mut Vec<(u32, i32)>,
    int_scratch: &'a mut Vec<i32>,
    dense_scratch: &'a mut Vec<u16>,
}

pub(super) fn record_non_office_unknown_codes(
    tax_opt: Option<&[u8]>,
    tax_map: &TaxMap,
    int_scratch: &mut Vec<i32>,
    unknown_geo_tax_codes: &mut FastHashMap<i32, ()>,
) -> Result<(), &'static str> {
    let Some(slice) = tax_opt else {
        return Ok(());
    };
    decode_pg_int4_array(slice, int_scratch)?;
    for &raw_code in int_scratch.iter() {
        if raw_code != 0 && tax_map.get(raw_code).is_none() {
            unknown_geo_tax_codes.insert(raw_code, ());
        }
    }
    Ok(())
}

pub(super) fn intern_known_office_tax_set(
    tax_opt: Option<&[u8]>,
    tax_map: &TaxMap,
    spec_sets: &mut SpecSetInterner,
    int_scratch: &mut Vec<i32>,
    dense_scratch: &mut Vec<u16>,
) -> Result<(u32, bool), &'static str> {
    let Some(slice) = tax_opt else {
        return Ok((EMPTY_SPEC_SET, false));
    };
    decode_pg_int4_array(slice, int_scratch)?;
    dense_scratch.clear();
    let mut has_unknown = false;
    for &raw_code in int_scratch.iter() {
        if raw_code == 0 {
            continue;
        }
        if let Some(mapped) = tax_map.get(raw_code) {
            dense_scratch.extend_from_slice(mapped);
        } else {
            has_unknown = true;
        }
    }
    if dense_scratch.is_empty() {
        return Ok((EMPTY_SPEC_SET, has_unknown));
    }
    dense_scratch.sort_unstable();
    dense_scratch.dedup();
    Ok((spec_sets.intern_sorted_unique(dense_scratch)?, has_unknown))
}

fn decode_office_raw_v2_tuple(
    buf: &[u8],
    pos: &mut usize,
    refs: &mut OfficeRawV2Refs<'_>,
) -> Result<bool, &'static str> {
    let Some(is_office_type) = require_bool_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(loc_key_opt) = next_field_slice(buf, pos)? else {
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
    if !is_office_type {
        record_non_office_unknown_codes(
            tax_opt,
            refs.tax_map,
            refs.int_scratch,
            refs.unknown_geo_tax_codes,
        )?;
        return Ok(true);
    }
    let Some(loc_key) = loc_key_opt else {
        return Err("unexpected NULL location_key for office row in raw office v2 COPY stream");
    };
    let state_idx = match state_opt.and_then(canonical_us_state_code) {
        None => NO_STATE,
        Some(code) => refs.states.intern(code)?,
    };
    let (any_spec_set, has_unknown) = intern_known_office_tax_set(
        tax_opt,
        refs.tax_map,
        refs.spec_sets,
        refs.int_scratch,
        refs.dense_scratch,
    )?;
    let attrs = OfficeAttrs {
        npi_idx: decode_office_npi(npi_opt, refs.npis)?,
        addr_idx: decode_office_addr(addr_opt, refs.addrs)?,
        any_spec_set,
        zip5: parse_office_zip5(zip_opt, postal_opt),
        county_fips: county_opt
            .map(pg_btrim_spaces)
            .map(parse_five_digit_opt)
            .unwrap_or(NO_FIVE_DIGIT),
        state_idx,
    };
    let office_idx = refs.offices.insert(loc_key, attrs)?;
    if has_unknown {
        for &raw_code in refs.int_scratch.iter() {
            if raw_code != 0 && refs.tax_map.get(raw_code).is_none() {
                refs.unknown_geo_tax_codes.insert(raw_code, ());
                refs.pending_fallback_office_codes
                    .push((office_idx, raw_code));
            }
        }
    }
    Ok(true)
}

impl NetworkStatsAggregator {
    pub fn feed_office_raw_v2_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.office_stream.is_started() {
            return Err("cannot mix legacy and direct office COPY streams");
        }
        if self.office_raw_stream.is_started() || self.office_indexed_v2_stream.is_started() {
            return Err("cannot mix v1 and v2 raw office COPY streams");
        }
        if self.npi_refs_finalized {
            return Err("raw office v2 COPY stream fed after finalize_npi_refs");
        }
        if self.fallback_tax_applied {
            return Err("raw office v2 COPY stream fed after apply_fallback_tax_specs");
        }
        self.tax_full_stream.require_complete()?;
        self.uses_direct_mode = true;
        let mut refs = OfficeRawV2Refs {
            tax_map: &self.tax_map,
            spec_sets: &mut self.spec_sets,
            npis: &mut self.npis,
            states: &mut self.states,
            addrs: &mut self.addrs,
            offices: &mut self.offices,
            unknown_geo_tax_codes: &mut self.unknown_geo_tax_codes,
            pending_fallback_office_codes: &mut self.pending_fallback_office_codes,
            int_scratch: &mut self.int_scratch,
            dense_scratch: &mut self.dense_scratch,
        };
        feed_fixed_width_tuples(
            &mut self.office_raw_v2_stream,
            chunk,
            9,
            "expected 9 columns in raw office v2 COPY stream",
            |buf, pos| decode_office_raw_v2_tuple(buf, pos, &mut refs),
        )?;
        if self.office_raw_v2_stream.require_complete().is_ok() {
            self.addrs.clear();
            self.tax_map.clear_int_codes();
        }
        Ok(())
    }

    pub fn missing_geo_tax_codes_inner(&self) -> Result<Vec<i32>, &'static str> {
        self.require_not_finished()?;
        self.require_v2_office_stream_complete()?;
        if self.fallback_tax_applied {
            return Err("fallback taxonomy specs already applied");
        }
        let mut codes: Vec<i32> = self.unknown_geo_tax_codes.keys().copied().collect();
        codes.sort_unstable();
        Ok(codes)
    }

    pub fn apply_fallback_tax_specs_inner(
        &mut self,
        pairs: &[(i32, i32)],
    ) -> Result<(), &'static str> {
        self.require_not_finished()?;
        self.require_v2_office_stream_complete()?;
        if self.npi_refs_finalized {
            return Err("apply_fallback_tax_specs called after finalize_npi_refs");
        }
        if self.fallback_tax_applied {
            return Err("apply_fallback_tax_specs already called");
        }
        if self.npi_tax_stream.is_started()
            || self.npi_tax_raw_stream.is_started()
            || self.npi_tax_primary_stream.is_started()
            || self.npi_tax_nonprimary_po_stream.is_started()
        {
            return Err("apply_fallback_tax_specs must run before npi_tax COPY stream");
        }
        // Validate the full fallback table before mutating tax_map or office sets.
        let mut seen_codes: FastHashMap<i32, i32> = FastHashMap::default();
        for &(code_int, spec_id) in pairs {
            if code_int == 0 {
                return Err("invalid zero taxonomy code in fallback specs");
            }
            if spec_id <= 0 {
                return Err("invalid non-positive specialty_id in fallback specs");
            }
            if seen_codes.insert(code_int, spec_id).is_some() {
                return Err("duplicate taxonomy code in fallback specs");
            }
            let code_key = code_int.to_string();
            if self.tax_map.lookup_code_idx(code_key.as_bytes()).is_some() {
                return Err("duplicate code_key in tax_map COPY stream");
            }
        }
        for &missing_code in self.unknown_geo_tax_codes.keys() {
            if !seen_codes.contains_key(&missing_code) {
                return Err("missing fallback specialty_id for unknown geo taxonomy code");
            }
        }
        let mut dense_by_code: FastHashMap<i32, u16> = FastHashMap::default();
        for &(code_int, spec_id) in pairs {
            let dense = self.spec_ids.intern(spec_id)?;
            let code_key = code_int.to_string();
            self.tax_map
                .insert_code_key(code_key.as_bytes(), &[dense])?;
            dense_by_code.insert(code_int, dense);
        }
        self.patch_pending_fallback_offices(&dense_by_code)?;
        self.unknown_geo_tax_codes.clear();
        self.fallback_tax_applied = true;
        Ok(())
    }

    fn patch_pending_fallback_offices(
        &mut self,
        dense_by_code: &FastHashMap<i32, u16>,
    ) -> Result<(), &'static str> {
        let pending = std::mem::take(&mut self.pending_fallback_office_codes);
        debug_assert!(pending.windows(2).all(|w| w[0].0 <= w[1].0));
        let mut cursor = 0usize;
        while cursor < pending.len() {
            let office_idx = pending[cursor].0;
            self.dense_scratch.clear();
            self.dense_scratch.extend_from_slice(
                self.spec_sets
                    .slice(self.offices.attrs(office_idx).any_spec_set),
            );
            while cursor < pending.len() && pending[cursor].0 == office_idx {
                if let Some(&dense) = dense_by_code.get(&pending[cursor].1) {
                    self.dense_scratch.push(dense);
                }
                cursor += 1;
            }
            self.dense_scratch.sort_unstable();
            self.dense_scratch.dedup();
            let new_set = self.spec_sets.intern_sorted_unique(&self.dense_scratch)?;
            self.offices.set_any_spec_set(office_idx, new_set);
        }
        Ok(())
    }

    pub fn feed_npi_tax_raw_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.npi_stream.is_started() {
            return Err("cannot mix legacy and direct NPI COPY streams");
        }
        if self.npi_tax_stream.is_started() {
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
            return Err("npi_tax_raw COPY stream fed after finalize_npi_refs");
        }
        self.uses_direct_mode = true;
        let tax_map = &self.tax_map;
        let npis = &self.npis;
        let entries = &mut self.npi_tax_entries;
        feed_fixed_width_tuples(
            &mut self.npi_tax_raw_stream,
            chunk,
            3,
            "expected 3 columns in npi_tax_raw COPY stream",
            |buf, pos| decode_npi_tax_raw_tuple(buf, pos, tax_map, npis, entries),
        )
    }
}
