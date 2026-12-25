// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Single-pass indexed office v2 streaming, split primary/PO NPI taxonomy ingestion, and arena pre-sizing.

use super::dict::{
    parse_five_digit_opt, parse_office_zip5, pg_btrim_spaces, AddrInterner, NpiDict, OfficeAttrs,
    OfficeDict, SpecSetInterner, StateDict, TaxMap, NO_FIVE_DIGIT, NO_STATE,
};
use super::direct::{
    decode_office_addr, decode_office_npi, decode_v2_office_ids_into_net, feed_fixed_width_tuples,
    require_bool_field,
};
use super::direct_v2::{intern_known_office_tax_set, record_non_office_unknown_codes};
use super::state_code::canonical_us_state_code;
use super::{ensure_net_slot, NetworkStatsAggregator, NO_OFFICE_IDX};
use crate::fhir_typed_mapping::{
    next_field_slice, read_be_i16, read_be_i32, require_i32_field, require_i64_field,
    require_non_null_field, FastHashMap,
};
use rayon::prelude::*;

const MAX_RESERVE_OFFICES: usize = 64_000_000;
const MAX_RESERVE_NPIS: usize = 32_000_000;
const MAX_RESERVE_NET_EDGES: usize = 64_000_000;
pub(crate) const MAX_RESERVE_TOTAL_EDGES: usize = 128_000_000;
const MAX_INDEXED_OFFICE_ID: i32 = 128_000_000;

pub(crate) fn apply_edge_reserve_hint(
    network_id: i32,
    net_edges: &mut Vec<u32>,
    hints: &mut FastHashMap<i32, u32>,
    budget_remaining: &mut usize,
) {
    let Some(hint) = hints.remove(&network_id) else {
        return;
    };
    let want = (hint as usize).saturating_sub(net_edges.capacity());
    let grant = want.min(*budget_remaining);
    if grant > 0 {
        net_edges.reserve(grant);
        *budget_remaining -= grant;
    }
}

struct OfficeIndexedV2Refs<'a> {
    tax_map: &'a TaxMap,
    spec_sets: &'a mut SpecSetInterner,
    npis: &'a mut NpiDict,
    states: &'a mut StateDict,
    addrs: &'a mut AddrInterner,
    offices: &'a mut OfficeDict,
    office_idx_by_dict_id: &'a mut Vec<u32>,
    unknown_geo_tax_codes: &'a mut FastHashMap<i32, ()>,
    pending_fallback_office_codes: &'a mut Vec<(u32, i32)>,
    int_scratch: &'a mut Vec<i32>,
    dense_scratch: &'a mut Vec<u16>,
}

fn decode_office_id_opt(office_id_opt: Option<&[u8]>) -> Result<Option<usize>, &'static str> {
    let Some(bytes) = office_id_opt else {
        return Ok(None);
    };
    if bytes.len() != 4 {
        return Err("expected 4-byte office_id in indexed office v2 COPY stream");
    }
    let office_id = read_be_i32(bytes, 0);
    if office_id <= 0 || office_id > MAX_INDEXED_OFFICE_ID {
        return Err("invalid office_id in indexed office v2 COPY stream");
    }
    Ok(Some(office_id as usize))
}

fn decode_office_indexed_v2_tuple(
    buf: &[u8],
    pos: &mut usize,
    refs: &mut OfficeIndexedV2Refs<'_>,
) -> Result<bool, &'static str> {
    let Some(is_office_type) = require_bool_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(office_id_opt) = next_field_slice(buf, pos)? else {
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
    let slot_opt = decode_office_id_opt(office_id_opt)?;
    if !is_office_type || slot_opt.is_none() {
        record_non_office_unknown_codes(
            tax_opt,
            refs.tax_map,
            refs.int_scratch,
            refs.unknown_geo_tax_codes,
        )?;
        return Ok(true);
    }
    let slot = slot_opt.unwrap();
    if slot < refs.office_idx_by_dict_id.len() && refs.office_idx_by_dict_id[slot] != NO_OFFICE_IDX
    {
        return Err("duplicate office_id in indexed office v2 COPY stream");
    }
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
    let office_idx = refs.offices.push_unkeyed(attrs)?;
    if slot >= refs.office_idx_by_dict_id.len() {
        refs.office_idx_by_dict_id.resize(slot + 1, NO_OFFICE_IDX);
    }
    refs.office_idx_by_dict_id[slot] = office_idx;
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

fn decode_npi_tax_2col_tuple(
    buf: &[u8],
    pos: &mut usize,
    tax_map: &TaxMap,
    npis: &NpiDict,
    entries: &mut Vec<u64>,
    is_primary: bool,
) -> Result<bool, &'static str> {
    let Some(npi) = require_i64_field(buf, pos)? else {
        return Ok(false);
    };
    let Some(code_opt) = next_field_slice(buf, pos)? else {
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

impl NetworkStatsAggregator {
    pub(crate) fn require_v2_office_stream_complete(&self) -> Result<(), &'static str> {
        if self.office_raw_v2_stream.require_complete().is_ok()
            || self.office_indexed_v2_stream.require_complete().is_ok()
        {
            return Ok(());
        }
        Err("v2 office COPY stream must complete before fallback taxonomy resolution")
    }

    pub(crate) fn require_split_npi_tax_streams_ready(&self) -> Result<(), &'static str> {
        let primary_touched =
            self.npi_tax_primary_stream.is_started() || self.npi_tax_primary_stream.is_failed();
        let nonprimary_touched = self.npi_tax_nonprimary_po_stream.is_started()
            || self.npi_tax_nonprimary_po_stream.is_failed();
        if primary_touched {
            self.npi_tax_primary_stream.require_complete()?;
        }
        if nonprimary_touched {
            self.npi_tax_nonprimary_po_stream.require_complete()?;
        }
        if nonprimary_touched && !primary_touched {
            return Err("npi_tax_primary COPY stream required alongside npi_tax_nonprimary_po");
        }
        if primary_touched && !self.po_nets_sorted.is_empty() && !nonprimary_touched {
            return Err("npi_tax_nonprimary_po COPY stream required when provider-only NPIs exist");
        }
        Ok(())
    }

    pub fn reserve_capacities_inner(
        &mut self,
        estimated_offices: usize,
        estimated_npis: usize,
        keyed: bool,
    ) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let offices_cap = estimated_offices.min(MAX_RESERVE_OFFICES);
        let npis_cap = estimated_npis.min(MAX_RESERVE_NPIS);
        if offices_cap > 0 {
            if keyed {
                self.offices.reserve_keyed(offices_cap);
            } else {
                self.offices.reserve_attrs(offices_cap);
            }
            self.office_idx_by_dict_id
                .reserve(offices_cap.saturating_add(1));
            if !self.npi_refs_finalized
                && !self.office_stream.is_started()
                && !self.office_raw_stream.is_started()
                && !self.office_raw_v2_stream.is_started()
                && !self.office_indexed_v2_stream.is_started()
            {
                self.addrs.reserve((offices_cap / 2).max(1));
            }
        }
        if npis_cap > 0 {
            self.npis.reserve(npis_cap);
        }
        Ok(())
    }

    pub fn reserve_network_edges_inner(
        &mut self,
        pairs: &[(i32, i64)],
    ) -> Result<(), &'static str> {
        self.require_not_finished()?;
        // Validate all positive-count network IDs atomically before mutating hints.
        for &(network_id, edge_count) in pairs {
            if edge_count > 0 && network_id <= 0 {
                return Err("invalid non-positive network_id in network stats stream");
            }
        }
        for &(network_id, edge_count) in pairs {
            if edge_count <= 0 {
                continue;
            }
            let capped = usize::try_from(edge_count)
                .unwrap_or(MAX_RESERVE_NET_EDGES)
                .min(MAX_RESERVE_NET_EDGES) as u32;
            let entry = self.edge_reserve_hints.entry(network_id).or_insert(0);
            if capped > *entry {
                *entry = capped;
            }
        }
        Ok(())
    }

    pub fn feed_office_indexed_v2_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.uses_v1_slices {
            return Err("cannot mix indexed office v2 stream with v1 slice streams");
        }
        if self.office_stream.is_started()
            || self.office_raw_stream.is_started()
            || self.office_raw_v2_stream.is_started()
            || self.dict_stream.is_started()
        {
            return Err("cannot mix indexed office v2 stream with other office or dict streams");
        }
        if self.npi_refs_finalized {
            return Err("indexed office v2 COPY stream fed after finalize_npi_refs");
        }
        if self.fallback_tax_applied {
            return Err("indexed office v2 COPY stream fed after apply_fallback_tax_specs");
        }
        self.tax_full_stream.require_complete()?;
        self.uses_direct_mode = true;
        self.uses_v2_slices = true;
        self.uses_indexed_v2_offices = true;
        if !self.offices.is_key_index_dropped() {
            self.offices.drop_key_index();
        }
        let mut refs = OfficeIndexedV2Refs {
            tax_map: &self.tax_map,
            spec_sets: &mut self.spec_sets,
            npis: &mut self.npis,
            states: &mut self.states,
            addrs: &mut self.addrs,
            offices: &mut self.offices,
            office_idx_by_dict_id: &mut self.office_idx_by_dict_id,
            unknown_geo_tax_codes: &mut self.unknown_geo_tax_codes,
            pending_fallback_office_codes: &mut self.pending_fallback_office_codes,
            int_scratch: &mut self.int_scratch,
            dense_scratch: &mut self.dense_scratch,
        };
        feed_fixed_width_tuples(
            &mut self.office_indexed_v2_stream,
            chunk,
            9,
            "expected 9 columns in indexed office v2 COPY stream",
            |buf, pos| decode_office_indexed_v2_tuple(buf, pos, &mut refs),
        )?;
        if self.office_indexed_v2_stream.require_complete().is_ok() {
            self.addrs.clear();
            self.tax_map.clear_int_codes();
        }
        Ok(())
    }

    pub fn distinct_npis_sorted_inner(&self) -> Result<Vec<i64>, &'static str> {
        self.require_not_finished()?;
        if self.npis.is_lookup_dropped() {
            return Err("NPI lookup index already dropped");
        }
        let mut out = self.npis.raw_npis().to_vec();
        out.par_sort_unstable();
        Ok(out)
    }

    pub fn distinct_po_npis_sorted_inner(&self) -> Result<Vec<i64>, &'static str> {
        self.require_not_finished()?;
        if self.npis.is_lookup_dropped() {
            return Err("NPI lookup index already dropped");
        }
        if self.po_stream.is_started() || !self.po_by_net_idx.is_empty() {
            return Err("cannot query distinct PO NPIs with legacy or already-loaded PO batches");
        }
        if !self.po_text_stream.is_started() && !self.po_text_stream.is_failed() {
            return Ok(Vec::new());
        }
        if !self.po_finalized {
            return Err("finalize_po_inputs must complete before distinct_po_npis_sorted");
        }
        let mut seen = vec![0u8; self.npis.len()];
        let mut out = Vec::new();
        for (_, npis_vec) in &self.po_nets_sorted {
            for &npi_idx in npis_vec {
                let slot = npi_idx as usize;
                if seen[slot] == 0 {
                    seen[slot] = 1;
                    out.push(self.npis.raw_npi(npi_idx));
                }
            }
        }
        out.par_sort_unstable();
        Ok(out)
    }

    fn require_split_npi_tax_allowed(&self) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.npi_stream.is_started() || self.po_stream.is_started() {
            return Err("cannot mix legacy and direct NPI COPY streams");
        }
        if self.npi_tax_stream.is_started() || self.npi_tax_raw_stream.is_started() {
            return Err("cannot mix full and split npi_tax COPY streams");
        }
        self.tax_full_stream.require_complete()?;
        self.require_direct_office_complete()?;
        if !self.unknown_geo_tax_codes.is_empty() {
            return Err("missing geo fallback taxonomy codes must be applied before npi_tax");
        }
        if self.npi_refs_finalized {
            return Err("split npi_tax COPY stream fed after finalize_npi_refs");
        }
        if (self.po_text_stream.is_started() || self.po_text_stream.is_failed())
            && !self.po_finalized
        {
            return Err("finalize_po_inputs must complete before split npi_tax COPY stream");
        }
        Ok(())
    }

    pub fn feed_npi_tax_primary_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_split_npi_tax_allowed()?;
        self.uses_direct_mode = true;
        let tax_map = &self.tax_map;
        let npis = &self.npis;
        let entries = &mut self.npi_tax_entries;
        feed_fixed_width_tuples(
            &mut self.npi_tax_primary_stream,
            chunk,
            2,
            "expected 2 columns in npi_tax_primary COPY stream",
            |buf, pos| decode_npi_tax_2col_tuple(buf, pos, tax_map, npis, entries, true),
        )
    }

    pub fn feed_slice_v2_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.uses_v1_slices {
            return Err("cannot mix v2 slice stream with v1 slice streams");
        }
        self.uses_v2_slices = true;
        let nets = &mut self.nets;
        let office_idx_by_dict_id = &self.office_idx_by_dict_id;
        let edges_by_net = &mut self.edges_by_net;
        let edge_reserve_hints = &mut self.edge_reserve_hints;
        let edge_reserve_budget = &mut self.edge_reserve_budget_remaining;
        let int_scratch = &mut self.int_scratch;
        self.slice_v2_stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 2 {
                    return Err("expected 2 columns in network_slice_ref v2 COPY stream");
                }
                *pos += 2;
                let Some(network_id) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(ids_raw) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let net_idx = nets.intern(network_id)?;
                let net_edges = ensure_net_slot(edges_by_net, net_idx);
                apply_edge_reserve_hint(
                    network_id,
                    net_edges,
                    edge_reserve_hints,
                    edge_reserve_budget,
                );
                decode_v2_office_ids_into_net(
                    ids_raw,
                    office_idx_by_dict_id,
                    net_edges,
                    int_scratch,
                )?;
            }
            Ok(())
        })
    }

    pub fn feed_npi_tax_nonprimary_po_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_split_npi_tax_allowed()?;
        self.uses_direct_mode = true;
        let tax_map = &self.tax_map;
        let npis = &self.npis;
        let entries = &mut self.npi_tax_entries;
        feed_fixed_width_tuples(
            &mut self.npi_tax_nonprimary_po_stream,
            chunk,
            2,
            "expected 2 columns in npi_tax_nonprimary_po COPY stream",
            |buf, pos| decode_npi_tax_2col_tuple(buf, pos, tax_map, npis, entries, false),
        )
    }
}
