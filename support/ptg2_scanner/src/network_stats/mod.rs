// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming PostgreSQL binary COPY aggregator for candidate network statistics.

mod aggregate;
mod dict;
mod encode;
#[cfg(test)]
mod tests;

#[cfg(feature = "python")]
use crate::fhir_typed_mapping::feed_py_chunk;
use crate::fhir_typed_mapping::{
    next_field_slice, parse_uuid_str, read_be_i16, read_be_i32, read_be_i64, require_i16_field,
    require_i32_field, require_i64_field, require_non_null_field, require_uuid_field,
    CopyStreamState, FastHashMap,
};
use aggregate::{aggregate_all_shards, AggregationContext};
use dict::{
    parse_five_digit_code, AddrInterner, NetDict, NpiDict, OfficeAttrs, OfficeDict, SliceKey,
    SliceNetMap, SpecIdMap, SpecSetInterner, StateDict, TaxMap, EMPTY_SPEC_SET, NO_ADDR,
    NO_FIVE_DIGIT, NO_NPI, NO_STATE, SHARD_COUNT,
};
pub use encode::StatsCopyOutputs;

const PG_INT4_OID: i32 = 23;
const NO_OFFICE_IDX: u32 = u32::MAX;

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

#[cfg_attr(feature = "python", pyo3::pyclass(module = "ptg2_address_canon"))]
pub struct NetworkStatsAggregator {
    artifact_by_uuid: FastHashMap<[u8; 16], u16>,
    artifact_count: usize,
    spec_ids: SpecIdMap,
    spec_sets: SpecSetInterner,
    tax_map: TaxMap,
    npis: NpiDict,
    states: StateDict,
    addrs: AddrInterner,
    offices: OfficeDict,
    office_idx_by_dict_id: Vec<u32>,
    nets: NetDict,
    slice_map: SliceNetMap,
    edge_shards: Vec<Vec<u64>>,
    po_shards: Vec<Vec<u64>>,
    tax_stream: CopyStreamState,
    npi_stream: CopyStreamState,
    office_stream: CopyStreamState,
    dict_stream: CopyStreamState,
    slice_ref_stream: CopyStreamState,
    slice_v2_stream: CopyStreamState,
    po_stream: CopyStreamState,
    edge_stream: CopyStreamState,
    active_artifact_idx: Option<u16>,
    uses_v2_slices: bool,
    int_scratch: Vec<i32>,
    dense_scratch: Vec<u16>,
    finished: bool,
}

impl NetworkStatsAggregator {
    pub fn new_inner(artifact_uuids: &[String]) -> Result<Self, &'static str> {
        if artifact_uuids.len() >= u16::MAX as usize {
            return Err("artifact candidate count exceeds u16 limit");
        }
        let mut artifact_by_uuid = FastHashMap::default();
        for (idx, text) in artifact_uuids.iter().enumerate() {
            let uuid = parse_uuid_str(text).ok_or("invalid artifact_candidate_id UUID")?;
            if artifact_by_uuid.insert(uuid, idx as u16).is_some() {
                return Err("duplicate artifact_candidate_id in NetworkStatsAggregator");
            }
        }
        Ok(Self {
            artifact_by_uuid,
            artifact_count: artifact_uuids.len(),
            spec_ids: SpecIdMap::default(),
            spec_sets: SpecSetInterner::new(),
            tax_map: TaxMap::default(),
            npis: NpiDict::default(),
            states: StateDict::default(),
            addrs: AddrInterner::default(),
            offices: OfficeDict::new(),
            office_idx_by_dict_id: Vec::new(),
            nets: NetDict::default(),
            slice_map: SliceNetMap::default(),
            edge_shards: (0..SHARD_COUNT).map(|_| Vec::new()).collect(),
            po_shards: (0..SHARD_COUNT).map(|_| Vec::new()).collect(),
            tax_stream: CopyStreamState::default(),
            npi_stream: CopyStreamState::default(),
            office_stream: CopyStreamState::default(),
            dict_stream: CopyStreamState::default(),
            slice_ref_stream: CopyStreamState::default(),
            slice_v2_stream: CopyStreamState::default(),
            po_stream: CopyStreamState::default(),
            edge_stream: CopyStreamState::default(),
            active_artifact_idx: None,
            uses_v2_slices: false,
            int_scratch: Vec::new(),
            dense_scratch: Vec::new(),
            finished: false,
        })
    }

    fn require_not_finished(&self) -> Result<(), &'static str> {
        if self.finished {
            return Err("NetworkStatsAggregator already finished");
        }
        Ok(())
    }

    pub fn feed_tax_map_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let spec_ids = &mut self.spec_ids;
        let tax_map = &mut self.tax_map;
        let int_scratch = &mut self.int_scratch;
        let dense_scratch = &mut self.dense_scratch;
        self.tax_stream.feed(chunk, |buf, pos, eof| {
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
                    return Err("expected 2 columns in tax_map COPY stream");
                }
                *pos += 2;
                let Some(int_code) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(arr_slice) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                decode_pg_int4_array(arr_slice, int_scratch)?;
                dense_scratch.clear();
                for &spec_id in int_scratch.iter() {
                    dense_scratch.push(spec_ids.intern(spec_id)?);
                }
                tax_map.insert_codes(int_code, dense_scratch);
            }
            Ok(())
        })
    }

    pub fn feed_npi_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let spec_ids = &mut self.spec_ids;
        let spec_sets = &mut self.spec_sets;
        let npis = &mut self.npis;
        let int_scratch = &mut self.int_scratch;
        let dense_scratch = &mut self.dense_scratch;
        self.npi_stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 4 {
                    return Err("expected 4 columns in npi_stage COPY stream");
                }
                *pos += 2;
                let Some(npi) = require_i64_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(entity_raw) = require_i16_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(npi_specs_raw) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(primary_specs_raw) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                if !(0..=2).contains(&entity_raw) {
                    return Err("invalid entity_type in npi_stage COPY stream");
                }
                decode_pg_int4_array(npi_specs_raw, int_scratch)?;
                dense_scratch.clear();
                for &spec_id in int_scratch.iter() {
                    dense_scratch.push(spec_ids.intern(spec_id)?);
                }
                dense_scratch.sort_unstable();
                dense_scratch.dedup();
                let npi_spec_set = spec_sets.intern_sorted_unique(dense_scratch)?;

                decode_pg_int4_array(primary_specs_raw, int_scratch)?;
                dense_scratch.clear();
                for &spec_id in int_scratch.iter() {
                    dense_scratch.push(spec_ids.intern(spec_id)?);
                }
                dense_scratch.sort_unstable();
                dense_scratch.dedup();
                let primary_spec_set = spec_sets.intern_sorted_unique(dense_scratch)?;

                npis.upsert_npi(npi, entity_raw as u8, npi_spec_set, primary_spec_set)?;
            }
            Ok(())
        })
    }

    pub fn feed_office_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let tax_map = &self.tax_map;
        let spec_sets = &mut self.spec_sets;
        let npis = &mut self.npis;
        let states = &mut self.states;
        let addrs = &mut self.addrs;
        let offices = &mut self.offices;
        let int_scratch = &mut self.int_scratch;
        let dense_scratch = &mut self.dense_scratch;
        self.office_stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 7 {
                    return Err("expected 7 columns in office COPY stream");
                }
                *pos += 2;
                let Some(loc_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(npi_opt) = next_field_slice(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(addr_opt) = next_field_slice(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(state_opt) = next_field_slice(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(zip_opt) = next_field_slice(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(county_opt) = next_field_slice(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(tax_opt) = next_field_slice(buf, pos)? else {
                    *pos = start;
                    break;
                };

                let npi_idx = match npi_opt {
                    None => NO_NPI,
                    Some(slice) => {
                        if slice.len() != 8 {
                            return Err("expected 8-byte effective_npi in office COPY stream");
                        }
                        npis.get_or_insert_unknown(read_be_i64(slice, 0))?
                    }
                };
                let addr_idx = match addr_opt {
                    None => NO_ADDR,
                    Some(slice) => {
                        if slice.len() != 16 {
                            return Err("expected 16-byte address_key UUID in office COPY stream");
                        }
                        let mut uuid = [0u8; 16];
                        uuid.copy_from_slice(slice);
                        addrs.intern(uuid)?
                    }
                };
                let state_idx = match state_opt {
                    None => NO_STATE,
                    Some(slice) => states.intern(slice)?,
                };
                let zip5 = match zip_opt {
                    None => NO_FIVE_DIGIT,
                    Some(slice) => parse_five_digit_code(slice)?,
                };
                let county_fips = match county_opt {
                    None => NO_FIVE_DIGIT,
                    Some(slice) => parse_five_digit_code(slice)?,
                };
                let any_spec_set = match tax_opt {
                    None => EMPTY_SPEC_SET,
                    Some(slice) => {
                        decode_pg_int4_array(slice, int_scratch)?;
                        dense_scratch.clear();
                        for &raw_code in int_scratch.iter() {
                            if raw_code == 0 {
                                continue;
                            }
                            if let Some(mapped) = tax_map.get(raw_code) {
                                dense_scratch.extend_from_slice(mapped);
                            }
                        }
                        if dense_scratch.is_empty() {
                            EMPTY_SPEC_SET
                        } else {
                            dense_scratch.sort_unstable();
                            dense_scratch.dedup();
                            spec_sets.intern_sorted_unique(dense_scratch)?
                        }
                    }
                };
                offices.insert(
                    loc_key,
                    OfficeAttrs {
                        npi_idx,
                        addr_idx,
                        any_spec_set,
                        zip5,
                        county_fips,
                        state_idx,
                    },
                )?;
            }
            Ok(())
        })
    }

    pub fn feed_slice_ref_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let artifact_by_uuid = &self.artifact_by_uuid;
        let nets = &mut self.nets;
        let slice_map = &mut self.slice_map;
        self.slice_ref_stream.feed(chunk, |buf, pos, eof| {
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
                if field_count != 3 {
                    return Err("expected 3 columns in network_slice_ref COPY stream");
                }
                *pos += 2;
                let Some(network_id) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(artifact_uuid) = require_uuid_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(slice_raw) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let slice_id = SliceKey::from_slice(slice_raw)?;
                let net_idx = nets.intern(network_id)?;
                if let Some(&artifact_idx) = artifact_by_uuid.get(&artifact_uuid) {
                    slice_map.insert(artifact_idx, slice_id, net_idx);
                }
            }
            Ok(())
        })
    }

    pub fn feed_po_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let nets = &mut self.nets;
        let npis = &mut self.npis;
        let po_shards = &mut self.po_shards;
        self.po_stream.feed(chunk, |buf, pos, eof| {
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
                    return Err("expected 2 columns in provider_only COPY stream");
                }
                *pos += 2;
                let Some(network_id) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(npi) = require_i64_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let net_idx = nets.intern(network_id)?;
                let npi_idx = npis.get_or_insert_unknown(npi)?;
                let packed = ((net_idx as u64) << 32) | u64::from(npi_idx);
                po_shards[(net_idx as usize) % SHARD_COUNT].push(packed);
            }
            Ok(())
        })
    }

    pub fn begin_edge_artifact_inner(&mut self, artifact_idx: usize) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.active_artifact_idx.is_some() {
            return Err("previous edge artifact stream was not finished");
        }
        if artifact_idx >= self.artifact_count {
            return Err("artifact_idx out of bounds");
        }
        self.edge_stream.reset();
        self.active_artifact_idx = Some(artifact_idx as u16);
        Ok(())
    }

    pub fn feed_edge_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        let Some(artifact_idx) = self.active_artifact_idx else {
            return Err("begin_edge_artifact must be called before feed_edge_copy_bytes");
        };
        let slice_map = &self.slice_map;
        let offices = &self.offices;
        let edge_shards = &mut self.edge_shards;
        self.edge_stream.feed(chunk, |buf, pos, eof| {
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
                    return Err("expected 2 columns in network_office_edge COPY stream");
                }
                *pos += 2;
                let Some(slice_raw) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(loc_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let slice_id = SliceKey::from_slice(slice_raw)?;
                let Some(primary_net) = slice_map.primary_net(artifact_idx, slice_id) else {
                    continue;
                };
                let Some(office_idx) = offices.lookup(loc_key) else {
                    continue;
                };
                let packed = ((primary_net as u64) << 32) | u64::from(office_idx);
                edge_shards[(primary_net as usize) % SHARD_COUNT].push(packed);
                for &extra_net in slice_map.extra_nets(artifact_idx, slice_id) {
                    let extra_packed = ((extra_net as u64) << 32) | u64::from(office_idx);
                    edge_shards[(extra_net as usize) % SHARD_COUNT].push(extra_packed);
                }
            }
            Ok(())
        })
    }

    pub fn finish_edge_artifact_inner(&mut self) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.active_artifact_idx.is_none() {
            return Err("no active edge artifact stream to finish");
        }
        self.edge_stream.require_complete()?;
        self.edge_stream.reset();
        self.active_artifact_idx = None;
        Ok(())
    }

    pub fn feed_office_dict_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        self.uses_v2_slices = true;
        let offices = &self.offices;
        let office_idx_by_dict_id = &mut self.office_idx_by_dict_id;
        self.dict_stream.feed(chunk, |buf, pos, eof| {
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
                    return Err("expected 2 columns in network_office_dict COPY stream");
                }
                *pos += 2;
                let Some(office_id) = require_i32_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                let Some(loc_key) = require_non_null_field(buf, pos)? else {
                    *pos = start;
                    break;
                };
                if office_id <= 0 {
                    return Err("invalid office_id in network_office_dict COPY stream");
                }
                let slot = office_id as usize;
                if slot >= office_idx_by_dict_id.len() {
                    office_idx_by_dict_id.resize(slot + 1, NO_OFFICE_IDX);
                }
                office_idx_by_dict_id[slot] = offices.lookup(loc_key).unwrap_or(NO_OFFICE_IDX);
            }
            Ok(())
        })
    }

    pub fn feed_slice_v2_inner(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_not_finished()?;
        self.uses_v2_slices = true;
        let nets = &mut self.nets;
        let office_idx_by_dict_id = &self.office_idx_by_dict_id;
        let edge_shards = &mut self.edge_shards;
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
                decode_pg_int4_array(ids_raw, int_scratch)?;
                let shard = &mut edge_shards[(net_idx as usize) % SHARD_COUNT];
                for &office_id in int_scratch.iter() {
                    if office_id <= 0 {
                        return Err("invalid office_id in network_slice_ref office_ids array");
                    }
                    let office_idx = office_idx_by_dict_id
                        .get(office_id as usize)
                        .copied()
                        .unwrap_or(NO_OFFICE_IDX);
                    if office_idx != NO_OFFICE_IDX {
                        shard.push(((net_idx as u64) << 32) | u64::from(office_idx));
                    }
                }
            }
            Ok(())
        })
    }

    fn require_batch_ready(&self) -> Result<(), &'static str> {
        self.require_not_finished()?;
        if self.active_artifact_idx.is_some() {
            return Err("unfinished edge artifact stream before finish");
        }
        self.tax_stream.require_complete()?;
        self.npi_stream.require_complete()?;
        self.office_stream.require_complete()?;
        if self.uses_v2_slices {
            self.dict_stream.require_complete()?;
            self.slice_v2_stream.require_complete()?;
        } else {
            self.slice_ref_stream.require_complete()?;
        }
        if self.po_stream.is_started() || self.po_stream.is_failed() {
            self.po_stream.require_complete()?;
        }
        Ok(())
    }

    pub fn finish_batch_inner(&mut self) -> Result<StatsCopyOutputs, &'static str> {
        self.require_batch_ready()?;

        // Release one-time reference ingestion tables while preserving lookup indexes
        // needed by subsequent network batches (offices, npis, artifact_by_uuid).
        self.tax_map.clear();
        self.addrs.clear();
        self.spec_sets.drop_lookup_index();
        self.int_scratch = Vec::new();
        self.dense_scratch = Vec::new();

        // Take and release all per-batch network/edge state so peak memory stays bounded per batch.
        self.slice_map.clear();
        self.slice_ref_stream.reset();
        self.slice_v2_stream.reset();
        self.po_stream.reset();
        self.edge_stream.reset();
        let edge_shards = std::mem::replace(
            &mut self.edge_shards,
            (0..SHARD_COUNT).map(|_| Vec::new()).collect(),
        );
        let po_shards = std::mem::replace(
            &mut self.po_shards,
            (0..SHARD_COUNT).map(|_| Vec::new()).collect(),
        );
        let batch_nets = std::mem::take(&mut self.nets);
        let ctx = AggregationContext {
            spec_ids: &self.spec_ids,
            spec_sets: &self.spec_sets,
            npis: &self.npis,
            states: &self.states,
            offices: &self.offices,
            nets: &batch_nets,
        };
        aggregate_all_shards(&ctx, edge_shards, po_shards)
    }

    pub fn finish_inner(&mut self) -> Result<StatsCopyOutputs, &'static str> {
        self.require_batch_ready()?;
        self.finished = true;

        // Release ingestion-only lookup tables before parallel aggregation.
        self.tax_map.clear();
        self.addrs.clear();
        self.offices.drop_key_index();
        self.office_idx_by_dict_id = Vec::new();
        self.npis.drop_lookup_index();
        self.spec_sets.drop_lookup_index();
        self.slice_map.clear();
        self.artifact_by_uuid = FastHashMap::default();
        self.int_scratch = Vec::new();
        self.dense_scratch = Vec::new();

        let edge_shards = std::mem::take(&mut self.edge_shards);
        let po_shards = std::mem::take(&mut self.po_shards);
        let ctx = AggregationContext {
            spec_ids: &self.spec_ids,
            spec_sets: &self.spec_sets,
            npis: &self.npis,
            states: &self.states,
            offices: &self.offices,
            nets: &self.nets,
        };
        aggregate_all_shards(&ctx, edge_shards, po_shards)
    }
}

#[cfg(feature = "python")]
type StatsCopyTuple = (
    pyo3::Py<pyo3::types::PyBytes>,
    pyo3::Py<pyo3::types::PyBytes>,
    pyo3::Py<pyo3::types::PyBytes>,
    pyo3::Py<pyo3::types::PyBytes>,
);

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl NetworkStatsAggregator {
    #[new]
    fn py_new(artifact_candidate_ids: Vec<String>) -> pyo3::PyResult<Self> {
        Self::new_inner(&artifact_candidate_ids).map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_tax_map_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_tax_map_inner(bytes))
    }

    fn feed_npi_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_npi_inner(bytes))
    }

    fn feed_office_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_inner(bytes))
    }

    fn feed_office_dict_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_office_dict_inner(bytes))
    }

    fn feed_slice_v2_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_slice_v2_inner(bytes))
    }

    fn feed_slice_ref_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_slice_ref_inner(bytes))
    }

    fn feed_po_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_po_inner(bytes))
    }

    fn begin_edge_artifact(&mut self, artifact_idx: usize) -> pyo3::PyResult<()> {
        self.begin_edge_artifact_inner(artifact_idx)
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn feed_edge_copy_bytes(
        &mut self,
        py: pyo3::Python<'_>,
        chunk: &pyo3::Bound<'_, pyo3::PyAny>,
    ) -> pyo3::PyResult<()> {
        feed_py_chunk(py, chunk, |bytes| self.feed_edge_inner(bytes))
    }

    fn finish_edge_artifact(&mut self) -> pyo3::PyResult<()> {
        self.finish_edge_artifact_inner()
            .map_err(pyo3::exceptions::PyValueError::new_err)
    }

    fn finish_batch(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<StatsCopyTuple> {
        let outputs = py
            .detach(|| self.finish_batch_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((
            pyo3::types::PyBytes::new(py, &outputs.summary_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.specialty_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_specialty_copy).unbind(),
        ))
    }

    fn finish(&mut self, py: pyo3::Python<'_>) -> pyo3::PyResult<StatsCopyTuple> {
        let outputs = py
            .detach(|| self.finish_inner())
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok((
            pyo3::types::PyBytes::new(py, &outputs.summary_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.specialty_copy).unbind(),
            pyo3::types::PyBytes::new(py, &outputs.state_specialty_copy).unbind(),
        ))
    }
}
