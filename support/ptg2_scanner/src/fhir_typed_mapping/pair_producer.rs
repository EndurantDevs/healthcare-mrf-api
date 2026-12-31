// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel Rust producer for Stage 4 typed FHIR `source_pairs` binary COPY streaming.
//!
//! Replaces per-role `JOIN LATERAL` SQL evaluation with single-pass binary COPY loading of
//! eligible subjects, active networks, and verified street locations, followed by parallel
//! Rayon role expansion and PK-ordered PostgreSQL binary COPY encoding.

use super::{
    decode_pg_text_array, next_field_slice, pg_text_array_len, read_be_i16, require_non_null_field,
    require_uuid_field, write_field, CopyStreamState, FastHashMap,
};
use crate::fhir_witness_page::is_lower_hex_64;
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;
use std::collections::HashSet;
use std::hash::BuildHasherDefault;

const PAIR_FIELD_COUNT: i16 = 11;
const PARALLEL_ROLE_THRESHOLD: usize = 16;
const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;
const MAX_NORMAL_ROLE_PAIRS: usize = 65_536;
const UHC_PLAN_TIER_PREFIX: &[u8] = b"UHCPlanTier/";

type FastHashSet<K> = HashSet<K, BuildHasherDefault<super::Xxh3Hasher>>;
type ResolvedLocation<'a> = (&'a [u8], &'a LocationEntry, i64);

struct ActiveRoleStream {
    role_index: usize,
    subject_npi: Vec<u8>,
    evidence_basis: &'static [u8],
    nets: Vec<(Vec<u8>, i64)>,
    locs: Vec<(Vec<u8>, i64)>,
    net_cursor: usize,
    loc_cursor: usize,
}

pub(super) struct LocationEntry {
    pub(super) site_id: [u8; 16],
    pub(super) address_key: [u8; 16],
    pub(super) canonical_identity: Vec<u8>,
}

#[derive(Clone, Copy)]
struct Span {
    off: u32,
    len: u32,
}

impl Span {
    #[inline]
    fn slice(self, arena: &[u8]) -> &[u8] {
        let start = self.off as usize;
        &arena[start..start + self.len as usize]
    }
}

struct RoleRecord {
    is_affiliation: bool,
    resource_type: Span,
    resource_id: Span,
    role_npi: Option<Span>,
    subject_ref: Span,
    network_refs_raw: Span,
    location_refs_raw: Span,
}

#[inline]
pub(super) fn is_uhc_plan_tier_ref(raw: &[u8]) -> bool {
    raw.len() == UHC_PLAN_TIER_PREFIX.len() + 64
        && raw.starts_with(UHC_PLAN_TIER_PREFIX)
        && std::str::from_utf8(&raw[UHC_PLAN_TIER_PREFIX.len()..]).is_ok_and(is_lower_hex_64)
}

const HUMANA_GATEWAY_PREFIX: &[u8] = b"https://apis.humana.com/v1/provider-directory-fhir/";
const HUMANA_LEGACY_PREFIX: &[u8] = b"https://fhir.humana.com/api/";

#[inline]
fn strip_source_prefix<'a>(raw: &'a [u8], prefix: &[u8]) -> &'a [u8] {
    if let Some(rest) = raw.strip_prefix(prefix) {
        rest
    } else if prefix == HUMANA_GATEWAY_PREFIX
        && let Some(rest) = raw.strip_prefix(HUMANA_LEGACY_PREFIX)
    {
        rest
    } else {
        raw
    }
}

#[inline]
pub(super) fn strip_typed_ref<'a>(
    raw: &'a [u8],
    source_prefix: &[u8],
    kind_prefix: &[u8],
) -> Option<&'a [u8]> {
    let normalized = strip_source_prefix(raw, source_prefix);
    let target = normalized.strip_prefix(kind_prefix)?;
    if target.contains(&b'/') {
        return None;
    }
    Some(target)
}

pub(crate) fn feed_copy_rows<F>(
    state: &mut CopyStreamState,
    chunk: &[u8],
    expected_cols: i16,
    col_err: &'static str,
    mut on_row: F,
) -> Result<(), &'static str>
where
    F: FnMut(&[u8], &mut usize) -> Result<bool, &'static str>,
{
    state.feed(chunk, |buf, pos, eof| {
        while buf.len() - *pos >= 2 {
            let row_start = *pos;
            let ncols = read_be_i16(buf, *pos);
            *pos += 2;
            if ncols == -1 {
                *eof = true;
                return Ok(());
            }
            if ncols != expected_cols {
                return Err(col_err);
            }
            if !on_row(buf, pos)? {
                *pos = row_start;
                return Ok(());
            }
        }
        Ok(())
    })
}

#[inline]
fn push_arena(arena: &mut Vec<u8>, bytes: &[u8]) -> Result<Span, &'static str> {
    let off = u32::try_from(arena.len()).map_err(|_| "role chunk arena capacity exceeded")?;
    let len = u32::try_from(bytes.len()).map_err(|_| "role field length overflow")?;
    arena.extend_from_slice(bytes);
    Ok(Span { off, len })
}

pub(super) fn run_length_encode<'a>(sorted: &[&'a [u8]], out: &mut Vec<(&'a [u8], i64)>) {
    out.clear();
    let mut iter = sorted.iter().copied();
    let Some(mut current) = iter.next() else {
        return;
    };
    let mut count = 1i64;
    for item in iter {
        if item == current {
            count += 1;
        } else {
            out.push((current, count));
            current = item;
            count = 1;
        }
    }
    out.push((current, count));
}

#[cfg_attr(feature = "python", pyo3::pyclass)]
pub struct TypedPairProducer {
    source_prefix: Vec<u8>,
    plan_tiers: bool,
    subjects_state: CopyStreamState,
    networks_state: CopyStreamState,
    locations_state: CopyStreamState,
    roles_state: CopyStreamState,
    practitioners: FastHashMap<Vec<u8>, Vec<u8>>,
    organizations: FastHashMap<Vec<u8>, Vec<u8>>,
    networks: FastHashSet<Vec<u8>>,
    locations: FastHashMap<Vec<u8>, LocationEntry>,
    role_arena: Vec<u8>,
    roles: Vec<RoleRecord>,
    role_cursor: usize,
    active_role: Option<ActiveRoleStream>,
}

impl TypedPairProducer {
    pub fn new_inner(source_uri_base: String, plan_tiers: bool) -> Self {
        let trimmed = source_uri_base.trim_end_matches('/');
        let mut source_prefix = Vec::with_capacity(trimmed.len() + 1);
        source_prefix.extend_from_slice(trimmed.as_bytes());
        source_prefix.push(b'/');
        Self {
            source_prefix,
            plan_tiers,
            subjects_state: CopyStreamState::default(),
            networks_state: CopyStreamState::default(),
            locations_state: CopyStreamState::default(),
            roles_state: CopyStreamState::default(),
            practitioners: FastHashMap::default(),
            organizations: FastHashMap::default(),
            networks: FastHashSet::default(),
            locations: FastHashMap::default(),
            role_arena: Vec::new(),
            roles: Vec::new(),
            role_cursor: 0,
            active_role: None,
        }
    }

    pub fn feed_subjects_bytes(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let practitioners = &mut self.practitioners;
        let organizations = &mut self.organizations;
        feed_copy_rows(
            &mut self.subjects_state,
            chunk,
            3,
            "expected 3 columns in subjects binary COPY stream",
            |buf, pos| {
                let Some(rtype) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(rid) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(npi) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                match rtype {
                    b"Practitioner" => {
                        practitioners.insert(rid.to_vec(), npi.to_vec());
                    }
                    b"Organization" => {
                        organizations.insert(rid.to_vec(), npi.to_vec());
                    }
                    _ => return Err("unexpected subject resource_type"),
                }
                Ok(true)
            },
        )
    }

    pub fn finish_subjects_inner(&mut self) -> Result<(), &'static str> {
        self.subjects_state.require_complete()
    }

    pub fn feed_networks_bytes(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let networks = &mut self.networks;
        feed_copy_rows(
            &mut self.networks_state,
            chunk,
            1,
            "expected 1 column in networks binary COPY stream",
            |buf, pos| {
                let Some(rid) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                networks.insert(rid.to_vec());
                Ok(true)
            },
        )
    }

    pub fn finish_networks_inner(&mut self) -> Result<(), &'static str> {
        self.networks_state.require_complete()
    }

    pub fn feed_locations_bytes(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let locations = &mut self.locations;
        feed_copy_rows(
            &mut self.locations_state,
            chunk,
            4,
            "expected 4 columns in locations binary COPY stream",
            |buf, pos| {
                let Some(rid) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(site_id) = require_uuid_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(address_key) = require_uuid_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(canonical_identity) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                locations.insert(
                    rid.to_vec(),
                    LocationEntry {
                        site_id,
                        address_key,
                        canonical_identity: canonical_identity.to_vec(),
                    },
                );
                Ok(true)
            },
        )
    }

    pub fn finish_locations_inner(&mut self) -> Result<(), &'static str> {
        self.locations_state.require_complete()
    }

    pub fn reset_chunk_inner(&mut self) {
        self.roles_state.reset();
        self.role_arena.clear();
        self.roles.clear();
        self.role_cursor = 0;
        self.active_role = None;
    }

    pub fn feed_roles_bytes(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        let arena = &mut self.role_arena;
        let roles = &mut self.roles;
        feed_copy_rows(
            &mut self.roles_state,
            chunk,
            6,
            "expected 6 columns in roles binary COPY stream",
            |buf, pos| {
                let Some(rtype) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(rid) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(npi_opt) = next_field_slice(buf, pos)? else {
                    return Ok(false);
                };
                let Some(subject_ref) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(network_refs_raw) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(location_refs_raw) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                let is_affiliation = match rtype {
                    b"OrganizationAffiliation" => true,
                    b"PractitionerRole" => false,
                    _ => return Err("unexpected role resource_type"),
                };
                let role_npi = match npi_opt {
                    Some(bytes) => Some(push_arena(arena, bytes)?),
                    None => None,
                };
                roles.push(RoleRecord {
                    is_affiliation,
                    resource_type: push_arena(arena, rtype)?,
                    resource_id: push_arena(arena, rid)?,
                    role_npi,
                    subject_ref: push_arena(arena, subject_ref)?,
                    network_refs_raw: push_arena(arena, network_refs_raw)?,
                    location_refs_raw: push_arena(arena, location_refs_raw)?,
                });
                Ok(true)
            },
        )
    }

    fn resolve_subject<'a>(&'a self, role: &'a RoleRecord) -> Option<(&'a [u8], &'static [u8])> {
        let (subject_map, kind_prefix, evidence_basis) = if role.is_affiliation {
            (
                &self.organizations,
                b"Organization/".as_slice(),
                b"affiliation_network_participant_location".as_slice(),
            )
        } else {
            (
                &self.practitioners,
                b"Practitioner/".as_slice(),
                b"role_network_direct_location".as_slice(),
            )
        };
        let subject_raw = role.subject_ref.slice(&self.role_arena);
        let subject_id = strip_typed_ref(subject_raw, &self.source_prefix, kind_prefix)?;
        let subject_npi = subject_map.get(subject_id)?;
        if let Some(role_npi_span) = role.role_npi
            && role_npi_span.slice(&self.role_arena) != subject_npi.as_slice()
        {
            return None;
        }
        Some((subject_npi.as_slice(), evidence_basis))
    }

    fn collect_matched_locs<'a>(
        &'a self,
        role: &'a RoleRecord,
        raw_refs: &mut Vec<&'a [u8]>,
    ) -> Result<Vec<ResolvedLocation<'a>>, &'static str> {
        decode_pg_text_array(role.location_refs_raw.slice(&self.role_arena), raw_refs)?;
        let mut matched: Vec<&[u8]> = Vec::with_capacity(raw_refs.len());
        for raw_ref in raw_refs.iter() {
            if let Some(loc_id) = strip_typed_ref(raw_ref, &self.source_prefix, b"Location/")
                && self.locations.contains_key(loc_id)
            {
                matched.push(loc_id);
            }
        }
        if matched.is_empty() {
            return Ok(Vec::new());
        }
        matched.sort_unstable();
        let mut dedup = Vec::with_capacity(matched.len());
        run_length_encode(&matched, &mut dedup);
        let mut resolved = Vec::with_capacity(dedup.len());
        for (loc_id, mult) in dedup {
            let entry = self
                .locations
                .get(loc_id)
                .ok_or("location missing after match")?;
            resolved.push((loc_id, entry, mult));
        }
        Ok(resolved)
    }

    fn collect_matched_nets<'a>(
        &'a self,
        role: &'a RoleRecord,
        raw_refs: &mut Vec<&'a [u8]>,
    ) -> Result<Vec<(&'a [u8], i64)>, &'static str> {
        decode_pg_text_array(role.network_refs_raw.slice(&self.role_arena), raw_refs)?;
        let mut matched: Vec<&[u8]> = Vec::with_capacity(raw_refs.len());
        for raw_ref in raw_refs.iter() {
            if self.plan_tiers && is_uhc_plan_tier_ref(raw_ref) {
                matched.push(raw_ref);
            } else if let Some(net_id) =
                strip_typed_ref(raw_ref, &self.source_prefix, b"Organization/")
                && self.networks.contains(net_id)
            {
                matched.push(net_id);
            }
        }
        if matched.is_empty() {
            return Ok(Vec::new());
        }
        matched.sort_unstable();
        let mut dedup = Vec::with_capacity(matched.len());
        run_length_encode(&matched, &mut dedup);
        Ok(dedup)
    }

    fn role_pair_upper_bound(&self, role: &RoleRecord) -> Result<usize, &'static str> {
        let net_len = pg_text_array_len(role.network_refs_raw.slice(&self.role_arena))?;
        let loc_len = pg_text_array_len(role.location_refs_raw.slice(&self.role_arena))?;
        Ok(net_len.saturating_mul(loc_len))
    }

    fn write_pair_row(
        out: &mut Vec<u8>,
        role_meta: (&[u8], &[u8], &[u8], &[u8]),
        net_key: &[u8],
        loc_id: &[u8],
        loc: &LocationEntry,
        ref_rows: i64,
    ) {
        let (rtype, rid, subject_npi, evidence_basis) = role_meta;
        out.extend_from_slice(&PAIR_FIELD_COUNT.to_be_bytes());
        write_field(out, net_key);
        write_field(out, b"npi");
        write_field(out, subject_npi);
        write_field(out, &loc.site_id);
        write_field(out, &loc.address_key);
        write_field(out, &loc.canonical_identity);
        write_field(out, rtype);
        write_field(out, rid);
        write_field(out, loc_id);
        write_field(out, evidence_basis);
        write_field(out, &ref_rows.to_be_bytes());
    }

    fn open_active_role(
        &self,
        role_index: usize,
    ) -> Result<Option<ActiveRoleStream>, &'static str> {
        let role = &self.roles[role_index];
        let Some((subject_npi, evidence_basis)) = self.resolve_subject(role) else {
            return Ok(None);
        };
        let mut raw_refs = Vec::new();
        let resolved_locs = self.collect_matched_locs(role, &mut raw_refs)?;
        if resolved_locs.is_empty() {
            return Ok(None);
        }
        let dedup_nets = self.collect_matched_nets(role, &mut raw_refs)?;
        if dedup_nets.is_empty() {
            return Ok(None);
        }
        Ok(Some(ActiveRoleStream {
            role_index,
            subject_npi: subject_npi.to_vec(),
            evidence_basis,
            nets: dedup_nets
                .into_iter()
                .map(|(key, mult)| (key.to_vec(), mult))
                .collect(),
            locs: resolved_locs
                .into_iter()
                .map(|(loc_id, _, mult)| (loc_id.to_vec(), mult))
                .collect(),
            net_cursor: 0,
            loc_cursor: 0,
        }))
    }

    fn emit_active_role_batch(
        &mut self,
        max_pairs: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        let Some(state) = self.active_role.as_mut() else {
            return Ok((Vec::new(), 0));
        };
        let role = &self.roles[state.role_index];
        let rtype = role.resource_type.slice(&self.role_arena);
        let rid = role.resource_id.slice(&self.role_arena);
        let role_meta = (
            rtype,
            rid,
            state.subject_npi.as_slice(),
            state.evidence_basis,
        );
        let reserve_bytes =
            COPY_HEADER.len() + max_pairs.saturating_mul(160).min(MAX_BATCH_BYTES) + 2;
        let mut out = Vec::with_capacity(reserve_bytes);
        out.extend_from_slice(COPY_HEADER);
        let mut emitted = 0usize;
        'outer: while state.net_cursor < state.nets.len() {
            let (net_key, net_mult) = &state.nets[state.net_cursor];
            while state.loc_cursor < state.locs.len() {
                if emitted >= max_pairs || (emitted > 0 && out.len() >= MAX_BATCH_BYTES) {
                    break 'outer;
                }
                let (loc_id, loc_mult) = &state.locs[state.loc_cursor];
                let loc = self
                    .locations
                    .get(loc_id.as_slice())
                    .ok_or("location missing during streamed role expansion")?;
                let ref_rows = net_mult
                    .checked_mul(*loc_mult)
                    .ok_or("pair reference_rows overflow")?;
                Self::write_pair_row(&mut out, role_meta, net_key, loc_id, loc, ref_rows);
                emitted += 1;
                state.loc_cursor += 1;
            }
            state.loc_cursor = 0;
            state.net_cursor += 1;
        }
        if state.net_cursor >= state.nets.len() {
            self.active_role = None;
        }
        if emitted == 0 {
            return Ok((Vec::new(), 0));
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        Ok((out, emitted))
    }

    fn expand_role(&self, role: &RoleRecord) -> Result<(Vec<u8>, usize), &'static str> {
        let Some((subject_npi, evidence_basis)) = self.resolve_subject(role) else {
            return Ok((Vec::new(), 0));
        };
        let mut raw_refs = Vec::new();
        let resolved_locs = self.collect_matched_locs(role, &mut raw_refs)?;
        if resolved_locs.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let dedup_nets = self.collect_matched_nets(role, &mut raw_refs)?;
        if dedup_nets.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let rtype = role.resource_type.slice(&self.role_arena);
        let rid = role.resource_id.slice(&self.role_arena);
        let role_meta = (rtype, rid, subject_npi, evidence_basis);
        let pair_count = dedup_nets
            .len()
            .checked_mul(resolved_locs.len())
            .ok_or("pair count overflow")?;
        let mut out = Vec::with_capacity(pair_count.saturating_mul(160).min(MAX_BATCH_BYTES));
        for &(net_key, net_mult) in &dedup_nets {
            for &(loc_id, loc, loc_mult) in &resolved_locs {
                let ref_rows = net_mult
                    .checked_mul(loc_mult)
                    .ok_or("pair reference_rows overflow")?;
                Self::write_pair_row(&mut out, role_meta, net_key, loc_id, loc, ref_rows);
            }
        }
        Ok((out, pair_count))
    }

    pub fn finish_roles_inner(&mut self) -> Result<(), &'static str> {
        self.roles_state.require_complete()?;
        self.role_cursor = 0;
        self.active_role = None;
        Ok(())
    }

    pub fn next_batch_bytes(&mut self, max_pairs: usize) -> Result<(Vec<u8>, usize), &'static str> {
        self.roles_state.require_complete()?;
        let limit = max_pairs.max(1);
        let single_role_cap = limit.min(MAX_NORMAL_ROLE_PAIRS);
        loop {
            if self.active_role.is_some() {
                let (bytes, count) = self.emit_active_role_batch(limit)?;
                if count > 0 {
                    return Ok((bytes, count));
                }
                continue;
            }
            if self.role_cursor >= self.roles.len() {
                return Ok((Vec::new(), 0));
            }
            let start = self.role_cursor;
            let mut batch_est = 0usize;
            let mut opened_stream = false;
            while self.role_cursor < self.roles.len() {
                let est = self.role_pair_upper_bound(&self.roles[self.role_cursor])?;
                if est > single_role_cap {
                    if self.role_cursor == start {
                        let role_index = self.role_cursor;
                        self.role_cursor += 1;
                        self.active_role = self.open_active_role(role_index)?;
                        opened_stream = true;
                    }
                    break;
                }
                let next_est = batch_est.saturating_add(est);
                if self.role_cursor > start
                    && (next_est > limit || next_est.saturating_mul(192) > MAX_BATCH_BYTES)
                {
                    break;
                }
                batch_est = next_est;
                self.role_cursor += 1;
            }
            if opened_stream {
                continue;
            }
            let slice = &self.roles[start..self.role_cursor];
            let expanded: Vec<Result<(Vec<u8>, usize), &'static str>> =
                if slice.len() >= PARALLEL_ROLE_THRESHOLD {
                    slice
                        .par_iter()
                        .map(|role| self.expand_role(role))
                        .collect()
                } else {
                    slice.iter().map(|role| self.expand_role(role)).collect()
                };
            let mut total_bytes = COPY_HEADER.len() + 2;
            let mut total_pairs = 0usize;
            let mut buffers = Vec::with_capacity(expanded.len());
            for item in expanded {
                let (buf, count) = item?;
                if count > 0 {
                    total_bytes += buf.len();
                    total_pairs += count;
                    buffers.push(buf);
                }
            }
            if total_pairs == 0 {
                continue;
            }
            let mut copy_bytes = Vec::with_capacity(total_bytes);
            copy_bytes.extend_from_slice(COPY_HEADER);
            for buf in buffers {
                copy_bytes.extend_from_slice(&buf);
            }
            copy_bytes.extend_from_slice(&(-1i16).to_be_bytes());
            return Ok((copy_bytes, total_pairs));
        }
    }
}

#[cfg(feature = "python")]
mod py_methods {
    use super::TypedPairProducer;
    use pyo3::{
        exceptions::PyValueError, pymethods, types::PyBytes, Bound, Py, PyAny, PyResult, Python,
    };

    #[pymethods]
    impl TypedPairProducer {
        #[new]
        fn py_new(source_uri_base: String, plan_tiers: bool) -> Self {
            Self::new_inner(source_uri_base, plan_tiers)
        }

        fn feed_subjects_copy_bytes(
            &mut self,
            py: Python<'_>,
            chunk: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            super::super::feed_py_chunk(py, chunk, |bytes| self.feed_subjects_bytes(bytes))
        }

        fn finish_subjects(&mut self) -> PyResult<usize> {
            self.finish_subjects_inner()
                .map_err(PyValueError::new_err)?;
            Ok(self.practitioners.len() + self.organizations.len())
        }

        fn feed_networks_copy_bytes(
            &mut self,
            py: Python<'_>,
            chunk: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            super::super::feed_py_chunk(py, chunk, |bytes| self.feed_networks_bytes(bytes))
        }

        fn finish_networks(&mut self) -> PyResult<usize> {
            self.finish_networks_inner()
                .map_err(PyValueError::new_err)?;
            Ok(self.networks.len())
        }

        fn feed_locations_copy_bytes(
            &mut self,
            py: Python<'_>,
            chunk: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            super::super::feed_py_chunk(py, chunk, |bytes| self.feed_locations_bytes(bytes))
        }

        fn finish_locations(&mut self) -> PyResult<usize> {
            self.finish_locations_inner()
                .map_err(PyValueError::new_err)?;
            Ok(self.locations.len())
        }

        fn reset_chunk(&mut self) {
            self.reset_chunk_inner();
        }

        fn feed_roles_copy_bytes(
            &mut self,
            py: Python<'_>,
            chunk: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            super::super::feed_py_chunk(py, chunk, |bytes| self.feed_roles_bytes(bytes))
        }

        fn finish_roles(&mut self) -> PyResult<()> {
            self.finish_roles_inner().map_err(PyValueError::new_err)
        }

        fn next_pair_batch_copy_bytes(
            &mut self,
            py: Python<'_>,
            max_pairs: usize,
        ) -> PyResult<(Py<PyBytes>, usize)> {
            let (bytes, count) = py
                .detach(|| self.next_batch_bytes(max_pairs))
                .map_err(PyValueError::new_err)?;
            Ok((PyBytes::new(py, &bytes).unbind(), count))
        }
    }
}
