// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel Rust producer for Stage 4 `descriptor_version = 6` factored role hyperedges.
//!
//! Resolves role eligibility, parent subject NPIs, active/plan-tier networks, and street
//! locations in parallel Rayon chunks without materializing the `N x L` Cartesian `source_pairs`
//! table. Assigns deterministic `COLLATE "C"` canonical integer IDs so producer, SQL fallback,
//! and independent replay produce byte-identical factored tables.

use super::array_codec::{write_bool_field, write_i32_array_field, write_i64_array_field};
use super::pair_producer::{
    feed_copy_rows, is_uhc_plan_tier_ref, run_length_encode, strip_typed_ref, LocationEntry,
};
use super::{
    decode_pg_text_array, next_field_slice, require_non_null_field, require_uuid_field,
    write_field, CopyStreamState, FastHashMap,
};
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;
use std::collections::HashSet;
use std::hash::BuildHasherDefault;

const PARALLEL_ROLE_THRESHOLD: usize = 16;
const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

type FastHashSet<K> = HashSet<K, BuildHasherDefault<super::Xxh3Hasher>>;
type RawRleList<'a> = Vec<(&'a [u8], i64)>;
type ResolvedChunkRole<'a> = (&'a [u8], bool, &'a [u8], RawRleList<'a>, RawRleList<'a>);

#[derive(Clone, Copy)]
pub(super) struct ArenaSpan {
    pub(super) off: usize,
    pub(super) len: u32,
}

impl ArenaSpan {
    #[inline]
    pub(super) fn slice(self, arena: &[u8]) -> &[u8] {
        &arena[self.off..self.off + self.len as usize]
    }
}

#[inline]
pub(super) fn push_span(arena: &mut Vec<u8>, bytes: &[u8]) -> Result<ArenaSpan, &'static str> {
    let off = arena.len();
    let len = u32::try_from(bytes.len()).map_err(|_| "hyperedge field length overflow")?;
    arena.extend_from_slice(bytes);
    Ok(ArenaSpan { off, len })
}

struct RawRoleRecord {
    is_affiliation: bool,
    resource_id: ArenaSpan,
    role_npi: Option<ArenaSpan>,
    subject_ref: ArenaSpan,
    network_refs_raw: ArenaSpan,
    location_refs_raw: ArenaSpan,
}

pub(super) struct AcceptedRole {
    pub(super) npi: ArenaSpan,
    pub(super) is_affiliation: bool,
    pub(super) resource_id: ArenaSpan,
    pub(super) net_set_id: i32,
    pub(super) loc_set_id: i32,
}

pub(super) struct CanonicalSet {
    pub(super) seqs: Vec<i32>,
    pub(super) mults: Vec<i64>,
    pub(super) mult_sum: i64,
}

#[derive(Default)]
struct EmitCursors {
    networks: usize,
    locations: usize,
    network_sets: usize,
    location_sets: usize,
    roles: usize,
}

struct RoleLookupView<'a> {
    source_prefix: &'a [u8],
    plan_tiers: bool,
    chunk_arena: &'a [u8],
    practitioners: &'a FastHashMap<Vec<u8>, Vec<u8>>,
    organizations: &'a FastHashMap<Vec<u8>, Vec<u8>>,
    networks: &'a FastHashSet<Vec<u8>>,
    locations: &'a FastHashMap<Vec<u8>, LocationEntry>,
}

impl<'a> RoleLookupView<'a> {
    fn resolve_role(
        &self,
        role: &RawRoleRecord,
    ) -> Result<Option<ResolvedChunkRole<'a>>, &'static str> {
        let (subject_map, kind_prefix) = if role.is_affiliation {
            (self.organizations, b"Organization/".as_slice())
        } else {
            (self.practitioners, b"Practitioner/".as_slice())
        };
        let subject_raw = role.subject_ref.slice(self.chunk_arena);
        let Some(subject_id) = strip_typed_ref(subject_raw, self.source_prefix, kind_prefix) else {
            return Ok(None);
        };
        let Some(subject_npi) = subject_map.get(subject_id) else {
            return Ok(None);
        };
        if let Some(role_npi_span) = role.role_npi
            && role_npi_span.slice(self.chunk_arena) != subject_npi.as_slice()
        {
            return Ok(None);
        }
        let mut raw_refs = Vec::new();
        decode_pg_text_array(
            role.location_refs_raw.slice(self.chunk_arena),
            &mut raw_refs,
        )?;
        let mut matched_locs = Vec::with_capacity(raw_refs.len());
        for raw_ref in &raw_refs {
            if let Some(loc_id) = strip_typed_ref(raw_ref, self.source_prefix, b"Location/")
                && self.locations.contains_key(loc_id)
            {
                matched_locs.push(loc_id);
            }
        }
        if matched_locs.is_empty() {
            return Ok(None);
        }
        matched_locs.sort_unstable();
        let mut dedup_locs = Vec::with_capacity(matched_locs.len());
        run_length_encode(&matched_locs, &mut dedup_locs);

        decode_pg_text_array(role.network_refs_raw.slice(self.chunk_arena), &mut raw_refs)?;
        let mut matched_nets = Vec::with_capacity(raw_refs.len());
        for raw_ref in &raw_refs {
            if self.plan_tiers && is_uhc_plan_tier_ref(raw_ref) {
                matched_nets.push(*raw_ref);
            } else if let Some(net_id) =
                strip_typed_ref(raw_ref, self.source_prefix, b"Organization/")
                && self.networks.contains(net_id)
            {
                matched_nets.push(net_id);
            }
        }
        if matched_nets.is_empty() {
            return Ok(None);
        }
        matched_nets.sort_unstable();
        let mut dedup_nets = Vec::with_capacity(matched_nets.len());
        run_length_encode(&matched_nets, &mut dedup_nets);

        Ok(Some((
            subject_npi.as_slice(),
            role.is_affiliation,
            role.resource_id.slice(self.chunk_arena),
            dedup_nets,
            dedup_locs,
        )))
    }
}

#[cfg_attr(feature = "python", pyo3::pyclass)]
pub struct TypedHyperedgeProducer {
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

    chunk_arena: Vec<u8>,
    chunk_roles: Vec<RawRoleRecord>,

    raw_net_ids: FastHashMap<Vec<u8>, u32>,
    raw_net_keys: Vec<Vec<u8>>,
    raw_loc_ids: FastHashMap<Vec<u8>, u32>,
    raw_loc_keys: Vec<Vec<u8>>,
    raw_net_sets: FastHashMap<Vec<(u32, i64)>, u32>,
    raw_net_set_list: Vec<Vec<(u32, i64)>>,
    raw_loc_sets: FastHashMap<Vec<(u32, i64)>, u32>,
    raw_loc_set_list: Vec<Vec<(u32, i64)>>,

    accepted_arena: Vec<u8>,
    accepted_roles: Vec<AcceptedRole>,

    finalized: bool,
    canon_networks: Vec<Vec<u8>>,
    canon_locations: Vec<Vec<u8>>,
    canon_net_sets: Vec<CanonicalSet>,
    canon_loc_sets: Vec<CanonicalSet>,
    pair_rows: i64,
    reference_rows: i64,
    cursors: EmitCursors,
}

impl TypedHyperedgeProducer {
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
            chunk_arena: Vec::new(),
            chunk_roles: Vec::new(),
            raw_net_ids: FastHashMap::default(),
            raw_net_keys: Vec::new(),
            raw_loc_ids: FastHashMap::default(),
            raw_loc_keys: Vec::new(),
            raw_net_sets: FastHashMap::default(),
            raw_net_set_list: Vec::new(),
            raw_loc_sets: FastHashMap::default(),
            raw_loc_set_list: Vec::new(),
            accepted_arena: Vec::new(),
            accepted_roles: Vec::new(),
            finalized: false,
            canon_networks: Vec::new(),
            canon_locations: Vec::new(),
            canon_net_sets: Vec::new(),
            canon_loc_sets: Vec::new(),
            pair_rows: 0,
            reference_rows: 0,
            cursors: EmitCursors::default(),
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

    pub fn finish_subjects_inner(&self) -> Result<usize, &'static str> {
        self.subjects_state.require_complete()?;
        Ok(self.practitioners.len() + self.organizations.len())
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

    pub fn finish_networks_inner(&self) -> Result<usize, &'static str> {
        self.networks_state.require_complete()?;
        Ok(self.networks.len())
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

    pub fn finish_locations_inner(&self) -> Result<usize, &'static str> {
        self.locations_state.require_complete()?;
        Ok(self.locations.len())
    }

    pub fn reset_chunk_inner(&mut self) {
        self.roles_state.reset();
        self.chunk_arena.clear();
        self.chunk_roles.clear();
    }

    pub fn feed_roles_bytes(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        if self.finalized {
            return Err("cannot feed roles after hyperedge producer is finalized");
        }
        let arena = &mut self.chunk_arena;
        let roles = &mut self.chunk_roles;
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
                    Some(bytes) => Some(push_span(arena, bytes)?),
                    None => None,
                };
                roles.push(RawRoleRecord {
                    is_affiliation,
                    resource_id: push_span(arena, rid)?,
                    role_npi,
                    subject_ref: push_span(arena, subject_ref)?,
                    network_refs_raw: push_span(arena, network_refs_raw)?,
                    location_refs_raw: push_span(arena, location_refs_raw)?,
                });
                Ok(true)
            },
        )
    }

    pub(super) fn intern_raw_key(
        map: &mut FastHashMap<Vec<u8>, u32>,
        keys: &mut Vec<Vec<u8>>,
        key: &[u8],
    ) -> Result<u32, &'static str> {
        if let Some(&id) = map.get(key) {
            return Ok(id);
        }
        let id = u32::try_from(keys.len()).map_err(|_| "hyperedge key dictionary overflow")?;
        let owned = key.to_vec();
        keys.push(owned.clone());
        map.insert(owned, id);
        Ok(id)
    }

    pub(super) fn intern_raw_set(
        map: &mut FastHashMap<Vec<(u32, i64)>, u32>,
        list: &mut Vec<Vec<(u32, i64)>>,
        entries: Vec<(u32, i64)>,
    ) -> Result<u32, &'static str> {
        if let Some(&id) = map.get(&entries) {
            return Ok(id);
        }
        let id = u32::try_from(list.len()).map_err(|_| "hyperedge set dictionary overflow")?;
        list.push(entries.clone());
        map.insert(entries, id);
        Ok(id)
    }

    pub fn finish_role_chunk_inner(&mut self) -> Result<usize, &'static str> {
        self.roles_state.require_complete()?;
        let count = {
            let view = RoleLookupView {
                source_prefix: &self.source_prefix,
                plan_tiers: self.plan_tiers,
                chunk_arena: &self.chunk_arena,
                practitioners: &self.practitioners,
                organizations: &self.organizations,
                networks: &self.networks,
                locations: &self.locations,
            };
            let resolved: Vec<Result<Option<ResolvedChunkRole<'_>>, &'static str>> =
                if self.chunk_roles.len() >= PARALLEL_ROLE_THRESHOLD {
                    self.chunk_roles
                        .par_iter()
                        .map(|role| view.resolve_role(role))
                        .collect()
                } else {
                    self.chunk_roles
                        .iter()
                        .map(|role| view.resolve_role(role))
                        .collect()
                };
            let mut accepted_count = 0usize;
            for item in resolved {
                let Some((npi, is_affiliation, rid, nets, locs)) = item? else {
                    continue;
                };
                accepted_count += 1;
                let mut net_entries = Vec::with_capacity(nets.len());
                for (net_key, mult) in nets {
                    let raw_id = Self::intern_raw_key(
                        &mut self.raw_net_ids,
                        &mut self.raw_net_keys,
                        net_key,
                    )?;
                    net_entries.push((raw_id, mult));
                }
                let raw_net_set = Self::intern_raw_set(
                    &mut self.raw_net_sets,
                    &mut self.raw_net_set_list,
                    net_entries,
                )?;
                let mut loc_entries = Vec::with_capacity(locs.len());
                for (loc_key, mult) in locs {
                    let raw_id = Self::intern_raw_key(
                        &mut self.raw_loc_ids,
                        &mut self.raw_loc_keys,
                        loc_key,
                    )?;
                    loc_entries.push((raw_id, mult));
                }
                let raw_loc_set = Self::intern_raw_set(
                    &mut self.raw_loc_sets,
                    &mut self.raw_loc_set_list,
                    loc_entries,
                )?;
                let npi_span = push_span(&mut self.accepted_arena, npi)?;
                let rid_span = push_span(&mut self.accepted_arena, rid)?;
                self.accepted_roles.push(AcceptedRole {
                    npi: npi_span,
                    is_affiliation,
                    resource_id: rid_span,
                    net_set_id: raw_net_set as i32,
                    loc_set_id: raw_loc_set as i32,
                });
            }
            accepted_count
        };
        self.reset_chunk_inner();
        Ok(count)
    }

    pub(super) fn canonicalize_keys(
        raw_keys: &[Vec<u8>],
    ) -> Result<(Vec<i32>, Vec<Vec<u8>>), &'static str> {
        let mut order: Vec<usize> = (0..raw_keys.len()).collect();
        order.par_sort_unstable_by(|&a, &b| raw_keys[a].cmp(&raw_keys[b]));
        let mut raw_to_canon = vec![0i32; raw_keys.len()];
        let mut canon_keys = Vec::with_capacity(raw_keys.len());
        for (canon_idx, raw_idx) in order.into_iter().enumerate() {
            let seq = i32::try_from(canon_idx).map_err(|_| "canonical sequence overflow")?;
            raw_to_canon[raw_idx] = seq;
            canon_keys.push(raw_keys[raw_idx].clone());
        }
        Ok((raw_to_canon, canon_keys))
    }

    pub(super) fn canonicalize_sets(
        raw_sets: &[Vec<(u32, i64)>],
        raw_to_canon_elem: &[i32],
    ) -> Result<(Vec<i32>, Vec<CanonicalSet>), &'static str> {
        type CanonicalSetEntry = (usize, Vec<i32>, Vec<i64>, i64);
        let mut mapped: Vec<CanonicalSetEntry> = raw_sets
            .par_iter()
            .enumerate()
            .map(
                |(raw_idx, entries)| -> Result<CanonicalSetEntry, &'static str> {
                    let mut pairs: Vec<(i32, i64)> = entries
                        .iter()
                        .map(|&(raw_id, mult)| (raw_to_canon_elem[raw_id as usize], mult))
                        .collect();
                    if pairs.len() > 1 {
                        pairs.sort_unstable_by_key(|&(seq, _)| seq);
                    }
                    let mut seqs = Vec::with_capacity(pairs.len());
                    let mut mults = Vec::with_capacity(pairs.len());
                    let mut mult_sum = 0i64;
                    for (seq, mult) in pairs {
                        seqs.push(seq);
                        mults.push(mult);
                        mult_sum = mult_sum
                            .checked_add(mult)
                            .ok_or("set multiplicity sum overflow")?;
                    }
                    Ok((raw_idx, seqs, mults, mult_sum))
                },
            )
            .collect::<Result<Vec<_>, _>>()?;
        mapped.par_sort_unstable_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
        let mut raw_to_canon = vec![0i32; raw_sets.len()];
        let mut canon_sets = Vec::with_capacity(raw_sets.len());
        for (canon_idx, (raw_idx, seqs, mults, mult_sum)) in mapped.into_iter().enumerate() {
            let set_id = i32::try_from(canon_idx).map_err(|_| "canonical set_id overflow")?;
            raw_to_canon[raw_idx] = set_id;
            canon_sets.push(CanonicalSet {
                seqs,
                mults,
                mult_sum,
            });
        }
        Ok((raw_to_canon, canon_sets))
    }

    pub fn finalize_inner(&mut self) -> Result<(i64, i64), &'static str> {
        if self.finalized {
            return Ok((self.pair_rows, self.reference_rows));
        }
        let (raw_to_canon_net, canon_networks) = Self::canonicalize_keys(&self.raw_net_keys)?;
        let (raw_to_canon_loc, canon_locations) = Self::canonicalize_keys(&self.raw_loc_keys)?;
        let (raw_to_canon_net_set, canon_net_sets) =
            Self::canonicalize_sets(&self.raw_net_set_list, &raw_to_canon_net)?;
        let (raw_to_canon_loc_set, canon_loc_sets) =
            Self::canonicalize_sets(&self.raw_loc_set_list, &raw_to_canon_loc)?;

        let mut pair_rows = 0i64;
        let mut reference_rows = 0i64;
        for role in &mut self.accepted_roles {
            let ns = raw_to_canon_net_set[role.net_set_id as usize];
            let ls = raw_to_canon_loc_set[role.loc_set_id as usize];
            role.net_set_id = ns;
            role.loc_set_id = ls;
            let net_set = &canon_net_sets[ns as usize];
            let loc_set = &canon_loc_sets[ls as usize];
            let role_pairs = (net_set.seqs.len() as i64)
                .checked_mul(loc_set.seqs.len() as i64)
                .ok_or("pair_rows overflow")?;
            let role_refs = net_set
                .mult_sum
                .checked_mul(loc_set.mult_sum)
                .ok_or("reference_rows overflow")?;
            pair_rows = pair_rows
                .checked_add(role_pairs)
                .ok_or("pair_rows sum overflow")?;
            reference_rows = reference_rows
                .checked_add(role_refs)
                .ok_or("reference_rows sum overflow")?;
        }
        let arena = &self.accepted_arena;
        self.accepted_roles.par_sort_unstable_by(|a, b| {
            a.npi
                .slice(arena)
                .cmp(b.npi.slice(arena))
                .then_with(|| a.is_affiliation.cmp(&b.is_affiliation))
                .then_with(|| a.resource_id.slice(arena).cmp(b.resource_id.slice(arena)))
        });

        self.raw_net_ids.clear();
        self.raw_net_keys.clear();
        self.raw_loc_ids.clear();
        self.raw_loc_keys.clear();
        self.raw_net_sets.clear();
        self.raw_net_set_list.clear();
        self.raw_loc_sets.clear();
        self.raw_loc_set_list.clear();

        self.canon_networks = canon_networks;
        self.canon_locations = canon_locations;
        self.canon_net_sets = canon_net_sets;
        self.canon_loc_sets = canon_loc_sets;
        self.pair_rows = pair_rows;
        self.reference_rows = reference_rows;
        self.cursors = EmitCursors::default();
        self.finalized = true;
        Ok((pair_rows, reference_rows))
    }

    pub fn next_table_batch_bytes(
        &mut self,
        table_kind: &str,
        max_rows: usize,
    ) -> Result<(Vec<u8>, usize), &'static str> {
        if !self.finalized {
            return Err("hyperedge producer must be finalized before emitting COPY bytes");
        }
        let limit = max_rows.max(1);
        match table_kind {
            "networks" => Self::emit_batch(
                &mut self.cursors.networks,
                self.canon_networks.len(),
                limit,
                |idx, out| {
                    out.extend_from_slice(&2i16.to_be_bytes());
                    write_field(out, &(idx as i32).to_be_bytes());
                    write_field(out, &self.canon_networks[idx]);
                    Ok(())
                },
            ),
            "locations" => {
                let locations_map = &self.locations;
                let canon_locs = &self.canon_locations;
                Self::emit_batch(
                    &mut self.cursors.locations,
                    canon_locs.len(),
                    limit,
                    |idx, out| {
                        let loc_key = &canon_locs[idx];
                        let entry = locations_map
                            .get(loc_key.as_slice())
                            .ok_or("location entry missing during COPY encoding")?;
                        out.extend_from_slice(&5i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_field(out, loc_key);
                        write_field(out, &entry.site_id);
                        write_field(out, &entry.address_key);
                        write_field(out, &entry.canonical_identity);
                        Ok(())
                    },
                )
            }
            "network_sets" => {
                let sets = &self.canon_net_sets;
                Self::emit_batch(
                    &mut self.cursors.network_sets,
                    sets.len(),
                    limit,
                    |idx, out| {
                        let set = &sets[idx];
                        out.extend_from_slice(&3i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_i32_array_field(out, &set.seqs)?;
                        write_i64_array_field(out, &set.mults)?;
                        Ok(())
                    },
                )
            }
            "location_sets" => {
                let sets = &self.canon_loc_sets;
                Self::emit_batch(
                    &mut self.cursors.location_sets,
                    sets.len(),
                    limit,
                    |idx, out| {
                        let set = &sets[idx];
                        out.extend_from_slice(&3i16.to_be_bytes());
                        write_field(out, &(idx as i32).to_be_bytes());
                        write_i32_array_field(out, &set.seqs)?;
                        write_i64_array_field(out, &set.mults)?;
                        Ok(())
                    },
                )
            }
            "roles" => {
                let roles = &self.accepted_roles;
                let arena = &self.accepted_arena;
                Self::emit_batch(&mut self.cursors.roles, roles.len(), limit, |idx, out| {
                    let role = &roles[idx];
                    out.extend_from_slice(&5i16.to_be_bytes());
                    write_field(out, role.npi.slice(arena));
                    write_bool_field(out, role.is_affiliation);
                    write_field(out, role.resource_id.slice(arena));
                    write_field(out, &role.net_set_id.to_be_bytes());
                    write_field(out, &role.loc_set_id.to_be_bytes());
                    Ok(())
                })
            }
            _ => Err("unknown hyperedge table kind"),
        }
    }

    pub(super) fn emit_batch<F>(
        cursor: &mut usize,
        total_len: usize,
        limit: usize,
        write_row: F,
    ) -> Result<(Vec<u8>, usize), &'static str>
    where
        F: FnMut(usize, &mut Vec<u8>) -> Result<(), &'static str>,
    {
        Self::emit_batch_budgeted(cursor, total_len, limit, MAX_BATCH_BYTES, write_row)
    }

    pub(super) fn emit_batch_budgeted<F>(
        cursor: &mut usize,
        total_len: usize,
        limit: usize,
        max_bytes: usize,
        mut write_row: F,
    ) -> Result<(Vec<u8>, usize), &'static str>
    where
        F: FnMut(usize, &mut Vec<u8>) -> Result<(), &'static str>,
    {
        if *cursor >= total_len {
            return Ok((Vec::new(), 0));
        }
        let budget = max_bytes.max(1);
        let remaining = total_len - *cursor;
        let cap_rows = remaining.min(limit);
        let mut out =
            Vec::with_capacity(COPY_HEADER.len() + cap_rows.saturating_mul(64).min(budget) + 2);
        out.extend_from_slice(COPY_HEADER);
        let mut emitted = 0usize;
        while *cursor < total_len && emitted < limit {
            if emitted > 0 && out.len() >= budget {
                break;
            }
            write_row(*cursor, &mut out)?;
            *cursor += 1;
            emitted += 1;
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        Ok((out, emitted))
    }
}
