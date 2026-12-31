// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Direct PostgreSQL binary COPY ingestion for compact-v2 published editions.
//!
//! Streams sequential binary COPY chunks from `output_aliases LEFT JOIN shared_bodies`
//! straight into `StreamingTypedHyperedgeCapture` in two phases (entities then roles),
//! pre-resolving distinct `network_set_id` entries once so role ingestion runs in O(1)
//! per row across Rayon threads with zero Python row/JSON stitching.

use super::array_codec::decode_pg_i32_array;
use super::compact_v2_copy::{
    decode_str, scan_entity_rows, scan_role_rows, validate_common_fields, verify_unique_role_keys,
    RawEntityRow, RawRoleRow, SmallRle,
};
use super::hyperedge_producer::{push_span, AcceptedRole, ArenaSpan, TypedHyperedgeProducer};
use super::pair_producer::{feed_copy_rows, strip_typed_ref};
use super::streaming_capture::{
    is_projected_kind, FeedPageStatus, ProviderOnlyRecord, StreamingTypedHyperedgeCapture,
};
use super::streaming_capture_helpers::{
    check_period_allowed, parse_projected_row, take_10_chars, FastHashSet, ParseRowOutcome,
    ParsedRow, PeriodCheck,
};
use super::{require_i32_field, require_non_null_field, CopyStreamState, FastHashMap};
use crate::fhir_typed_copy::{
    deserialize_object_fields, resolve_cell_subject_and_npi, CellExtractError, CellKind,
    TypedCellPolicy, PARALLEL_THRESHOLD,
};
use crate::fhir_witness_page::WitnessPageRow;
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

const ENTITY_KINDS: [&str; 3] = ["Location", "Organization", "Practitioner"];
const ROLE_KINDS: [&str; 2] = ["OrganizationAffiliation", "PractitionerRole"];
const MAX_DENSE_DICT_ID: i32 = 32_000_000;

#[derive(Default)]
pub(super) struct CompactV2StreamState {
    started: bool,
    aborted: bool,
    entities_finished: bool,
    roles_finished: bool,
    net_refs_streamed: bool,
    net_refs_finished: bool,
    net_tokens_copy: CopyStreamState,
    net_sets_copy: CopyStreamState,
    raw_token_ids: Vec<i32>,
    raw_token_arena: Vec<u8>,
    raw_token_spans: Vec<ArenaSpan>,
    raw_set_ids: Vec<i32>,
    raw_set_offsets: Vec<usize>,
    raw_set_tokens: Vec<i32>,
    entity_net_keys: Vec<Vec<u8>>,
    entity_net_idx: FastHashMap<Vec<u8>, u32>,
    entity_to_raw_net: Vec<u32>,
    entity_loc_keys: Vec<Vec<u8>>,
    entity_loc_idx: FastHashMap<Vec<u8>, u32>,
    entity_to_raw_loc: Vec<u32>,
    pre_resolved_sets: PreResolvedSetTable,
    seen_entity_ids: [FastHashSet<Vec<u8>>; 3],
    extra_role_arena: Vec<u8>,
    extra_role_ids: [Vec<ArenaSpan>; 2],
    entity_copy: CopyStreamState,
    role_copy: CopyStreamState,
}

impl CompactV2StreamState {
    pub(super) fn is_started(&self) -> bool {
        self.started
    }

    pub(super) fn require_finished(&self) -> Result<(), &'static str> {
        if self.aborted || !self.entities_finished || !self.roles_finished {
            return Err("incomplete compact-v2 streaming capture");
        }
        Ok(())
    }

    pub(super) fn clear_entity_keys(&mut self) {
        for set in &mut self.seen_entity_ids {
            set.clear();
            set.shrink_to_fit();
        }
    }

    pub(super) fn clear_dictionaries(&mut self) {
        self.clear_entity_keys();
        self.raw_token_ids = Vec::new();
        self.raw_token_arena = Vec::new();
        self.raw_token_spans = Vec::new();
        self.raw_set_ids = Vec::new();
        self.raw_set_offsets = Vec::new();
        self.raw_set_tokens = Vec::new();
        self.entity_net_keys = Vec::new();
        self.entity_net_idx = FastHashMap::default();
        self.entity_to_raw_net = Vec::new();
        self.entity_loc_keys = Vec::new();
        self.entity_loc_idx = FastHashMap::default();
        self.entity_to_raw_loc = Vec::new();
        self.pre_resolved_sets = PreResolvedSetTable::default();
        self.extra_role_arena.clear();
        self.extra_role_arena.shrink_to_fit();
        for ids in &mut self.extra_role_ids {
            ids.clear();
            ids.shrink_to_fit();
        }
    }
}

#[derive(Clone, Copy)]
enum ResolvedToken {
    Missing,
    Invalid,
    Ignored,
    Net(u32),
}

#[derive(Clone, Copy)]
enum PreResolvedNetSet {
    Missing,
    Fallback,
    EmptyRaw,
    EmptyNonRaw,
    Resolved(u32),
}

struct ResolvedNetSetEntry {
    matched_rle: Box<[(u32, i64)]>,
    cached_raw_net_set: Option<u32>,
}

enum SetSlotIndex {
    Dense(Vec<PreResolvedNetSet>),
    Sparse(FastHashMap<i32, PreResolvedNetSet>),
}

struct PreResolvedSetTable {
    index: SetSlotIndex,
    entries: Vec<ResolvedNetSetEntry>,
}

impl Default for PreResolvedSetTable {
    fn default() -> Self {
        Self {
            index: SetSlotIndex::Sparse(FastHashMap::default()),
            entries: Vec::new(),
        }
    }
}

impl PreResolvedSetTable {
    #[inline]
    fn get(&self, set_id: i32) -> PreResolvedNetSet {
        match &self.index {
            SetSlotIndex::Dense(vec) => {
                if set_id < 0 {
                    return PreResolvedNetSet::Missing;
                }
                vec.get(set_id as usize)
                    .copied()
                    .unwrap_or(PreResolvedNetSet::Missing)
            }
            SetSlotIndex::Sparse(map) => map
                .get(&set_id)
                .copied()
                .unwrap_or(PreResolvedNetSet::Missing),
        }
    }

    #[inline]
    fn entry(&self, entry_idx: u32) -> Option<&ResolvedNetSetEntry> {
        self.entries.get(entry_idx as usize)
    }

    #[inline]
    fn entry_mut(&mut self, entry_idx: u32) -> Option<&mut ResolvedNetSetEntry> {
        self.entries.get_mut(entry_idx as usize)
    }
}

enum CompactRoleAction<'a> {
    Skip,
    ProviderOnlyBySet {
        npi: &'a [u8],
        entry_idx: u32,
    },
    ProviderOnlyInline {
        npi: &'a [u8],
        distinct_nets: Vec<u32>,
    },
    HyperedgeBySet {
        npi: &'a [u8],
        entry_idx: u32,
        locs: SmallRle,
    },
    HyperedgeInline {
        npi: &'a [u8],
        nets: SmallRle,
        locs: SmallRle,
    },
}

struct EvaluatedRole<'a> {
    resource_type: &'a str,
    is_affiliation: bool,
    resource_id: &'a [u8],
    period_bound: Option<Box<(Option<String>, Option<String>)>>,
    empty_network: bool,
    action: CompactRoleAction<'a>,
}

enum RoleEvalOutcome<'a> {
    Evaluated(EvaluatedRole<'a>),
    Fallback,
    Hard(&'static str),
}

struct CompactRoleEvalContext<'a, 'p> {
    allowed_kinds: &'a BTreeSet<String>,
    completion_v3: bool,
    max_row_bytes: usize,
    cell_policy: TypedCellPolicy,
    source_prefix: &'a [u8],
    as_of: (i32, u8, u8),
    organizations: &'a FastHashMap<Vec<u8>, Vec<u8>>,
    practitioners: &'a FastHashMap<Vec<u8>, Vec<u8>>,
    entity_net_idx: &'a FastHashMap<Vec<u8>, u32>,
    entity_loc_idx: &'a FastHashMap<Vec<u8>, u32>,
    pre_resolved_sets: &'p PreResolvedSetTable,
}

enum NetSource {
    Inline,
    Null,
    EmptyRaw,
    EmptyNonRaw,
    Set(u32),
}

fn parse_entity_raw_row<'a>(
    buf: &'a [u8],
    raw: &RawEntityRow,
    allowed_kinds: &BTreeSet<String>,
    completion_v3: bool,
    max_row_bytes: usize,
    source_id: &str,
    policy: TypedCellPolicy,
) -> ParseRowOutcome<'a> {
    let Ok(resource_type) = decode_str(buf, raw.rtype) else {
        return ParseRowOutcome::Hard("page_bounds");
    };
    if !ENTITY_KINDS.contains(&resource_type) {
        return ParseRowOutcome::Hard("resource_identity");
    }
    let Ok(resource_id) = decode_str(buf, raw.rid) else {
        return ParseRowOutcome::Hard("page_bounds");
    };
    let Ok(payload_hash) = decode_str(buf, raw.hash) else {
        return ParseRowOutcome::Hard("page_bounds");
    };
    let acquired = match raw.acquired {
        Some(range) => match decode_str(buf, range) {
            Ok(text) => Some(text),
            Err(code) => return ParseRowOutcome::Hard(code),
        },
        None => None,
    };
    if let Err(code) = validate_common_fields(
        resource_type,
        resource_id,
        payload_hash,
        acquired,
        allowed_kinds,
        completion_v3,
    ) {
        return ParseRowOutcome::Hard(code);
    }
    if raw.read_bytes <= 0 || (raw.read_bytes as usize) > max_row_bytes {
        return ParseRowOutcome::Fallback;
    }
    let Some(body_range) = raw.body else {
        return ParseRowOutcome::Fallback;
    };
    let Ok(payload_json) = decode_str(buf, body_range) else {
        return ParseRowOutcome::Hard("page_bounds");
    };
    let witness = WitnessPageRow {
        dataset_id: "",
        resource_type,
        resource_id,
        payload_hash,
        payload_json,
        acquired_resource_sha256: acquired,
    };
    parse_projected_row(&witness, source_id, policy, false, None)
}

impl<'a, 'p> CompactRoleEvalContext<'a, 'p> {
    fn evaluate_row<'b>(&self, buf: &'b [u8], raw: &RawRoleRow) -> RoleEvalOutcome<'b>
    where
        'a: 'b,
    {
        let Ok(resource_type) = decode_str(buf, raw.rtype) else {
            return RoleEvalOutcome::Hard("page_bounds");
        };
        if !ROLE_KINDS.contains(&resource_type) {
            return RoleEvalOutcome::Hard("resource_identity");
        }
        let Ok(resource_id) = decode_str(buf, raw.rid) else {
            return RoleEvalOutcome::Hard("page_bounds");
        };
        let Ok(payload_hash) = decode_str(buf, raw.hash) else {
            return RoleEvalOutcome::Hard("page_bounds");
        };
        let acquired = match raw.acquired {
            Some(range) => match decode_str(buf, range) {
                Ok(text) => Some(text),
                Err(code) => return RoleEvalOutcome::Hard(code),
            },
            None => None,
        };
        if let Err(code) = validate_common_fields(
            resource_type,
            resource_id,
            payload_hash,
            acquired,
            self.allowed_kinds,
            self.completion_v3,
        ) {
            return RoleEvalOutcome::Hard(code);
        }
        if raw.read_bytes <= 0 || (raw.read_bytes as usize) > self.max_row_bytes {
            return RoleEvalOutcome::Fallback;
        }
        let Some(body_range) = raw.body else {
            return RoleEvalOutcome::Fallback;
        };
        let Ok(body_str) = decode_str(buf, body_range) else {
            return RoleEvalOutcome::Hard("page_bounds");
        };
        let trimmed = body_str.trim_start();
        if !trimmed.starts_with('{') {
            return RoleEvalOutcome::Fallback;
        }
        let is_affiliation = resource_type == "OrganizationAffiliation";
        let kind = if is_affiliation {
            CellKind::OrganizationAffiliation
        } else {
            CellKind::PractitionerRole
        };
        let fields = match deserialize_object_fields(trimmed, kind, self.cell_policy) {
            Ok(parsed) => parsed,
            Err(CellExtractError::Fallback) => return RoleEvalOutcome::Fallback,
            Err(CellExtractError::Hard(code)) => return RoleEvalOutcome::Hard(code),
        };
        let net_source = match (raw.network_state, raw.network_set_id) {
            (0, None) => NetSource::Inline,
            (1, None) => NetSource::Null,
            (2, Some(set_id)) => match self.pre_resolved_sets.get(set_id) {
                PreResolvedNetSet::EmptyRaw => NetSource::EmptyRaw,
                PreResolvedNetSet::EmptyNonRaw => NetSource::EmptyNonRaw,
                PreResolvedNetSet::Resolved(entry_idx) => NetSource::Set(entry_idx),
                PreResolvedNetSet::Missing | PreResolvedNetSet::Fallback => {
                    return RoleEvalOutcome::Fallback;
                }
            },
            _ => return RoleEvalOutcome::Fallback,
        };
        let period_bound = if fields.period_start.is_some() || fields.period_end.is_some() {
            Some(Box::new((
                fields.period_start.as_deref().map(take_10_chars),
                fields.period_end.as_deref().map(take_10_chars),
            )))
        } else {
            None
        };
        let empty_network = match net_source {
            NetSource::Inline => fields.network_refs.is_empty(),
            NetSource::Null | NetSource::EmptyRaw => true,
            NetSource::EmptyNonRaw | NetSource::Set(_) => false,
        };
        let action =
            match self.resolve_action(is_affiliation, kind, &fields, net_source, empty_network) {
                Ok(action) => action,
                Err(()) => return RoleEvalOutcome::Fallback,
            };
        RoleEvalOutcome::Evaluated(EvaluatedRole {
            resource_type,
            is_affiliation,
            resource_id: resource_id.as_bytes(),
            period_bound,
            empty_network,
            action,
        })
    }

    fn resolve_action<'b>(
        &self,
        is_affiliation: bool,
        kind: CellKind,
        fields: &crate::fhir_typed_copy::TypedCellFields<'_>,
        net_source: NetSource,
        empty_network: bool,
    ) -> Result<CompactRoleAction<'b>, ()>
    where
        'a: 'b,
    {
        if fields.active == Some(false) || empty_network {
            return Ok(CompactRoleAction::Skip);
        }
        let (subject_ref, effective_npi) = resolve_cell_subject_and_npi(
            kind,
            fields,
            self.cell_policy.affiliation_primary_org_fallback,
        );
        let Some(subject_raw) = subject_ref else {
            return Ok(CompactRoleAction::Skip);
        };
        match check_period_allowed(
            fields.period_start.as_deref(),
            fields.period_end.as_deref(),
            self.as_of,
        ) {
            PeriodCheck::Allowed => {}
            PeriodCheck::Disallowed => return Ok(CompactRoleAction::Skip),
            PeriodCheck::Fallback => return Err(()),
        }
        let (kind_prefix, subjects): (&[u8], _) = if is_affiliation {
            (b"Organization/", self.organizations)
        } else {
            (b"Practitioner/", self.practitioners)
        };
        let Some(subject_id) =
            strip_typed_ref(subject_raw.as_bytes(), self.source_prefix, kind_prefix)
        else {
            return Ok(CompactRoleAction::Skip);
        };
        let Some(subject_npi) = subjects.get(subject_id) else {
            return Ok(CompactRoleAction::Skip);
        };
        if let Some(role_npi) = effective_npi
            && role_npi.as_bytes() != subject_npi.as_slice()
        {
            return Ok(CompactRoleAction::Skip);
        }

        match net_source {
            NetSource::Null | NetSource::EmptyRaw | NetSource::EmptyNonRaw => {
                Ok(CompactRoleAction::Skip)
            }
            NetSource::Set(entry_idx) => {
                if fields.location_refs.is_empty() {
                    return Ok(CompactRoleAction::ProviderOnlyBySet {
                        npi: subject_npi.as_slice(),
                        entry_idx,
                    });
                }
                let Some(dedup_locs) = self.match_locations(&fields.location_refs) else {
                    return Ok(CompactRoleAction::Skip);
                };
                Ok(CompactRoleAction::HyperedgeBySet {
                    npi: subject_npi.as_slice(),
                    entry_idx,
                    locs: dedup_locs,
                })
            }
            NetSource::Inline => {
                let mut matched_nets: Vec<u32> = Vec::with_capacity(fields.network_refs.len());
                for raw_ref in &fields.network_refs {
                    if let Some(net_id) =
                        strip_typed_ref(raw_ref.as_bytes(), self.source_prefix, b"Organization/")
                        && let Some(&enet_idx) = self.entity_net_idx.get(net_id)
                    {
                        matched_nets.push(enet_idx);
                    }
                }
                if matched_nets.is_empty() {
                    return Ok(CompactRoleAction::Skip);
                }
                matched_nets.sort_unstable();
                if fields.location_refs.is_empty() {
                    matched_nets.dedup();
                    return Ok(CompactRoleAction::ProviderOnlyInline {
                        npi: subject_npi.as_slice(),
                        distinct_nets: matched_nets,
                    });
                }
                let Some(dedup_locs) = self.match_locations(&fields.location_refs) else {
                    return Ok(CompactRoleAction::Skip);
                };
                let dedup_nets = SmallRle::from_sorted_u32(&matched_nets);
                Ok(CompactRoleAction::HyperedgeInline {
                    npi: subject_npi.as_slice(),
                    nets: dedup_nets,
                    locs: dedup_locs,
                })
            }
        }
    }

    fn match_locations(&self, location_refs: &[std::borrow::Cow<'_, str>]) -> Option<SmallRle> {
        if location_refs.len() <= 4 {
            let mut buf = [0u32; 4];
            let mut len = 0usize;
            for raw_ref in location_refs {
                if let Some(loc_id) =
                    strip_typed_ref(raw_ref.as_bytes(), self.source_prefix, b"Location/")
                    && let Some(&eloc_idx) = self.entity_loc_idx.get(loc_id)
                {
                    buf[len] = eloc_idx;
                    len += 1;
                }
            }
            if len == 0 {
                return None;
            }
            if len > 1 {
                buf[..len].sort_unstable();
            }
            return Some(SmallRle::from_sorted_u32(&buf[..len]));
        }
        let mut matched: Vec<u32> = Vec::with_capacity(location_refs.len());
        for raw_ref in location_refs {
            if let Some(loc_id) =
                strip_typed_ref(raw_ref.as_bytes(), self.source_prefix, b"Location/")
                && let Some(&eloc_idx) = self.entity_loc_idx.get(loc_id)
            {
                matched.push(eloc_idx);
            }
        }
        if matched.is_empty() {
            return None;
        }
        matched.sort_unstable();
        Some(SmallRle::from_sorted_u32(&matched))
    }
}

struct CompactRoleSink<'s> {
    period_bounds_set: &'s mut FastHashSet<(Option<String>, Option<String>)>,
    empty_network_role_count: &'s mut i64,
    provider_only_arena: &'s mut Vec<u8>,
    provider_only_roles: &'s mut Vec<ProviderOnlyRecord>,
    raw_net_ids: &'s mut FastHashMap<Vec<u8>, u32>,
    raw_net_keys: &'s mut Vec<Vec<u8>>,
    raw_net_sets: &'s mut FastHashMap<Vec<(u32, i64)>, u32>,
    raw_net_set_list: &'s mut Vec<Vec<(u32, i64)>>,
    raw_loc_ids: &'s mut FastHashMap<Vec<u8>, u32>,
    raw_loc_keys: &'s mut Vec<Vec<u8>>,
    raw_loc_sets: &'s mut FastHashMap<Vec<(u32, i64)>, u32>,
    raw_loc_set_list: &'s mut Vec<Vec<(u32, i64)>>,
    entity_net_keys: &'s [Vec<u8>],
    entity_to_raw_net: &'s mut [u32],
    entity_loc_keys: &'s [Vec<u8>],
    entity_to_raw_loc: &'s mut [u32],
    accepted_arena: &'s mut Vec<u8>,
    accepted_roles: &'s mut Vec<AcceptedRole>,
    extra_role_arena: &'s mut Vec<u8>,
    extra_role_ids: &'s mut [Vec<ArenaSpan>; 2],
    pre_resolved_sets: &'s mut PreResolvedSetTable,
    net_scratch: Vec<(u32, i64)>,
    loc_scratch: Vec<(u32, i64)>,
}

impl CompactRoleSink<'_> {
    #[inline]
    fn intern_entity_net(&mut self, enet_idx: u32) -> Result<u32, &'static str> {
        let cached = self.entity_to_raw_net[enet_idx as usize];
        if cached != u32::MAX {
            return Ok(cached);
        }
        let raw_id = TypedHyperedgeProducer::intern_raw_key(
            self.raw_net_ids,
            self.raw_net_keys,
            &self.entity_net_keys[enet_idx as usize],
        )?;
        self.entity_to_raw_net[enet_idx as usize] = raw_id;
        Ok(raw_id)
    }

    #[inline]
    fn intern_entity_loc(&mut self, eloc_idx: u32) -> Result<u32, &'static str> {
        let cached = self.entity_to_raw_loc[eloc_idx as usize];
        if cached != u32::MAX {
            return Ok(cached);
        }
        let raw_id = TypedHyperedgeProducer::intern_raw_key(
            self.raw_loc_ids,
            self.raw_loc_keys,
            &self.entity_loc_keys[eloc_idx as usize],
        )?;
        self.entity_to_raw_loc[eloc_idx as usize] = raw_id;
        Ok(raw_id)
    }

    #[inline]
    fn intern_raw_set_slice(
        map: &mut FastHashMap<Vec<(u32, i64)>, u32>,
        list: &mut Vec<Vec<(u32, i64)>>,
        entries: &[(u32, i64)],
    ) -> Result<u32, &'static str> {
        if let Some(&existing) = map.get(entries) {
            return Ok(existing);
        }
        TypedHyperedgeProducer::intern_raw_set(map, list, entries.to_vec())
    }

    fn intern_pre_resolved_net_set(&mut self, entry_idx: u32) -> Result<u32, &'static str> {
        let cached_opt = match self.pre_resolved_sets.entry(entry_idx) {
            Some(entry) => entry.cached_raw_net_set,
            None => return Err("missing pre-resolved compact-v2 network set"),
        };
        if let Some(cached) = cached_opt {
            return Ok(cached);
        }
        self.net_scratch.clear();
        let len = match self.pre_resolved_sets.entry(entry_idx) {
            Some(entry) => entry.matched_rle.len(),
            None => return Err("missing pre-resolved compact-v2 network set"),
        };
        for idx in 0..len {
            let (enet_idx, mult) = match self.pre_resolved_sets.entry(entry_idx) {
                Some(entry) => entry.matched_rle[idx],
                None => return Err("missing pre-resolved compact-v2 network set"),
            };
            let raw_id = self.intern_entity_net(enet_idx)?;
            self.net_scratch.push((raw_id, mult));
        }
        let raw_net_set = Self::intern_raw_set_slice(
            self.raw_net_sets,
            self.raw_net_set_list,
            &self.net_scratch,
        )?;
        if let Some(entry) = self.pre_resolved_sets.entry_mut(entry_idx) {
            entry.cached_raw_net_set = Some(raw_net_set);
        }
        Ok(raw_net_set)
    }

    fn push_provider_only(
        &mut self,
        npi: &[u8],
        is_affiliation: bool,
        resource_id: &[u8],
        entry_idx: Option<u32>,
        inline_net_indices: &[u32],
    ) -> Result<(), &'static str> {
        let provider_span = push_span(self.provider_only_arena, npi)?;
        let rid_span = push_span(self.provider_only_arena, resource_id)?;
        if let Some(idx) = entry_idx {
            let Some(entry) = self.pre_resolved_sets.entry(idx) else {
                return Err("missing pre-resolved compact-v2 network set");
            };
            for &(enet_idx, _) in entry.matched_rle.iter() {
                let net_key = &self.entity_net_keys[enet_idx as usize];
                let net_span = push_span(self.provider_only_arena, net_key)?;
                self.provider_only_roles.push(ProviderOnlyRecord {
                    network_key: net_span,
                    provider_id: provider_span,
                    is_affiliation,
                    resource_id: rid_span,
                });
            }
        } else {
            for &enet_idx in inline_net_indices {
                let net_key = &self.entity_net_keys[enet_idx as usize];
                let net_span = push_span(self.provider_only_arena, net_key)?;
                self.provider_only_roles.push(ProviderOnlyRecord {
                    network_key: net_span,
                    provider_id: provider_span,
                    is_affiliation,
                    resource_id: rid_span,
                });
            }
        }
        Ok(())
    }

    fn push_accepted_role(
        &mut self,
        npi: &[u8],
        is_affiliation: bool,
        resource_id: &[u8],
        raw_net_set: u32,
        locs: &[(u32, i64)],
    ) -> Result<(), &'static str> {
        self.loc_scratch.clear();
        for &(eloc_idx, mult) in locs {
            let raw_id = self.intern_entity_loc(eloc_idx)?;
            self.loc_scratch.push((raw_id, mult));
        }
        let raw_loc_set = Self::intern_raw_set_slice(
            self.raw_loc_sets,
            self.raw_loc_set_list,
            &self.loc_scratch,
        )?;
        let npi_span = push_span(self.accepted_arena, npi)?;
        let rid_span = push_span(self.accepted_arena, resource_id)?;
        self.accepted_roles.push(AcceptedRole {
            npi: npi_span,
            is_affiliation,
            resource_id: rid_span,
            net_set_id: raw_net_set as i32,
            loc_set_id: raw_loc_set as i32,
        });
        Ok(())
    }

    fn record_extra_role_id(
        &mut self,
        is_affiliation: bool,
        resource_id: &[u8],
    ) -> Result<(), &'static str> {
        let span = push_span(self.extra_role_arena, resource_id)?;
        self.extra_role_ids[usize::from(is_affiliation)].push(span);
        Ok(())
    }

    fn commit(&mut self, item: EvaluatedRole<'_>) -> Result<(), &'static str> {
        if let Some(bound) = item.period_bound {
            self.period_bounds_set.insert(*bound);
        }
        if item.empty_network {
            *self.empty_network_role_count += 1;
        }
        let is_affiliation = item.is_affiliation;
        let resource_id = item.resource_id;
        match item.action {
            CompactRoleAction::Skip => self.record_extra_role_id(is_affiliation, resource_id),
            CompactRoleAction::ProviderOnlyBySet { npi, entry_idx } => {
                self.record_extra_role_id(is_affiliation, resource_id)?;
                self.push_provider_only(npi, is_affiliation, resource_id, Some(entry_idx), &[])
            }
            CompactRoleAction::ProviderOnlyInline { npi, distinct_nets } => {
                self.record_extra_role_id(is_affiliation, resource_id)?;
                self.push_provider_only(npi, is_affiliation, resource_id, None, &distinct_nets)
            }
            CompactRoleAction::HyperedgeBySet {
                npi,
                entry_idx,
                locs,
            } => {
                let raw_net_set = self.intern_pre_resolved_net_set(entry_idx)?;
                self.push_accepted_role(
                    npi,
                    is_affiliation,
                    resource_id,
                    raw_net_set,
                    locs.as_slice(),
                )
            }
            CompactRoleAction::HyperedgeInline { npi, nets, locs } => {
                self.net_scratch.clear();
                for &(enet_idx, mult) in nets.as_slice() {
                    let raw_id = self.intern_entity_net(enet_idx)?;
                    self.net_scratch.push((raw_id, mult));
                }
                let raw_net_set = Self::intern_raw_set_slice(
                    self.raw_net_sets,
                    self.raw_net_set_list,
                    &self.net_scratch,
                )?;
                self.push_accepted_role(
                    npi,
                    is_affiliation,
                    resource_id,
                    raw_net_set,
                    locs.as_slice(),
                )
            }
        }
    }
}

#[inline]
fn entity_kind_index(resource_type: &str) -> Result<usize, &'static str> {
    match resource_type {
        "Location" => Ok(0),
        "Organization" => Ok(1),
        "Practitioner" => Ok(2),
        _ => Err("resource_identity"),
    }
}

impl StreamingTypedHyperedgeCapture {
    fn require_compact_mode_open(&self) -> Result<(), &'static str> {
        if self.finalized || self.plan_tiers || self.last_key.is_some() || self.compact_v2.aborted {
            return Err("compact-v2 streaming is unavailable in current capture state");
        }
        Ok(())
    }

    fn require_network_refs_writable(&self) -> Result<(), &'static str> {
        self.require_compact_mode_open()?;
        if self.compact_v2.entity_copy.is_started()
            || self.compact_v2.role_copy.is_started()
            || self.compact_v2.entities_finished
        {
            return Err("compact-v2 network refs must be loaded before streaming rows");
        }
        Ok(())
    }

    pub fn load_compact_v2_network_refs_inner(
        &mut self,
        sets: Vec<(i32, Vec<i32>)>,
        tokens: Vec<(i32, String)>,
    ) -> Result<(), &'static str> {
        self.require_network_refs_writable()?;
        self.compact_v2.started = true;
        self.compact_v2.net_refs_streamed = false;
        self.compact_v2.net_refs_finished = true;
        self.compact_v2.raw_set_ids.clear();
        self.compact_v2.raw_set_offsets.clear();
        self.compact_v2.raw_set_tokens.clear();
        self.compact_v2.raw_set_ids.reserve(sets.len());
        self.compact_v2.raw_set_offsets.reserve(sets.len() + 1);
        self.compact_v2.raw_set_offsets.push(0);
        for (set_id, token_ids) in sets {
            self.compact_v2.raw_set_ids.push(set_id);
            self.compact_v2.raw_set_tokens.extend_from_slice(&token_ids);
            self.compact_v2
                .raw_set_offsets
                .push(self.compact_v2.raw_set_tokens.len());
        }
        self.compact_v2.raw_token_ids.clear();
        self.compact_v2.raw_token_arena.clear();
        self.compact_v2.raw_token_spans.clear();
        self.compact_v2.raw_token_ids.reserve(tokens.len());
        self.compact_v2.raw_token_spans.reserve(tokens.len());
        for (token_id, ref_text) in tokens {
            let span = push_span(&mut self.compact_v2.raw_token_arena, ref_text.as_bytes())?;
            self.compact_v2.raw_token_ids.push(token_id);
            self.compact_v2.raw_token_spans.push(span);
        }
        Ok(())
    }

    pub fn feed_compact_v2_network_tokens_copy_chunk_inner(
        &mut self,
        chunk: &[u8],
    ) -> Result<(), &'static str> {
        self.require_network_refs_writable()?;
        if self.compact_v2.net_refs_finished && !self.compact_v2.net_refs_streamed {
            return Err("compact-v2 network refs already loaded");
        }
        self.compact_v2.started = true;
        self.compact_v2.net_refs_streamed = true;
        self.compact_v2.net_refs_finished = false;
        let ids = &mut self.compact_v2.raw_token_ids;
        let arena = &mut self.compact_v2.raw_token_arena;
        let spans = &mut self.compact_v2.raw_token_spans;
        let res = feed_copy_rows(
            &mut self.compact_v2.net_tokens_copy,
            chunk,
            2,
            "expected 2 columns in compact-v2 network tokens COPY stream",
            |buf, pos| {
                let Some(token_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(ref_bytes) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                if std::str::from_utf8(ref_bytes).is_err() {
                    return Err("page_bounds");
                }
                let span = push_span(arena, ref_bytes)?;
                ids.push(token_id);
                spans.push(span);
                Ok(true)
            },
        );
        if let Err(code) = res {
            self.compact_v2.aborted = true;
            return Err(code);
        }
        Ok(())
    }

    pub fn feed_compact_v2_network_sets_copy_chunk_inner(
        &mut self,
        chunk: &[u8],
    ) -> Result<(), &'static str> {
        self.require_network_refs_writable()?;
        if self.compact_v2.net_refs_finished && !self.compact_v2.net_refs_streamed {
            return Err("compact-v2 network refs already loaded");
        }
        self.compact_v2.started = true;
        self.compact_v2.net_refs_streamed = true;
        self.compact_v2.net_refs_finished = false;
        if self.compact_v2.raw_set_offsets.is_empty() {
            self.compact_v2.raw_set_offsets.push(0);
        }
        let ids = &mut self.compact_v2.raw_set_ids;
        let offsets = &mut self.compact_v2.raw_set_offsets;
        let tokens = &mut self.compact_v2.raw_set_tokens;
        let mut scratch: Vec<i32> = Vec::new();
        let res = feed_copy_rows(
            &mut self.compact_v2.net_sets_copy,
            chunk,
            2,
            "expected 2 columns in compact-v2 network sets COPY stream",
            |buf, pos| {
                let Some(set_id) = require_i32_field(buf, pos)? else {
                    return Ok(false);
                };
                let Some(arr_bytes) = require_non_null_field(buf, pos)? else {
                    return Ok(false);
                };
                decode_pg_i32_array(arr_bytes, &mut scratch)?;
                ids.push(set_id);
                tokens.extend_from_slice(&scratch);
                offsets.push(tokens.len());
                Ok(true)
            },
        );
        if let Err(code) = res {
            self.compact_v2.aborted = true;
            return Err(code);
        }
        Ok(())
    }

    pub fn finish_compact_v2_network_refs_inner(&mut self) -> Result<(), &'static str> {
        self.require_network_refs_writable()?;
        self.compact_v2.started = true;
        if self.compact_v2.net_tokens_copy.is_started() {
            self.compact_v2.net_tokens_copy.require_complete()?;
        }
        if self.compact_v2.net_sets_copy.is_started() {
            self.compact_v2.net_sets_copy.require_complete()?;
        }
        self.compact_v2.net_refs_finished = true;
        Ok(())
    }

    pub fn record_compact_v2_non_projected_counts_inner(
        &mut self,
        counts: BTreeMap<String, usize>,
    ) -> Result<(), &'static str> {
        self.require_compact_mode_open()?;
        self.compact_v2.started = true;
        let mut added_rows = 0usize;
        for (kind, delta) in &counts {
            if is_projected_kind(kind) {
                return Err("resource_identity");
            }
            let expected = self
                .expected_counts
                .get(kind)
                .copied()
                .ok_or("resource_identity")?;
            let seen = self.seen_counts.get(kind).copied().unwrap_or(0);
            if seen.saturating_add(*delta) > expected {
                return Err("resource_counts");
            }
            added_rows = added_rows.saturating_add(*delta);
        }
        for (kind, delta) in counts {
            *self.seen_counts.entry(kind).or_insert(0) += delta;
        }
        self.source_rows += added_rows as i64;
        Ok(())
    }

    pub fn feed_compact_v2_entity_copy_chunk_inner(
        &mut self,
        chunk: &[u8],
    ) -> Result<FeedPageStatus, &'static str> {
        self.require_compact_mode_open()?;
        if self.compact_v2.entities_finished || self.compact_v2.role_copy.is_started() {
            return Err("cannot feed compact-v2 entity rows in current capture state");
        }
        self.compact_v2.started = true;
        let mut copy_state = std::mem::take(&mut self.compact_v2.entity_copy);
        let mut fallback = false;
        let result = copy_state.feed(chunk, |buf, pos, eof| {
            let raw_rows = scan_entity_rows(buf, pos, eof)?;
            if raw_rows.is_empty() {
                return Ok(());
            }
            let max_row_bytes = self.max_page_bytes / 2;
            let outcomes: Vec<ParseRowOutcome<'_>> = if raw_rows.len() >= PARALLEL_THRESHOLD {
                raw_rows
                    .par_iter()
                    .map(|raw| {
                        parse_entity_raw_row(
                            buf,
                            raw,
                            &self.allowed_kinds,
                            self.completion_v3,
                            max_row_bytes,
                            &self.source_id,
                            self.cell_policy,
                        )
                    })
                    .collect()
            } else {
                raw_rows
                    .iter()
                    .map(|raw| {
                        parse_entity_raw_row(
                            buf,
                            raw,
                            &self.allowed_kinds,
                            self.completion_v3,
                            max_row_bytes,
                            &self.source_id,
                            self.cell_policy,
                        )
                    })
                    .collect()
            };
            let mut parsed: Vec<ParsedRow<'_>> = Vec::with_capacity(outcomes.len());
            let mut delta_by_kind: BTreeMap<&str, usize> = BTreeMap::new();
            for outcome in outcomes {
                match outcome {
                    ParseRowOutcome::Parsed(row) => {
                        *delta_by_kind.entry(row.resource_type).or_insert(0) += 1;
                        parsed.push(*row);
                    }
                    ParseRowOutcome::PlanCacheMiss | ParseRowOutcome::Fallback => {
                        fallback = true;
                        return Ok(());
                    }
                    ParseRowOutcome::Hard(code) => return Err(code),
                }
            }
            for (&kind, &delta) in &delta_by_kind {
                let expected = self
                    .expected_counts
                    .get(kind)
                    .copied()
                    .ok_or("resource_identity")?;
                let seen = self.seen_counts.get(kind).copied().unwrap_or(0);
                if seen.saturating_add(delta) > expected {
                    return Err("resource_counts");
                }
            }
            let mut chunk_keys: [FastHashSet<&[u8]>; 3] = Default::default();
            for row in &parsed {
                let kind_idx = entity_kind_index(row.resource_type)?;
                let rid = row.resource_id.as_bytes();
                if self.compact_v2.seen_entity_ids[kind_idx].contains(rid)
                    || !chunk_keys[kind_idx].insert(rid)
                {
                    return Err("resource_order");
                }
            }
            let mut run_start = 0usize;
            while run_start < parsed.len() {
                let run_type = parsed[run_start].resource_type;
                let mut run_end = run_start + 1;
                while run_end < parsed.len() && parsed[run_end].resource_type == run_type {
                    run_end += 1;
                }
                let run = &parsed[run_start..run_end];
                match run_type {
                    "Location" => self.ingest_locations(run)?,
                    "Organization" => self.ingest_organizations(run)?,
                    "Practitioner" => self.ingest_practitioners(run)?,
                    _ => return Err("resource_identity"),
                }
                run_start = run_end;
            }
            for (kind_idx, keys) in chunk_keys.into_iter().enumerate() {
                self.compact_v2.seen_entity_ids[kind_idx].reserve(keys.len());
                for rid in keys {
                    self.compact_v2.seen_entity_ids[kind_idx].insert(rid.to_vec());
                }
            }
            for (kind, delta) in delta_by_kind {
                *self.seen_counts.entry(kind.to_owned()).or_insert(0) += delta;
            }
            self.source_rows += parsed.len() as i64;
            self.projected_rows += parsed.len() as i64;
            Ok(())
        });
        self.compact_v2.entity_copy = copy_state;
        if let Err(code) = result {
            self.compact_v2.aborted = true;
            return Err(code);
        }
        if fallback {
            self.compact_v2.aborted = true;
            return Ok(FeedPageStatus::Fallback);
        }
        Ok(FeedPageStatus::Accepted {
            has_insurance_plan: false,
        })
    }

    pub fn finish_compact_v2_entities_inner(&mut self) -> Result<(), &'static str> {
        self.require_compact_mode_open()?;
        if self.compact_v2.entities_finished {
            return Err("cannot finish compact-v2 entities in current capture state");
        }
        self.compact_v2.started = true;
        if self.compact_v2.entity_copy.is_started() {
            self.compact_v2.entity_copy.require_complete()?;
        }
        for kind in ENTITY_KINDS {
            let expected = self.expected_counts.get(kind).copied().unwrap_or(0);
            let seen = self.seen_counts.get(kind).copied().unwrap_or(0);
            if seen != expected {
                return Err("source_counts");
            }
        }
        if self.compact_v2.net_refs_streamed && !self.compact_v2.net_refs_finished {
            return Err("compact-v2 network refs stream not finalized");
        }
        self.finalize_locations()?;
        self.compact_v2.clear_entity_keys();
        self.build_compact_entity_tables();
        self.pre_resolve_compact_network_sets();
        self.compact_v2.entities_finished = true;
        Ok(())
    }

    fn build_compact_entity_tables(&mut self) {
        let mut net_keys: Vec<Vec<u8>> = self.networks.iter().cloned().collect();
        if net_keys.len() > 1 {
            net_keys.par_sort_unstable();
        }
        let mut net_idx = FastHashMap::default();
        net_idx.reserve(net_keys.len());
        for (i, k) in net_keys.iter().enumerate() {
            net_idx.insert(k.clone(), i as u32);
        }
        self.compact_v2.entity_to_raw_net = vec![u32::MAX; net_keys.len()];
        self.compact_v2.entity_net_keys = net_keys;
        self.compact_v2.entity_net_idx = net_idx;

        let mut loc_keys: Vec<Vec<u8>> = self.locations.keys().cloned().collect();
        if loc_keys.len() > 1 {
            loc_keys.par_sort_unstable();
        }
        let mut loc_idx = FastHashMap::default();
        loc_idx.reserve(loc_keys.len());
        for (i, k) in loc_keys.iter().enumerate() {
            loc_idx.insert(k.clone(), i as u32);
        }
        self.compact_v2.entity_to_raw_loc = vec![u32::MAX; loc_keys.len()];
        self.compact_v2.entity_loc_keys = loc_keys;
        self.compact_v2.entity_loc_idx = loc_idx;
    }

    fn pre_resolve_compact_network_sets(&mut self) {
        let raw_token_ids = std::mem::take(&mut self.compact_v2.raw_token_ids);
        let raw_token_arena = std::mem::take(&mut self.compact_v2.raw_token_arena);
        let raw_token_spans = std::mem::take(&mut self.compact_v2.raw_token_spans);
        let raw_set_ids = std::mem::take(&mut self.compact_v2.raw_set_ids);
        let raw_set_offsets = std::mem::take(&mut self.compact_v2.raw_set_offsets);
        let raw_set_tokens = std::mem::take(&mut self.compact_v2.raw_set_tokens);

        let source_prefix = &self.source_prefix;
        let entity_net_idx = &self.compact_v2.entity_net_idx;

        enum TokenLookup {
            Dense(Vec<ResolvedToken>),
            Sparse(FastHashMap<i32, ResolvedToken>),
        }
        impl TokenLookup {
            #[inline]
            fn get(&self, token_id: i32) -> ResolvedToken {
                match self {
                    Self::Dense(vec) => {
                        if token_id < 0 {
                            ResolvedToken::Missing
                        } else {
                            vec.get(token_id as usize)
                                .copied()
                                .unwrap_or(ResolvedToken::Missing)
                        }
                    }
                    Self::Sparse(map) => map
                        .get(&token_id)
                        .copied()
                        .unwrap_or(ResolvedToken::Missing),
                }
            }
        }

        let resolved_tokens: Vec<ResolvedToken> = (0..raw_token_ids.len())
            .into_par_iter()
            .map(|i| {
                let bytes = raw_token_spans[i].slice(&raw_token_arena);
                if bytes.contains(&0) {
                    return ResolvedToken::Invalid;
                }
                if let Some(net_id) = strip_typed_ref(bytes, source_prefix, b"Organization/")
                    && let Some(&enet_idx) = entity_net_idx.get(net_id)
                {
                    ResolvedToken::Net(enet_idx)
                } else {
                    ResolvedToken::Ignored
                }
            })
            .collect();
        drop(raw_token_arena);
        drop(raw_token_spans);

        let (tok_min, tok_max) = raw_token_ids
            .iter()
            .fold((i32::MAX, i32::MIN), |(mn, mx), &v| (mn.min(v), mx.max(v)));
        let token_lookup =
            if !raw_token_ids.is_empty() && tok_min >= 0 && tok_max <= MAX_DENSE_DICT_ID {
                let mut dense = vec![ResolvedToken::Missing; (tok_max as usize) + 1];
                for (&tid, res) in raw_token_ids.iter().zip(resolved_tokens) {
                    dense[tid as usize] = res;
                }
                TokenLookup::Dense(dense)
            } else {
                let mut map = FastHashMap::default();
                map.reserve(raw_token_ids.len());
                for (&tid, res) in raw_token_ids.iter().zip(resolved_tokens) {
                    map.insert(tid, res);
                }
                TokenLookup::Sparse(map)
            };
        drop(raw_token_ids);

        enum RawResolvedSet {
            Fallback,
            EmptyRaw,
            EmptyNonRaw,
            NonEmpty(Box<[(u32, i64)]>),
        }

        let resolved_sets: Vec<(i32, RawResolvedSet)> = (0..raw_set_ids.len())
            .into_par_iter()
            .map(|i| {
                let set_id = raw_set_ids[i];
                let start = raw_set_offsets[i];
                let end = raw_set_offsets[i + 1];
                let token_ids = &raw_set_tokens[start..end];
                if token_ids.is_empty() {
                    return (set_id, RawResolvedSet::EmptyRaw);
                }
                let mut matched_nets: Vec<u32> = Vec::with_capacity(token_ids.len().min(16));
                let mut is_valid = true;
                for &token_id in token_ids {
                    match token_lookup.get(token_id) {
                        ResolvedToken::Missing | ResolvedToken::Invalid => {
                            is_valid = false;
                            break;
                        }
                        ResolvedToken::Ignored => {}
                        ResolvedToken::Net(enet_idx) => matched_nets.push(enet_idx),
                    }
                }
                if !is_valid {
                    return (set_id, RawResolvedSet::Fallback);
                }
                if matched_nets.is_empty() {
                    return (set_id, RawResolvedSet::EmptyNonRaw);
                }
                if matched_nets.len() > 1 {
                    matched_nets.sort_unstable();
                }
                let mut rle: Vec<(u32, i64)> = Vec::with_capacity(matched_nets.len());
                for enet_idx in matched_nets {
                    if let Some(last) = rle.last_mut()
                        && last.0 == enet_idx
                    {
                        last.1 += 1;
                    } else {
                        rle.push((enet_idx, 1));
                    }
                }
                (set_id, RawResolvedSet::NonEmpty(rle.into_boxed_slice()))
            })
            .collect();
        drop(token_lookup);
        drop(raw_set_offsets);
        drop(raw_set_tokens);

        let (set_min, set_max) = raw_set_ids
            .iter()
            .fold((i32::MAX, i32::MIN), |(mn, mx), &v| (mn.min(v), mx.max(v)));
        drop(raw_set_ids);

        let mut entries: Vec<ResolvedNetSetEntry> = Vec::new();
        let index = if !resolved_sets.is_empty() && set_min >= 0 && set_max <= MAX_DENSE_DICT_ID {
            let mut dense = vec![PreResolvedNetSet::Missing; (set_max as usize) + 1];
            for (set_id, raw_set) in resolved_sets {
                let slot = match raw_set {
                    RawResolvedSet::Fallback => PreResolvedNetSet::Fallback,
                    RawResolvedSet::EmptyRaw => PreResolvedNetSet::EmptyRaw,
                    RawResolvedSet::EmptyNonRaw => PreResolvedNetSet::EmptyNonRaw,
                    RawResolvedSet::NonEmpty(matched_rle) => {
                        let idx = entries.len() as u32;
                        entries.push(ResolvedNetSetEntry {
                            matched_rle,
                            cached_raw_net_set: None,
                        });
                        PreResolvedNetSet::Resolved(idx)
                    }
                };
                dense[set_id as usize] = slot;
            }
            SetSlotIndex::Dense(dense)
        } else {
            let mut map = FastHashMap::default();
            map.reserve(resolved_sets.len());
            for (set_id, raw_set) in resolved_sets {
                let slot = match raw_set {
                    RawResolvedSet::Fallback => PreResolvedNetSet::Fallback,
                    RawResolvedSet::EmptyRaw => PreResolvedNetSet::EmptyRaw,
                    RawResolvedSet::EmptyNonRaw => PreResolvedNetSet::EmptyNonRaw,
                    RawResolvedSet::NonEmpty(matched_rle) => {
                        let idx = entries.len() as u32;
                        entries.push(ResolvedNetSetEntry {
                            matched_rle,
                            cached_raw_net_set: None,
                        });
                        PreResolvedNetSet::Resolved(idx)
                    }
                };
                map.insert(set_id, slot);
            }
            SetSlotIndex::Sparse(map)
        };
        self.compact_v2.pre_resolved_sets = PreResolvedSetTable { index, entries };
    }

    pub fn feed_compact_v2_role_copy_chunk_inner(
        &mut self,
        chunk: &[u8],
    ) -> Result<FeedPageStatus, &'static str> {
        self.require_compact_mode_open()?;
        if !self.compact_v2.entities_finished || self.compact_v2.roles_finished {
            return Err("cannot feed compact-v2 role rows in current capture state");
        }
        let mut copy_state = std::mem::take(&mut self.compact_v2.role_copy);
        let mut fallback = false;
        let result = copy_state.feed(chunk, |buf, pos, eof| {
            let raw_rows = scan_role_rows(buf, pos, eof)?;
            if raw_rows.is_empty() {
                return Ok(());
            }
            let evaluated: Vec<EvaluatedRole<'_>> = {
                let ctx = CompactRoleEvalContext {
                    allowed_kinds: &self.allowed_kinds,
                    completion_v3: self.completion_v3,
                    max_row_bytes: self.max_page_bytes / 2,
                    cell_policy: self.cell_policy,
                    source_prefix: &self.source_prefix,
                    as_of: self.as_of,
                    organizations: &self.organizations,
                    practitioners: &self.practitioners,
                    entity_net_idx: &self.compact_v2.entity_net_idx,
                    entity_loc_idx: &self.compact_v2.entity_loc_idx,
                    pre_resolved_sets: &self.compact_v2.pre_resolved_sets,
                };
                let outcomes: Vec<RoleEvalOutcome<'_>> = if raw_rows.len() >= PARALLEL_THRESHOLD {
                    raw_rows
                        .par_iter()
                        .map(|raw| ctx.evaluate_row(buf, raw))
                        .collect()
                } else {
                    raw_rows
                        .iter()
                        .map(|raw| ctx.evaluate_row(buf, raw))
                        .collect()
                };
                let mut ok_rows = Vec::with_capacity(outcomes.len());
                for outcome in outcomes {
                    match outcome {
                        RoleEvalOutcome::Evaluated(item) => ok_rows.push(item),
                        RoleEvalOutcome::Fallback => {
                            fallback = true;
                            return Ok(());
                        }
                        RoleEvalOutcome::Hard(code) => return Err(code),
                    }
                }
                ok_rows
            };

            let mut delta_by_kind: BTreeMap<&str, usize> = BTreeMap::new();
            for item in &evaluated {
                *delta_by_kind.entry(item.resource_type).or_insert(0) += 1;
            }
            for (&kind, &delta) in &delta_by_kind {
                let expected = self
                    .expected_counts
                    .get(kind)
                    .copied()
                    .ok_or("resource_identity")?;
                let seen = self.seen_counts.get(kind).copied().unwrap_or(0);
                if seen.saturating_add(delta) > expected {
                    return Err("resource_counts");
                }
            }
            let evaluated_count = evaluated.len();
            let mut sink = CompactRoleSink {
                period_bounds_set: &mut self.period_bounds_set,
                empty_network_role_count: &mut self.empty_network_role_count,
                provider_only_arena: &mut self.provider_only_arena,
                provider_only_roles: &mut self.provider_only_roles,
                raw_net_ids: &mut self.raw_net_ids,
                raw_net_keys: &mut self.raw_net_keys,
                raw_net_sets: &mut self.raw_net_sets,
                raw_net_set_list: &mut self.raw_net_set_list,
                raw_loc_ids: &mut self.raw_loc_ids,
                raw_loc_keys: &mut self.raw_loc_keys,
                raw_loc_sets: &mut self.raw_loc_sets,
                raw_loc_set_list: &mut self.raw_loc_set_list,
                entity_net_keys: &self.compact_v2.entity_net_keys,
                entity_to_raw_net: &mut self.compact_v2.entity_to_raw_net,
                entity_loc_keys: &self.compact_v2.entity_loc_keys,
                entity_to_raw_loc: &mut self.compact_v2.entity_to_raw_loc,
                accepted_arena: &mut self.accepted_arena,
                accepted_roles: &mut self.accepted_roles,
                extra_role_arena: &mut self.compact_v2.extra_role_arena,
                extra_role_ids: &mut self.compact_v2.extra_role_ids,
                pre_resolved_sets: &mut self.compact_v2.pre_resolved_sets,
                net_scratch: Vec::new(),
                loc_scratch: Vec::new(),
            };
            for item in evaluated {
                sink.commit(item)?;
            }
            for (kind, delta) in delta_by_kind {
                *self.seen_counts.entry(kind.to_owned()).or_insert(0) += delta;
            }
            self.source_rows += evaluated_count as i64;
            self.projected_rows += evaluated_count as i64;
            Ok(())
        });
        self.compact_v2.role_copy = copy_state;
        if let Err(code) = result {
            self.compact_v2.aborted = true;
            return Err(code);
        }
        if fallback {
            self.compact_v2.aborted = true;
            return Ok(FeedPageStatus::Fallback);
        }
        Ok(FeedPageStatus::Accepted {
            has_insurance_plan: false,
        })
    }

    pub fn finish_compact_v2_roles_inner(&mut self) -> Result<(), &'static str> {
        self.require_compact_mode_open()?;
        if !self.compact_v2.entities_finished || self.compact_v2.roles_finished {
            return Err("cannot finish compact-v2 roles in current capture state");
        }
        if self.compact_v2.role_copy.is_started() {
            self.compact_v2.role_copy.require_complete()?;
        }
        let unique_result = verify_unique_role_keys(
            &self.accepted_roles,
            &self.accepted_arena,
            &self.compact_v2.extra_role_ids,
            &self.compact_v2.extra_role_arena,
        );
        self.compact_v2.clear_dictionaries();
        if let Err(code) = unique_result {
            self.compact_v2.aborted = true;
            return Err(code);
        }
        self.compact_v2.roles_finished = true;
        Ok(())
    }
}
