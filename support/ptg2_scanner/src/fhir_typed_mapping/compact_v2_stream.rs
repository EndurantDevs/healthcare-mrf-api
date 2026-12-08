// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Direct PostgreSQL binary COPY ingestion for compact-v2 published editions.
//!
//! Streams sequential binary COPY chunks from `output_aliases LEFT JOIN shared_bodies`
//! straight into `StreamingTypedHyperedgeCapture` in two phases (entities then roles),
//! pre-resolving distinct `network_set_id` entries once so role ingestion runs in O(1)
//! per row across Rayon threads with zero Python row/JSON stitching.

use super::hyperedge_producer::{push_span, AcceptedRole, ArenaSpan, TypedHyperedgeProducer};
use super::pair_producer::{run_length_encode, strip_typed_ref, LocationEntry};
use super::streaming_capture::{
    is_projected_kind, FeedPageStatus, ProviderOnlyRecord, StreamingTypedHyperedgeCapture,
};
use super::streaming_capture_helpers::{
    check_period_allowed, parse_projected_row, take_10_chars, FastHashSet, ParseRowOutcome,
    ParsedRow, PeriodCheck, RawRleList,
};
use super::{
    next_field_slice, read_be_i16, read_be_i32, require_i16_field, require_i64_field,
    CopyStreamState, FastHashMap,
};
use crate::fhir_typed_copy::{
    deserialize_object_fields, resolve_cell_subject_and_npi, CellExtractError, CellKind,
    TypedCellPolicy, PARALLEL_THRESHOLD,
};
use crate::fhir_witness_page::{is_lower_hex_64, is_source_resource_id_for_kind, WitnessPageRow};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

const ENTITY_COPY_COLS: i16 = 6;
const ROLE_COPY_COLS: i16 = 8;
const ENTITY_KINDS: [&str; 3] = ["Location", "Organization", "Practitioner"];
const ROLE_KINDS: [&str; 2] = ["OrganizationAffiliation", "PractitionerRole"];

#[derive(Default)]
pub(super) struct CompactV2StreamState {
    started: bool,
    aborted: bool,
    entities_finished: bool,
    roles_finished: bool,
    net_tokens: FastHashMap<i32, String>,
    net_sets: FastHashMap<i32, Vec<i32>>,
    pre_resolved_sets: FastHashMap<i32, PreResolvedNetSet>,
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
        self.net_tokens.clear();
        self.net_tokens.shrink_to_fit();
        self.net_sets.clear();
        self.net_sets.shrink_to_fit();
        self.pre_resolved_sets.clear();
        self.pre_resolved_sets.shrink_to_fit();
        self.extra_role_arena.clear();
        self.extra_role_arena.shrink_to_fit();
        for ids in &mut self.extra_role_ids {
            ids.clear();
            ids.shrink_to_fit();
        }
    }
}

enum PreResolvedNetSet {
    Fallback,
    Resolved(ResolvedNetSetEntry),
}

struct ResolvedNetSetEntry {
    is_raw_empty: bool,
    matched_rle: Vec<(Vec<u8>, i64)>,
    cached_raw_net_set: Option<u32>,
}

type FieldRange = (usize, usize);

struct RawEntityRow {
    rtype: FieldRange,
    rid: FieldRange,
    hash: FieldRange,
    acquired: Option<FieldRange>,
    read_bytes: i64,
    body: Option<FieldRange>,
}

struct RawRoleRow {
    rtype: FieldRange,
    rid: FieldRange,
    hash: FieldRange,
    acquired: Option<FieldRange>,
    read_bytes: i64,
    network_state: i16,
    network_set_id: Option<i32>,
    body: Option<FieldRange>,
}

enum CompactRoleAction<'a> {
    Skip,
    ProviderOnlyBySet {
        npi: &'a [u8],
        set_id: i32,
    },
    ProviderOnlyInline {
        npi: &'a [u8],
        distinct_nets: Vec<&'a [u8]>,
    },
    HyperedgeBySet {
        npi: &'a [u8],
        set_id: i32,
        locs: RawRleList<'a>,
    },
    HyperedgeInline {
        npi: &'a [u8],
        nets: RawRleList<'a>,
        locs: RawRleList<'a>,
    },
}

struct EvaluatedRole<'a> {
    resource_type: &'a str,
    is_affiliation: bool,
    resource_id: &'a [u8],
    period_bound: Option<(Option<String>, Option<String>)>,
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
    networks: &'a FastHashSet<Vec<u8>>,
    locations: &'a FastHashMap<Vec<u8>, LocationEntry>,
    pre_resolved_sets: &'p FastHashMap<i32, PreResolvedNetSet>,
}

enum NetSource<'p> {
    Inline,
    Null,
    Set(i32, &'p ResolvedNetSetEntry),
}

#[inline]
fn next_field_range(
    buf: &[u8],
    pos: &mut usize,
) -> Result<Option<Option<FieldRange>>, &'static str> {
    if buf.len() - *pos < 4 {
        return Ok(None);
    }
    let len = read_be_i32(buf, *pos);
    if len == -1 {
        *pos += 4;
        return Ok(Some(None));
    }
    if len < 0 {
        return Err("invalid negative field length in PostgreSQL binary COPY stream");
    }
    let start = *pos + 4;
    let end = start
        .checked_add(len as usize)
        .ok_or("PostgreSQL binary COPY field overflow")?;
    if buf.len() < end {
        return Ok(None);
    }
    *pos = end;
    Ok(Some(Some((start, end))))
}

#[inline]
fn require_field_range(buf: &[u8], pos: &mut usize) -> Result<Option<FieldRange>, &'static str> {
    match next_field_range(buf, pos)? {
        None => Ok(None),
        Some(None) => Err("unexpected NULL field in PostgreSQL binary COPY stream"),
        Some(Some(range)) => Ok(Some(range)),
    }
}

#[inline]
fn optional_i32_field(buf: &[u8], pos: &mut usize) -> Result<Option<Option<i32>>, &'static str> {
    match next_field_slice(buf, pos)? {
        None => Ok(None),
        Some(None) => Ok(Some(None)),
        Some(Some(slice)) => {
            if slice.len() != 4 {
                return Err("expected 4-byte integer in PostgreSQL binary COPY stream");
            }
            Ok(Some(Some(read_be_i32(slice, 0))))
        }
    }
}

#[inline]
fn decode_str(buf: &[u8], range: FieldRange) -> Result<&str, &'static str> {
    std::str::from_utf8(&buf[range.0..range.1]).map_err(|_| "page_bounds")
}

#[inline]
fn validate_common_fields(
    resource_type: &str,
    resource_id: &str,
    payload_hash: &str,
    acquired: Option<&str>,
    allowed_kinds: &BTreeSet<String>,
    completion_v3: bool,
) -> Result<(), &'static str> {
    if !allowed_kinds.contains(resource_type)
        || !is_source_resource_id_for_kind(resource_type, resource_id)
    {
        return Err("resource_identity");
    }
    if !is_lower_hex_64(payload_hash) {
        return Err("resource_hash");
    }
    let marker_ok = match (completion_v3, acquired) {
        (true, Some(value)) => is_lower_hex_64(value),
        (false, None) => true,
        _ => false,
    };
    if !marker_ok {
        return Err("resource_scope");
    }
    Ok(())
}

fn scan_entity_rows(
    buf: &[u8],
    pos: &mut usize,
    eof: &mut bool,
) -> Result<Vec<RawEntityRow>, &'static str> {
    let mut rows = Vec::new();
    while buf.len() - *pos >= 2 {
        let row_start = *pos;
        let ncols = read_be_i16(buf, *pos);
        *pos += 2;
        if ncols == -1 {
            *eof = true;
            break;
        }
        if ncols != ENTITY_COPY_COLS {
            return Err("unexpected compact-v2 entity binary COPY column count");
        }
        let (Some(rtype), Some(rid), Some(hash), Some(acquired), Some(read_bytes), Some(body)) = (
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            next_field_range(buf, pos)?,
            require_i64_field(buf, pos)?,
            next_field_range(buf, pos)?,
        ) else {
            *pos = row_start;
            break;
        };
        rows.push(RawEntityRow {
            rtype,
            rid,
            hash,
            acquired,
            read_bytes,
            body,
        });
    }
    Ok(rows)
}

fn scan_role_rows(
    buf: &[u8],
    pos: &mut usize,
    eof: &mut bool,
) -> Result<Vec<RawRoleRow>, &'static str> {
    let mut rows = Vec::new();
    while buf.len() - *pos >= 2 {
        let row_start = *pos;
        let ncols = read_be_i16(buf, *pos);
        *pos += 2;
        if ncols == -1 {
            *eof = true;
            break;
        }
        if ncols != ROLE_COPY_COLS {
            return Err("unexpected compact-v2 role binary COPY column count");
        }
        let (
            Some(rtype),
            Some(rid),
            Some(hash),
            Some(acquired),
            Some(read_bytes),
            Some(network_state),
            Some(network_set_id),
            Some(body),
        ) = (
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            require_field_range(buf, pos)?,
            next_field_range(buf, pos)?,
            require_i64_field(buf, pos)?,
            require_i16_field(buf, pos)?,
            optional_i32_field(buf, pos)?,
            next_field_range(buf, pos)?,
        )
        else {
            *pos = row_start;
            break;
        };
        rows.push(RawRoleRow {
            rtype,
            rid,
            hash,
            acquired,
            read_bytes,
            network_state,
            network_set_id,
            body,
        });
    }
    Ok(rows)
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
            (2, Some(set_id)) => match self.pre_resolved_sets.get(&set_id) {
                Some(PreResolvedNetSet::Resolved(entry)) => NetSource::Set(set_id, entry),
                _ => return RoleEvalOutcome::Fallback,
            },
            _ => return RoleEvalOutcome::Fallback,
        };
        let period_bound = if fields.period_start.is_some() || fields.period_end.is_some() {
            Some((
                fields.period_start.as_deref().map(take_10_chars),
                fields.period_end.as_deref().map(take_10_chars),
            ))
        } else {
            None
        };
        let empty_network = match net_source {
            NetSource::Inline => fields.network_refs.is_empty(),
            NetSource::Null => true,
            NetSource::Set(_, entry) => entry.is_raw_empty,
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
        net_source: NetSource<'p>,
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
            NetSource::Null => Ok(CompactRoleAction::Skip),
            NetSource::Set(set_id, entry) => {
                if entry.matched_rle.is_empty() {
                    return Ok(CompactRoleAction::Skip);
                }
                if fields.location_refs.is_empty() {
                    return Ok(CompactRoleAction::ProviderOnlyBySet {
                        npi: subject_npi.as_slice(),
                        set_id,
                    });
                }
                let Some(dedup_locs) = self.match_locations(&fields.location_refs) else {
                    return Ok(CompactRoleAction::Skip);
                };
                Ok(CompactRoleAction::HyperedgeBySet {
                    npi: subject_npi.as_slice(),
                    set_id,
                    locs: dedup_locs,
                })
            }
            NetSource::Inline => {
                let mut matched_nets: Vec<&'b [u8]> = Vec::with_capacity(fields.network_refs.len());
                for raw_ref in &fields.network_refs {
                    if let Some(net_id) =
                        strip_typed_ref(raw_ref.as_bytes(), self.source_prefix, b"Organization/")
                        && let Some(stored) = self.networks.get(net_id)
                    {
                        matched_nets.push(stored.as_slice());
                    }
                }
                if matched_nets.is_empty() {
                    return Ok(CompactRoleAction::Skip);
                }
                if fields.location_refs.is_empty() {
                    matched_nets.sort_unstable();
                    matched_nets.dedup();
                    return Ok(CompactRoleAction::ProviderOnlyInline {
                        npi: subject_npi.as_slice(),
                        distinct_nets: matched_nets,
                    });
                }
                let Some(dedup_locs) = self.match_locations(&fields.location_refs) else {
                    return Ok(CompactRoleAction::Skip);
                };
                matched_nets.sort_unstable();
                let mut dedup_nets = Vec::with_capacity(matched_nets.len());
                run_length_encode(&matched_nets, &mut dedup_nets);
                Ok(CompactRoleAction::HyperedgeInline {
                    npi: subject_npi.as_slice(),
                    nets: dedup_nets,
                    locs: dedup_locs,
                })
            }
        }
    }

    fn match_locations<'b>(
        &self,
        location_refs: &[std::borrow::Cow<'_, str>],
    ) -> Option<RawRleList<'b>>
    where
        'a: 'b,
    {
        let mut matched: Vec<&'b [u8]> = Vec::with_capacity(location_refs.len());
        for raw_ref in location_refs {
            if let Some(loc_id) =
                strip_typed_ref(raw_ref.as_bytes(), self.source_prefix, b"Location/")
                && let Some((stored_key, _)) = self.locations.get_key_value(loc_id)
            {
                matched.push(stored_key.as_slice());
            }
        }
        if matched.is_empty() {
            return None;
        }
        matched.sort_unstable();
        let mut dedup_locs = Vec::with_capacity(matched.len());
        run_length_encode(&matched, &mut dedup_locs);
        Some(dedup_locs)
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
    accepted_arena: &'s mut Vec<u8>,
    accepted_roles: &'s mut Vec<AcceptedRole>,
    extra_role_arena: &'s mut Vec<u8>,
    extra_role_ids: &'s mut [Vec<ArenaSpan>; 2],
    pre_resolved_sets: &'s mut FastHashMap<i32, PreResolvedNetSet>,
}

impl CompactRoleSink<'_> {
    fn intern_pre_resolved_net_set(&mut self, set_id: i32) -> Result<u32, &'static str> {
        let Some(PreResolvedNetSet::Resolved(entry)) = self.pre_resolved_sets.get_mut(&set_id)
        else {
            return Err("missing pre-resolved compact-v2 network set");
        };
        if let Some(cached) = entry.cached_raw_net_set {
            return Ok(cached);
        }
        let mut net_entries = Vec::with_capacity(entry.matched_rle.len());
        for (net_key, mult) in &entry.matched_rle {
            let raw_id = TypedHyperedgeProducer::intern_raw_key(
                self.raw_net_ids,
                self.raw_net_keys,
                net_key,
            )?;
            net_entries.push((raw_id, *mult));
        }
        let raw_net_set = TypedHyperedgeProducer::intern_raw_set(
            self.raw_net_sets,
            self.raw_net_set_list,
            net_entries,
        )?;
        entry.cached_raw_net_set = Some(raw_net_set);
        Ok(raw_net_set)
    }

    fn push_provider_only(
        &mut self,
        npi: &[u8],
        is_affiliation: bool,
        resource_id: &[u8],
        set_id: Option<i32>,
        inline_keys: &[&[u8]],
    ) -> Result<(), &'static str> {
        let provider_span = push_span(self.provider_only_arena, npi)?;
        let rid_span = push_span(self.provider_only_arena, resource_id)?;
        if let Some(sid) = set_id {
            let Some(PreResolvedNetSet::Resolved(entry)) = self.pre_resolved_sets.get(&sid) else {
                return Err("missing pre-resolved compact-v2 network set");
            };
            for (net_key, _) in &entry.matched_rle {
                let net_span = push_span(self.provider_only_arena, net_key)?;
                self.provider_only_roles.push(ProviderOnlyRecord {
                    network_key: net_span,
                    provider_id: provider_span,
                    is_affiliation,
                    resource_id: rid_span,
                });
            }
        } else {
            for &net_key in inline_keys {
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
        locs: &[(&[u8], i64)],
    ) -> Result<(), &'static str> {
        let mut loc_entries = Vec::with_capacity(locs.len());
        for &(loc_key, mult) in locs {
            let raw_id = TypedHyperedgeProducer::intern_raw_key(
                self.raw_loc_ids,
                self.raw_loc_keys,
                loc_key,
            )?;
            loc_entries.push((raw_id, mult));
        }
        let raw_loc_set = TypedHyperedgeProducer::intern_raw_set(
            self.raw_loc_sets,
            self.raw_loc_set_list,
            loc_entries,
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
            self.period_bounds_set.insert(bound);
        }
        if item.empty_network {
            *self.empty_network_role_count += 1;
        }
        let is_affiliation = item.is_affiliation;
        let resource_id = item.resource_id;
        match item.action {
            CompactRoleAction::Skip => self.record_extra_role_id(is_affiliation, resource_id),
            CompactRoleAction::ProviderOnlyBySet { npi, set_id } => {
                self.record_extra_role_id(is_affiliation, resource_id)?;
                self.push_provider_only(npi, is_affiliation, resource_id, Some(set_id), &[])
            }
            CompactRoleAction::ProviderOnlyInline { npi, distinct_nets } => {
                self.record_extra_role_id(is_affiliation, resource_id)?;
                self.push_provider_only(npi, is_affiliation, resource_id, None, &distinct_nets)
            }
            CompactRoleAction::HyperedgeBySet { npi, set_id, locs } => {
                let raw_net_set = self.intern_pre_resolved_net_set(set_id)?;
                self.push_accepted_role(npi, is_affiliation, resource_id, raw_net_set, &locs)
            }
            CompactRoleAction::HyperedgeInline { npi, nets, locs } => {
                let mut net_entries = Vec::with_capacity(nets.len());
                for &(net_key, mult) in &nets {
                    let raw_id = TypedHyperedgeProducer::intern_raw_key(
                        self.raw_net_ids,
                        self.raw_net_keys,
                        net_key,
                    )?;
                    net_entries.push((raw_id, mult));
                }
                let raw_net_set = TypedHyperedgeProducer::intern_raw_set(
                    self.raw_net_sets,
                    self.raw_net_set_list,
                    net_entries,
                )?;
                self.push_accepted_role(npi, is_affiliation, resource_id, raw_net_set, &locs)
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

fn verify_unique_role_keys(
    accepted_roles: &mut [AcceptedRole],
    accepted_arena: &[u8],
    extra_role_ids: &mut [Vec<ArenaSpan>; 2],
    extra_arena: &[u8],
) -> Result<(), &'static str> {
    accepted_roles.par_sort_unstable_by(|a, b| {
        a.is_affiliation.cmp(&b.is_affiliation).then_with(|| {
            a.resource_id
                .slice(accepted_arena)
                .cmp(b.resource_id.slice(accepted_arena))
        })
    });
    if accepted_roles.windows(2).any(|pair| {
        pair[0].is_affiliation == pair[1].is_affiliation
            && pair[0].resource_id.slice(accepted_arena)
                == pair[1].resource_id.slice(accepted_arena)
    }) {
        return Err("resource_order");
    }
    let aff_split = accepted_roles.partition_point(|role| !role.is_affiliation);
    let accepted_partitions = [&accepted_roles[..aff_split], &accepted_roles[aff_split..]];
    for (kind_idx, extra) in extra_role_ids.iter_mut().enumerate() {
        if extra.is_empty() {
            continue;
        }
        extra.par_sort_unstable_by(|a, b| a.slice(extra_arena).cmp(b.slice(extra_arena)));
        if extra
            .windows(2)
            .any(|pair| pair[0].slice(extra_arena) == pair[1].slice(extra_arena))
        {
            return Err("resource_order");
        }
        let acc = accepted_partitions[kind_idx];
        let (mut i, mut j) = (0usize, 0usize);
        while i < acc.len() && j < extra.len() {
            match acc[i]
                .resource_id
                .slice(accepted_arena)
                .cmp(extra[j].slice(extra_arena))
            {
                std::cmp::Ordering::Equal => return Err("resource_order"),
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
            }
        }
    }
    Ok(())
}

impl StreamingTypedHyperedgeCapture {
    fn require_compact_mode_open(&self) -> Result<(), &'static str> {
        if self.finalized || self.plan_tiers || self.last_key.is_some() || self.compact_v2.aborted {
            return Err("compact-v2 streaming is unavailable in current capture state");
        }
        Ok(())
    }

    pub fn load_compact_v2_network_refs_inner(
        &mut self,
        sets: Vec<(i32, Vec<i32>)>,
        tokens: Vec<(i32, String)>,
    ) -> Result<(), &'static str> {
        self.require_compact_mode_open()?;
        if self.compact_v2.entity_copy.is_started()
            || self.compact_v2.role_copy.is_started()
            || self.compact_v2.entities_finished
        {
            return Err("compact-v2 network refs must be loaded before streaming rows");
        }
        self.compact_v2.started = true;
        self.compact_v2.net_sets.clear();
        self.compact_v2.net_sets.reserve(sets.len());
        for (set_id, token_ids) in sets {
            self.compact_v2.net_sets.insert(set_id, token_ids);
        }
        self.compact_v2.net_tokens.clear();
        self.compact_v2.net_tokens.reserve(tokens.len());
        for (token_id, ref_text) in tokens {
            self.compact_v2.net_tokens.insert(token_id, ref_text);
        }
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
        self.finalize_locations()?;
        self.compact_v2.clear_entity_keys();
        self.pre_resolve_compact_network_sets();
        self.compact_v2.entities_finished = true;
        Ok(())
    }

    fn pre_resolve_compact_network_sets(&mut self) {
        let sets = std::mem::take(&mut self.compact_v2.net_sets);
        let tokens = std::mem::take(&mut self.compact_v2.net_tokens);
        let mut resolved = FastHashMap::default();
        resolved.reserve(sets.len());
        for (set_id, token_ids) in sets {
            let mut matched_nets: Vec<&[u8]> = Vec::with_capacity(token_ids.len());
            let mut is_valid = true;
            for token_id in &token_ids {
                let Some(ref_text) = tokens.get(token_id) else {
                    is_valid = false;
                    break;
                };
                if ref_text.as_bytes().contains(&0) {
                    is_valid = false;
                    break;
                }
                if let Some(net_id) =
                    strip_typed_ref(ref_text.as_bytes(), &self.source_prefix, b"Organization/")
                    && self.networks.contains(net_id)
                {
                    matched_nets.push(net_id);
                }
            }
            if !is_valid {
                resolved.insert(set_id, PreResolvedNetSet::Fallback);
                continue;
            }
            matched_nets.sort_unstable();
            let mut rle_refs = Vec::with_capacity(matched_nets.len());
            run_length_encode(&matched_nets, &mut rle_refs);
            let matched_rle = rle_refs
                .into_iter()
                .map(|(net_id, mult)| (net_id.to_vec(), mult))
                .collect();
            resolved.insert(
                set_id,
                PreResolvedNetSet::Resolved(ResolvedNetSetEntry {
                    is_raw_empty: token_ids.is_empty(),
                    matched_rle,
                    cached_raw_net_set: None,
                }),
            );
        }
        self.compact_v2.pre_resolved_sets = resolved;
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
                    networks: &self.networks,
                    locations: &self.locations,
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
                accepted_arena: &mut self.accepted_arena,
                accepted_roles: &mut self.accepted_roles,
                extra_role_arena: &mut self.compact_v2.extra_role_arena,
                extra_role_ids: &mut self.compact_v2.extra_role_ids,
                pre_resolved_sets: &mut self.compact_v2.pre_resolved_sets,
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
            &mut self.accepted_roles,
            &self.accepted_arena,
            &mut self.compact_v2.extra_role_ids,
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
