// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Direct single-pass Rust streaming producer for Stage 4 `descriptor_version = 7`.
//!
//! Exploits strict `"C"` collation ordering of FHIR witness streams
//! (`InsurancePlan < Location < Organization < OrganizationAffiliation < Practitioner < PractitionerRole`)
//! to canonicalize addresses and resolve factored role hyperedges directly in memory without
//! materializing `source_cells` or `source_addresses` in PostgreSQL.

use super::compact_v2_stream::CompactV2StreamState;
use super::hyperedge_producer::{
    push_span, AcceptedRole, ArenaSpan, CanonicalSet, TypedHyperedgeProducer,
};
use super::pair_producer::LocationEntry;
use super::streaming_capture_helpers::{
    parse_iso_ymd, parse_projected_row, raw_address_sha256_str, take_10_chars, DirectRoleContext,
    DirectRoleResolution, FastHashSet, ParseRowOutcome, ParsedRow,
};
use super::{parse_uuid_str, FastHashMap};
use crate::address_canon::canonicalize_address;
use crate::fhir_plan_tier_copy::PlanTierSelectorCache;
use crate::fhir_typed_copy::{resolve_cell_subject_and_npi, TypedCellPolicy, PARALLEL_THRESHOLD};
use crate::fhir_witness_page::{validate_witness_page, WitnessPageRow, WitnessValidationOptions};
use crate::npi_identifier::{npi_validity, NpiValidity};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

const PARALLEL_ROLE_THRESHOLD: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedPageStatus {
    Accepted { has_insurance_plan: bool },
    PlanCacheMiss,
    Fallback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamingCaptureCounts {
    pub source_rows: i64,
    pub projected_rows: i64,
    pub pair_rows: i64,
    pub reference_rows: i64,
    pub provider_only_roles: i64,
}

#[derive(Default)]
pub(super) struct StreamEmitCursors {
    pub(super) networks: usize,
    pub(super) locations: usize,
    pub(super) network_sets: usize,
    pub(super) location_sets: usize,
    pub(super) roles: usize,
    pub(super) provider_only_roles: usize,
    pub(super) period_bounds: usize,
    pub(super) organizations: usize,
}

pub(super) struct ProviderOnlyRecord {
    pub(super) network_key: ArenaSpan,
    pub(super) provider_id: ArenaSpan,
    pub(super) is_affiliation: bool,
    pub(super) resource_id: ArenaSpan,
}

pub struct StreamingCaptureConfig {
    pub dataset_id: String,
    pub source_id: String,
    pub source_uri_base: String,
    pub as_of_iso: String,
    pub expected_counts: BTreeMap<String, usize>,
    pub completion_v3: bool,
    pub plan_tiers: bool,
    pub cell_policy: TypedCellPolicy,
    pub max_page_bytes: usize,
}

pub(super) fn is_projected_kind(kind: &str) -> bool {
    matches!(
        kind,
        "Location"
            | "Organization"
            | "OrganizationAffiliation"
            | "Practitioner"
            | "PractitionerRole"
    )
}

#[cfg_attr(feature = "python", pyo3::pyclass)]
pub struct StreamingTypedHyperedgeCapture {
    dataset_id: String,
    pub(super) source_id: String,
    pub(super) source_prefix: Vec<u8>,
    pub(super) as_of: (i32, u8, u8),
    pub(super) allowed_kinds: BTreeSet<String>,
    pub(super) expected_counts: BTreeMap<String, usize>,
    pub(super) seen_counts: BTreeMap<String, usize>,
    pub(super) completion_v3: bool,
    pub(super) plan_tiers: bool,
    pub(super) cell_policy: TypedCellPolicy,
    pub(super) max_page_bytes: usize,
    pub(super) last_key: Option<(String, String)>,

    pub(super) source_rows: i64,
    pub(super) projected_rows: i64,
    pub(super) empty_network_role_count: i64,

    locations_finalized: bool,
    raw_addr_by_key: FastHashMap<[u8; 32], usize>,
    raw_addrs: Vec<[Option<String>; 6]>,
    pending_locations: Vec<(Vec<u8>, [u8; 16], usize)>,

    pub(super) locations: FastHashMap<Vec<u8>, LocationEntry>,
    pub(super) networks: FastHashSet<Vec<u8>>,
    pub(super) organizations: FastHashMap<Vec<u8>, Vec<u8>>,
    pub(super) practitioners: FastHashMap<Vec<u8>, Vec<u8>>,

    pub(super) org_coverage: Vec<(Vec<u8>, [u8; 64])>,
    pub(super) period_bounds_set: FastHashSet<(Option<String>, Option<String>)>,
    pub(super) provider_only_arena: Vec<u8>,
    pub(super) provider_only_roles: Vec<ProviderOnlyRecord>,

    pub(super) raw_net_ids: FastHashMap<Vec<u8>, u32>,
    pub(super) raw_net_keys: Vec<Vec<u8>>,
    pub(super) raw_loc_ids: FastHashMap<Vec<u8>, u32>,
    pub(super) raw_loc_keys: Vec<Vec<u8>>,
    pub(super) raw_net_sets: FastHashMap<Vec<(u32, i64)>, u32>,
    pub(super) raw_net_set_list: Vec<Vec<(u32, i64)>>,
    pub(super) raw_loc_sets: FastHashMap<Vec<(u32, i64)>, u32>,
    pub(super) raw_loc_set_list: Vec<Vec<(u32, i64)>>,

    pub(super) accepted_arena: Vec<u8>,
    pub(super) accepted_roles: Vec<AcceptedRole>,

    pub(super) compact_v2: CompactV2StreamState,

    pub(super) finalized: bool,
    pub(super) canon_networks: Vec<Vec<u8>>,
    pub(super) canon_locations: Vec<Vec<u8>>,
    pub(super) canon_net_sets: Vec<CanonicalSet>,
    pub(super) canon_loc_sets: Vec<CanonicalSet>,
    pub(super) canon_period_bounds: Vec<(Option<String>, Option<String>)>,
    pair_rows: i64,
    reference_rows: i64,
    pub(super) cursors: StreamEmitCursors,
}

impl StreamingTypedHyperedgeCapture {
    pub fn new_inner(config: StreamingCaptureConfig) -> Result<Self, &'static str> {
        let as_of = parse_iso_ymd(&config.as_of_iso).ok_or("as_of")?;
        let trimmed = config.source_uri_base.trim_end_matches('/');
        let mut source_prefix = Vec::with_capacity(trimmed.len() + 1);
        source_prefix.extend_from_slice(trimmed.as_bytes());
        source_prefix.push(b'/');
        let allowed_kinds: BTreeSet<String> = config.expected_counts.keys().cloned().collect();
        let seen_counts: BTreeMap<String, usize> = config
            .expected_counts
            .keys()
            .map(|k| (k.clone(), 0))
            .collect();
        Ok(Self {
            dataset_id: config.dataset_id,
            source_id: config.source_id,
            source_prefix,
            as_of,
            allowed_kinds,
            expected_counts: config.expected_counts,
            seen_counts,
            completion_v3: config.completion_v3,
            plan_tiers: config.plan_tiers,
            cell_policy: config.cell_policy,
            max_page_bytes: config.max_page_bytes,
            last_key: None,
            source_rows: 0,
            projected_rows: 0,
            empty_network_role_count: 0,
            locations_finalized: false,
            raw_addr_by_key: FastHashMap::default(),
            raw_addrs: Vec::new(),
            pending_locations: Vec::new(),
            locations: FastHashMap::default(),
            networks: FastHashSet::default(),
            organizations: FastHashMap::default(),
            practitioners: FastHashMap::default(),
            org_coverage: Vec::new(),
            period_bounds_set: FastHashSet::default(),
            provider_only_arena: Vec::new(),
            provider_only_roles: Vec::new(),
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
            compact_v2: CompactV2StreamState::default(),
            finalized: false,
            canon_networks: Vec::new(),
            canon_locations: Vec::new(),
            canon_net_sets: Vec::new(),
            canon_loc_sets: Vec::new(),
            canon_period_bounds: Vec::new(),
            pair_rows: 0,
            reference_rows: 0,
            cursors: StreamEmitCursors::default(),
        })
    }

    pub fn feed_witness_rows(
        &mut self,
        rows: &[WitnessPageRow<'_>],
        plan_cache: Option<&PlanTierSelectorCache>,
    ) -> Result<FeedPageStatus, &'static str> {
        if self.finalized || self.compact_v2.is_started() {
            return Err("cannot feed witness rows after streaming capture is finalized");
        }
        let after_ref = self
            .last_key
            .as_ref()
            .map(|(rtype, rid)| (rtype.as_str(), rid.as_str()));
        let options = WitnessValidationOptions {
            dataset_id: &self.dataset_id,
            allowed_kinds: Some(&self.allowed_kinds),
            after: after_ref,
            check_marker: true,
            completion_v3: self.completion_v3,
            validate_ids: true,
            validate_hashes: true,
            max_bytes: self.max_page_bytes,
        };
        let summary = validate_witness_page(rows, &options)?;
        for (kind, &delta) in &summary.counts {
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
        let has_insurance_plan = summary.counts.contains_key("InsurancePlan");

        let projected_rows: Vec<&WitnessPageRow<'_>> = rows
            .iter()
            .filter(|row| is_projected_kind(row.resource_type))
            .collect();
        let parsed_outcomes: Vec<ParseRowOutcome<'_>> =
            if projected_rows.len() >= PARALLEL_THRESHOLD {
                projected_rows
                    .par_iter()
                    .map(|row| {
                        parse_projected_row(
                            row,
                            &self.source_id,
                            self.cell_policy,
                            self.plan_tiers,
                            plan_cache,
                        )
                    })
                    .collect()
            } else {
                projected_rows
                    .iter()
                    .map(|row| {
                        parse_projected_row(
                            row,
                            &self.source_id,
                            self.cell_policy,
                            self.plan_tiers,
                            plan_cache,
                        )
                    })
                    .collect()
            };

        let mut parsed = Vec::with_capacity(parsed_outcomes.len());
        let mut saw_cache_miss = false;
        for outcome in parsed_outcomes {
            match outcome {
                ParseRowOutcome::Parsed(row) => parsed.push(*row),
                ParseRowOutcome::PlanCacheMiss => saw_cache_miss = true,
                ParseRowOutcome::Fallback => return Ok(FeedPageStatus::Fallback),
                ParseRowOutcome::Hard(code) => return Err(code),
            }
        }
        if saw_cache_miss {
            return Ok(FeedPageStatus::PlanCacheMiss);
        }

        // Process contiguous same-type runs in strict "C" order.
        let mut run_start = 0usize;
        while run_start < parsed.len() {
            let run_type = parsed[run_start].resource_type;
            let mut run_end = run_start + 1;
            while run_end < parsed.len() && parsed[run_end].resource_type == run_type {
                run_end += 1;
            }
            if !self.locations_finalized && run_type > "Location" {
                self.finalize_locations()?;
            }
            match self.ingest_same_type_run(run_type, &parsed[run_start..run_end]) {
                Ok(()) => {}
                Err("fallback") => return Ok(FeedPageStatus::Fallback),
                Err(code) => return Err(code),
            }
            run_start = run_end;
        }
        if !self.locations_finalized && summary.last_type.as_str() > "Location" {
            self.finalize_locations()?;
        }

        for (kind, delta) in summary.counts {
            *self.seen_counts.entry(kind).or_insert(0) += delta;
        }
        self.source_rows += rows.len() as i64;
        self.projected_rows += parsed.len() as i64;
        self.last_key = Some((summary.last_type, summary.last_id));
        Ok(FeedPageStatus::Accepted { has_insurance_plan })
    }

    fn ingest_same_type_run(
        &mut self,
        run_type: &str,
        run: &[ParsedRow<'_>],
    ) -> Result<(), &'static str> {
        match run_type {
            "Location" => self.ingest_locations(run),
            "Organization" => self.ingest_organizations(run),
            "Practitioner" => {
                if !self.organizations.is_empty() {
                    self.organizations.clear();
                    self.organizations.shrink_to_fit();
                }
                self.ingest_practitioners(run)
            }
            "OrganizationAffiliation" => self.ingest_roles(true, run),
            "PractitionerRole" => self.ingest_roles(false, run),
            _ => Ok(()),
        }
    }

    pub(super) fn ingest_locations(&mut self, run: &[ParsedRow<'_>]) -> Result<(), &'static str> {
        let keys: Vec<[u8; 32]> = if run.len() >= PARALLEL_THRESHOLD {
            run.par_iter()
                .map(|row| {
                    let borrowed: [Option<&str>; 6] = [
                        row.fields.address[0].as_deref(),
                        row.fields.address[1].as_deref(),
                        row.fields.address[2].as_deref(),
                        row.fields.address[3].as_deref(),
                        row.fields.address[4].as_deref(),
                        row.fields.address[5].as_deref(),
                    ];
                    raw_address_sha256_str(&borrowed)
                })
                .collect()
        } else {
            run.iter()
                .map(|row| {
                    let borrowed: [Option<&str>; 6] = [
                        row.fields.address[0].as_deref(),
                        row.fields.address[1].as_deref(),
                        row.fields.address[2].as_deref(),
                        row.fields.address[3].as_deref(),
                        row.fields.address[4].as_deref(),
                        row.fields.address[5].as_deref(),
                    ];
                    raw_address_sha256_str(&borrowed)
                })
                .collect()
        };
        for (row, raw_key) in run.iter().zip(keys) {
            let addr_idx = match self.raw_addr_by_key.get(&raw_key) {
                Some(&existing_idx) => {
                    let existing = &self.raw_addrs[existing_idx];
                    if existing[0].as_deref() != row.fields.address[0].as_deref()
                        || existing[1].as_deref() != row.fields.address[1].as_deref()
                        || existing[2].as_deref() != row.fields.address[2].as_deref()
                        || existing[3].as_deref() != row.fields.address[3].as_deref()
                        || existing[4].as_deref() != row.fields.address[4].as_deref()
                        || existing[5].as_deref() != row.fields.address[5].as_deref()
                    {
                        return Err("raw_address_collision");
                    }
                    existing_idx
                }
                None => {
                    let addr: [Option<String>; 6] = [
                        row.fields.address[0].as_deref().map(str::to_owned),
                        row.fields.address[1].as_deref().map(str::to_owned),
                        row.fields.address[2].as_deref().map(str::to_owned),
                        row.fields.address[3].as_deref().map(str::to_owned),
                        row.fields.address[4].as_deref().map(str::to_owned),
                        row.fields.address[5].as_deref().map(str::to_owned),
                    ];
                    let idx = self.raw_addrs.len();
                    self.raw_addrs.push(addr);
                    self.raw_addr_by_key.insert(raw_key, idx);
                    idx
                }
            };
            if row.fields.status.as_deref() != Some("inactive") {
                let site_id = row.site_id.ok_or("invalid_site_id")?;
                self.pending_locations.push((
                    row.resource_id.as_bytes().to_vec(),
                    site_id,
                    addr_idx,
                ));
            }
        }
        Ok(())
    }

    pub(super) fn finalize_locations(&mut self) -> Result<(), &'static str> {
        if self.locations_finalized {
            return Ok(());
        }
        if self.raw_addrs.is_empty() {
            self.locations_finalized = true;
            return Ok(());
        }
        let canonicalized: Vec<Option<([u8; 16], String)>> = self
            .raw_addrs
            .par_iter()
            .map(|addr| {
                let result = canonicalize_address(
                    addr[0].as_deref(),
                    addr[1].as_deref(),
                    addr[2].as_deref(),
                    addr[3].as_deref(),
                    addr[4].as_deref(),
                    addr[5].as_deref(),
                );
                match (result.address_key, result.identity_key) {
                    (Some(key_str), Some(identity)) => {
                        parse_uuid_str(&key_str).map(|uuid| (uuid, identity))
                    }
                    _ => None,
                }
            })
            .collect();

        let mut identities_by_key: FastHashMap<[u8; 16], usize> = FastHashMap::default();
        for (idx, item) in canonicalized.iter().enumerate() {
            if let Some((addr_key, identity)) = item {
                if let Some(&prev_idx) = identities_by_key.get(addr_key) {
                    let prev_id = &canonicalized[prev_idx].as_ref().unwrap().1;
                    if prev_id != identity {
                        return Err("canonical_collision");
                    }
                } else {
                    identities_by_key.insert(*addr_key, idx);
                }
            }
        }

        let mut new_locations: FastHashMap<Vec<u8>, LocationEntry> = FastHashMap::default();
        new_locations.reserve(self.pending_locations.len());
        for (resource_id, site_id, addr_idx) in &self.pending_locations {
            if let Some((address_key, identity)) = &canonicalized[*addr_idx]
                && identity.ends_with("|street")
                && new_locations
                    .insert(
                        resource_id.clone(),
                        LocationEntry {
                            site_id: *site_id,
                            address_key: *address_key,
                            canonical_identity: identity.as_bytes().to_vec(),
                        },
                    )
                    .is_some()
            {
                return Err("resource_order");
            }
        }
        self.locations = new_locations;
        self.pending_locations.clear();
        self.pending_locations.shrink_to_fit();
        self.raw_addr_by_key.clear();
        self.raw_addr_by_key.shrink_to_fit();
        self.raw_addrs.clear();
        self.raw_addrs.shrink_to_fit();
        self.locations_finalized = true;
        Ok(())
    }

    pub(super) fn ingest_organizations(
        &mut self,
        run: &[ParsedRow<'_>],
    ) -> Result<(), &'static str> {
        for row in run {
            let hash_bytes = row.payload_hash.as_bytes();
            if hash_bytes.len() != 64 {
                return Err("resource_hash");
            }
            let mut hash_arr = [0u8; 64];
            hash_arr.copy_from_slice(hash_bytes);
            let rid_bytes = row.resource_id.as_bytes().to_vec();
            self.org_coverage.push((rid_bytes.clone(), hash_arr));
            if row.fields.active != Some(false) {
                self.networks.insert(rid_bytes.clone());
                if let Some(npi) = row.fields.npi.as_deref()
                    && npi_validity(npi) == NpiValidity::Valid
                {
                    self.organizations
                        .insert(rid_bytes, npi.as_bytes().to_vec());
                }
            }
        }
        Ok(())
    }

    pub(super) fn ingest_practitioners(
        &mut self,
        run: &[ParsedRow<'_>],
    ) -> Result<(), &'static str> {
        for row in run {
            if row.fields.active != Some(false)
                && let Some(npi) = row.fields.npi.as_deref()
                && npi_validity(npi) == NpiValidity::Valid
                && self
                    .practitioners
                    .insert(row.resource_id.as_bytes().to_vec(), npi.as_bytes().to_vec())
                    .is_some()
            {
                return Err("resource_order");
            }
        }
        Ok(())
    }

    fn ingest_roles(
        &mut self,
        is_affiliation: bool,
        run: &[ParsedRow<'_>],
    ) -> Result<(), &'static str> {
        for row in run {
            if row.fields.period_start.is_some() || row.fields.period_end.is_some() {
                let start = row.fields.period_start.as_deref().map(take_10_chars);
                let end = row.fields.period_end.as_deref().map(take_10_chars);
                self.period_bounds_set.insert((start, end));
            }
            if row.fields.network_refs.is_empty() {
                self.empty_network_role_count += 1;
            }
        }

        let subjects = if is_affiliation {
            &self.organizations
        } else {
            &self.practitioners
        };
        let fallback_flag = self.cell_policy.affiliation_primary_org_fallback;
        let ctx = DirectRoleContext {
            source_prefix: &self.source_prefix,
            plan_tiers: self.plan_tiers,
            as_of: self.as_of,
            subjects,
            networks: &self.networks,
            locations: &self.locations,
        };
        let resolved: Vec<Result<DirectRoleResolution<'_>, &'static str>> =
            if run.len() >= PARALLEL_ROLE_THRESHOLD {
                run.par_iter()
                    .map(|row| {
                        let (subject_ref, effective_npi) =
                            resolve_cell_subject_and_npi(row.kind, &row.fields, fallback_flag);
                        ctx.resolve_role(
                            is_affiliation,
                            row.resource_id.as_bytes(),
                            subject_ref,
                            effective_npi,
                            &row.fields,
                        )
                    })
                    .collect()
            } else {
                run.iter()
                    .map(|row| {
                        let (subject_ref, effective_npi) =
                            resolve_cell_subject_and_npi(row.kind, &row.fields, fallback_flag);
                        ctx.resolve_role(
                            is_affiliation,
                            row.resource_id.as_bytes(),
                            subject_ref,
                            effective_npi,
                            &row.fields,
                        )
                    })
                    .collect()
            };

        for item in resolved {
            match item? {
                DirectRoleResolution::Skip => {}
                DirectRoleResolution::ProviderOnly {
                    npi,
                    is_affiliation,
                    resource_id,
                    distinct_nets,
                } => {
                    let provider_span = push_span(&mut self.provider_only_arena, npi)?;
                    let rid_span = push_span(&mut self.provider_only_arena, resource_id)?;
                    for net_key in distinct_nets {
                        let net_span = push_span(&mut self.provider_only_arena, net_key)?;
                        self.provider_only_roles.push(ProviderOnlyRecord {
                            network_key: net_span,
                            provider_id: provider_span,
                            is_affiliation,
                            resource_id: rid_span,
                        });
                    }
                }
                DirectRoleResolution::Hyperedge {
                    npi,
                    is_affiliation,
                    resource_id,
                    nets,
                    locs,
                } => {
                    let mut net_entries = Vec::with_capacity(nets.len());
                    for (net_key, mult) in nets {
                        let raw_id = TypedHyperedgeProducer::intern_raw_key(
                            &mut self.raw_net_ids,
                            &mut self.raw_net_keys,
                            net_key,
                        )?;
                        net_entries.push((raw_id, mult));
                    }
                    let raw_net_set = TypedHyperedgeProducer::intern_raw_set(
                        &mut self.raw_net_sets,
                        &mut self.raw_net_set_list,
                        net_entries,
                    )?;
                    let mut loc_entries = Vec::with_capacity(locs.len());
                    for (loc_key, mult) in locs {
                        let raw_id = TypedHyperedgeProducer::intern_raw_key(
                            &mut self.raw_loc_ids,
                            &mut self.raw_loc_keys,
                            loc_key,
                        )?;
                        loc_entries.push((raw_id, mult));
                    }
                    let raw_loc_set = TypedHyperedgeProducer::intern_raw_set(
                        &mut self.raw_loc_sets,
                        &mut self.raw_loc_set_list,
                        loc_entries,
                    )?;
                    let npi_span = push_span(&mut self.accepted_arena, npi)?;
                    let rid_span = push_span(&mut self.accepted_arena, resource_id)?;
                    self.accepted_roles.push(AcceptedRole {
                        npi: npi_span,
                        is_affiliation,
                        resource_id: rid_span,
                        net_set_id: raw_net_set as i32,
                        loc_set_id: raw_loc_set as i32,
                    });
                }
            }
        }
        Ok(())
    }

    pub fn finalize_inner(&mut self) -> Result<StreamingCaptureCounts, &'static str> {
        if self.finalized {
            return Ok(self.current_counts());
        }
        if self.compact_v2.is_started() {
            self.compact_v2.require_finished()?;
        }
        if self.seen_counts != self.expected_counts {
            return Err("source_counts");
        }
        self.finalize_locations()?;
        self.org_coverage.par_sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if self
            .org_coverage
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0)
        {
            return Err("resource_order");
        }

        self.compact_v2.clear_dictionaries();
        let _ = std::mem::take(&mut self.practitioners);
        let _ = std::mem::take(&mut self.organizations);
        let _ = std::mem::take(&mut self.networks);

        let (raw_to_canon_net, canon_networks) =
            TypedHyperedgeProducer::canonicalize_keys(&self.raw_net_keys)?;
        let _ = std::mem::take(&mut self.raw_net_ids);
        let _ = std::mem::take(&mut self.raw_net_keys);

        let (raw_to_canon_loc, canon_locations) =
            TypedHyperedgeProducer::canonicalize_keys(&self.raw_loc_keys)?;
        let _ = std::mem::take(&mut self.raw_loc_ids);
        let _ = std::mem::take(&mut self.raw_loc_keys);

        let (raw_to_canon_net_set, canon_net_sets) =
            TypedHyperedgeProducer::canonicalize_sets(&self.raw_net_set_list, &raw_to_canon_net)?;
        let _ = std::mem::take(&mut self.raw_net_sets);
        let _ = std::mem::take(&mut self.raw_net_set_list);
        drop(raw_to_canon_net);

        let (raw_to_canon_loc_set, canon_loc_sets) =
            TypedHyperedgeProducer::canonicalize_sets(&self.raw_loc_set_list, &raw_to_canon_loc)?;
        let _ = std::mem::take(&mut self.raw_loc_sets);
        let _ = std::mem::take(&mut self.raw_loc_set_list);
        drop(raw_to_canon_loc);

        let (pair_rows, reference_rows) = self
            .accepted_roles
            .par_chunks_mut(16_384)
            .map(|chunk| -> Result<(i64, i64), &'static str> {
                let mut local_pairs = 0i64;
                let mut local_refs = 0i64;
                for role in chunk {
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
                    local_pairs = local_pairs
                        .checked_add(role_pairs)
                        .ok_or("pair_rows sum overflow")?;
                    local_refs = local_refs
                        .checked_add(role_refs)
                        .ok_or("reference_rows sum overflow")?;
                }
                Ok((local_pairs, local_refs))
            })
            .try_reduce(
                || (0i64, 0i64),
                |(p1, r1), (p2, r2)| {
                    Ok((
                        p1.checked_add(p2).ok_or("pair_rows sum overflow")?,
                        r1.checked_add(r2).ok_or("reference_rows sum overflow")?,
                    ))
                },
            )?;
        drop(raw_to_canon_net_set);
        drop(raw_to_canon_loc_set);

        let arena = &self.accepted_arena;
        self.accepted_roles.par_sort_unstable_by(|a, b| {
            a.npi
                .slice(arena)
                .cmp(b.npi.slice(arena))
                .then_with(|| a.is_affiliation.cmp(&b.is_affiliation))
                .then_with(|| a.resource_id.slice(arena).cmp(b.resource_id.slice(arena)))
        });
        if self.accepted_roles.windows(2).any(|pair| {
            pair[0].is_affiliation == pair[1].is_affiliation
                && pair[0].npi.slice(arena) == pair[1].npi.slice(arena)
                && pair[0].resource_id.slice(arena) == pair[1].resource_id.slice(arena)
        }) {
            return Err("resource_order");
        }

        let po_arena = &self.provider_only_arena;
        self.provider_only_roles.par_sort_unstable_by(|a, b| {
            a.network_key
                .slice(po_arena)
                .cmp(b.network_key.slice(po_arena))
                .then_with(|| {
                    a.provider_id
                        .slice(po_arena)
                        .cmp(b.provider_id.slice(po_arena))
                })
                .then_with(|| a.is_affiliation.cmp(&b.is_affiliation))
                .then_with(|| {
                    a.resource_id
                        .slice(po_arena)
                        .cmp(b.resource_id.slice(po_arena))
                })
        });
        self.provider_only_roles.dedup_by(|a, b| {
            a.is_affiliation == b.is_affiliation
                && a.network_key.slice(po_arena) == b.network_key.slice(po_arena)
                && a.provider_id.slice(po_arena) == b.provider_id.slice(po_arena)
                && a.resource_id.slice(po_arena) == b.resource_id.slice(po_arena)
        });

        let mut canon_period_bounds: Vec<(Option<String>, Option<String>)> =
            std::mem::take(&mut self.period_bounds_set)
                .into_iter()
                .collect();
        canon_period_bounds.sort_unstable();

        self.canon_networks = canon_networks;
        self.canon_locations = canon_locations;
        self.canon_net_sets = canon_net_sets;
        self.canon_loc_sets = canon_loc_sets;
        self.canon_period_bounds = canon_period_bounds;
        self.pair_rows = pair_rows;
        self.reference_rows = reference_rows;
        self.cursors = StreamEmitCursors::default();
        self.finalized = true;
        Ok(self.current_counts())
    }

    fn current_counts(&self) -> StreamingCaptureCounts {
        StreamingCaptureCounts {
            source_rows: self.source_rows,
            projected_rows: self.projected_rows,
            pair_rows: self.pair_rows,
            reference_rows: self.reference_rows,
            provider_only_roles: self.empty_network_role_count,
        }
    }
}
