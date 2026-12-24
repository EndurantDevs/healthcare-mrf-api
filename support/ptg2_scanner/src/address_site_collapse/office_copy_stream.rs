// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming PostgreSQL binary COPY planner for `network_geo_search` office_key maps.

use super::office_copy_codec::{
    decode_candidate_tuple, encode_pg_text_array, format_uuid_bytes, CandidateRow,
};
use super::planner::{plan_same_site_collapse, SiteCollapseGroupInput, SiteCollapseRowInput};
use crate::fhir_typed_mapping::{read_be_i16, CopyStreamState, FastHashMap, Xxh3Hasher};
use crate::network_membership_codec::COPY_HEADER;
use std::collections::{BTreeSet, HashSet};
use std::hash::BuildHasherDefault;

pub const OFFICE_COPY_PLANNER_VERSION: &str = "office_copy_planner.v1";
const EXPECTED_INPUT_COLUMNS: i16 = 21;
const NATIVE_BATCH_SITES: usize = 16_384;
const ZERO_UUID: [u8; 16] = [0u8; 16];

type FastHashSet<K> = HashSet<K, BuildHasherDefault<Xxh3Hasher>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannerBackendMode {
    Auto,
    Rust,
    Python,
}

impl PlannerBackendMode {
    pub fn parse(mode: &str) -> Result<Self, &'static str> {
        match python_trim(mode).to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "rust" => Ok(Self::Rust),
            "python" => Ok(Self::Python),
            _ => Err("unsupported office copy planner backend mode"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PreparedSiteMeta {
    pub npi: i64,
    pub visible_ak_bytes: Vec<[u8; 16]>,
    pub visible_entity_types: Vec<String>,
    pub location_keys_by_vis_idx: Vec<Vec<String>>,
    pub extra_entity_types: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PreparedFallbackSite {
    pub meta: PreparedSiteMeta,
    pub group: SiteCollapseGroupInput,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OfficeCopyStats {
    pub input_rows: usize,
    pub candidate_site_count: usize,
    pub merged_cluster_count: usize,
    pub mapped_identity_count: usize,
}

pub struct OfficeKeyCopyPlannerCore {
    mode: PlannerBackendMode,
    min_score: i32,
    stream: CopyStreamState,
    native_finalized: bool,
    finished: bool,
    failed: bool,
    current_npi: Option<i64>,
    current_rows: Vec<CandidateRow>,
    pending_native_meta: Vec<PreparedSiteMeta>,
    pending_native_groups: Vec<SiteCollapseGroupInput>,
    fallback_sites: Vec<PreparedFallbackSite>,
    output_copy: Vec<u8>,
    stats: OfficeCopyStats,
}

impl OfficeKeyCopyPlannerCore {
    pub fn new(mode: PlannerBackendMode, min_score: i32) -> Self {
        let mut output_copy = Vec::with_capacity(64 * 1024);
        output_copy.extend_from_slice(COPY_HEADER);
        Self {
            mode,
            min_score,
            stream: CopyStreamState::default(),
            native_finalized: false,
            finished: false,
            failed: false,
            current_npi: None,
            current_rows: Vec::new(),
            pending_native_meta: Vec::new(),
            pending_native_groups: Vec::new(),
            fallback_sites: Vec::new(),
            output_copy,
            stats: OfficeCopyStats::default(),
        }
    }

    pub fn mark_failed(&mut self) {
        self.failed = true;
    }

    fn require_usable(&self) -> Result<(), &'static str> {
        if self.failed {
            return Err("OfficeKeyCopyPlanner failed after a previous error");
        }
        if self.finished {
            return Err("OfficeKeyCopyPlanner has already finished");
        }
        Ok(())
    }

    fn fail(&mut self, msg: &'static str) -> &'static str {
        self.failed = true;
        msg
    }

    pub fn pending_fallback_count(&self) -> usize {
        self.fallback_sites.len()
    }

    pub fn take_output_bytes(&mut self) -> Result<Vec<u8>, &'static str> {
        self.require_usable()?;
        Ok(std::mem::take(&mut self.output_copy))
    }

    pub fn take_fallback_sites(&mut self) -> Result<Vec<PreparedFallbackSite>, &'static str> {
        self.require_usable()?;
        Ok(std::mem::take(&mut self.fallback_sites))
    }

    pub fn feed_bytes(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        self.require_usable()?;
        if self.native_finalized {
            return Err(self.fail("OfficeKeyCopyPlanner has already finalized input"));
        }
        let mut decoded_rows: Vec<(Option<i64>, CandidateRow)> = Vec::new();
        if let Err(err) = self.stream.feed(chunk, |buf, pos, eof| {
            while *pos < buf.len() {
                if buf.len() - *pos < 2 {
                    break;
                }
                let ncols = read_be_i16(buf, *pos);
                if ncols == -1 {
                    *pos += 2;
                    *eof = true;
                    break;
                }
                if ncols != EXPECTED_INPUT_COLUMNS {
                    return Err("unexpected column count in office candidates binary COPY stream");
                }
                let start_pos = *pos;
                *pos += 2;
                match decode_candidate_tuple(buf, pos)? {
                    Some(row) => decoded_rows.push(row),
                    None => {
                        *pos = start_pos;
                        break;
                    }
                }
            }
            Ok(())
        }) {
            return Err(self.fail(err));
        }
        for (npi_opt, row) in decoded_rows {
            self.stats.input_rows += 1;
            let Some(npi) = npi_opt else {
                continue;
            };
            if let Some(prev_npi) = self.current_npi {
                if npi < prev_npi {
                    return Err(
                        self.fail("office candidates binary COPY stream is not ordered by npi")
                    );
                }
                if npi != prev_npi {
                    if let Err(err) = self.flush_current_npi() {
                        return Err(self.fail(err));
                    }
                    self.current_npi = Some(npi);
                }
            } else {
                self.current_npi = Some(npi);
            }
            self.current_rows.push(row);
        }
        Ok(())
    }

    pub fn finalize_native_phase(&mut self) -> Result<Vec<PreparedFallbackSite>, &'static str> {
        self.require_usable()?;
        if self.native_finalized {
            return Err(self.fail("OfficeKeyCopyPlanner native phase already finalized"));
        }
        if let Err(err) = self.stream.require_complete() {
            return Err(self.fail(err));
        }
        if let Err(err) = self.flush_current_npi() {
            return Err(self.fail(err));
        }
        if let Err(err) = self.flush_native_batch() {
            return Err(self.fail(err));
        }
        self.native_finalized = true;
        Ok(std::mem::take(&mut self.fallback_sites))
    }

    pub fn append_planned_clusters(
        &mut self,
        meta: &PreparedSiteMeta,
        clusters: &[Vec<usize>],
    ) -> Result<(), &'static str> {
        self.require_usable()?;
        if let Err(err) =
            encode_site_clusters(meta, clusters, &mut self.output_copy, &mut self.stats)
        {
            return Err(self.fail(err));
        }
        Ok(())
    }

    pub fn complete_output(&mut self) -> Result<(Vec<u8>, OfficeCopyStats), &'static str> {
        self.require_usable()?;
        if !self.native_finalized {
            return Err(self.fail("OfficeKeyCopyPlanner must finalize native phase first"));
        }
        self.finished = true;
        self.output_copy.extend_from_slice(&(-1i16).to_be_bytes());
        Ok((std::mem::take(&mut self.output_copy), self.stats))
    }

    fn flush_current_npi(&mut self) -> Result<(), &'static str> {
        let Some(npi) = self.current_npi.take() else {
            return Ok(());
        };
        let rows = std::mem::take(&mut self.current_rows);
        if rows.is_empty() {
            return Ok(());
        }
        let conflicting_aks = detect_conflicting_aks(&rows);
        let mut by_premise: FastHashMap<[u8; 16], Vec<CandidateRow>> = FastHashMap::default();
        let mut premise_order: Vec<[u8; 16]> = Vec::new();
        for row in rows {
            let Some(pk) = row.premise_key.filter(|p| *p != ZERO_UUID) else {
                continue;
            };
            if let Some(bucket) = by_premise.get_mut(&pk) {
                bucket.push(row);
            } else {
                premise_order.push(pk);
                by_premise.insert(pk, vec![row]);
            }
        }
        for pk in premise_order {
            let site_rows = by_premise.remove(&pk).unwrap_or_default();
            if let Some(prepared) =
                prepare_site_input(npi, pk, site_rows, &conflicting_aks, self.min_score)
            {
                self.stats.candidate_site_count += 1;
                let use_native = match self.mode {
                    PlannerBackendMode::Rust => true,
                    PlannerBackendMode::Python => false,
                    PlannerBackendMode::Auto => is_ascii_printable_group(&prepared.group),
                };
                if use_native {
                    self.pending_native_meta.push(prepared.meta);
                    self.pending_native_groups.push(prepared.group);
                    if self.pending_native_groups.len() >= NATIVE_BATCH_SITES {
                        self.flush_native_batch()?;
                    }
                } else {
                    self.fallback_sites.push(prepared);
                }
            }
        }
        Ok(())
    }

    fn flush_native_batch(&mut self) -> Result<(), &'static str> {
        if self.pending_native_groups.is_empty() {
            return Ok(());
        }
        let metas = std::mem::take(&mut self.pending_native_meta);
        let groups = std::mem::take(&mut self.pending_native_groups);
        let planned_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            plan_same_site_collapse(&groups, true)
        }));
        match planned_res {
            Ok(planned_clusters) => {
                for (meta, clusters) in metas.iter().zip(planned_clusters.iter()) {
                    encode_site_clusters(meta, clusters, &mut self.output_copy, &mut self.stats)?;
                }
                Ok(())
            }
            Err(_) => {
                if self.mode == PlannerBackendMode::Auto {
                    for (meta, group) in metas.into_iter().zip(groups) {
                        self.fallback_sites
                            .push(PreparedFallbackSite { meta, group });
                    }
                    Ok(())
                } else {
                    Err("native plan_same_site_collapse panicked")
                }
            }
        }
    }
}

fn python_trim(value: &str) -> &str {
    value.trim_matches(|c: char| c.is_whitespace() || matches!(c, '\u{1c}'..='\u{1f}'))
}

fn detect_conflicting_aks(rows: &[CandidateRow]) -> FastHashSet<[u8; 16]> {
    let mut first_pk_by_ak: FastHashMap<[u8; 16], [u8; 16]> = FastHashMap::default();
    let mut conflicting: FastHashSet<[u8; 16]> = FastHashSet::default();
    for row in rows {
        let Some(ak) = row.address_key.filter(|a| *a != ZERO_UUID) else {
            continue;
        };
        let Some(pk) = row
            .premise_key
            .filter(|p| *p != ZERO_UUID)
            .filter(|_| !row.has_conflicting_premise)
        else {
            conflicting.insert(ak);
            continue;
        };
        if let Some(&prev_pk) = first_pk_by_ak.get(&ak) {
            if prev_pk != pk {
                conflicting.insert(ak);
            }
        } else {
            first_pk_by_ak.insert(ak, pk);
        }
    }
    conflicting
}

fn compute_ak_srid_counts(rows: &[CandidateRow]) -> FastHashMap<[u8; 16], i64> {
    let mut srids_by_ak: FastHashMap<[u8; 16], FastHashSet<&[u8]>> = FastHashMap::default();
    for row in rows {
        if !row.is_visible_eligible || row.is_inferred_npi || row.source_record_ids.is_empty() {
            continue;
        }
        let Some(ak) = row.address_key.filter(|a| *a != ZERO_UUID) else {
            continue;
        };
        let set = srids_by_ak.entry(ak).or_default();
        for srid in &row.source_record_ids {
            if !srid.is_empty() {
                set.insert(srid.as_bytes());
            }
        }
    }
    let mut counts: FastHashMap<[u8; 16], i64> = FastHashMap::default();
    for (ak, set) in srids_by_ak {
        if !set.is_empty() {
            counts.insert(ak, set.len() as i64);
        }
    }
    counts
}

struct PreparedVisibleMember {
    ak_bytes: [u8; 16],
    entity_type: String,
    sort_key: (i64, u8, String),
    row_input: SiteCollapseRowInput,
    location_keys: Vec<String>,
    seen_lines: FastHashSet<(String, String)>,
}

fn prepare_site_input(
    npi: i64,
    premise_key: [u8; 16],
    rows: Vec<CandidateRow>,
    conflicting_aks: &FastHashSet<[u8; 16]>,
    min_score: i32,
) -> Option<PreparedFallbackSite> {
    let ak_srid_counts = compute_ak_srid_counts(&rows);
    let pk_str = format_uuid_bytes(&premise_key);

    let mut vis_by_ak: FastHashMap<[u8; 16], Vec<CandidateRow>> = FastHashMap::default();
    let mut vis_ak_order: Vec<[u8; 16]> = Vec::new();
    let mut amb_rows: Vec<CandidateRow> = Vec::new();

    for row in rows {
        let ak_opt = row.address_key.filter(|a| *a != ZERO_UUID);
        let eligibility_score = row.effective_score.or(row.confidence_score);
        let is_facility_exact =
            python_trim(&row.entity_type).eq_ignore_ascii_case("facility_anchor");
        let is_conflicting = ak_opt.is_some_and(|ak| conflicting_aks.contains(&ak));
        let is_visible = !is_facility_exact
            && !row.is_inferred_npi
            && !is_conflicting
            && row.is_visible_eligible
            && eligibility_score.is_some_and(|s| i32::from(s) >= min_score);
        if is_visible {
            let Some(ak) = ak_opt else {
                continue;
            };
            if !is_visible_collapse_eligible(&row) {
                continue;
            }
            if let Some(bucket) = vis_by_ak.get_mut(&ak) {
                bucket.push(row);
            } else {
                vis_ak_order.push(ak);
                vis_by_ak.insert(ak, vec![row]);
            }
        } else {
            amb_rows.push(row);
        }
    }

    let mut members: Vec<PreparedVisibleMember> = Vec::with_capacity(vis_ak_order.len());
    for ak in vis_ak_order {
        let mut group = vis_by_ak.remove(&ak).unwrap_or_default();
        group.sort_by_cached_key(member_sort_key);
        let ak_srid = ak_srid_counts.get(&ak).copied();
        members.push(build_visible_representative(ak, &pk_str, group, ak_srid));
    }
    if members.len() <= 1 {
        return None;
    }
    members.sort_by(|a, b| a.sort_key.cmp(&b.sort_key));

    let mut seen_lines_by_ak: FastHashMap<[u8; 16], FastHashSet<(String, String)>> =
        FastHashMap::default();
    let mut visible_rows: Vec<SiteCollapseRowInput> = Vec::with_capacity(members.len());
    let mut visible_ak_bytes: Vec<[u8; 16]> = Vec::with_capacity(members.len());
    let mut visible_entity_types: Vec<String> = Vec::with_capacity(members.len());
    let mut location_keys_by_vis_idx: Vec<Vec<String>> = Vec::with_capacity(members.len());

    for (idx, mut member) in members.into_iter().enumerate() {
        member.row_input.row_index = idx;
        seen_lines_by_ak.insert(member.ak_bytes, member.seen_lines);
        visible_ak_bytes.push(member.ak_bytes);
        visible_entity_types.push(member.entity_type);
        location_keys_by_vis_idx.push(member.location_keys);
        visible_rows.push(member.row_input);
    }

    let mut extra_ambiguity_rows: Vec<SiteCollapseRowInput> = Vec::new();
    let mut extra_entity_types: Vec<String> = Vec::new();
    let mut seen_amb_keys: FastHashSet<([u8; 16], String, String)> = FastHashSet::default();
    for row in amb_rows {
        // Keep nil UUIDs for ambiguity evidence to match Python's non-empty address_key check.
        let Some(ak) = row.address_key else {
            continue;
        };
        if !is_veto_ambiguity_row(&row) {
            continue;
        }
        if seen_lines_by_ak
            .get(&ak)
            .is_some_and(|seen| seen.contains(&(row.first_line.clone(), row.second_line.clone())))
        {
            continue;
        }
        let dedupe_key = (ak, row.first_line.clone(), row.second_line.clone());
        if !seen_amb_keys.insert(dedupe_key) {
            continue;
        }
        let ak_srid = ak_srid_counts.get(&ak).copied();
        let entity_type = normalize_entity_type(&row.entity_type);
        let calibrated = row.confidence_score.map(i64::from);
        let is_cal =
            !is_facility_completeness(&entity_type, row.is_inferred_npi, row.distinct_payer_count)
                && calibrated.is_some();
        let srid_count = ak_srid.unwrap_or_else(|| i64::from(row.srid_count.max(0)));
        extra_entity_types.push(entity_type);
        extra_ambiguity_rows.push(SiteCollapseRowInput {
            row_index: extra_ambiguity_rows.len(),
            address_key: format_uuid_bytes(&ak),
            site_key: pk_str.clone(),
            first_line: row.first_line,
            second_line: row.second_line,
            deduped_line_variants: Vec::new(),
            calibrated_score: calibrated,
            is_calibrated: is_cal,
            is_inferred: row.is_inferred_npi,
            status_rank: 1,
            distinct_variant_fhir_payers: i64::from(row.distinct_fhir_payer_count),
            srid_count,
            source_count: i64::from(row.source_count),
            distinct_payer_count: i64::from(row.distinct_payer_count),
            formatted_address_len: row.formatted_address_len,
        });
    }

    Some(PreparedFallbackSite {
        meta: PreparedSiteMeta {
            npi,
            visible_ak_bytes,
            visible_entity_types,
            location_keys_by_vis_idx,
            extra_entity_types,
        },
        group: SiteCollapseGroupInput {
            visible_rows,
            extra_ambiguity_rows,
        },
    })
}

fn build_visible_representative(
    ak_bytes: [u8; 16],
    pk_str: &str,
    members: Vec<CandidateRow>,
    ak_srid_override: Option<i64>,
) -> PreparedVisibleMember {
    let first = members.first().expect("visible group is non-empty");
    let mut loc_set: BTreeSet<String> = BTreeSet::new();
    let mut max_source = first.source_count;
    let mut max_payer = first.distinct_payer_count;
    let mut max_fhir_payer = first.distinct_fhir_payer_count;
    let mut max_fmt_len = first.formatted_address_len;
    let mut max_srid_count = ak_srid_override.unwrap_or_else(|| i64::from(first.srid_count.max(0)));
    for member in &members {
        if !member.location_key.is_empty() {
            loc_set.insert(member.location_key.clone());
        }
        max_source = max_source.max(member.source_count);
        max_payer = max_payer.max(member.distinct_payer_count);
        max_fhir_payer = max_fhir_payer.max(member.distinct_fhir_payer_count);
        max_fmt_len = max_fmt_len.max(member.formatted_address_len);
        let eff_srid = ak_srid_override.unwrap_or_else(|| i64::from(member.srid_count.max(0)));
        max_srid_count = max_srid_count.max(eff_srid);
    }

    let mut iter = members.into_iter();
    let winner = iter.next().expect("visible group is non-empty");
    let sort_key = member_sort_key(&winner);
    let base_pair = (winner.first_line.clone(), winner.second_line.clone());
    let mut seen_lines: FastHashSet<(String, String)> = FastHashSet::default();
    seen_lines.insert(base_pair.clone());
    let mut deduped_line_variants: Vec<(String, String)> = Vec::new();
    for extra in iter {
        let pair = (extra.first_line, extra.second_line);
        if pair != base_pair && seen_lines.insert(pair.clone()) {
            deduped_line_variants.push(pair);
        }
    }

    let entity_type = normalize_entity_type(&winner.entity_type);
    let calibrated = winner.confidence_score.map(i64::from);
    let is_cal = !is_facility_completeness(&entity_type, winner.is_inferred_npi, max_payer)
        && calibrated.is_some();

    PreparedVisibleMember {
        ak_bytes,
        entity_type,
        sort_key,
        row_input: SiteCollapseRowInput {
            row_index: 0,
            address_key: format_uuid_bytes(&ak_bytes),
            site_key: pk_str.to_owned(),
            first_line: winner.first_line,
            second_line: winner.second_line,
            deduped_line_variants,
            calibrated_score: calibrated,
            is_calibrated: is_cal,
            is_inferred: winner.is_inferred_npi,
            status_rank: 1,
            distinct_variant_fhir_payers: i64::from(max_fhir_payer),
            srid_count: max_srid_count,
            source_count: i64::from(max_source),
            distinct_payer_count: i64::from(max_payer),
            formatted_address_len: max_fmt_len,
        },
        location_keys: loc_set.into_iter().collect(),
        seen_lines,
    }
}

fn encode_site_clusters(
    meta: &PreparedSiteMeta,
    clusters: &[Vec<usize>],
    out: &mut Vec<u8>,
    stats: &mut OfficeCopyStats,
) -> Result<(), &'static str> {
    for cluster in clusters {
        if cluster.len() <= 1 {
            continue;
        }
        let winner_idx = *cluster
            .first()
            .ok_or("empty cluster from site collapse planner")?;
        let winner_ak = *meta
            .visible_ak_bytes
            .get(winner_idx)
            .ok_or("cluster winner index out of bounds")?;
        let mut cluster_lks: BTreeSet<&str> = BTreeSet::new();
        for &idx in cluster {
            let lks = meta
                .location_keys_by_vis_idx
                .get(idx)
                .ok_or("cluster member index out of bounds")?;
            for lk in lks {
                cluster_lks.insert(lk.as_str());
            }
        }
        if cluster_lks.is_empty() {
            continue;
        }
        stats.merged_cluster_count += 1;
        let sorted_lks: Vec<&str> = cluster_lks.into_iter().collect();
        let arr_bytes = encode_pg_text_array(&sorted_lks)?;
        let arr_len_i32 =
            i32::try_from(arr_bytes.len()).map_err(|_| "office_location_keys array overflow")?;
        for &idx in cluster {
            let member_ak = *meta
                .visible_ak_bytes
                .get(idx)
                .ok_or("cluster member index out of bounds")?;
            out.extend_from_slice(&4i16.to_be_bytes());
            out.extend_from_slice(&8i32.to_be_bytes());
            out.extend_from_slice(&meta.npi.to_be_bytes());
            out.extend_from_slice(&16i32.to_be_bytes());
            out.extend_from_slice(&member_ak);
            out.extend_from_slice(&16i32.to_be_bytes());
            out.extend_from_slice(&winner_ak);
            out.extend_from_slice(&arr_len_i32.to_be_bytes());
            out.extend_from_slice(&arr_bytes);
            stats.mapped_identity_count += 1;
        }
    }
    Ok(())
}

fn member_sort_key(row: &CandidateRow) -> (i64, u8, String) {
    let score_val = row.confidence_score.map(i64::from).unwrap_or(-1);
    let type_rank = match python_trim(&row.row_type).to_ascii_lowercase().as_str() {
        "primary" => 0,
        "practice" => 1,
        "site" => 2,
        "secondary" => 3,
        _ => 9,
    };
    (-score_val, type_rank, row.location_key.clone())
}

fn normalize_entity_type(raw: &str) -> String {
    if raw.is_empty() {
        "npi".to_owned()
    } else {
        raw.to_owned()
    }
}

fn is_facility_completeness(
    entity_type: &str,
    is_inferred: bool,
    distinct_payer_count: i32,
) -> bool {
    let norm = python_trim(entity_type);
    if norm.eq_ignore_ascii_case("facility_anchor") {
        return true;
    }
    if norm.eq_ignore_ascii_case("npi") {
        return false;
    }
    is_inferred && distinct_payer_count <= 0
}

fn is_visible_collapse_eligible(row: &CandidateRow) -> bool {
    if row.is_pmb {
        return false;
    }
    if python_trim(&row.row_type).eq_ignore_ascii_case("mail") {
        return false;
    }
    let entity_type = normalize_entity_type(&row.entity_type);
    if is_facility_completeness(&entity_type, row.is_inferred_npi, row.distinct_payer_count) {
        return false;
    }
    match row.address_precision.as_deref() {
        None => true,
        Some(prec) => python_trim(prec).eq_ignore_ascii_case("street"),
    }
}

fn is_veto_ambiguity_row(row: &CandidateRow) -> bool {
    if row.is_pmb || python_trim(&row.row_type).eq_ignore_ascii_case("mail") {
        return false;
    }
    if row
        .address_precision
        .as_deref()
        .is_some_and(|prec| python_trim(prec).eq_ignore_ascii_case("city_zip"))
    {
        return false;
    }
    true
}

fn is_ascii_printable_str(value: &str) -> bool {
    value.bytes().all(|b| (0x20..=0x7e).contains(&b))
}

fn is_ascii_printable_row(row: &SiteCollapseRowInput) -> bool {
    if !is_ascii_printable_str(&row.first_line) || !is_ascii_printable_str(&row.second_line) {
        return false;
    }
    row.deduped_line_variants
        .iter()
        .all(|(l1, l2)| is_ascii_printable_str(l1) && is_ascii_printable_str(l2))
}

fn is_ascii_printable_group(group: &SiteCollapseGroupInput) -> bool {
    group.visible_rows.iter().all(is_ascii_printable_row)
        && group
            .extra_ambiguity_rows
            .iter()
            .all(is_ascii_printable_row)
}
