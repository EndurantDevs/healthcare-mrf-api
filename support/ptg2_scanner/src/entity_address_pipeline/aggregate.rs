//! Per-bucket aggregation, atomic within-role phone consensus, inline cross-type
//! source evidence union, and 3-valued telehealth modality reduction.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};

use crate::address_canon::display::format_address;
use crate::entity_address_pipeline::geohash::{contact_priority, phone_voter_key};
use crate::entity_address_pipeline::raw_codec::RawBucketEntry;
use crate::entity_address_rows::prepare_address_group_fields;

pub const ADDRESS_FORMAT_VERSION: i16 = 2;
pub const ADDRESS_FORMAT_SOURCE: &str = "canonical_v2";
pub const PENDING_LABEL_SOURCE: &str = "aggregate-label-pending";

#[derive(Debug, Clone)]
pub struct UnifiedStageEntry {
    pub entity_type: String,
    pub entity_id: String,
    pub npi: Option<i64>,
    pub inferred_npi: Option<i64>,
    pub inference_confidence: Option<String>,
    pub inference_method: Option<String>,
    pub entity_name: Option<String>,
    pub entity_subtype: Option<String>,
    pub location_key: String,
    pub row_origin: String,
    pub archive_identity_version: String,
    pub address_precision: String,
    pub premise_key: Option<String>,
    pub zip5: Option<String>,
    pub state_code: Option<String>,
    pub city_norm: Option<String>,
    pub source_mask: i64,
    pub address_source_mask: i64,
    pub source_count: i32,
    pub independent_source_count: i32,
    pub multi_source_confirmed: bool,
    pub location_confidence_id: i16,
    pub confidence_score: i16,
    pub freshness_score: i16,
    pub address_sources: Vec<String>,
    pub source_record_ids: Vec<String>,
    pub aca_plan_array: Vec<String>,
    pub aca_network_array: Vec<String>,
    pub ptg_plan_array: Vec<String>,
    pub ptg_source_array: Vec<String>,
    pub group_plan_array: Vec<String>,
    pub base_address_version: String,
    pub checksum: i64,
    pub row_type: String,
    pub taxonomy_array: Vec<i32>,
    pub plans_network_array: Vec<i32>,
    pub procedures_array: Vec<i32>,
    pub medications_array: Vec<i32>,
    pub first_line: Option<String>,
    pub second_line: Option<String>,
    pub city_name: Option<String>,
    pub state_name: Option<String>,
    pub postal_code: Option<String>,
    pub country_code: String,
    pub telephone_number: Option<String>,
    pub fax_number: Option<String>,
    pub phone_number: Option<String>,
    pub phone_extension: Option<String>,
    pub fax_number_digits: Option<String>,
    pub fax_extension: Option<String>,
    pub formatted_address: Option<String>,
    pub formatted_address_pending: bool,
    pub lat_text: Option<String>,
    pub lon_text: Option<String>,
    pub corrob_lat_text: Option<String>,
    pub corrob_lon_text: Option<String>,
    pub date_added: Option<String>,
    pub place_id: Option<String>,
    pub address_key: Option<String>,
    pub is_telehealth_only_raw: Option<bool>,
    pub is_telehealth_only: bool,
    pub updated_at: Option<String>,
    pub updated_at_micros: Option<i64>,
}

fn cmp_desc_nulls_last(a: Option<i64>, b: Option<i64>) -> Ordering {
    match (a, b) {
        (Some(va), Some(vb)) => vb.cmp(&va),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn cmp_priority_rec(a: &RawBucketEntry, b: &RawBucketEntry) -> Ordering {
    a.source_priority
        .cmp(&b.source_priority)
        .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
        .then_with(|| a.source_record_id.cmp(&b.source_record_id))
}

fn pick_non_null_priority<'a, F>(group: &'a [&RawBucketEntry], extract: F) -> Option<&'a str>
where
    F: Fn(&'a RawBucketEntry) -> Option<&'a str>,
{
    let best = group.iter().min_by(|a, b| {
        a.source_priority
            .cmp(&b.source_priority)
            .then_with(|| extract(a).is_none().cmp(&extract(b).is_none()))
            .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
            .then_with(|| a.source_record_id.cmp(&b.source_record_id))
    })?;
    extract(best)
}

fn pick_address_component<'a, F>(group: &'a [&RawBucketEntry], extract: F) -> Option<&'a str>
where
    F: Fn(&'a RawBucketEntry) -> Option<&'a str>,
{
    let best = group.iter().min_by(|a, b| {
        let va = extract(a);
        let vb = extract(b);
        a.address_is_aliased
            .cmp(&b.address_is_aliased)
            .then_with(|| a.source_priority.cmp(&b.source_priority))
            .then_with(|| va.is_none().cmp(&vb.is_none()))
            .then_with(|| {
                vb.map_or(0, |s| s.chars().count())
                    .cmp(&va.map_or(0, |s| s.chars().count()))
            })
            .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
            .then_with(|| a.source_record_id.cmp(&b.source_record_id))
    })?;
    extract(best)
}

fn pick_entity_name<'a>(group: &'a [&RawBucketEntry]) -> Option<&'a str> {
    let best = group.iter().min_by(|a, b| {
        let va = a.entity_name.as_deref();
        let vb = b.entity_name.as_deref();
        a.source_priority
            .cmp(&b.source_priority)
            .then_with(|| va.is_none().cmp(&vb.is_none()))
            .then_with(|| {
                vb.map_or(0, |s| s.chars().count())
                    .cmp(&va.map_or(0, |s| s.chars().count()))
            })
            .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
            .then_with(|| a.source_record_id.cmp(&b.source_record_id))
    })?;
    best.entity_name.as_deref()
}

fn pick_coord<'a, F>(group: &'a [&RawBucketEntry], extract: F) -> Option<&'a str>
where
    F: Fn(&'a RawBucketEntry) -> Option<&'a str>,
{
    let best = group.iter().min_by(|a, b| {
        extract(a)
            .is_none()
            .cmp(&extract(b).is_none())
            .then_with(|| a.source_priority.cmp(&b.source_priority))
            .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
            .then_with(|| a.source_record_id.cmp(&b.source_record_id))
    })?;
    extract(best)
}

fn pick_checksum(group: &[&RawBucketEntry]) -> i64 {
    group
        .iter()
        .min_by(|a, b| {
            a.address_is_aliased
                .cmp(&b.address_is_aliased)
                .then_with(|| a.source_priority.cmp(&b.source_priority))
                .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
                .then_with(|| {
                    b.first_line
                        .as_deref()
                        .map_or(0, |s| s.chars().count())
                        .cmp(&a.first_line.as_deref().map_or(0, |s| s.chars().count()))
                })
                .then_with(|| a.source_record_id.cmp(&b.source_record_id))
        })
        .map_or(0, |entry| entry.checksum)
}

fn cmp_contact_order(a: &RawBucketEntry, b: &RawBucketEntry, is_fax: bool) -> Ordering {
    let (da, dispa, exta) = if is_fax {
        (
            a.fax_number_digits.as_deref(),
            a.fax_number.as_deref(),
            a.fax_extension.as_deref(),
        )
    } else {
        (
            a.phone_number.as_deref(),
            a.telephone_number.as_deref(),
            a.phone_extension.as_deref(),
        )
    };
    let (db, dispb, extb) = if is_fax {
        (
            b.fax_number_digits.as_deref(),
            b.fax_number.as_deref(),
            b.fax_extension.as_deref(),
        )
    } else {
        (
            b.phone_number.as_deref(),
            b.telephone_number.as_deref(),
            b.phone_extension.as_deref(),
        )
    };
    da.is_none()
        .cmp(&db.is_none())
        .then_with(|| dispa.is_none().cmp(&dispb.is_none()))
        .then_with(|| {
            contact_priority(&a.address_source, Some(&a.source_record_id)).cmp(&contact_priority(
                &b.address_source,
                Some(&b.source_record_id),
            ))
        })
        .then_with(|| exta.is_none().cmp(&extb.is_none()))
        .then_with(|| {
            dispb
                .map_or(0, |s| s.chars().count())
                .cmp(&dispa.map_or(0, |s| s.chars().count()))
        })
        .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
        .then_with(|| a.source_record_id.cmp(&b.source_record_id))
        .then_with(|| da.unwrap_or("").cmp(db.unwrap_or("")))
        .then_with(|| dispa.unwrap_or("").cmp(dispb.unwrap_or("")))
        .then_with(|| exta.unwrap_or("").cmp(extb.unwrap_or("")))
}

fn resolve_within_role_phone(
    group: &[&RawBucketEntry],
) -> (Option<String>, Option<String>, Option<String>) {
    let mut min_phone: Option<&str> = None;
    let mut max_phone: Option<&str> = None;
    for entry in group {
        if let Some(num) = entry.phone_number.as_deref() {
            min_phone = Some(min_phone.map_or(num, |cur| cur.min(num)));
            max_phone = Some(max_phone.map_or(num, |cur| cur.max(num)));
        }
    }
    let has_conflict = matches!((min_phone, max_phone), (Some(lo), Some(hi)) if lo < hi);
    if !has_conflict {
        let best = group
            .iter()
            .min_by(|a, b| cmp_contact_order(a, b, false))
            .expect("non-empty group");
        return (
            best.telephone_number.clone(),
            best.phone_number.clone(),
            best.phone_extension.clone(),
        );
    }
    let mut voter_bounds: HashMap<String, (&str, &str)> = HashMap::new();
    for entry in group {
        if let Some(num) = entry.phone_number.as_deref() {
            let voter = phone_voter_key(&entry.address_source, Some(&entry.source_record_id));
            voter_bounds
                .entry(voter)
                .and_modify(|(lo, hi)| {
                    if num < *lo {
                        *lo = num;
                    }
                    if num > *hi {
                        *hi = num;
                    }
                })
                .or_insert((num, num));
        }
    }
    let mut consistent_voters: HashMap<String, &str> = HashMap::new();
    let mut vote_counts: HashMap<&str, usize> = HashMap::new();
    for (voter, (lo, hi)) in voter_bounds {
        if lo == hi {
            *vote_counts.entry(lo).or_insert(0) += 1;
            consistent_voters.insert(voter, lo);
        }
    }
    let mut candidates: Vec<&RawBucketEntry> = group
        .iter()
        .copied()
        .filter(|entry| entry.phone_number.is_some())
        .collect();
    candidates.sort_by(|a, b| cmp_contact_order(a, b, false));

    let mut best_by_phone: HashMap<&str, (bool, usize, &RawBucketEntry)> = HashMap::new();
    for (ord, cand) in candidates.into_iter().enumerate() {
        let phone = cand.phone_number.as_deref().unwrap();
        let voter = phone_voter_key(&cand.address_source, Some(&cand.source_record_id));
        let is_consistent = consistent_voters.get(&voter).copied() == Some(phone);
        let key = (is_consistent, ord);
        best_by_phone
            .entry(phone)
            .and_modify(|cur| {
                let better = (key.0 && !cur.0) || (key.0 == cur.0 && key.1 < cur.1);
                if better {
                    *cur = (is_consistent, ord, cand);
                }
            })
            .or_insert((is_consistent, ord, cand));
    }
    let (_, (_, _, winner)) = best_by_phone
        .into_iter()
        .max_by(|(p_a, (c_a, o_a, _)), (p_b, (c_b, o_b, _))| {
            let v_a = vote_counts.get(p_a).copied().unwrap_or(0);
            let v_b = vote_counts.get(p_b).copied().unwrap_or(0);
            v_a.cmp(&v_b)
                .then_with(|| c_a.cmp(c_b))
                .then_with(|| o_b.cmp(o_a))
        })
        .expect("conflicting phones non-empty");
    let cleaned_disp = winner
        .telephone_number
        .as_deref()
        .map(|s| s.replace('\x1f', ""))
        .filter(|s| !s.is_empty());
    (
        cleaned_disp,
        winner.phone_number.clone(),
        winner.phone_extension.clone(),
    )
}

fn aggregate_one_group(group: &[&RawBucketEntry]) -> UnifiedStageEntry {
    let lead = *group.iter().min_by(|a, b| cmp_priority_rec(a, b)).unwrap();
    let (telephone_number, phone_number, phone_extension) = resolve_within_role_phone(group);
    let fax_lead = *group
        .iter()
        .min_by(|a, b| cmp_contact_order(a, b, true))
        .unwrap();
    let mut source_mask = 0i64;
    let mut address_source_mask = 0i64;
    let mut location_confidence_id = i16::MAX;
    let mut max_npi: Option<i64> = None;
    let mut max_inf_npi: Option<i64> = None;
    let mut max_inf_conf: Option<(f64, String)> = None;
    let mut max_inf_method: Option<&str> = None;
    let mut max_subtype: Option<&str> = None;
    let mut max_place_id: Option<&str> = None;
    let mut max_tax: Option<&Vec<i32>> = None;
    let mut max_plans: Option<&Vec<i32>> = None;
    let mut max_procs: Option<&Vec<i32>> = None;
    let mut max_meds: Option<&Vec<i32>> = None;
    let mut max_updated: Option<(i64, &str)> = None;
    let mut has_nppes = false;
    let mut min_nppes_date: Option<&str> = None;
    let mut max_any_date: Option<&str> = None;
    let mut has_false_th = false;
    let mut has_true_th = false;
    let mut addr_sources: BTreeSet<String> = BTreeSet::new();
    let mut rec_ids: BTreeSet<String> = BTreeSet::new();
    let mut aca_plans: BTreeSet<String> = BTreeSet::new();
    let mut aca_nets: BTreeSet<String> = BTreeSet::new();
    let mut ptg_plans: BTreeSet<String> = BTreeSet::new();
    let mut ptg_srcs: BTreeSet<String> = BTreeSet::new();
    let mut grp_plans: BTreeSet<String> = BTreeSet::new();

    for entry in group {
        source_mask |= entry.source_mask;
        address_source_mask |= entry.address_source_mask;
        location_confidence_id = location_confidence_id.min(entry.location_confidence_id);
        if let Some(v) = entry.npi {
            max_npi = Some(max_npi.map_or(v, |cur| cur.max(v)));
        }
        if let Some(v) = entry.inferred_npi {
            max_inf_npi = Some(max_inf_npi.map_or(v, |cur| cur.max(v)));
        }
        if let Some(s) = entry.inference_confidence.as_deref()
            && let Ok(v) = s.parse::<f64>()
            && max_inf_conf.as_ref().is_none_or(|(cur, _)| v > *cur)
        {
            max_inf_conf = Some((v, s.to_owned()));
        }
        if let Some(v) = entry.inference_method.as_deref() {
            max_inf_method = Some(max_inf_method.map_or(v, |cur| cur.max(v)));
        }
        if let Some(v) = entry.entity_subtype.as_deref() {
            max_subtype = Some(max_subtype.map_or(v, |cur| cur.max(v)));
        }
        if let Some(v) = entry.place_id.as_deref() {
            max_place_id = Some(max_place_id.map_or(v, |cur| cur.max(v)));
        }
        if max_tax.is_none_or(|cur| &entry.taxonomy_array > cur) {
            max_tax = Some(&entry.taxonomy_array);
        }
        if max_plans.is_none_or(|cur| &entry.plans_network_array > cur) {
            max_plans = Some(&entry.plans_network_array);
        }
        if max_procs.is_none_or(|cur| &entry.procedures_array > cur) {
            max_procs = Some(&entry.procedures_array);
        }
        if max_meds.is_none_or(|cur| &entry.medications_array > cur) {
            max_meds = Some(&entry.medications_array);
        }
        if let (Some(micros), Some(ts)) = (entry.updated_at_micros, entry.updated_at.as_deref())
            && max_updated.is_none_or(|(cur_m, _)| micros > cur_m)
        {
            max_updated = Some((micros, ts));
        }
        if entry.address_source == "nppes" {
            has_nppes = true;
            if let Some(d) = entry.date_added.as_deref() {
                min_nppes_date = Some(min_nppes_date.map_or(d, |cur| cur.min(d)));
            }
        }
        if let Some(d) = entry.date_added.as_deref() {
            max_any_date = Some(max_any_date.map_or(d, |cur| cur.max(d)));
        }
        match entry.is_telehealth_only {
            Some(false) => has_false_th = true,
            Some(true) => has_true_th = true,
            None => {}
        }
        if !entry.address_source.is_empty() {
            addr_sources.insert(entry.address_source.clone());
        }
        if !entry.source_record_id.is_empty() {
            rec_ids.insert(entry.source_record_id.clone());
        }
        aca_plans.extend(entry.aca_plan_array.iter().cloned());
        aca_nets.extend(entry.aca_network_array.iter().cloned());
        ptg_plans.extend(entry.ptg_plan_array.iter().cloned());
        ptg_srcs.extend(entry.ptg_source_array.iter().cloned());
        grp_plans.extend(entry.group_plan_array.iter().cloned());
    }
    let is_telehealth_only_raw = if has_false_th {
        Some(false)
    } else if has_true_th {
        Some(true)
    } else {
        None
    };
    let lat_text = pick_coord(group, |e| e.lat_text.as_deref()).map(str::to_owned);
    let lon_text = pick_coord(group, |e| e.lon_text.as_deref()).map(str::to_owned);

    UnifiedStageEntry {
        entity_type: lead.entity_type.clone(),
        entity_id: lead.entity_id.clone(),
        npi: max_npi,
        inferred_npi: max_inf_npi,
        inference_confidence: max_inf_conf.map(|(_, s)| s),
        inference_method: max_inf_method.map(str::to_owned),
        entity_name: pick_entity_name(group).map(str::to_owned),
        entity_subtype: max_subtype.map(str::to_owned),
        location_key: lead.location_key.clone(),
        row_origin: lead.row_origin.clone(),
        archive_identity_version: lead.archive_identity_version.clone(),
        address_precision: lead.address_precision.clone(),
        premise_key: pick_non_null_priority(group, |e| e.premise_key.as_deref()).map(str::to_owned),
        zip5: pick_non_null_priority(group, |e| e.zip5.as_deref()).map(str::to_owned),
        state_code: pick_non_null_priority(group, |e| e.state_code.as_deref()).map(str::to_owned),
        city_norm: pick_non_null_priority(group, |e| e.city_norm.as_deref()).map(str::to_owned),
        source_mask,
        address_source_mask,
        source_count: 0,
        independent_source_count: 0,
        multi_source_confirmed: false,
        location_confidence_id: if location_confidence_id == i16::MAX {
            0
        } else {
            location_confidence_id
        },
        confidence_score: 0,
        freshness_score: 0,
        address_sources: addr_sources.into_iter().collect(),
        source_record_ids: rec_ids.into_iter().collect(),
        aca_plan_array: aca_plans.into_iter().collect(),
        aca_network_array: aca_nets.into_iter().collect(),
        ptg_plan_array: ptg_plans.into_iter().collect(),
        ptg_source_array: ptg_srcs.into_iter().collect(),
        group_plan_array: grp_plans.into_iter().collect(),
        base_address_version: lead.base_address_version.clone(),
        checksum: pick_checksum(group),
        row_type: lead.row_type.clone(),
        taxonomy_array: max_tax.cloned().unwrap_or_else(|| vec![0]),
        plans_network_array: max_plans.cloned().unwrap_or_else(|| vec![0]),
        procedures_array: max_procs.cloned().unwrap_or_else(|| vec![0]),
        medications_array: max_meds.cloned().unwrap_or_else(|| vec![0]),
        first_line: pick_address_component(group, |e| e.first_line.as_deref()).map(str::to_owned),
        second_line: pick_address_component(group, |e| e.second_line.as_deref()).map(str::to_owned),
        city_name: pick_address_component(group, |e| e.city_name.as_deref()).map(str::to_owned),
        state_name: pick_address_component(group, |e| e.state_name.as_deref()).map(str::to_owned),
        postal_code: pick_address_component(group, |e| e.postal_code.as_deref()).map(str::to_owned),
        country_code: pick_address_component(group, |e| Some(e.country_code.as_str()))
            .unwrap_or("US")
            .to_owned(),
        telephone_number,
        fax_number: fax_lead.fax_number.clone(),
        phone_number,
        phone_extension,
        fax_number_digits: fax_lead.fax_number_digits.clone(),
        fax_extension: fax_lead.fax_extension.clone(),
        formatted_address: None,
        formatted_address_pending: false,
        corrob_lat_text: lat_text.clone(),
        corrob_lon_text: lon_text.clone(),
        lat_text,
        lon_text,
        date_added: (if has_nppes {
            min_nppes_date
        } else {
            max_any_date
        })
        .map(str::to_owned),
        place_id: max_place_id.map(str::to_owned),
        address_key: pick_non_null_priority(group, |e| e.address_key.as_deref()).map(str::to_owned),
        is_telehealth_only_raw,
        is_telehealth_only: is_telehealth_only_raw.unwrap_or(false),
        updated_at: max_updated.map(|(_, ts)| ts.to_owned()),
        updated_at_micros: max_updated.map(|(m, _)| m),
    }
}

#[derive(Hash, PartialEq, Eq)]
enum EvidenceGroupKey {
    Keyed(String, String, String),
    Unkeyed(
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    ),
}

fn non_empty_opt(opt: Option<&str>) -> Option<String> {
    opt.filter(|s| !s.is_empty()).map(str::to_owned)
}

fn compute_confidence_score(entry: &UnifiedStageEntry, raw_source_count: i32) -> i16 {
    if entry.is_telehealth_only {
        return 0;
    }
    let base = match entry.address_precision.as_str() {
        "city_zip" => 5,
        "unknown" => 0,
        _ => 35,
    };
    let key_bonus = if entry.address_key.is_some() { 25 } else { 3 };
    let src_bonus = (raw_source_count * 5).min(20);
    let coord_bonus = if entry.lat_text.is_some() && entry.lon_text.is_some() {
        10
    } else {
        0
    };
    let city_zip_pen = if entry.address_precision == "city_zip" {
        25
    } else {
        0
    };
    (base + key_bonus + src_bonus + coord_bonus - city_zip_pen).clamp(0, 100) as i16
}

/// Aggregate all raw entries in one bucket, apply inline source evidence + 3-valued
/// telehealth modality + display formatting + optional source_record_ids compaction.
/// Returns `(unified_rows, unformatted_rows_requiring_sql_completion)`.
pub fn aggregate_bucket_entries(
    raw_entries: &[RawBucketEntry],
    freshness_cutoff_micros: i64,
    compact_record_ids: bool,
) -> (Vec<UnifiedStageEntry>, usize) {
    let mut grouped: HashMap<(&str, &str, &str, &str), Vec<&RawBucketEntry>> = HashMap::new();
    for entry in raw_entries {
        grouped
            .entry((
                entry.entity_type.as_str(),
                entry.entity_id.as_str(),
                entry.row_type.as_str(),
                entry.location_key.as_str(),
            ))
            .or_default()
            .push(entry);
    }

    let mut unified: Vec<UnifiedStageEntry> = Vec::with_capacity(grouped.len());
    let mut evidence_keys: Vec<EvidenceGroupKey> = Vec::with_capacity(grouped.len());
    let mut unformatted_rows = 0usize;
    for group in grouped.into_values() {
        let mut agg = aggregate_one_group(&group);
        let raw_fields = [
            agg.first_line.as_deref(),
            agg.second_line.as_deref(),
            agg.city_name.as_deref(),
            agg.state_name.as_deref(),
            agg.postal_code.as_deref(),
            Some(agg.country_code.as_str()),
        ];
        match format_address(raw_fields) {
            Some(rendered) => {
                agg.formatted_address = rendered;
                agg.formatted_address_pending = false;
            }
            None => {
                agg.formatted_address = None;
                agg.formatted_address_pending = true;
                unformatted_rows += 1;
            }
        }
        let ev_key = if let Some(addr_key) = agg.address_key.as_ref() {
            EvidenceGroupKey::Keyed(
                agg.entity_type.clone(),
                agg.entity_id.clone(),
                addr_key.clone(),
            )
        } else {
            let entity = prepare_address_group_fields(raw_fields);
            EvidenceGroupKey::Unkeyed(
                agg.entity_type.clone(),
                agg.entity_id.clone(),
                entity.street_key,
                non_empty_opt(agg.city_norm.as_deref()).or(entity.city_norm),
                non_empty_opt(agg.state_code.as_deref()).or(entity.state_code),
                non_empty_opt(agg.zip5.as_deref()).or(entity.zip5),
                entity.country_norm,
            )
        };
        unified.push(agg);
        evidence_keys.push(ev_key);
    }

    let mut ev_union: HashMap<&EvidenceGroupKey, (BTreeSet<String>, BTreeSet<String>)> =
        HashMap::new();
    let mut mod_state: HashMap<&EvidenceGroupKey, (bool, bool)> = HashMap::new();
    for (entry, key) in unified.iter().zip(evidence_keys.iter()) {
        let (has_false, has_true) = mod_state.entry(key).or_insert((false, false));
        match entry.is_telehealth_only_raw {
            Some(false) => *has_false = true,
            Some(true) => *has_true = true,
            None => {}
        }
        if !entry.row_type.eq_ignore_ascii_case("mail") {
            let (srcs, rids) = ev_union.entry(key).or_default();
            srcs.extend(entry.address_sources.iter().cloned());
            rids.extend(entry.source_record_ids.iter().cloned());
        }
    }

    for (entry, key) in unified.iter_mut().zip(evidence_keys.iter()) {
        let raw_source_count = entry.address_sources.len() as i32;
        if !entry.row_type.eq_ignore_ascii_case("mail")
            && let Some((srcs, rids)) = ev_union.get(key)
        {
            entry.address_sources = srcs.iter().cloned().collect();
            entry.source_record_ids = rids.iter().cloned().collect();
        }
        let (has_false, has_true) = mod_state.get(key).copied().unwrap_or((false, false));
        entry.is_telehealth_only = !has_false && has_true;
        let src_count = entry.address_sources.len() as i32;
        entry.source_count = src_count;
        entry.independent_source_count = src_count;
        entry.multi_source_confirmed = src_count > 1;
        entry.confidence_score = compute_confidence_score(entry, raw_source_count);
        entry.freshness_score = if entry
            .updated_at_micros
            .is_some_and(|micros| micros >= freshness_cutoff_micros)
        {
            10
        } else {
            0
        };
        if compact_record_ids {
            entry
                .source_record_ids
                .retain(|rid| rid.starts_with("provider_directory_fhir:"));
        }
    }
    (unified, unformatted_rows)
}
