//! Post-aggregation per-bucket passes: cross-role phone reconciliation, archive
//! & exact legacy coordinate backfill, same-provider contact/coord backfill,
//! invalid coordinate clearing, and ST_GeoHash spatial clustering sort.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use crate::entity_address_pipeline::aggregate::UnifiedStageEntry;
use crate::entity_address_pipeline::archive_index::ArchiveIndex;
use crate::entity_address_pipeline::geohash::{
    geohash_12, hamming_distance_10, has_del1_overlap, is_coord_invalid,
    is_coord_missing_or_invalid, is_us_toll_free, is_valid_us_nanpa_phone, phone_voter_key,
};
use crate::entity_address_pipeline::raw_codec::RawBucketEntry;

#[derive(Debug, Default, Clone)]
pub struct BucketPassMetrics {
    pub cross_role_phone_rows: usize,
    pub archive_same_key_coord_rows: usize,
    pub archive_inherited_coord_rows: usize,
    pub archive_ambiguous_coord_rows: usize,
    pub same_provider_backfill_rows: usize,
    pub invalid_coord_clear_rows: usize,
    pub has_non_npi_provider_npi: bool,
}

#[derive(Clone)]
struct PracticeDonor {
    location_key: String,
    telephone_number: String,
    phone_number: String,
    phone_extension: Option<String>,
    fax_number_digits: Option<String>,
    source_count: i32,
    updated_at_micros: Option<i64>,
}

fn cmp_desc_nulls_last(a: Option<i64>, b: Option<i64>) -> Ordering {
    match (a, b) {
        (Some(va), Some(vb)) => vb.cmp(&va),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn is_better_donor(cand: &UnifiedStageEntry, cur: &PracticeDonor) -> bool {
    cand.source_count
        .cmp(&cur.source_count)
        .then_with(|| cmp_desc_nulls_last(cur.updated_at_micros, cand.updated_at_micros))
        .then_with(|| cur.location_key.cmp(&cand.location_key))
        == Ordering::Greater
}

fn collect_practice_donors(
    unified: &[UnifiedStageEntry],
) -> HashMap<(String, String, String), PracticeDonor> {
    let mut donors: HashMap<(String, String, String), PracticeDonor> = HashMap::new();
    for entry in unified {
        if entry.row_type != "practice" || entry.row_origin != "base" || entry.country_code != "US"
        {
            continue;
        }
        let (Some(ak), Some(phone), Some(tel)) = (
            entry.address_key.as_ref(),
            entry.phone_number.as_ref(),
            entry.telephone_number.as_ref(),
        ) else {
            continue;
        };
        if !is_valid_us_nanpa_phone(phone) {
            continue;
        }
        let key = (
            entry.entity_type.clone(),
            entry.entity_id.clone(),
            ak.clone(),
        );
        let replace = donors
            .get(&key)
            .is_none_or(|cur| is_better_donor(entry, cur));
        if replace {
            donors.insert(
                key,
                PracticeDonor {
                    location_key: entry.location_key.clone(),
                    telephone_number: tel.clone(),
                    phone_number: phone.clone(),
                    phone_extension: entry.phone_extension.clone(),
                    fax_number_digits: entry.fax_number_digits.clone(),
                    source_count: entry.source_count,
                    updated_at_micros: entry.updated_at_micros,
                },
            );
        }
    }
    donors
}

fn is_consensus_overwrite_shape(entry: &UnifiedStageEntry, donor: &PracticeDonor) -> bool {
    let Some(t_phone) = entry.phone_number.as_deref() else {
        return false;
    };
    if is_us_toll_free(&donor.phone_number) {
        return false;
    }
    let area_code_only = t_phone.len() == 10
        && donor.phone_number.len() == 10
        && t_phone[3..10] == donor.phone_number[3..10]
        && t_phone[0..3] != donor.phone_number[0..3];
    if area_code_only {
        return false;
    }
    let is_fax_swap = donor.fax_number_digits.as_deref() == Some(t_phone)
        && donor.phone_number.as_str() != t_phone
        && (entry.fax_number_digits.is_none()
            || entry.fax_number_digits.as_deref() == Some(t_phone));
    if is_fax_swap {
        return true;
    }
    if t_phone.len() != 10 || t_phone[0..6] == donor.phone_number[0..6] {
        return false;
    }
    let has_fax_guard = entry.fax_number_digits.as_deref().is_some_and(|tfax| {
        tfax.len() >= 6 && t_phone[0..6] == tfax[0..6] && donor.phone_number[0..6] != tfax[0..6]
    });
    !has_fax_guard
        && has_del1_overlap(t_phone, &donor.phone_number)
        && hamming_distance_10(t_phone, &donor.phone_number) >= 3
}

fn compute_donor_votes(
    raw_entries: &[RawBucketEntry],
    needed: &HashSet<(&str, &str)>,
) -> HashMap<(String, String), (usize, bool)> {
    let mut needed_by_loc: HashMap<&str, Vec<&str>> = HashMap::new();
    for &(needed_loc, needed_phone) in needed {
        needed_by_loc
            .entry(needed_loc)
            .or_default()
            .push(needed_phone);
    }
    let mut voter_bounds: HashMap<(&str, &str, String), (&str, &str)> = HashMap::new();
    for entry in raw_entries {
        let Some(phone) = entry.phone_number.as_deref() else {
            continue;
        };
        let loc_key = entry.location_key.as_str();
        let Some(needed_phones) = needed_by_loc.get(loc_key) else {
            continue;
        };
        let voter = phone_voter_key(&entry.address_source, Some(&entry.source_record_id));
        for &needed_phone in needed_phones {
            voter_bounds
                .entry((loc_key, needed_phone, voter.clone()))
                .and_modify(|(lo, hi)| {
                    if phone < *lo {
                        *lo = phone;
                    }
                    if phone > *hi {
                        *hi = phone;
                    }
                })
                .or_insert((phone, phone));
        }
    }
    let mut counts: HashMap<(String, String), (usize, bool)> = HashMap::new();
    for ((loc, expected_phone, voter), (lo, hi)) in voter_bounds {
        if lo == hi && lo == expected_phone {
            let is_dir = voter.starts_with("fhir:") || voter == "cms_npd";
            let stat = counts
                .entry((loc.to_owned(), expected_phone.to_owned()))
                .or_insert((0, false));
            stat.0 += 1;
            stat.1 |= is_dir;
        }
    }
    counts
}

fn reconcile_cross_role_phones(
    unified: &mut [UnifiedStageEntry],
    raw_entries: &[RawBucketEntry],
) -> usize {
    let donors = collect_practice_donors(unified);
    if donors.is_empty() {
        return 0;
    }
    let mut candidates: Vec<(usize, &PracticeDonor, bool, bool, bool)> = Vec::new();
    let mut needed_votes: HashSet<(&str, &str)> = HashSet::new();
    for (idx, entry) in unified.iter().enumerate() {
        if !matches!(entry.row_type.as_str(), "primary" | "secondary") || entry.row_origin != "base"
        {
            continue;
        }
        let Some(ak) = entry.address_key.as_ref() else {
            continue;
        };
        let key = (
            entry.entity_type.clone(),
            entry.entity_id.clone(),
            ak.clone(),
        );
        let Some(donor) = donors.get(&key) else {
            continue;
        };
        if entry.phone_number.as_deref() == Some(donor.phone_number.as_str()) {
            continue;
        }
        let is_null = entry.phone_number.is_none();
        let is_invalid = entry.phone_number.as_deref().is_some_and(|p| {
            !is_us_toll_free(&donor.phone_number)
                && entry.country_code == "US"
                && !is_valid_us_nanpa_phone(p)
        });
        let is_consensus = is_consensus_overwrite_shape(entry, donor);
        if is_null || is_invalid || is_consensus {
            if is_invalid || is_consensus {
                needed_votes.insert((donor.location_key.as_str(), donor.phone_number.as_str()));
            }
            candidates.push((idx, donor, is_null, is_invalid, is_consensus));
        }
    }
    let votes = if needed_votes.is_empty() {
        HashMap::new()
    } else {
        compute_donor_votes(raw_entries, &needed_votes)
    };
    let mut updated = 0usize;
    for (idx, donor, is_null, is_invalid, is_consensus) in candidates {
        let (consistent_voters, has_dir) = votes
            .get(&(donor.location_key.clone(), donor.phone_number.clone()))
            .copied()
            .unwrap_or((0, false));
        let should_apply = is_null
            || (is_invalid && has_dir)
            || (is_consensus && consistent_voters >= 2 && has_dir);
        if should_apply {
            unified[idx].telephone_number = Some(donor.telephone_number.clone());
            unified[idx].phone_number = Some(donor.phone_number.clone());
            unified[idx].phone_extension = donor.phone_extension.clone();
            updated += 1;
        }
    }
    updated
}

fn entry_provider_npi(entry: &UnifiedStageEntry) -> Option<i64> {
    if let Some(npi) = entry.npi.or(entry.inferred_npi) {
        return Some(npi);
    }
    if entry.entity_type == "npi" && entry.entity_id.bytes().all(|b| b.is_ascii_digit()) {
        return entry.entity_id.parse::<i64>().ok();
    }
    None
}

fn cmp_same_provider_rank(a: &UnifiedStageEntry, b: &UnifiedStageEntry) -> Ordering {
    b.source_count
        .cmp(&a.source_count)
        .then_with(|| cmp_desc_nulls_last(a.updated_at_micros, b.updated_at_micros))
        .then_with(|| a.location_key.cmp(&b.location_key))
}

struct SameProviderGroup {
    telephone_number: Option<String>,
    phone_number: Option<String>,
    phone_extension: Option<String>,
    fax_number: Option<String>,
    fax_number_digits: Option<String>,
    fax_extension: Option<String>,
    lat_text: Option<String>,
    lon_text: Option<String>,
}

fn build_same_provider_group(members: &[&UnifiedStageEntry]) -> SameProviderGroup {
    let best_phone = members
        .iter()
        .filter(|e| e.telephone_number.is_some() || e.phone_number.is_some())
        .min_by(|a, b| {
            a.phone_number
                .is_none()
                .cmp(&b.phone_number.is_none())
                .then_with(|| {
                    a.telephone_number
                        .is_none()
                        .cmp(&b.telephone_number.is_none())
                })
                .then_with(|| cmp_same_provider_rank(a, b))
        });
    let best_fax = members
        .iter()
        .filter(|e| e.fax_number.is_some() || e.fax_number_digits.is_some())
        .min_by(|a, b| {
            a.fax_number_digits
                .is_none()
                .cmp(&b.fax_number_digits.is_none())
                .then_with(|| a.fax_number.is_none().cmp(&b.fax_number.is_none()))
                .then_with(|| cmp_same_provider_rank(a, b))
        });
    let best_pair = members
        .iter()
        .filter(|e| e.lat_text.is_some() && e.lon_text.is_some())
        .min_by(|a, b| cmp_same_provider_rank(a, b));
    let best_any = members.iter().min_by(|a, b| cmp_same_provider_rank(a, b));
    let lat_text = best_pair
        .and_then(|e| e.lat_text.clone())
        .or_else(|| best_any.and_then(|e| e.lat_text.clone()));
    let lon_text = best_pair
        .and_then(|e| e.lon_text.clone())
        .or_else(|| best_any.and_then(|e| e.lon_text.clone()));
    SameProviderGroup {
        telephone_number: best_phone.and_then(|e| e.telephone_number.clone()),
        phone_number: best_phone.and_then(|e| e.phone_number.clone()),
        phone_extension: best_phone.and_then(|e| e.phone_extension.clone()),
        fax_number: best_fax.and_then(|e| e.fax_number.clone()),
        fax_number_digits: best_fax.and_then(|e| e.fax_number_digits.clone()),
        fax_extension: best_fax.and_then(|e| e.fax_extension.clone()),
        lat_text,
        lon_text,
    }
}

fn backfill_same_provider_fields(unified: &mut [UnifiedStageEntry]) -> usize {
    let mut by_key: HashMap<(i64, String), Vec<usize>> = HashMap::new();
    for (idx, entry) in unified.iter().enumerate() {
        let (Some(pnpi), Some(ak)) = (entry_provider_npi(entry), entry.address_key.as_ref()) else {
            continue;
        };
        let has_any = entry.telephone_number.is_some()
            || entry.phone_number.is_some()
            || entry.fax_number.is_some()
            || entry.fax_number_digits.is_some()
            || (entry.lat_text.is_some() && entry.lon_text.is_some());
        if has_any {
            by_key.entry((pnpi, ak.clone())).or_default().push(idx);
        }
    }
    let groups: HashMap<(i64, String), SameProviderGroup> = by_key
        .into_iter()
        .map(|(k, idxs)| {
            let refs: Vec<&UnifiedStageEntry> = idxs.iter().map(|&i| &unified[i]).collect();
            (k, build_same_provider_group(&refs))
        })
        .collect();
    let mut updated = 0usize;
    for entry in unified.iter_mut() {
        let (Some(pnpi), Some(ak)) = (entry_provider_npi(entry), entry.address_key.as_ref()) else {
            continue;
        };
        let Some(grp) = groups.get(&(pnpi, ak.clone())) else {
            continue;
        };
        let lat_f = entry
            .lat_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        let lon_f = entry
            .lon_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        let coord_missing = is_coord_missing_or_invalid(lat_f, lon_f);
        let needs_update = (entry.phone_number.is_none() && grp.phone_number.is_some())
            || (entry.telephone_number.is_none() && grp.telephone_number.is_some())
            || (entry.phone_number == grp.phone_number
                && entry.phone_extension.is_none()
                && grp.phone_extension.is_some())
            || (entry.fax_number_digits.is_none() && grp.fax_number_digits.is_some())
            || (entry.fax_number.is_none() && grp.fax_number.is_some())
            || (entry.fax_number_digits == grp.fax_number_digits
                && entry.fax_extension.is_none()
                && grp.fax_extension.is_some())
            || (coord_missing && grp.lat_text.is_some() && grp.lon_text.is_some());
        if !needs_update {
            continue;
        }
        if entry.phone_number.is_none() && grp.phone_number.is_some() {
            entry.telephone_number = grp.telephone_number.clone();
            entry.phone_extension = grp.phone_extension.clone();
        } else {
            if entry.telephone_number.is_none() {
                entry.telephone_number = grp.telephone_number.clone();
            }
            if entry.phone_number == grp.phone_number && entry.phone_extension.is_none() {
                entry.phone_extension = grp.phone_extension.clone();
            }
        }
        if entry.phone_number.is_none() {
            entry.phone_number = grp.phone_number.clone();
        }
        if entry.fax_number_digits.is_none() && grp.fax_number_digits.is_some() {
            entry.fax_number = grp.fax_number.clone();
            entry.fax_extension = grp.fax_extension.clone();
        } else {
            if entry.fax_number.is_none() {
                entry.fax_number = grp.fax_number.clone();
            }
            if entry.fax_number_digits == grp.fax_number_digits && entry.fax_extension.is_none() {
                entry.fax_extension = grp.fax_extension.clone();
            }
        }
        if entry.fax_number_digits.is_none() {
            entry.fax_number_digits = grp.fax_number_digits.clone();
        }
        if coord_missing {
            entry.lat_text = grp.lat_text.clone();
            entry.lon_text = grp.lon_text.clone();
        }
        updated += 1;
    }
    updated
}

/// Apply all post-aggregation passes (cross-role phones, archive coords, exact legacy coords,
/// same-provider backfill, clear invalid coords) and sort spatially by ST_GeoHash(12).
pub fn apply_post_passes_and_cluster_sort(
    unified: &mut [UnifiedStageEntry],
    raw_entries: &[RawBucketEntry],
    archive: &ArchiveIndex,
) -> BucketPassMetrics {
    let mut metrics = BucketPassMetrics {
        cross_role_phone_rows: reconcile_cross_role_phones(unified, raw_entries),
        ..BucketPassMetrics::default()
    };

    for entry in unified.iter_mut() {
        if let Some(pnpi) = entry_provider_npi(entry)
            && (entry.entity_type != "npi" || entry.entity_id.parse::<i64>().ok() != Some(pnpi))
        {
            metrics.has_non_npi_provider_npi = true;
        }
        if !archive.is_available {
            continue;
        }
        let Some(ak) = entry.address_key.as_deref() else {
            continue;
        };
        let lat_f = entry
            .lat_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        let lon_f = entry
            .lon_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        if !is_coord_missing_or_invalid(lat_f, lon_f) {
            continue;
        }
        if let Some(arch) = archive.by_key.get(ak)
            && !is_coord_missing_or_invalid(arch.lat_f64, arch.lon_f64)
        {
            entry.lat_text = arch.lat_text.clone();
            entry.lon_text = arch.lon_text.clone();
            metrics.archive_same_key_coord_rows += 1;
            continue;
        }
        let (inherited, is_ambig) = archive.inherit_legacy_coords(ak, &entry.address_precision);
        if is_ambig {
            metrics.archive_ambiguous_coord_rows += 1;
        } else if let Some((lat_s, lon_s, _, _)) = inherited {
            entry.lat_text = Some(lat_s);
            entry.lon_text = Some(lon_s);
            metrics.archive_inherited_coord_rows += 1;
        }
    }

    metrics.same_provider_backfill_rows = backfill_same_provider_fields(unified);

    for entry in unified.iter_mut() {
        let lat_f = entry
            .lat_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        let lon_f = entry
            .lon_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        if is_coord_invalid(lat_f, lon_f) {
            entry.lat_text = None;
            entry.lon_text = None;
            metrics.invalid_coord_clear_rows += 1;
        }
    }

    unified.sort_by_cached_key(|entry| {
        let lat_f = entry
            .lat_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        let lon_f = entry
            .lon_text
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok());
        let is_serving_geo = matches!(
            entry.row_type.as_str(),
            "primary" | "secondary" | "practice" | "site"
        ) && entry.address_precision != "city_zip"
            && lat_f.is_some()
            && lon_f.is_some();
        let gh = match (is_serving_geo, lon_f, lat_f) {
            (true, Some(lo), Some(la)) => (0u8, geohash_12(lo, la)),
            _ => (1u8, String::new()),
        };
        let zip_key = match entry.zip5.as_deref() {
            Some(z) => (0u8, z.to_owned()),
            None => (1u8, String::new()),
        };
        let npi_key = match entry.npi.or(entry.inferred_npi) {
            Some(n) => (0u8, n),
            None => (1u8, 0i64),
        };
        (
            !is_serving_geo,
            gh,
            zip_key,
            npi_key,
            entry.location_key.clone(),
        )
    });

    metrics
}
