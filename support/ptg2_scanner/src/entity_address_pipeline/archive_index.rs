//! Address archive index, active alias lookup/integrity validation, evidence-gated
//! alias revalidation, archive-gap detection, and exact legacy coordinate inheritance.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

use rayon::prelude::*;

use crate::address_canon::decode_copy_field;
use crate::address_evidence_alias::EvidenceAliasTarget;
use crate::entity_address_pipeline::geohash::is_coord_missing_or_invalid;

pub const EVIDENCE_ADDRESS_MATCH_ALIAS_KIND: &str = "evidence_gated_address_match_v1";

#[derive(Debug, Clone)]
pub struct ArchiveEntry {
    pub address_key: String,
    pub identity_key: Option<String>,
    pub premise_key: Option<String>,
    pub identity_version: i32,
    pub precision: String,
    pub line1_norm: Option<String>,
    pub city_norm: Option<String>,
    pub state_code: Option<String>,
    pub zip5: Option<String>,
    pub country_code: Option<String>,
    pub lat_text: Option<String>,
    pub lon_text: Option<String>,
    pub lat_f64: Option<f64>,
    pub lon_f64: Option<f64>,
    pub place_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ActiveAliasEntry {
    pub source_address_key: String,
    pub source_identity_key: Option<String>,
    pub target_address_key: String,
    pub target_identity_key: Option<String>,
    pub alias_kind: String,
    pub evidence_target: Option<EvidenceAliasTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct AliasViolation {
    pub violation_kind: String,
    pub source_address_key: String,
    pub target_address_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ArchiveGapRecord {
    pub address_source: String,
    pub first_line: Option<String>,
    pub second_line: Option<String>,
    pub city_name: Option<String>,
    pub state_name: Option<String>,
    pub postal_code: Option<String>,
    pub country_code: String,
    pub stored_key: Option<String>,
    pub computed_key: String,
    pub is_missing: bool,
}

#[derive(Debug, Clone)]
pub struct LegacyCoordCandidate {
    pub address_key: String,
    pub identity_version: i32,
    pub lat_text: String,
    pub lon_text: String,
    pub lat_f64: f64,
    pub lon_f64: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct SourceAddressText<'a> {
    pub first_line: Option<&'a str>,
    pub second_line: Option<&'a str>,
    pub city_name: Option<&'a str>,
    pub state_name: Option<&'a str>,
    pub postal_code: Option<&'a str>,
    pub country_code: &'a str,
}

#[derive(Debug, Clone, Copy)]
pub struct ArchiveResolveOptions {
    pub prefer_computed_key: bool,
    pub enable_evidence_alias_match: bool,
}

type LegacyCoordKey = (String, String, String, String, String);
pub type EvidenceMatchKey = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
);

pub struct ArchiveIndex {
    pub by_key: HashMap<String, ArchiveEntry>,
    pub merged_keys: HashSet<String>,
    pub active_aliases: HashMap<String, ActiveAliasEntry>,
    legacy_coords: HashMap<LegacyCoordKey, Vec<LegacyCoordCandidate>>,
    pub is_available: bool,
}

fn decode_opt(raw: &str) -> Option<String> {
    if raw == r"\N" {
        return None;
    }
    decode_copy_field(raw)
}

fn decode_uuid(raw: &str) -> Option<String> {
    decode_opt(raw)
        .filter(|text| !text.is_empty())
        .map(|text| text.to_ascii_lowercase())
}

fn non_blank_trimmed(opt: Option<&str>) -> Option<&str> {
    opt.map(str::trim).filter(|text| !text.is_empty())
}

fn is_archive_fill_junk_state(state_name: Option<&str>) -> bool {
    let trimmed = state_name.unwrap_or("").trim().to_ascii_uppercase();
    matches!(trimmed.as_str(), "UN" | "XX" | "ZZ" | "NULL" | "N/A")
}

fn is_archive_fill_source(source_prefix: &str) -> bool {
    matches!(
        source_prefix,
        "nppes"
            | "cms_doctors"
            | "provider_enrollment_ffs"
            | "provider_enrollment_ffs_address"
            | "facility_anchor"
            | "mrf"
            | "provider_directory_fhir"
            | "cms_npd"
    )
}

struct ParsedAliasLine {
    source_address_key: String,
    source_identity_key: Option<String>,
    target_address_key: String,
    target_identity_key: Option<String>,
    alias_kind: String,
    target_raw: Option<[Option<String>; 6]>,
}

impl ArchiveIndex {
    pub fn empty(is_available: bool) -> Self {
        Self {
            by_key: HashMap::new(),
            merged_keys: HashSet::new(),
            active_aliases: HashMap::new(),
            legacy_coords: HashMap::new(),
            is_available,
        }
    }

    pub fn load(archive_path: Option<&Path>, aliases_path: Option<&Path>) -> io::Result<Self> {
        let Some(arch_path) = archive_path else {
            return Ok(Self::empty(false));
        };
        let mut index = Self::empty(true);
        index.load_archive_file(arch_path)?;
        if let Some(alias_path) = aliases_path {
            index.load_aliases_file(alias_path)?;
        }
        Ok(index)
    }

    fn load_archive_file(&mut self, path: &Path) -> io::Result<()> {
        let file = File::open(path)?;
        let reader = BufReader::with_capacity(512 * 1024, file);
        for line_res in reader.lines() {
            let line = line_res?;
            if line.is_empty() {
                continue;
            }
            let mut cols = line.split('\t');
            let Some(address_key) = cols.next().and_then(decode_uuid) else {
                continue;
            };
            let identity_key = cols.next().and_then(decode_opt);
            let premise_key = cols.next().and_then(decode_uuid);
            let identity_version = cols
                .next()
                .and_then(decode_opt)
                .and_then(|num| num.parse::<i32>().ok())
                .unwrap_or(2);
            let precision = cols
                .next()
                .and_then(decode_opt)
                .filter(|text| !text.is_empty())
                .unwrap_or_else(|| "unknown".to_owned());
            let line1_norm = cols.next().and_then(decode_opt);
            let city_norm = cols.next().and_then(decode_opt);
            let state_code = cols.next().and_then(decode_opt);
            let zip5 = cols.next().and_then(decode_opt);
            let country_code = cols.next().and_then(decode_opt);
            let lat_text = cols.next().and_then(decode_opt);
            let lon_text = cols.next().and_then(decode_opt);
            let place_id = cols.next().and_then(decode_opt);
            let is_merged = cols
                .next()
                .and_then(decode_opt)
                .is_some_and(|flag| matches!(flag.as_str(), "t" | "true" | "1"));
            if is_merged {
                self.merged_keys.insert(address_key);
                continue;
            }
            let lat_f64 = lat_text.as_deref().and_then(|s| s.parse::<f64>().ok());
            let lon_f64 = lon_text.as_deref().and_then(|s| s.parse::<f64>().ok());

            if precision == "street"
                && country_code.as_deref() == Some("US")
                && !is_coord_missing_or_invalid(lat_f64, lon_f64)
                && let (Some(l1), Some(ct), Some(st), Some(z5), Some(lat_s), Some(lon_s)) = (
                    non_blank_trimmed(line1_norm.as_deref()),
                    non_blank_trimmed(city_norm.as_deref()),
                    non_blank_trimmed(state_code.as_deref()),
                    non_blank_trimmed(zip5.as_deref()),
                    lat_text.as_ref(),
                    lon_text.as_ref(),
                )
            {
                let key = (
                    l1.to_owned(),
                    ct.to_owned(),
                    st.to_owned(),
                    z5.to_owned(),
                    "US".to_owned(),
                );
                self.legacy_coords
                    .entry(key)
                    .or_default()
                    .push(LegacyCoordCandidate {
                        address_key: address_key.clone(),
                        identity_version,
                        lat_text: lat_s.clone(),
                        lon_text: lon_s.clone(),
                        lat_f64: lat_f64.unwrap(),
                        lon_f64: lon_f64.unwrap(),
                    });
            }

            self.by_key.insert(
                address_key.clone(),
                ArchiveEntry {
                    address_key,
                    identity_key,
                    premise_key,
                    identity_version,
                    precision,
                    line1_norm,
                    city_norm,
                    state_code,
                    zip5,
                    country_code,
                    lat_text,
                    lon_text,
                    lat_f64,
                    lon_f64,
                    place_id,
                },
            );
        }
        Ok(())
    }

    fn load_aliases_file(&mut self, path: &Path) -> io::Result<()> {
        let file = File::open(path)?;
        let reader = BufReader::with_capacity(256 * 1024, file);
        let mut parsed_lines = Vec::new();
        for line_res in reader.lines() {
            let line = line_res?;
            if line.is_empty() {
                continue;
            }
            let mut cols = line.split('\t');
            let Some(source_address_key) = cols.next().and_then(decode_uuid) else {
                continue;
            };
            let source_identity_key = cols.next().and_then(decode_opt);
            let Some(target_address_key) = cols.next().and_then(decode_uuid) else {
                continue;
            };
            let target_identity_key = cols.next().and_then(decode_opt);
            let alias_kind = cols.next().and_then(decode_opt).unwrap_or_default();
            let target_first = cols.next();
            let target_raw = if target_first.is_some() {
                let f1 = target_first.and_then(decode_opt);
                let f2 = cols.next().and_then(decode_opt);
                let ct = cols.next().and_then(decode_opt);
                let st = cols.next().and_then(decode_opt);
                let zp = cols.next().and_then(decode_opt);
                let cc = cols.next().and_then(decode_opt);
                Some([f1, f2, ct, st, zp, cc])
            } else {
                None
            };
            parsed_lines.push(ParsedAliasLine {
                source_address_key,
                source_identity_key,
                target_address_key,
                target_identity_key,
                alias_kind,
                target_raw,
            });
        }
        let entries: Vec<ActiveAliasEntry> = parsed_lines
            .into_par_iter()
            .map(|parsed| {
                let evidence_target = if parsed.alias_kind == EVIDENCE_ADDRESS_MATCH_ALIAS_KIND
                    && let Some([f1, f2, ct, st, zp, cc]) = parsed.target_raw
                {
                    Some(EvidenceAliasTarget::from_raw(
                        parsed.target_address_key.clone(),
                        f1,
                        f2,
                        ct,
                        st,
                        zp,
                        cc.or_else(|| Some("US".to_owned())),
                    ))
                } else {
                    None
                };
                ActiveAliasEntry {
                    source_address_key: parsed.source_address_key,
                    source_identity_key: parsed.source_identity_key,
                    target_address_key: parsed.target_address_key,
                    target_identity_key: parsed.target_identity_key,
                    alias_kind: parsed.alias_kind,
                    evidence_target,
                }
            })
            .collect();
        self.active_aliases.reserve(entries.len());
        for entry in entries {
            self.active_aliases
                .insert(entry.source_address_key.clone(), entry);
        }
        Ok(())
    }

    /// Check active alias integrity matching post-enrichment `ALIAS_INTEGRITY_SQL`
    /// across the enriched effective key (`raw.address_key`) and canonical `computed_key`.
    pub fn check_alias_integrity(
        &self,
        enriched_key: Option<&str>,
        computed_key: Option<&str>,
        source_identity_key: Option<&str>,
    ) -> Option<AliasViolation> {
        let mut best: Option<AliasViolation> = None;
        let candidates = [enriched_key, computed_key];
        for (idx, cand_opt) in candidates.into_iter().enumerate() {
            let Some(cand_key) = cand_opt else {
                continue;
            };
            if idx == 1 && enriched_key == Some(cand_key) {
                continue;
            }
            let Some(active) = self.active_aliases.get(cand_key) else {
                continue;
            };
            let target_opt = self.by_key.get(&active.target_address_key);
            let primary_kind = if active.source_identity_key.as_deref() != source_identity_key {
                Some("source_identity_mismatch")
            } else if target_opt.is_none() {
                Some("missing_or_merged_target")
            } else if active.target_identity_key.as_deref()
                != target_opt.and_then(|entry| entry.identity_key.as_deref())
            {
                Some("target_identity_mismatch")
            } else {
                None
            };
            if let Some(kind) = primary_kind {
                let candidate_violation = AliasViolation {
                    violation_kind: kind.to_owned(),
                    source_address_key: active.source_address_key.clone(),
                    target_address_key: active.target_address_key.clone(),
                };
                if best.as_ref().is_none_or(|cur| &candidate_violation < cur) {
                    best = Some(candidate_violation);
                }
            }
            if self.active_aliases.contains_key(&active.target_address_key) {
                let hop_violation = AliasViolation {
                    violation_kind: "multi_hop_alias".to_owned(),
                    source_address_key: active.source_address_key.clone(),
                    target_address_key: active.target_address_key.clone(),
                };
                if best.as_ref().is_none_or(|cur| &hop_violation < cur) {
                    best = Some(hop_violation);
                }
            }
        }
        best
    }

    fn evidence_alias_matches(
        active: &ActiveAliasEntry,
        source_raw: SourceAddressText<'_>,
        evidence_cache: &mut HashMap<EvidenceMatchKey, bool>,
    ) -> bool {
        let Some(ref target) = active.evidence_target else {
            return false;
        };
        let cache_key: EvidenceMatchKey = (
            source_raw.first_line.map(str::to_owned),
            source_raw.second_line.map(str::to_owned),
            source_raw.city_name.map(str::to_owned),
            source_raw.state_name.map(str::to_owned),
            source_raw.postal_code.map(str::to_owned),
            source_raw.country_code.to_owned(),
            active.target_address_key.clone(),
        );
        if let Some(&cached) = evidence_cache.get(&cache_key) {
            return cached;
        }
        let matched = target.matches_source(
            source_raw.first_line,
            source_raw.second_line,
            source_raw.city_name,
            source_raw.state_name,
            source_raw.postal_code,
            Some(source_raw.country_code),
        );
        if evidence_cache.len() >= 32_768 {
            evidence_cache.clear();
        }
        evidence_cache.insert(cache_key, matched);
        matched
    }

    /// Resolve archive entry matching `unified_archive_alias_join_sql`.
    pub fn resolve_archive_match(
        &self,
        stored_key: Option<&str>,
        computed_key: Option<&str>,
        source_identity_key: Option<&str>,
        source_raw: SourceAddressText<'_>,
        options: ArchiveResolveOptions,
        evidence_cache: &mut HashMap<EvidenceMatchKey, bool>,
    ) -> Option<(&ArchiveEntry, bool)> {
        if !self.is_available {
            return None;
        }
        let src_id = source_identity_key?;
        let candidates = if options.prefer_computed_key {
            [computed_key, stored_key]
        } else {
            [stored_key, computed_key]
        };
        for cand_opt in candidates {
            let Some(cand_key) = cand_opt else {
                continue;
            };
            if let Some(active) = self.active_aliases.get(cand_key)
                && active.source_identity_key.as_deref() == Some(src_id)
                && let Some(target_entry) = self.by_key.get(&active.target_address_key)
                && target_entry.identity_key.is_some()
                && target_entry.identity_key.as_deref() == active.target_identity_key.as_deref()
            {
                let alias_valid = if active.alias_kind == EVIDENCE_ADDRESS_MATCH_ALIAS_KIND {
                    options.enable_evidence_alias_match
                        && Self::evidence_alias_matches(active, source_raw, evidence_cache)
                } else {
                    true
                };
                if alias_valid {
                    return Some((target_entry, true));
                }
            }
            if let Some(direct_entry) = self.by_key.get(cand_key)
                && direct_entry.identity_key.as_deref() == Some(src_id)
            {
                let is_aliased =
                    computed_key.is_some_and(|comp| comp != direct_entry.address_key.as_str());
                return Some((direct_entry, is_aliased));
            }
        }
        None
    }

    /// Detect missing archive keys or copyable re-keyed coordinates matching `entity_address_archive_fill`.
    pub fn detect_archive_gap(
        &self,
        address_source: &str,
        source_raw: SourceAddressText<'_>,
        stored_key: Option<&str>,
        computed_key: Option<&str>,
    ) -> Option<ArchiveGapRecord> {
        if !self.is_available || address_source == "ptg" {
            return None;
        }
        let ck = computed_key?;
        if self.active_aliases.contains_key(ck) || self.merged_keys.contains(ck) {
            return None;
        }
        if is_archive_fill_junk_state(source_raw.state_name) {
            return None;
        }
        let source_prefix = address_source.split(':').next().unwrap_or("");
        if !is_archive_fill_source(source_prefix) {
            return None;
        }
        let is_missing = match self.by_key.get(ck) {
            None => true,
            Some(target_arch) => {
                if target_arch.lat_text.is_some() || target_arch.lon_text.is_some() {
                    return None;
                }
                let has_donor = stored_key.is_some_and(|sk| {
                    sk != ck
                        && self.by_key.get(sk).is_some_and(|donor| {
                            donor.lat_text.is_some()
                                && donor.lon_text.is_some()
                                && donor.zip5.is_some()
                                && donor.zip5 == target_arch.zip5
                                && donor.state_code.is_some()
                                && donor.state_code == target_arch.state_code
                        })
                });
                if !has_donor {
                    return None;
                }
                false
            }
        };
        Some(ArchiveGapRecord {
            address_source: source_prefix.to_owned(),
            first_line: source_raw.first_line.map(str::to_owned),
            second_line: source_raw.second_line.map(str::to_owned),
            city_name: source_raw.city_name.map(str::to_owned),
            state_name: source_raw.state_name.map(str::to_owned),
            postal_code: source_raw.postal_code.map(str::to_owned),
            country_code: source_raw.country_code.to_owned(),
            stored_key: stored_key.map(str::to_owned),
            computed_key: ck.to_owned(),
            is_missing,
        })
    }

    /// Exact legacy archive coordinate inheritance matching `inherit_archive_coordinates_sql`.
    /// Returns `(Some((lat_text, lon_text, lat_f64, lon_f64)), false)` if unique,
    /// `(None, true)` if ambiguous (>1 distinct legacy address_key), `(None, false)` otherwise.
    pub fn inherit_legacy_coords(
        &self,
        address_key: &str,
        address_precision: &str,
    ) -> (Option<(String, String, f64, f64)>, bool) {
        if address_precision != "street" {
            return (None, false);
        }
        let Some(current) = self.by_key.get(address_key) else {
            return (None, false);
        };
        if current.precision != "street" || current.country_code.as_deref() != Some("US") {
            return (None, false);
        }
        let (Some(l1), Some(ct), Some(st), Some(z5)) = (
            non_blank_trimmed(current.line1_norm.as_deref()),
            non_blank_trimmed(current.city_norm.as_deref()),
            non_blank_trimmed(current.state_code.as_deref()),
            non_blank_trimmed(current.zip5.as_deref()),
        ) else {
            return (None, false);
        };
        let lookup_key = (
            l1.to_owned(),
            ct.to_owned(),
            st.to_owned(),
            z5.to_owned(),
            "US".to_owned(),
        );
        let Some(candidates) = self.legacy_coords.get(&lookup_key) else {
            return (None, false);
        };
        let mut seen_keys: HashSet<&str> = HashSet::new();
        let mut matched: Option<&LegacyCoordCandidate> = None;
        for cand in candidates {
            if cand.identity_version < current.identity_version
                && cand.address_key != current.address_key
            {
                seen_keys.insert(cand.address_key.as_str());
                matched = Some(cand);
            }
        }
        if seen_keys.len() > 1 {
            return (None, true);
        }
        if seen_keys.len() == 1
            && let Some(chosen) = matched
        {
            return (
                Some((
                    chosen.lat_text.clone(),
                    chosen.lon_text.clone(),
                    chosen.lat_f64,
                    chosen.lon_f64,
                )),
                false,
            );
        }
        (None, false)
    }

    /// Project only coordinate lookup state needed during bucket reduction and drop
    /// all ingest-only archive and alias metadata before parallel bucket loading.
    pub fn into_reduce_coord_index(self) -> ReduceCoordIndex {
        if !self.is_available {
            return ReduceCoordIndex::default();
        }
        let valid_coord_count = self
            .by_key
            .values()
            .filter(|entry| {
                !is_coord_missing_or_invalid(entry.lat_f64, entry.lon_f64)
                    && entry.lat_text.is_some()
                    && entry.lon_text.is_some()
            })
            .count();
        let mut same_key_coords: HashMap<String, (String, String)> =
            HashMap::with_capacity(valid_coord_count);
        let mut legacy_street_coords: HashMap<String, LegacyCoordResolution> = HashMap::new();
        for (address_key, entry) in &self.by_key {
            if !is_coord_missing_or_invalid(entry.lat_f64, entry.lon_f64)
                && let (Some(lat_s), Some(lon_s)) = (&entry.lat_text, &entry.lon_text)
            {
                same_key_coords.insert(address_key.clone(), (lat_s.clone(), lon_s.clone()));
                continue;
            }
            let (inherited, is_ambig) = self.inherit_legacy_coords(address_key, "street");
            if is_ambig {
                legacy_street_coords.insert(address_key.clone(), LegacyCoordResolution::Ambiguous);
            } else if let Some((lat_s, lon_s, _, _)) = inherited {
                legacy_street_coords.insert(
                    address_key.clone(),
                    LegacyCoordResolution::Unique(lat_s, lon_s),
                );
            }
        }
        ReduceCoordIndex {
            is_available: true,
            same_key_coords,
            legacy_street_coords,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LegacyCoordResolution {
    Unique(String, String),
    Ambiguous,
}

/// Compact coordinate-only index retained during bucket reduction so the full
/// `ArchiveIndex` (aliases, merged keys, normalized street text, legacy index)
/// can be released before parallel bucket loading.
#[derive(Debug, Default)]
pub struct ReduceCoordIndex {
    pub is_available: bool,
    same_key_coords: HashMap<String, (String, String)>,
    legacy_street_coords: HashMap<String, LegacyCoordResolution>,
}

impl ReduceCoordIndex {
    pub fn same_key_coord(&self, address_key: &str) -> Option<(&str, &str)> {
        self.same_key_coords
            .get(address_key)
            .map(|(lat, lon)| (lat.as_str(), lon.as_str()))
    }

    pub fn inherit_legacy_coords(
        &self,
        address_key: &str,
        address_precision: &str,
    ) -> (Option<(&str, &str)>, bool) {
        if address_precision != "street" {
            return (None, false);
        }
        match self.legacy_street_coords.get(address_key) {
            Some(LegacyCoordResolution::Unique(lat, lon)) => {
                (Some((lat.as_str(), lon.as_str())), false)
            }
            Some(LegacyCoordResolution::Ambiguous) => (None, true),
            None => (None, false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn street_entry(
        address_key: &str,
        identity_version: i32,
        line1_norm: &str,
        lat: Option<&str>,
        lon: Option<&str>,
    ) -> ArchiveEntry {
        let lat_f64 = lat.and_then(|s| s.parse::<f64>().ok());
        let lon_f64 = lon.and_then(|s| s.parse::<f64>().ok());
        ArchiveEntry {
            address_key: address_key.to_owned(),
            identity_key: Some(format!("v2|{line1_norm}|||NY|10001|US|street")),
            premise_key: None,
            identity_version,
            precision: "street".to_owned(),
            line1_norm: Some(line1_norm.to_owned()),
            city_norm: Some("NEW YORK".to_owned()),
            state_code: Some("NY".to_owned()),
            zip5: Some("10001".to_owned()),
            country_code: Some("US".to_owned()),
            lat_text: lat.map(str::to_owned),
            lon_text: lon.map(str::to_owned),
            lat_f64,
            lon_f64,
            place_id: None,
        }
    }

    #[test]
    fn reduce_coord_index_matches_archive_same_key_and_legacy_rules() {
        let mut archive = ArchiveIndex::empty(true);
        let legacy_unique = street_entry(
            "k-old-1",
            1,
            "100 MAIN ST",
            Some("40.7501"),
            Some("-73.9901"),
        );
        let current_unique = street_entry("k-new-1", 2, "100 MAIN ST", None, None);
        let legacy_ambig_a = street_entry(
            "k-old-2a",
            1,
            "200 BROADWAY",
            Some("40.7502"),
            Some("-73.9902"),
        );
        let legacy_ambig_b = street_entry(
            "k-old-2b",
            1,
            "200 BROADWAY",
            Some("40.7503"),
            Some("-73.9903"),
        );
        let current_ambig = street_entry("k-new-2", 2, "200 BROADWAY", None, None);

        for entry in [&legacy_unique, &legacy_ambig_a, &legacy_ambig_b] {
            archive
                .legacy_coords
                .entry((
                    entry.line1_norm.clone().unwrap(),
                    entry.city_norm.clone().unwrap(),
                    entry.state_code.clone().unwrap(),
                    entry.zip5.clone().unwrap(),
                    "US".to_owned(),
                ))
                .or_default()
                .push(LegacyCoordCandidate {
                    address_key: entry.address_key.clone(),
                    identity_version: entry.identity_version,
                    lat_text: entry.lat_text.clone().unwrap(),
                    lon_text: entry.lon_text.clone().unwrap(),
                    lat_f64: entry.lat_f64.unwrap(),
                    lon_f64: entry.lon_f64.unwrap(),
                });
        }
        for entry in [
            legacy_unique,
            current_unique,
            legacy_ambig_a,
            legacy_ambig_b,
            current_ambig,
        ] {
            archive.by_key.insert(entry.address_key.clone(), entry);
        }

        let reduce = archive.into_reduce_coord_index();
        assert!(reduce.is_available);
        assert_eq!(
            reduce.same_key_coord("k-old-1"),
            Some(("40.7501", "-73.9901"))
        );
        assert_eq!(reduce.same_key_coord("k-new-1"), None);
        assert_eq!(
            reduce.inherit_legacy_coords("k-new-1", "street"),
            (Some(("40.7501", "-73.9901")), false)
        );
        assert_eq!(
            reduce.inherit_legacy_coords("k-new-1", "city_zip"),
            (None, false)
        );
        assert_eq!(
            reduce.inherit_legacy_coords("k-new-2", "street"),
            (None, true)
        );
        assert_eq!(
            reduce.inherit_legacy_coords("k-missing", "street"),
            (None, false)
        );
    }
}
