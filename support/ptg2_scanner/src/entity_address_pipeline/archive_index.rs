//! Address archive index, active alias lookup/integrity validation, and
//! exact legacy archive coordinate inheritance.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

use crate::address_canon::decode_copy_field;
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
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct AliasViolation {
    pub violation_kind: String,
    pub source_address_key: String,
    pub target_address_key: String,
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

type LegacyCoordKey = (String, String, String, String, String);

pub struct ArchiveIndex {
    pub by_key: HashMap<String, ArchiveEntry>,
    pub active_aliases: HashMap<String, ActiveAliasEntry>,
    legacy_coords: HashMap<LegacyCoordKey, Vec<LegacyCoordCandidate>>,
    pub has_evidence_gated_alias: bool,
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

impl ArchiveIndex {
    pub fn empty(is_available: bool) -> Self {
        Self {
            by_key: HashMap::new(),
            active_aliases: HashMap::new(),
            legacy_coords: HashMap::new(),
            has_evidence_gated_alias: false,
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
        let reader = BufReader::with_capacity(128 * 1024, file);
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
            if alias_kind == EVIDENCE_ADDRESS_MATCH_ALIAS_KIND {
                self.has_evidence_gated_alias = true;
            }
            self.active_aliases.insert(
                source_address_key.clone(),
                ActiveAliasEntry {
                    source_address_key,
                    source_identity_key,
                    target_address_key,
                    target_identity_key,
                    alias_kind,
                },
            );
        }
        Ok(())
    }

    /// Check active alias integrity matching `ALIAS_INTEGRITY_SQL` across both candidate keys.
    pub fn check_alias_integrity(
        &self,
        stored_key: Option<&str>,
        computed_key: Option<&str>,
        source_identity_key: Option<&str>,
    ) -> Option<AliasViolation> {
        let mut best: Option<AliasViolation> = None;
        let candidates = [stored_key, computed_key];
        for (idx, cand_opt) in candidates.into_iter().enumerate() {
            let Some(cand_key) = cand_opt else {
                continue;
            };
            if idx == 1 && stored_key == Some(cand_key) {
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

    /// Resolve archive entry matching `unified_archive_alias_join_sql` (`should_trust_source_key=true`).
    pub fn resolve_archive_match(
        &self,
        stored_key: Option<&str>,
        computed_key: Option<&str>,
        source_identity_key: Option<&str>,
    ) -> Option<(&ArchiveEntry, bool)> {
        if !self.is_available {
            return None;
        }
        for cand_opt in [stored_key, computed_key] {
            let Some(cand_key) = cand_opt else {
                continue;
            };
            if let Some(active) = self.active_aliases.get(cand_key)
                && active.alias_kind != EVIDENCE_ADDRESS_MATCH_ALIAS_KIND
                && active.source_identity_key.as_deref() == source_identity_key
                && let Some(target_entry) = self.by_key.get(&active.target_address_key)
                && target_entry.identity_key.as_deref() == active.target_identity_key.as_deref()
            {
                return Some((target_entry, true));
            }
            if let Some(src_id) = source_identity_key
                && let Some(direct_entry) = self.by_key.get(cand_key)
                && direct_entry.identity_key.as_deref() == Some(src_id)
            {
                let is_aliased =
                    computed_key.is_some_and(|comp| comp != direct_entry.address_key.as_str());
                return Some((direct_entry, is_aliased));
            }
        }
        None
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
}
