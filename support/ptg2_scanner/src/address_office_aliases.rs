//! Native Rust clinician-scoped office-alias resolver mirroring
//! `process/address_corroboration_aliases.py` (`select_aliases`) bit-for-bit.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use crate::address_building_key::normalize_building_key_and_compat_with_line2;
use crate::address_canon::decode_copy_field;
use crate::address_corroboration_sites::is_mailbox_lines;
use crate::copy_format::pg_text_copy_field;

/// Resolved archive entry: `(address_key -> (premise_key, merged_into))`.
#[derive(Debug, Clone)]
pub struct ArchiveAliasRow {
    pub premise_key: Option<String>,
    pub merged_into: Option<String>,
}

/// Raw non-mail observation row exported from stage (`s`), FHIR overlay (`f`), or MRF (`m`).
#[derive(Debug, Clone)]
pub struct AliasObservationRow {
    pub source_kind: u8,
    pub npi: i64,
    pub address_key: Option<String>,
    pub premise_key: Option<String>,
    pub first_line: Option<String>,
    pub second_line: Option<String>,
    pub postal_code: Option<String>,
    pub precision: Option<String>,
    pub row_type: Option<String>,
    pub is_telehealth_only: bool,
}

/// Verified clinician-scoped alias mapping `(npi, legacy_key) -> building_key`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResolvedOfficeAlias {
    pub npi: i64,
    pub legacy_key: String,
    pub building_key: String,
}

struct OfficeCandidate {
    address_key: String,
    premise_key: Option<String>,
    members: Vec<String>,
    building_key: String,
}

struct OfficeAccumulator {
    min_spelling: Option<String>,
    max_spelling: Option<String>,
    premise_keys: HashSet<String>,
    legacy_keys: HashSet<String>,
    has_invalid_legacy: bool,
}

impl OfficeAccumulator {
    fn new() -> Self {
        Self {
            min_spelling: None,
            max_spelling: None,
            premise_keys: HashSet::new(),
            legacy_keys: HashSet::new(),
            has_invalid_legacy: false,
        }
    }

    fn record_stage_claim(
        &mut self,
        premise_key: Option<&str>,
        first_line: Option<&str>,
        second_line: Option<&str>,
        legacy_key: Option<String>,
    ) {
        let spelling = format!(
            "{}\x1f{}",
            first_line.unwrap_or(""),
            second_line.unwrap_or("")
        );
        if self
            .min_spelling
            .as_deref()
            .is_none_or(|cur| spelling.as_str() < cur)
        {
            self.min_spelling = Some(spelling.clone());
        }
        if self
            .max_spelling
            .as_deref()
            .is_none_or(|cur| spelling.as_str() > cur)
        {
            self.max_spelling = Some(spelling);
        }
        if let Some(pk) = premise_key {
            self.premise_keys.insert(pk.to_owned());
        }
        match legacy_key {
            Some(lk) if is_valid_house_building_key(&lk) => {
                self.legacy_keys.insert(lk);
            }
            _ => {
                self.has_invalid_legacy = true;
            }
        }
    }

    fn into_candidate(self, address_key: String) -> Option<OfficeCandidate> {
        if self.has_invalid_legacy || self.min_spelling == self.max_spelling {
            return None;
        }
        if self.legacy_keys.len() <= 1 || self.premise_keys.len() > 1 {
            return None;
        }
        let mut members: Vec<String> = self.legacy_keys.into_iter().collect();
        members.sort_unstable();
        let (first_house, first_zip) = split_house_and_zip(&members[0])?;
        for member in &members[1..] {
            let (house, zip) = split_house_and_zip(member)?;
            if house != first_house || zip != first_zip {
                return None;
            }
        }
        let building_key = members[0].clone();
        let premise_key = self.premise_keys.into_iter().next();
        Some(OfficeCandidate {
            address_key,
            premise_key,
            members,
            building_key,
        })
    }
}

fn split_house_and_zip(key: &str) -> Option<(&str, &str)> {
    let mut parts = key.split('|');
    let house = parts.next()?;
    let _street = parts.next()?;
    let zip = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some((house, zip))
}

fn is_valid_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

fn is_valid_grid_segment(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() || !matches!(bytes[0], b'N' | b'S' | b'E' | b'W') {
        return None;
    }
    let mut idx = 1usize;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        idx += 1;
    }
    (idx > 1).then_some(idx)
}

/// Exact non-regex check matching `BUILDING_KEY_HOUSE_PATTERN`:
/// `^([0-9]+(-[0-9]+)?|[NSEW][0-9]+([NSEW][0-9]+)?)[|][^|]+[|][0-9]{5}$`.
pub fn is_valid_house_building_key(key: &str) -> bool {
    let mut parts = key.split('|');
    let (Some(house), Some(street), Some(zip), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    if street.is_empty() || zip.len() != 5 || !zip.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if let Some((left, right)) = house.split_once('-') {
        return is_valid_digits(left) && is_valid_digits(right);
    }
    if is_valid_digits(house) {
        return true;
    }
    let bytes = house.as_bytes();
    let Some(first_end) = is_valid_grid_segment(bytes) else {
        return false;
    };
    if first_end == bytes.len() {
        return true;
    }
    is_valid_grid_segment(&bytes[first_end..]).is_some_and(|rest| first_end + rest == bytes.len())
}

fn resolve_terminal_identity(
    address_key: &str,
    archive: Option<&HashMap<String, ArchiveAliasRow>>,
) -> (Option<String>, Option<String>) {
    let Some(archive_map) = archive else {
        return (Some(address_key.to_owned()), None);
    };
    let Some(first_row) = archive_map.get(address_key) else {
        return (Some(address_key.to_owned()), None);
    };
    let mut visited: HashSet<&str> = HashSet::new();
    let mut current_key = address_key;
    let mut current_row = first_row;
    loop {
        if !visited.insert(current_key) {
            return (None, None);
        }
        match current_row.merged_into.as_deref() {
            None => {
                return (
                    Some(current_key.to_owned()),
                    current_row.premise_key.clone(),
                )
            }
            Some(next_key) => {
                let Some(next_row) = archive_map.get(next_key) else {
                    return (None, None);
                };
                current_key = next_key;
                current_row = next_row;
            }
        }
    }
}

fn is_mail_row(row_type: Option<&str>) -> bool {
    row_type.is_some_and(|value| value.eq_ignore_ascii_case("mail"))
}

fn is_eligible_observation(row: &AliasObservationRow) -> bool {
    if is_mailbox_lines(row.first_line.as_deref(), row.second_line.as_deref()) {
        return false;
    }
    match row.source_kind {
        b's' => !is_mail_row(row.row_type.as_deref()) && !row.is_telehealth_only,
        b'f' => !row.is_telehealth_only,
        b'm' => !is_mail_row(row.row_type.as_deref()),
        _ => false,
    }
}

fn is_eligible_stage_claim(row: &AliasObservationRow) -> bool {
    row.source_kind == b's'
        && row.address_key.is_some()
        && row.precision.as_deref() == Some("street")
        && !is_mail_row(row.row_type.as_deref())
        && !row.is_telehealth_only
        && !is_mailbox_lines(row.first_line.as_deref(), row.second_line.as_deref())
}

type ObservationsByKey = HashMap<String, Vec<(Option<String>, Option<String>)>>;

struct NpiWork {
    offices: HashMap<String, OfficeAccumulator>,
    observations: ObservationsByKey,
}

impl NpiWork {
    fn new() -> Self {
        Self {
            offices: HashMap::new(),
            observations: HashMap::new(),
        }
    }
}

fn is_office_accepted(
    office: &OfficeCandidate,
    observations: &ObservationsByKey,
    archive: Option<&HashMap<String, ArchiveAliasRow>>,
    id_cache: &mut HashMap<String, (Option<String>, Option<String>)>,
) -> bool {
    let (target_terminal, target_premise) = id_cache
        .entry(office.address_key.clone())
        .or_insert_with(|| resolve_terminal_identity(&office.address_key, archive))
        .clone();
    let Some(target_term) = target_terminal else {
        return false;
    };
    let effective_premise = target_premise.as_deref().or(office.premise_key.as_deref());
    let Some(eff_prem) = effective_premise else {
        return false;
    };
    if let (Some(cand_prem), Some(tgt_prem)) =
        (office.premise_key.as_deref(), target_premise.as_deref())
        && cand_prem != tgt_prem
    {
        return false;
    }
    let mut matched_any = false;
    for legacy_key in &office.members {
        let Some(obs_list) = observations.get(legacy_key) else {
            continue;
        };
        for (obs_addr_key, obs_prem_key) in obs_list {
            matched_any = true;
            let Some(source_key) = obs_addr_key.as_deref() else {
                return false;
            };
            let source_terminal = id_cache
                .entry(source_key.to_owned())
                .or_insert_with(|| resolve_terminal_identity(source_key, archive))
                .0
                .as_deref();
            if source_terminal != Some(target_term.as_str()) {
                return false;
            }
            if let Some(obs_prem) = obs_prem_key.as_deref()
                && obs_prem != eff_prem
            {
                return false;
            }
        }
    }
    matched_any
}

/// Resolve all verified clinician-scoped office aliases from exported observations and archive rows.
pub fn resolve_office_aliases(
    rows: &[AliasObservationRow],
    archive: Option<&HashMap<String, ArchiveAliasRow>>,
) -> Vec<ResolvedOfficeAlias> {
    let mut by_npi: HashMap<i64, NpiWork> = HashMap::new();
    for row in rows {
        let is_claim = is_eligible_stage_claim(row);
        let is_obs = is_eligible_observation(row);
        if !is_claim && !is_obs {
            continue;
        }
        let legacy_key = normalize_building_key_and_compat_with_line2(
            row.first_line.as_deref(),
            row.second_line.as_deref(),
            row.postal_code.as_deref(),
            None,
        )
        .0;
        let work = by_npi.entry(row.npi).or_insert_with(NpiWork::new);
        if is_claim {
            let addr_key = row.address_key.as_deref().unwrap_or("");
            work.offices
                .entry(addr_key.to_owned())
                .or_insert_with(OfficeAccumulator::new)
                .record_stage_claim(
                    row.premise_key.as_deref(),
                    row.first_line.as_deref(),
                    row.second_line.as_deref(),
                    legacy_key.clone(),
                );
        }
        if is_obs && let Some(lk) = legacy_key {
            let obs_premise = if row.source_kind == b'm' {
                None
            } else {
                row.premise_key.clone()
            };
            work.observations
                .entry(lk)
                .or_default()
                .push((row.address_key.clone(), obs_premise));
        }
    }

    let mut id_cache: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
    let mut results: Vec<ResolvedOfficeAlias> = Vec::new();
    for (npi, work) in by_npi {
        let candidates: Vec<OfficeCandidate> = work
            .offices
            .into_iter()
            .filter_map(|(addr_key, acc)| acc.into_candidate(addr_key))
            .collect();
        if candidates.is_empty() {
            continue;
        }
        let mut legacy_claim_counts: HashMap<&str, usize> = HashMap::new();
        for office in &candidates {
            for lk in &office.members {
                *legacy_claim_counts.entry(lk.as_str()).or_insert(0) += 1;
            }
        }
        for office in &candidates {
            let is_contested = office
                .members
                .iter()
                .any(|lk| legacy_claim_counts.get(lk.as_str()).copied().unwrap_or(0) > 1);
            if is_contested {
                continue;
            }
            if !is_office_accepted(office, &work.observations, archive, &mut id_cache) {
                continue;
            }
            for lk in &office.members {
                if lk != &office.building_key {
                    results.push(ResolvedOfficeAlias {
                        npi,
                        legacy_key: lk.clone(),
                        building_key: office.building_key.clone(),
                    });
                }
            }
        }
    }
    results.sort_unstable();
    results
}

fn decode_optional_field(raw: &str) -> Option<String> {
    if raw == r"\N" {
        return None;
    }
    decode_copy_field(raw)
}

fn decode_optional_uuid(raw: &str) -> Option<String> {
    decode_optional_field(raw)
        .filter(|value| !value.is_empty())
        .map(|value| value.to_ascii_lowercase())
}

fn parse_bool_field(raw: &str) -> bool {
    matches!(raw, "t" | "true" | "T" | "TRUE" | "1")
}

fn load_observations_tsv(path: &Path) -> io::Result<Vec<AliasObservationRow>> {
    let file = File::open(path)?;
    let reader = BufReader::with_capacity(256 * 1024, file);
    let mut rows = Vec::new();
    for line_res in reader.lines() {
        let line = line_res?;
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split('\t');
        let kind_str = fields.next().unwrap_or("");
        let npi_str = fields.next().unwrap_or("");
        let Ok(npi) = npi_str.parse::<i64>() else {
            continue;
        };
        let Some(source_kind) = kind_str.as_bytes().first().copied() else {
            continue;
        };
        let address_key = fields.next().and_then(decode_optional_uuid);
        let premise_key = fields.next().and_then(decode_optional_uuid);
        let first_line = fields.next().and_then(decode_optional_field);
        let second_line = fields.next().and_then(decode_optional_field);
        let postal_code = fields.next().and_then(decode_optional_field);
        let precision = fields.next().and_then(decode_optional_field);
        let row_type = fields.next().and_then(decode_optional_field);
        let is_telehealth_only = fields.next().is_some_and(parse_bool_field);
        rows.push(AliasObservationRow {
            source_kind,
            npi,
            address_key,
            premise_key,
            first_line,
            second_line,
            postal_code,
            precision,
            row_type,
            is_telehealth_only,
        });
    }
    Ok(rows)
}

fn load_archive_tsv(path: &Path) -> io::Result<HashMap<String, ArchiveAliasRow>> {
    let file = File::open(path)?;
    let reader = BufReader::with_capacity(128 * 1024, file);
    let mut archive = HashMap::new();
    for line_res in reader.lines() {
        let line = line_res?;
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split('\t');
        let Some(address_key) = fields.next().and_then(decode_optional_uuid) else {
            continue;
        };
        let premise_key = fields.next().and_then(decode_optional_uuid);
        let merged_into = fields.next().and_then(decode_optional_uuid);
        archive.insert(
            address_key,
            ArchiveAliasRow {
                premise_key,
                merged_into,
            },
        );
    }
    Ok(archive)
}

fn write_aliases_tsv(path: &Path, aliases: &[ResolvedOfficeAlias]) -> io::Result<()> {
    let file = File::create(path)?;
    let mut writer = BufWriter::with_capacity(128 * 1024, file);
    for alias in aliases {
        writeln!(
            writer,
            "{}\t{}\t{}",
            alias.npi,
            pg_text_copy_field(Some(&alias.legacy_key)),
            pg_text_copy_field(Some(&alias.building_key))
        )?;
    }
    writer.flush()
}

/// CLI entry point for `address_corroboration_score resolve-aliases`.
pub fn run_resolve_aliases_cli(args: &[String]) -> Result<(), String> {
    let mut observations_path: Option<PathBuf> = None;
    let mut archive_path: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut idx = 0usize;
    while idx < args.len() {
        let flag = args[idx].as_str();
        let next_val = |pos: usize| -> Result<PathBuf, String> {
            args.get(pos + 1)
                .map(PathBuf::from)
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "--observations" => {
                observations_path = Some(next_val(idx)?);
                idx += 2;
            }
            "--archive" => {
                archive_path = Some(next_val(idx)?);
                idx += 2;
            }
            "--out" => {
                out_path = Some(next_val(idx)?);
                idx += 2;
            }
            other => return Err(format!("unknown resolve-aliases argument: {other}")),
        }
    }
    let obs_path = observations_path.ok_or("--observations is required")?;
    let output_path = out_path.ok_or("--out is required")?;
    let observations =
        load_observations_tsv(&obs_path).map_err(|err| format!("read observations: {err}"))?;
    let archive = match archive_path {
        Some(path) => Some(load_archive_tsv(&path).map_err(|err| format!("read archive: {err}"))?),
        None => None,
    };
    let resolved = resolve_office_aliases(&observations, archive.as_ref());
    write_aliases_tsv(&output_path, &resolved).map_err(|err| format!("write aliases: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(
        kind: u8,
        npi: i64,
        ak: Option<&str>,
        pk: Option<&str>,
        l1: &str,
        zip: &str,
    ) -> AliasObservationRow {
        AliasObservationRow {
            source_kind: kind,
            npi,
            address_key: ak.map(str::to_owned),
            premise_key: pk.map(str::to_owned),
            first_line: Some(l1.to_owned()),
            second_line: None,
            postal_code: Some(zip.to_owned()),
            precision: Some("street".to_owned()),
            row_type: Some("practice".to_owned()),
            is_telehealth_only: false,
        }
    }

    #[test]
    fn validates_house_building_key_pattern_exactly() {
        assert!(is_valid_house_building_key("100|MAIN|78701"));
        assert!(is_valid_house_building_key("12-34|QUEENS|11354"));
        assert!(is_valid_house_building_key("N12W340|WISCONSIN|53005"));
        assert!(is_valid_house_building_key("W100|LAKE|53202"));
        assert!(!is_valid_house_building_key("100A|MAIN|78701"));
        assert!(!is_valid_house_building_key("uuid:abc|MAIN|78701"));
        assert!(!is_valid_house_building_key("100||78701"));
        assert!(!is_valid_house_building_key("100|MAIN|7870"));
    }

    #[test]
    fn resolves_aliases_with_merge_chains_cycles_contests_and_null_obs() {
        let mut archive = HashMap::new();
        archive.insert(
            "ak1".to_owned(),
            ArchiveAliasRow {
                premise_key: Some("pk1".to_owned()),
                merged_into: None,
            },
        );
        archive.insert(
            "ak1_old".to_owned(),
            ArchiveAliasRow {
                premise_key: Some("pk_old".to_owned()),
                merged_into: Some("ak1".to_owned()),
            },
        );
        archive.insert(
            "ak_cyc1".to_owned(),
            ArchiveAliasRow {
                premise_key: Some("pk_c".to_owned()),
                merged_into: Some("ak_cyc2".to_owned()),
            },
        );
        archive.insert(
            "ak_cyc2".to_owned(),
            ArchiveAliasRow {
                premise_key: Some("pk_c".to_owned()),
                merged_into: Some("ak_cyc1".to_owned()),
            },
        );
        let rows = vec![
            obs(b's', 1001, Some("ak1"), Some("pk1"), "100 MAIN ST", "78701"),
            obs(
                b's',
                1001,
                Some("ak1"),
                Some("pk1"),
                "100 BROADWAY AVE",
                "78701",
            ),
            // Merged archive alias agrees on terminal key ak1
            obs(
                b'f',
                1001,
                Some("ak1_old"),
                Some("pk1"),
                "100 MAIN ST",
                "78701",
            ),
            // Cycle rejects office
            obs(
                b's',
                1002,
                Some("ak_cyc1"),
                Some("pk_c"),
                "200 OAK ST",
                "78702",
            ),
            obs(
                b's',
                1002,
                Some("ak_cyc1"),
                Some("pk_c"),
                "200 PINE RD",
                "78702",
            ),
            // Contested legacy key across two offices rejects both
            obs(
                b's',
                1003,
                Some("ak_a"),
                Some("pk_a"),
                "300 ELM ST",
                "78703",
            ),
            obs(
                b's',
                1003,
                Some("ak_a"),
                Some("pk_a"),
                "300 CEDAR ST",
                "78703",
            ),
            obs(
                b's',
                1003,
                Some("ak_b"),
                Some("pk_b"),
                "300 ELM ST",
                "78703",
            ),
            obs(
                b's',
                1003,
                Some("ak_b"),
                Some("pk_b"),
                "300 BIRCH ST",
                "78703",
            ),
        ];
        let resolved = resolve_office_aliases(&rows, Some(&archive));
        assert_eq!(
            resolved,
            vec![ResolvedOfficeAlias {
                npi: 1001,
                legacy_key: "100|MAIN|78701".to_owned(),
                building_key: "100|BROADWAY|78701".to_owned(),
            }]
        );
    }
}
