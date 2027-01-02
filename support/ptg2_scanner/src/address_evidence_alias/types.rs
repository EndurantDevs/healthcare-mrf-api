use crate::address_canon::{
    address_evidence_features, address_evidence_is_pmb, canonicalize_address, decode_copy_field,
    AddressEvidenceFeatures,
};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

#[derive(Debug, Deserialize)]
pub(super) struct RunConfig {
    pub(super) run_id: String,
    pub(super) state_code: Option<String>,
    pub(super) zip_prefix: Option<String>,
    pub(super) retry_shadow_run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct RawAddress {
    pub(super) first: Option<String>,
    pub(super) second: Option<String>,
    pub(super) city: Option<String>,
    pub(super) state: Option<String>,
    pub(super) postal: Option<String>,
    pub(super) country: Option<String>,
}

#[derive(Debug)]
pub(super) struct ArchiveInput {
    pub(super) key: Option<String>,
    pub(super) identity: Option<String>,
    pub(super) precision: Option<String>,
    pub(super) raw: RawAddress,
    pub(super) strict_bits: i32,
    pub(super) merged: bool,
    pub(super) stored_state: Option<String>,
    pub(super) stored_zip: Option<String>,
}

#[derive(Debug, Clone)]
pub(super) struct ArchiveRow {
    pub(super) key: Option<String>,
    pub(super) identity: Option<String>,
    pub(super) precision: Option<String>,
    pub(super) raw: RawAddress,
    pub(super) strict_bits: i32,
    pub(super) merged: bool,
    pub(super) stored_state: Option<String>,
    pub(super) stored_zip: Option<String>,
    pub(super) features: AddressEvidenceFeatures,
    pub(super) marker_features: AddressEvidenceFeatures,
    pub(super) raw_geo: Option<String>,
    pub(super) stored_geo: Option<String>,
    pub(super) has_colon: bool,
    pub(super) global_valid: bool,
    pub(super) visible_valid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreetRelation {
    Same,
    Direction,
    MissingDirection,
    Suffix,
}

#[derive(Debug)]
pub(super) struct PairMatch {
    pub(super) npi: u64,
    pub(super) source: u32,
    pub(super) target: u32,
    pub(super) rule: &'static str,
    pub(super) effective_first: String,
    pub(super) relation: StreetRelation,
    pub(super) priority: u16,
}

#[derive(Debug)]
pub(super) struct PreferredPair {
    pub(super) source: u32,
    pub(super) target: u32,
    pub(super) rule: &'static str,
    pub(super) evidence_npi: u64,
    pub(super) evidence_npi_count: u32,
    pub(super) marker_conflict: bool,
}

#[derive(Debug, Default, Clone)]
pub(super) struct MarkerSet {
    pub(super) direction_count: u8,
    pub(super) suffix_count: u8,
    pub(super) direction: Option<String>,
    pub(super) suffix: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct RunSummary {
    pub(super) contract: &'static str,
    pub(super) archive_rows: u64,
    pub(super) membership_rows: u64,
    pub(super) visible_memberships: u64,
    pub(super) source_count: u64,
    pub(super) active_skipped: u64,
    pub(super) pair_count: u64,
    pub(super) pair_match_count: u64,
    pub(super) global_pair_count: u64,
    pub(super) candidate_rows: u64,
    pub(super) output_sha256: String,
    pub(super) elapsed_ms: u128,
}

pub(super) type ActiveAliases = (HashMap<String, Option<String>>, HashSet<String>);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct MembershipRow {
    pub(super) npi: u64,
    pub(super) index: u32,
    pub(super) raw_override: Option<RawAddress>,
}

pub(super) struct MembershipInput {
    pub(super) rows: Vec<MembershipRow>,
    pub(super) input_rows: u64,
    pub(super) source_count: u64,
    pub(super) active_skipped: u64,
}

pub(super) struct SourceAssessment {
    pub(super) source: (u32, String),
    pub(super) markers: MarkerSet,
    pub(super) related: Vec<u32>,
    pub(super) examined: u64,
}

pub(super) fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(super) fn copy_fields(
    line: &str,
    expected: usize,
    kind: &str,
) -> io::Result<Vec<Option<String>>> {
    let fields: Vec<Option<String>> = line
        .trim_end_matches(['\r', '\n'])
        .split('\t')
        .map(decode_copy_field)
        .collect();
    if fields.len() != expected {
        return Err(invalid(format!(
            "{kind} COPY row has {} fields, expected {expected}",
            fields.len()
        )));
    }
    Ok(fields)
}

pub(super) fn parse_archive(path: &Path) -> io::Result<Vec<ArchiveRow>> {
    let mut inputs = Vec::new();
    let mut reader = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut line = String::new();
    while reader.read_line(&mut line)? > 0 {
        let fields = copy_fields(&line, 13, "address evidence archive")?;
        line.clear();
        let strict_bits = fields[9]
            .as_deref()
            .unwrap_or("0")
            .parse::<i32>()
            .map_err(|_| invalid("address evidence strict bits are not an integer"))?;
        if strict_bits < 0 {
            return Err(invalid("address evidence strict bits must be nonnegative"));
        }
        inputs.push(ArchiveInput {
            key: fields[0].clone(),
            identity: fields[1].clone(),
            precision: fields[2].clone(),
            raw: RawAddress {
                first: fields[3].clone(),
                second: fields[4].clone(),
                city: fields[5].clone(),
                state: fields[6].clone(),
                postal: fields[7].clone(),
                country: fields[8].clone(),
            },
            strict_bits,
            merged: fields[10].is_some(),
            stored_state: fields[11].clone(),
            stored_zip: fields[12].clone(),
        });
    }
    Ok(inputs.into_par_iter().map(build_archive_row).collect())
}

fn geo(state: Option<&str>, zip: Option<&str>, country: &str) -> Option<String> {
    Some(format!("{}|{}|{country}", state?, zip?))
}

pub(super) fn identity_precision(identity: Option<&str>) -> Option<&str> {
    identity.and_then(|value| value.split('|').nth(7))
}

pub(super) fn build_archive_row(input: ArchiveInput) -> ArchiveRow {
    let raw = &input.raw;
    let canonical = canonicalize_address(
        raw.first.as_deref(),
        raw.second.as_deref(),
        raw.city.as_deref(),
        raw.state.as_deref(),
        raw.postal.as_deref(),
        raw.country.as_deref(),
    );
    let features = address_evidence_features(raw.first.as_deref(), raw.second.as_deref());
    let marker_features = address_evidence_features(raw.first.as_deref(), None);
    let raw_geo = geo(
        canonical.state_code.as_deref(),
        canonical.zip5.as_deref(),
        &canonical.country_code,
    );
    let stored_geo = geo(
        input.stored_state.as_deref(),
        input.stored_zip.as_deref(),
        input.raw.country.as_deref().unwrap_or("US"),
    );
    let precision = input
        .precision
        .as_deref()
        .or_else(|| identity_precision(input.identity.as_deref()));
    let global_valid = !input.merged
        && precision == Some("street")
        && input.key.as_deref() == canonical.address_key.as_deref()
        && input.identity.as_deref() == canonical.identity_key.as_deref();
    let visible_valid = global_valid
        && !address_evidence_is_pmb(&canonical.unit_norm)
        && input.stored_state == canonical.state_code
        && input.stored_zip == canonical.zip5
        && input.raw.country.as_deref().unwrap_or("US") == canonical.country_code
        && input.stored_state.is_some()
        && input.stored_zip.is_some()
        && canonical.line1_norm.is_some();
    let has_colon = raw.first.as_deref().is_some_and(|v| v.contains(':'))
        || raw.second.as_deref().is_some_and(|v| v.contains(':'));
    ArchiveRow {
        key: input.key,
        identity: input.identity,
        precision: input.precision,
        raw: input.raw,
        strict_bits: input.strict_bits,
        merged: input.merged,
        stored_state: input.stored_state,
        stored_zip: input.stored_zip,
        features,
        marker_features,
        raw_geo,
        stored_geo,
        has_colon,
        global_valid,
        visible_valid,
    }
}

pub(super) fn build_override_archive_row(base: &ArchiveRow, raw: &RawAddress) -> ArchiveRow {
    let effective_raw = raw.clone();
    let canonical = canonicalize_address(
        effective_raw.first.as_deref(),
        effective_raw.second.as_deref(),
        effective_raw.city.as_deref(),
        effective_raw.state.as_deref(),
        effective_raw.postal.as_deref(),
        effective_raw.country.as_deref(),
    );
    let raw_geo = geo(
        canonical.state_code.as_deref(),
        canonical.zip5.as_deref(),
        &canonical.country_code,
    );
    let features = address_evidence_features(
        effective_raw.first.as_deref(),
        effective_raw.second.as_deref(),
    );
    let marker_features = address_evidence_features(effective_raw.first.as_deref(), None);
    let has_colon = effective_raw
        .first
        .as_deref()
        .is_some_and(|v| v.contains(':'))
        || effective_raw
            .second
            .as_deref()
            .is_some_and(|v| v.contains(':'));
    ArchiveRow {
        key: base.key.clone(),
        identity: canonical.identity_key,
        precision: base.precision.clone(),
        raw: effective_raw,
        strict_bits: base.strict_bits,
        merged: base.merged,
        stored_state: base.stored_state.clone(),
        stored_zip: base.stored_zip.clone(),
        features,
        marker_features,
        raw_geo,
        stored_geo: base.stored_geo.clone(),
        has_colon,
        global_valid: base.global_valid,
        visible_valid: base.visible_valid,
    }
}

pub(super) fn in_scope(row: &ArchiveRow, config: &RunConfig) -> bool {
    config
        .state_code
        .as_deref()
        .is_none_or(|state| row.stored_state.as_deref() == Some(state))
        && config.zip_prefix.as_deref().is_none_or(|prefix| {
            row.stored_zip
                .as_deref()
                .is_some_and(|zip| zip.starts_with(prefix))
        })
}
