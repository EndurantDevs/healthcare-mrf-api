// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Pure helpers for Stage 4 `descriptor_version = 7` streaming hyperedge capture.

use super::pair_producer::{
    is_uhc_plan_tier_ref, run_length_encode, strip_typed_ref, LocationEntry,
};
use super::{write_pg_jsonb_string, FastHashMap};
use crate::fhir_plan_tier_copy::{
    deserialize_plan_tier_role_fields, PlanTierExtract, PlanTierSelectorCache,
};
use crate::fhir_typed_copy::{
    deserialize_object_fields, CellExtractError, CellKind, TypedCellFields, TypedCellPolicy,
};
use crate::fhir_witness_page::{registry_location_uuid_bytes, WitnessPageRow};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::hash::BuildHasherDefault;

pub(super) type FastHashSet<K> = HashSet<K, BuildHasherDefault<super::Xxh3Hasher>>;
pub(super) type RawRleList<'a> = Vec<(&'a [u8], i64)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PeriodCheck {
    Allowed,
    Disallowed,
    Fallback,
}

#[inline]
fn parse_digits_u32(bytes: &[u8]) -> Option<u32> {
    let mut value = 0u32;
    for &byte in bytes {
        if !byte.is_ascii_digit() {
            return None;
        }
        value = value * 10 + u32::from(byte - b'0');
    }
    Some(value)
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if is_leap {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

pub(super) fn parse_iso_ymd(text: &str) -> Option<(i32, u8, u8)> {
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year = parse_digits_u32(&bytes[0..4])? as i32;
    let month = parse_digits_u32(&bytes[5..7])? as u8;
    let day = parse_digits_u32(&bytes[8..10])? as u8;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    let max_day = days_in_month(year, month);
    if day < 1 || day > max_day {
        return None;
    }
    Some((year, month, day))
}

enum TimestampTail {
    Valid,
    Invalid,
    Fallback,
}

fn validate_timestamp_tail(tail: &[u8]) -> TimestampTail {
    // Matches T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})
    if tail.len() < 10 || tail[0] != b'T' || tail[3] != b':' || tail[6] != b':' {
        return TimestampTail::Invalid;
    }
    let (Some(hour), Some(minute), Some(second)) = (
        parse_digits_u32(&tail[1..3]),
        parse_digits_u32(&tail[4..6]),
        parse_digits_u32(&tail[7..9]),
    ) else {
        return TimestampTail::Invalid;
    };
    let mut pos = 9usize;
    if pos < tail.len() && tail[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        while pos < tail.len() && tail[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == frac_start {
            return TimestampTail::Invalid;
        }
    }
    if pos >= tail.len() {
        return TimestampTail::Invalid;
    }
    let tz_status = match tail[pos] {
        b'Z' if pos + 1 == tail.len() => TimestampTail::Valid,
        b'+' | b'-' if pos + 6 == tail.len() && tail[pos + 3] == b':' => {
            let (Some(off_h), Some(off_m)) = (
                parse_digits_u32(&tail[pos + 1..pos + 3]),
                parse_digits_u32(&tail[pos + 4..pos + 6]),
            ) else {
                return TimestampTail::Invalid;
            };
            if off_m > 59 || off_h >= 16 {
                TimestampTail::Invalid
            } else if off_h == 15 {
                TimestampTail::Fallback
            } else {
                TimestampTail::Valid
            }
        }
        _ => TimestampTail::Invalid,
    };
    if matches!(tz_status, TimestampTail::Invalid) {
        return TimestampTail::Invalid;
    }
    if hour == 24 || second == 60 {
        return TimestampTail::Fallback;
    }
    if hour > 23 || minute > 59 || second > 59 {
        return TimestampTail::Invalid;
    }
    tz_status
}

fn parse_period_bound(value: Option<&str>) -> Result<Option<(i32, u8, u8)>, PeriodCheck> {
    let Some(text) = value else {
        return Ok(None);
    };
    let bytes = text.as_bytes();
    if bytes.len() < 10 {
        return Err(PeriodCheck::Disallowed);
    }
    if !text.is_char_boundary(10) {
        return Err(PeriodCheck::Disallowed);
    }
    let Some(ymd) = parse_iso_ymd(&text[..10]) else {
        return Err(PeriodCheck::Disallowed);
    };
    if bytes.len() > 10 {
        match validate_timestamp_tail(&bytes[10..]) {
            TimestampTail::Valid => {}
            TimestampTail::Invalid => return Err(PeriodCheck::Disallowed),
            TimestampTail::Fallback => return Err(PeriodCheck::Fallback),
        }
    }
    Ok(Some(ymd))
}

pub(super) fn check_period_allowed(
    start: Option<&str>,
    end: Option<&str>,
    as_of: (i32, u8, u8),
) -> PeriodCheck {
    let start_ymd = match parse_period_bound(start) {
        Ok(val) => val,
        Err(status) => return status,
    };
    let end_ymd = match parse_period_bound(end) {
        Ok(val) => val,
        Err(status) => return status,
    };
    if let Some(s) = start_ymd
        && s > as_of
    {
        return PeriodCheck::Disallowed;
    }
    if let Some(e) = end_ymd
        && e < as_of
    {
        return PeriodCheck::Disallowed;
    }
    if let (Some(s), Some(e)) = (start_ymd, end_ymd)
        && s > e
    {
        return PeriodCheck::Disallowed;
    }
    PeriodCheck::Allowed
}

#[inline]
pub(super) fn take_10_chars(text: &str) -> String {
    text.chars().take(10).collect()
}

/// Exact SHA-256 of PostgreSQL `jsonb_build_array(f0, f1, f2, f3, f4, f5)::text` UTF-8 bytes.
#[cfg(test)]
pub(super) fn raw_address_sha256(fields: &[Option<String>; 6]) -> [u8; 32] {
    let borrowed: [Option<&str>; 6] = [
        fields[0].as_deref(),
        fields[1].as_deref(),
        fields[2].as_deref(),
        fields[3].as_deref(),
        fields[4].as_deref(),
        fields[5].as_deref(),
    ];
    raw_address_sha256_str(&borrowed)
}

pub(super) fn raw_address_sha256_str(fields: &[Option<&str>; 6]) -> [u8; 32] {
    let mut buf = Vec::with_capacity(128);
    buf.push(b'[');
    for (idx, field) in fields.iter().enumerate() {
        if idx > 0 {
            buf.extend_from_slice(b", ");
        }
        match field {
            Some(text) => write_pg_jsonb_string(&mut buf, text.as_bytes()),
            None => buf.extend_from_slice(b"null"),
        }
    }
    buf.push(b']');
    Sha256::digest(&buf).into()
}

pub(super) enum DirectRoleResolution<'a> {
    Skip,
    Hyperedge {
        npi: &'a [u8],
        is_affiliation: bool,
        resource_id: &'a [u8],
        nets: RawRleList<'a>,
        locs: RawRleList<'a>,
    },
    ProviderOnly {
        npi: &'a [u8],
        is_affiliation: bool,
        resource_id: &'a [u8],
        distinct_nets: Vec<&'a [u8]>,
    },
}

pub(super) struct DirectRoleContext<'a> {
    pub(super) source_prefix: &'a [u8],
    pub(super) plan_tiers: bool,
    pub(super) as_of: (i32, u8, u8),
    pub(super) subjects: &'a FastHashMap<Vec<u8>, Vec<u8>>,
    pub(super) networks: &'a FastHashSet<Vec<u8>>,
    pub(super) locations: &'a FastHashMap<Vec<u8>, LocationEntry>,
}

impl<'a> DirectRoleContext<'a> {
    pub(super) fn resolve_role<'r>(
        &'a self,
        is_affiliation: bool,
        resource_id: &'r [u8],
        subject_ref: Option<&'r str>,
        effective_npi: Option<&'r str>,
        fields: &'r TypedCellFields<'r>,
    ) -> Result<DirectRoleResolution<'r>, &'static str>
    where
        'a: 'r,
    {
        if fields.active == Some(false) {
            return Ok(DirectRoleResolution::Skip);
        }
        let Some(subject_raw) = subject_ref else {
            return Ok(DirectRoleResolution::Skip);
        };
        if fields.network_refs.is_empty() {
            return Ok(DirectRoleResolution::Skip);
        }
        match check_period_allowed(
            fields.period_start.as_deref(),
            fields.period_end.as_deref(),
            self.as_of,
        ) {
            PeriodCheck::Allowed => {}
            PeriodCheck::Disallowed => return Ok(DirectRoleResolution::Skip),
            PeriodCheck::Fallback => return Err("fallback"),
        }
        let kind_prefix: &[u8] = if is_affiliation {
            b"Organization/"
        } else {
            b"Practitioner/"
        };
        let Some(subject_id) =
            strip_typed_ref(subject_raw.as_bytes(), self.source_prefix, kind_prefix)
        else {
            return Ok(DirectRoleResolution::Skip);
        };
        let Some(subject_npi) = self.subjects.get(subject_id) else {
            return Ok(DirectRoleResolution::Skip);
        };
        if let Some(role_npi) = effective_npi
            && role_npi.as_bytes() != subject_npi.as_slice()
        {
            return Ok(DirectRoleResolution::Skip);
        }

        let mut matched_nets: Vec<&'r [u8]> = Vec::with_capacity(fields.network_refs.len());
        for raw_ref in &fields.network_refs {
            let raw_bytes = raw_ref.as_bytes();
            if self.plan_tiers && is_uhc_plan_tier_ref(raw_bytes) {
                matched_nets.push(raw_bytes);
            } else if let Some(net_id) =
                strip_typed_ref(raw_bytes, self.source_prefix, b"Organization/")
                && self.networks.contains(net_id)
            {
                matched_nets.push(net_id);
            }
        }
        if matched_nets.is_empty() {
            return Ok(DirectRoleResolution::Skip);
        }

        if fields.location_refs.is_empty() {
            matched_nets.sort_unstable();
            matched_nets.dedup();
            return Ok(DirectRoleResolution::ProviderOnly {
                npi: subject_npi.as_slice(),
                is_affiliation,
                resource_id,
                distinct_nets: matched_nets,
            });
        }

        let mut matched_locs: Vec<&'r [u8]> = Vec::with_capacity(fields.location_refs.len());
        for raw_ref in &fields.location_refs {
            if let Some(loc_id) =
                strip_typed_ref(raw_ref.as_bytes(), self.source_prefix, b"Location/")
                && self.locations.contains_key(loc_id)
            {
                matched_locs.push(loc_id);
            }
        }
        if matched_locs.is_empty() {
            return Ok(DirectRoleResolution::Skip);
        }
        matched_locs.sort_unstable();
        let mut dedup_locs = Vec::with_capacity(matched_locs.len());
        run_length_encode(&matched_locs, &mut dedup_locs);

        matched_nets.sort_unstable();
        let mut dedup_nets = Vec::with_capacity(matched_nets.len());
        run_length_encode(&matched_nets, &mut dedup_nets);

        Ok(DirectRoleResolution::Hyperedge {
            npi: subject_npi.as_slice(),
            is_affiliation,
            resource_id,
            nets: dedup_nets,
            locs: dedup_locs,
        })
    }
}

pub(super) struct ParsedRow<'a> {
    pub(super) resource_type: &'a str,
    pub(super) resource_id: &'a str,
    pub(super) payload_hash: &'a str,
    pub(super) kind: CellKind,
    pub(super) site_id: Option<[u8; 16]>,
    pub(super) fields: TypedCellFields<'a>,
}

pub(super) enum ParseRowOutcome<'a> {
    Parsed(Box<ParsedRow<'a>>),
    PlanCacheMiss,
    Fallback,
    Hard(&'static str),
}

pub(super) fn parse_projected_row<'a>(
    row: &WitnessPageRow<'a>,
    source_id: &str,
    policy: TypedCellPolicy,
    plan_tiers: bool,
    plan_cache: Option<&PlanTierSelectorCache>,
) -> ParseRowOutcome<'a> {
    let kind = match row.resource_type {
        "Organization" | "Practitioner" => CellKind::Entity,
        "Location" => CellKind::Location,
        "PractitionerRole" => CellKind::PractitionerRole,
        "OrganizationAffiliation" => CellKind::OrganizationAffiliation,
        _ => return ParseRowOutcome::Fallback,
    };
    let site_id = if matches!(kind, CellKind::Location) {
        match registry_location_uuid_bytes(source_id, row.resource_id) {
            Ok(uuid) => Some(uuid),
            Err(code) => return ParseRowOutcome::Hard(code),
        }
    } else {
        None
    };
    let trimmed = row.payload_json.trim_start();
    if !trimmed.starts_with('{') {
        return ParseRowOutcome::Fallback;
    }
    if plan_tiers
        && matches!(
            kind,
            CellKind::PractitionerRole | CellKind::OrganizationAffiliation
        )
    {
        let Some(cache) = plan_cache else {
            return ParseRowOutcome::Fallback;
        };
        return match deserialize_plan_tier_role_fields(trimmed, cache) {
            Ok(PlanTierExtract::Fields(fields)) => ParseRowOutcome::Parsed(Box::new(ParsedRow {
                resource_type: row.resource_type,
                resource_id: row.resource_id,
                payload_hash: row.payload_hash,
                kind,
                site_id,
                fields: *fields,
            })),
            Ok(PlanTierExtract::CacheMiss) => ParseRowOutcome::PlanCacheMiss,
            Err(CellExtractError::Fallback) => ParseRowOutcome::Fallback,
            Err(CellExtractError::Hard(code)) => ParseRowOutcome::Hard(code),
        };
    }
    match deserialize_object_fields(trimmed, kind, policy) {
        Ok(fields) => ParseRowOutcome::Parsed(Box::new(ParsedRow {
            resource_type: row.resource_type,
            resource_id: row.resource_id,
            payload_hash: row.payload_hash,
            kind,
            site_id,
            fields,
        })),
        Err(CellExtractError::Fallback) => ParseRowOutcome::Fallback,
        Err(CellExtractError::Hard(code)) => ParseRowOutcome::Hard(code),
    }
}
