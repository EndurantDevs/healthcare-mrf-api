// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel Rust binary COPY projection for plan-tier typed FHIR `source_cells`.
//!
//! Reuses already-validated selector entries cached by `_PlanProjection` so high-fanout
//! plan-tier editions stream through parallel Rust binary COPY instead of per-page Python
//! JSON re-encoding and `PLAN_TIER_PROJECT_SQL`. Any `InsurancePlan` row or unseen/non-ASCII
//! selector returns `Ok(None)` so Python validates and populates the cache identically.

use crate::fhir_typed_copy::{
    encode_cell_fields, encode_cell_row, parse_raw_npi, CellExtractError, CellKind, OptBoolSeed,
    OptTextArraySeed, OptTextSeed, PreparedTypedCopy, TypedCellFields, PARALLEL_THRESHOLD,
};
use crate::fhir_typed_mapping::FastHashMap;
use crate::fhir_witness_page::{
    is_lower_hex_64, validate_witness_page, WitnessPageRow, WitnessValidationOptions,
};
use crate::network_membership_codec::COPY_HEADER;
use rayon::prelude::*;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashSet};
use std::fmt;

const REFERENCE_PREFIX: &str = "UHCPlanTier/";

#[cfg_attr(feature = "python", pyo3::pyclass)]
#[derive(Default)]
pub struct PlanTierSelectorCache {
    entries: FastHashMap<String, Vec<String>>,
}

impl PlanTierSelectorCache {
    pub fn insert_entry(&mut self, selector: String, plan_refs: Vec<String>) {
        self.entries.insert(selector, plan_refs);
    }

    pub fn remove_entry(&mut self, selector: &str) {
        self.entries.remove(selector);
    }

    pub fn get_entry(&self, selector: &str) -> Option<&[String]> {
        self.entries.get(selector).map(Vec::as_slice)
    }

    pub fn clear_entries(&mut self) {
        self.entries.clear();
    }

    pub fn len_entries(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
impl PlanTierSelectorCache {
    #[new]
    fn py_new() -> Self {
        Self::default()
    }

    fn insert(&mut self, selector: String, plan_refs: Vec<String>) {
        self.insert_entry(selector, plan_refs);
    }

    fn remove(&mut self, selector: &str) {
        self.remove_entry(selector);
    }

    fn clear(&mut self) {
        self.clear_entries();
    }

    fn __len__(&self) -> usize {
        self.len_entries()
    }
}

#[derive(Default)]
struct PlanTierRolePayload<'de> {
    fields: TypedCellFields<'de>,
    plan_scope: Option<Value>,
    network_key_id: Option<Value>,
    network_tier: Option<Value>,
    insurance_plan_refs: Option<Value>,
}

struct PlanTierRoleSeed;

impl<'de> DeserializeSeed<'de> for PlanTierRoleSeed {
    type Value = PlanTierRolePayload<'de>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct RoleVisitor;
        impl<'de> Visitor<'de> for RoleVisitor {
            type Value = PlanTierRolePayload<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("plan-tier FHIR role payload object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut out = PlanTierRolePayload::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "npi" => {
                            let raw: &'de RawValue = map.next_value()?;
                            out.fields.npi = parse_raw_npi(raw)?;
                        }
                        "active" => out.fields.active = map.next_value_seed(OptBoolSeed)?,
                        "practitioner_ref" => {
                            out.fields.practitioner_ref = map.next_value_seed(OptTextSeed)?;
                        }
                        "participating_organization_ref" => {
                            out.fields.participating_organization_ref =
                                map.next_value_seed(OptTextSeed)?;
                        }
                        "network_refs" => {
                            out.fields.network_refs = map.next_value_seed(OptTextArraySeed)?;
                        }
                        "location_refs" => {
                            out.fields.location_refs = map.next_value_seed(OptTextArraySeed)?;
                        }
                        "period_start" => {
                            out.fields.period_start = map.next_value_seed(OptTextSeed)?;
                        }
                        "period_end" => {
                            out.fields.period_end = map.next_value_seed(OptTextSeed)?;
                        }
                        "plan_scope" => out.plan_scope = Some(map.next_value()?),
                        "network_key_id" => out.network_key_id = Some(map.next_value()?),
                        "network_tier" => out.network_tier = Some(map.next_value()?),
                        "insurance_plan_refs" => out.insurance_plan_refs = Some(map.next_value()?),
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(out)
            }
        }
        deserializer.deserialize_map(RoleVisitor)
    }
}

fn write_ascii_json_str(text: &str, out: &mut String) -> Result<(), CellExtractError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    for byte in text.bytes() {
        if byte >= 0x7f {
            return Err(CellExtractError::Fallback);
        }
        match byte {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            0x08 => out.push_str("\\b"),
            0x0c => out.push_str("\\f"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x00..=0x1f => {
                out.push_str("\\u00");
                out.push(HEX[(byte >> 4) as usize] as char);
                out.push(HEX[(byte & 0x0f) as usize] as char);
            }
            _ => out.push(byte as char),
        }
    }
    out.push('"');
    Ok(())
}

fn write_canonical_json(value: &Value, out: &mut String) -> Result<(), CellExtractError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(num) => {
            if let Some(int_val) = num.as_i64() {
                let mut buf = itoa::Buffer::new();
                out.push_str(buf.format(int_val));
            } else if let Some(uint_val) = num.as_u64() {
                let mut buf = itoa::Buffer::new();
                out.push_str(buf.format(uint_val));
            } else {
                return Err(CellExtractError::Fallback);
            }
        }
        Value::String(text) => write_ascii_json_str(text, out)?,
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            for (index, (key, val)) in map.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_ascii_json_str(key, out)?;
                out.push(':');
                write_canonical_json(val, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn format_selector_key(
    payload: &PlanTierRolePayload<'_>,
) -> Result<Option<String>, CellExtractError> {
    let refs = payload.insurance_plan_refs.as_ref().unwrap_or(&Value::Null);
    let key_id = payload.network_key_id.as_ref().unwrap_or(&Value::Null);
    let tier = payload.network_tier.as_ref().unwrap_or(&Value::Null);
    let scope = payload.plan_scope.as_ref().unwrap_or(&Value::Null);
    if refs.is_null() && key_id.is_null() && tier.is_null() && scope.is_null() {
        return Ok(None);
    }
    let mut encoded = String::with_capacity(256);
    encoded.push_str("{\"insurance_plan_refs\":");
    write_canonical_json(refs, &mut encoded)?;
    encoded.push_str(",\"network_key_id\":");
    write_canonical_json(key_id, &mut encoded)?;
    encoded.push_str(",\"network_tier\":");
    write_canonical_json(tier, &mut encoded)?;
    encoded.push_str(",\"plan_scope\":");
    write_canonical_json(scope, &mut encoded)?;
    encoded.push('}');
    Ok(Some(encoded))
}

fn append_plan_tier_refs<'de>(
    fields: &mut TypedCellFields<'de>,
    plan_refs: &[String],
    network_key_id: Option<&Value>,
) -> Result<(), CellExtractError> {
    if !plan_refs.is_empty() {
        let missing: Vec<Cow<'de, str>> = {
            let existing: HashSet<&str> = fields.network_refs.iter().map(Cow::as_ref).collect();
            plan_refs
                .iter()
                .filter(|plan_ref| !existing.contains(plan_ref.as_str()))
                .map(|plan_ref| Cow::Owned(plan_ref.clone()))
                .collect()
        };
        fields.network_refs.extend(missing);
    }
    match network_key_id {
        Some(Value::String(key)) if is_lower_hex_64(key) => {
            let mut tagged = String::with_capacity(REFERENCE_PREFIX.len() + key.len());
            tagged.push_str(REFERENCE_PREFIX);
            tagged.push_str(key);
            fields.network_refs.push(Cow::Owned(tagged));
            Ok(())
        }
        None | Some(Value::Null) => Ok(()),
        _ => Err(CellExtractError::Fallback),
    }
}

pub(crate) enum PlanTierExtract<'de> {
    Fields(Box<TypedCellFields<'de>>),
    CacheMiss,
}

pub(crate) fn deserialize_plan_tier_role_fields<'de>(
    raw: &'de str,
    cache: &PlanTierSelectorCache,
) -> Result<PlanTierExtract<'de>, CellExtractError> {
    let trimmed = raw.trim_start();
    if !trimmed.starts_with('{') {
        return Err(CellExtractError::Fallback);
    }
    let mut deserializer = serde_json::Deserializer::from_str(trimmed);
    let mut parsed = PlanTierRoleSeed
        .deserialize(&mut deserializer)
        .map_err(|_| CellExtractError::Fallback)?;
    deserializer.end().map_err(|_| CellExtractError::Fallback)?;
    if parsed
        .fields
        .network_refs
        .iter()
        .any(|item| item.starts_with(REFERENCE_PREFIX))
    {
        return Err(CellExtractError::Fallback);
    }
    if let Some(encoded_selector) = format_selector_key(&parsed)? {
        let Some(plan_refs) = cache.get_entry(&encoded_selector) else {
            return Ok(PlanTierExtract::CacheMiss);
        };
        append_plan_tier_refs(
            &mut parsed.fields,
            plan_refs,
            parsed.network_key_id.as_ref(),
        )?;
    }
    Ok(PlanTierExtract::Fields(Box::new(parsed.fields)))
}

fn encode_plan_tier_row(
    row: &WitnessPageRow<'_>,
    source_id: &str,
    cache: &PlanTierSelectorCache,
) -> Result<Vec<u8>, CellExtractError> {
    let kind = match row.resource_type {
        "Organization" | "Practitioner" | "Location" => {
            return encode_cell_row(row, source_id, false);
        }
        "PractitionerRole" => CellKind::PractitionerRole,
        "OrganizationAffiliation" => CellKind::OrganizationAffiliation,
        _ => return Err(CellExtractError::Fallback),
    };
    let fields = match deserialize_plan_tier_role_fields(row.payload_json, cache)? {
        PlanTierExtract::Fields(fields) => fields,
        PlanTierExtract::CacheMiss => return Err(CellExtractError::Fallback),
    };
    encode_cell_fields(row, kind, None, &fields, false)
}

/// Validate a plan-tier witness page and emit PostgreSQL binary COPY bytes for `source_cells`.
///
/// Returns `Ok(None)` whenever the page contains an `InsurancePlan` row or any role selector
/// missing from `cache`, so Python validates against `pg_temp.{plans}` and populates the cache.
pub fn prepare_typed_plan_tier_page_copy(
    rows: &[WitnessPageRow<'_>],
    options: &WitnessValidationOptions<'_>,
    source_id: &str,
    project_kinds: &BTreeSet<String>,
    cache: &PlanTierSelectorCache,
) -> Result<Option<PreparedTypedCopy>, &'static str> {
    if rows.iter().any(|row| row.resource_type == "InsurancePlan") {
        return Ok(None);
    }
    let summary = validate_witness_page(rows, options)?;
    let projected: Vec<&WitnessPageRow<'_>> = rows
        .iter()
        .filter(|row| project_kinds.contains(row.resource_type))
        .collect();
    if projected.is_empty() {
        return Ok(Some((Vec::new(), 0, summary)));
    }
    let encoded_rows: Vec<Result<Vec<u8>, CellExtractError>> =
        if projected.len() >= PARALLEL_THRESHOLD {
            projected
                .par_iter()
                .map(|row| encode_plan_tier_row(row, source_id, cache))
                .collect()
        } else {
            projected
                .iter()
                .map(|row| encode_plan_tier_row(row, source_id, cache))
                .collect()
        };
    let mut total_bytes = COPY_HEADER.len() + 2;
    let mut row_buffers: Vec<Vec<u8>> = Vec::with_capacity(encoded_rows.len());
    for encoded in encoded_rows {
        match encoded {
            Ok(bytes) => {
                total_bytes += bytes.len();
                row_buffers.push(bytes);
            }
            Err(CellExtractError::Hard(code)) => return Err(code),
            Err(CellExtractError::Fallback) => return Ok(None),
        }
    }
    let mut copy_bytes = Vec::with_capacity(total_bytes);
    copy_bytes.extend_from_slice(COPY_HEADER);
    for row_buf in row_buffers {
        copy_bytes.extend_from_slice(&row_buf);
    }
    copy_bytes.extend_from_slice(&(-1i16).to_be_bytes());
    Ok(Some((copy_bytes, projected.len(), summary)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_options<'a>(
        dataset_id: &'a str,
        allowed: &'a BTreeSet<String>,
    ) -> WitnessValidationOptions<'a> {
        WitnessValidationOptions {
            dataset_id,
            allowed_kinds: Some(allowed),
            after: None,
            check_marker: true,
            completion_v3: false,
            validate_ids: true,
            validate_hashes: true,
            max_bytes: 8 * 1024 * 1024,
        }
    }

    #[test]
    fn encodes_cached_plan_tier_role_and_falls_back_on_miss_or_plan() {
        let hash = "a".repeat(64);
        let key_id = "b".repeat(64);
        let selector = format!(
            "{{\"insurance_plan_refs\":[\"InsurancePlan/uhcplan-1\"],\"network_key_id\":\"{key_id}\",\"network_tier\":\"preferred\",\"plan_scope\":{{\"plan_id\":\"p1\",\"year\":2026}}}}"
        );
        let payload = format!(
            "{{\"active\":true,\"practitioner_ref\":\"Practitioner/p1\",\"network_refs\":[\"Organization/n1\"],\"location_refs\":[\"Location/l1\"],\"insurance_plan_refs\":[\"InsurancePlan/uhcplan-1\"],\"network_key_id\":\"{key_id}\",\"network_tier\":\"preferred\",\"plan_scope\":{{\"year\":2026,\"plan_id\":\"p1\"}},\"unused\":{{\"blob\":\"skip\"}}}}"
        );
        let allowed = BTreeSet::from(["InsurancePlan".to_owned(), "PractitionerRole".to_owned()]);
        let project = BTreeSet::from(["PractitionerRole".to_owned()]);
        let options = sample_options("ds-1", &allowed);
        let rows = [WitnessPageRow {
            dataset_id: "ds-1",
            resource_type: "PractitionerRole",
            resource_id: "role-1",
            payload_hash: &hash,
            payload_json: &payload,
            acquired_resource_sha256: None,
        }];
        let mut cache = PlanTierSelectorCache::default();
        assert!(
            prepare_typed_plan_tier_page_copy(&rows, &options, "src-1", &project, &cache)
                .unwrap()
                .is_none()
        );
        cache.insert_entry(
            selector,
            vec!["Organization/n1".to_owned(), "Organization/n2".to_owned()],
        );
        let (bytes, count, _) =
            prepare_typed_plan_tier_page_copy(&rows, &options, "src-1", &project, &cache)
                .unwrap()
                .unwrap();
        assert_eq!(count, 1);
        assert!(bytes
            .windows(b"Organization/n2".len())
            .any(|w| w == b"Organization/n2"));
        let expected_tag = format!("UHCPlanTier/{key_id}");
        assert!(bytes
            .windows(expected_tag.len())
            .any(|w| w == expected_tag.as_bytes()));

        let plan_rows = [WitnessPageRow {
            dataset_id: "ds-1",
            resource_type: "InsurancePlan",
            resource_id: "uhcplan-1",
            payload_hash: &hash,
            payload_json: "{}",
            acquired_resource_sha256: None,
        }];
        assert!(
            prepare_typed_plan_tier_page_copy(&plan_rows, &options, "src-1", &project, &cache)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn falls_back_when_raw_network_ref_uses_plan_tier_prefix() {
        let hash = "a".repeat(64);
        let allowed = BTreeSet::from(["PractitionerRole".to_owned()]);
        let project = allowed.clone();
        let options = sample_options("ds-1", &allowed);
        let rows = [WitnessPageRow {
            dataset_id: "ds-1",
            resource_type: "PractitionerRole",
            resource_id: "role-1",
            payload_hash: &hash,
            payload_json: "{\"network_refs\":[\"UHCPlanTier/forged\"]}",
            acquired_resource_sha256: None,
        }];
        let cache = PlanTierSelectorCache::default();
        assert!(
            prepare_typed_plan_tier_page_copy(&rows, &options, "src-1", &project, &cache)
                .unwrap()
                .is_none()
        );
    }
}
