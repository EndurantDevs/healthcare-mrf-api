// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming multi-core Rust verifier for compact-v2 and shared-bodies-v1 provider-directory rows.

use crate::provider_directory_proof::{format_identity_line, VerifiedContentPage};
use crate::provider_directory_rows::is_sha256_hex;
use crate::retained_fhir_capture::hash::{
    has_practitioner_name_fields, has_unsupported_python_number, strip_volatile_fhir_meta,
    subset_payload_hash, verify_payload_hash_any_legacy_or_v3, verify_payload_hash_for_contract,
    write_json_to, write_string, write_string_to, JsonSink, Sha256Sink, TRANSPORT_FIELDS,
};
use crate::retained_fhir_capture::python_whitespace;
use rayon::prelude::*;
use serde_json::{Map, Value};
use std::collections::HashMap;

const PARALLEL_THRESHOLD: usize = 16;
const MAX_DENSE_ID: usize = 4_500_000;
const EMPTY_TOKEN_SPAN: (u32, u32) = (0, 0);
const EMPTY_SET_SPAN: (u32, u32) = (u32::MAX, 0);

pub struct CompactV2Row {
    pub resource_type: String,
    pub resource_id: String,
    pub payload_hash: String,
    pub has_acquired_sha256: bool,
    pub payload_text: String,
    pub provenance_json: String,
    pub restore_resource_id: bool,
    pub url_prefix_token_id: Option<i32>,
    pub url_restore_mask: i16,
    pub service_field_state: i16,
    pub service_set_id: Option<i32>,
    pub network_field_state: i16,
    pub network_set_id: Option<i32>,
}

pub struct CompactV1Row {
    pub resource_type: String,
    pub resource_id: String,
    pub payload_hash: String,
    pub has_acquired_sha256: bool,
    pub payload_text: String,
    pub provenance_json: String,
    pub restore_resource_id: bool,
    pub service_field_state: i16,
    pub canonical_refs: Option<Vec<String>>,
    pub fallback_refs: Option<Vec<String>>,
    pub network_field_state: i16,
    pub network_token_ids: Option<Vec<Option<i32>>>,
}

enum RowOutcome {
    Skipped,
    Checked {
        resource_type: String,
        identity_line: Vec<u8>,
        verified: bool,
    },
}

enum FieldOverride<'a> {
    Absent,
    Null,
    TokenIds(&'a [i32]),
    StrSlice(&'a [String]),
    CanonicalUuids(&'a [String]),
}

struct CompactCheckSpec<'a> {
    rt: &'a str,
    raw_rt: &'a str,
    raw_rid: &'a str,
    ph: &'a str,
    has_acquired_sha256: bool,
    contract: Option<&'a str>,
    url_prefix: Option<i32>,
    url_mask: i16,
    service_override: FieldOverride<'a>,
    network_override: FieldOverride<'a>,
}

enum VirtualJsonValue<'a> {
    Null,
    AsciiTokenSlice {
        ids: &'a [i32],
        lookup: &'a dyn Fn(i32) -> &'a [u8],
    },
    StrSlice(&'a [String]),
    CanonicalServiceUuids(&'a [String]),
}

fn write_virtual_value_to<S: JsonSink>(
    val: &VirtualJsonValue<'_>,
    spaced: bool,
    ascii: bool,
    output: &mut S,
) {
    let sep: &[u8] = if spaced { b", " } else { b"," };
    match val {
        VirtualJsonValue::Null => output.extend_bytes(b"null"),
        VirtualJsonValue::AsciiTokenSlice { ids, lookup } => {
            output.push_byte(b'[');
            for (index, &token_id) in ids.iter().enumerate() {
                if index > 0 {
                    output.extend_bytes(sep);
                }
                output.extend_bytes(lookup(token_id));
            }
            output.push_byte(b']');
        }
        VirtualJsonValue::StrSlice(entries) => {
            output.push_byte(b'[');
            for (index, text) in entries.iter().enumerate() {
                if index > 0 {
                    output.extend_bytes(sep);
                }
                write_string_to(text, ascii, output);
            }
            output.push_byte(b']');
        }
        VirtualJsonValue::CanonicalServiceUuids(uuids) => {
            output.push_byte(b'[');
            for (index, uuid_text) in uuids.iter().enumerate() {
                if index > 0 {
                    output.extend_bytes(sep);
                }
                output.extend_bytes(b"\"HealthcareService/");
                for byte in uuid_text.as_bytes() {
                    if *byte != b'-' {
                        output.push_byte(*byte);
                    }
                }
                output.push_byte(b'"');
            }
            output.push_byte(b']');
        }
    }
}

fn sha256_object_with_virtuals(
    entries: &Map<String, Value>,
    virtuals: &[(&str, VirtualJsonValue<'_>)],
) -> String {
    let mut sink = Sha256Sink::new();
    sink.push_byte(b'{');
    let mut virtual_index = 0usize;
    let mut emitted = false;
    for (key, val) in entries {
        while virtual_index < virtuals.len() && virtuals[virtual_index].0 < key.as_str() {
            emit_virtual_entry(&virtuals[virtual_index], &mut emitted, &mut sink);
            virtual_index += 1;
        }
        if emitted {
            sink.extend_bytes(b", ");
        }
        write_string_to(key, true, &mut sink);
        sink.extend_bytes(b": ");
        write_json_to(val, true, true, &mut sink);
        emitted = true;
    }
    while virtual_index < virtuals.len() {
        emit_virtual_entry(&virtuals[virtual_index], &mut emitted, &mut sink);
        virtual_index += 1;
    }
    sink.push_byte(b'}');
    sink.finish_hex()
}

fn emit_virtual_entry(
    entry: &(&str, VirtualJsonValue<'_>),
    emitted: &mut bool,
    sink: &mut Sha256Sink,
) {
    if *emitted {
        sink.extend_bytes(b", ");
    }
    write_string_to(entry.0, true, sink);
    sink.extend_bytes(b": ");
    write_virtual_value_to(&entry.1, true, true, sink);
    *emitted = true;
}

pub struct CompactContentVerifier {
    token_arena: Vec<u8>,
    token_dense: Vec<(u32, u32)>,
    token_overflow: HashMap<i32, (u32, u32)>,
    token_count: usize,
    set_ids_arena: Vec<i32>,
    set_dense: Vec<(u32, u32)>,
    set_overflow: HashMap<i32, (u32, u32)>,
    set_count: usize,
    sets_loaded: bool,
}

impl Default for CompactContentVerifier {
    fn default() -> Self {
        Self::new()
    }
}

impl CompactContentVerifier {
    pub fn new() -> Self {
        Self {
            token_arena: Vec::new(),
            token_dense: Vec::new(),
            token_overflow: HashMap::new(),
            token_count: 0,
            set_ids_arena: Vec::new(),
            set_dense: Vec::new(),
            set_overflow: HashMap::new(),
            set_count: 0,
            sets_loaded: false,
        }
    }

    pub fn token_count(&self) -> usize {
        self.token_count
    }

    pub fn set_count(&self) -> usize {
        self.set_count
    }

    pub fn has_sets(&self) -> bool {
        self.sets_loaded
    }

    pub fn add_tokens(&mut self, pairs: &[(i32, String)]) {
        for (token_id, reference_text) in pairs {
            let start = self.token_arena.len() as u32;
            write_string(reference_text, true, &mut self.token_arena);
            let span = (start, self.token_arena.len() as u32 - start);
            if *token_id >= 0 && (*token_id as usize) <= MAX_DENSE_ID {
                let idx = *token_id as usize;
                if idx >= self.token_dense.len() {
                    self.token_dense.resize(idx + 1, EMPTY_TOKEN_SPAN);
                }
                if self.token_dense[idx] == EMPTY_TOKEN_SPAN {
                    self.token_count += 1;
                }
                self.token_dense[idx] = span;
            } else if self.token_overflow.insert(*token_id, span).is_none() {
                self.token_count += 1;
            }
        }
    }

    pub fn add_reference_sets(&mut self, pairs: &[(i32, Vec<Option<i32>>)]) -> usize {
        self.sets_loaded = true;
        let mut added_entries = 0usize;
        for (set_id, maybe_ids) in pairs {
            let all_valid = maybe_ids
                .iter()
                .all(|entry| entry.is_some_and(|tid| self.token_bytes(tid).is_some()));
            if !all_valid {
                continue;
            }
            let start = self.set_ids_arena.len() as u32;
            self.set_ids_arena
                .extend(maybe_ids.iter().filter_map(|entry| *entry));
            let span = (start, maybe_ids.len() as u32);
            added_entries += maybe_ids.len();
            self.store_set_span(*set_id, span);
        }
        added_entries
    }

    fn store_set_span(&mut self, set_id: i32, span: (u32, u32)) {
        if set_id >= 0 && (set_id as usize) <= MAX_DENSE_ID {
            let idx = set_id as usize;
            if idx >= self.set_dense.len() {
                self.set_dense.resize(idx + 1, EMPTY_SET_SPAN);
            }
            if self.set_dense[idx] == EMPTY_SET_SPAN {
                self.set_count += 1;
            }
            self.set_dense[idx] = span;
        } else if self.set_overflow.insert(set_id, span).is_none() {
            self.set_count += 1;
        }
    }

    pub fn get_set_token_ids(&self, set_id: i32) -> Option<Vec<i32>> {
        self.set_tokens(set_id).map(|slice| slice.to_vec())
    }

    #[inline]
    fn token_bytes(&self, token_id: i32) -> Option<&[u8]> {
        let span = if token_id >= 0 && (token_id as usize) < self.token_dense.len() {
            let candidate = self.token_dense[token_id as usize];
            if candidate == EMPTY_TOKEN_SPAN {
                return None;
            }
            candidate
        } else {
            *self.token_overflow.get(&token_id)?
        };
        let start = span.0 as usize;
        Some(&self.token_arena[start..start + span.1 as usize])
    }

    #[inline]
    fn set_tokens(&self, set_id: i32) -> Option<&[i32]> {
        let span = if set_id >= 0 && (set_id as usize) < self.set_dense.len() {
            let candidate = self.set_dense[set_id as usize];
            if candidate == EMPTY_SET_SPAN {
                return None;
            }
            candidate
        } else {
            *self.set_overflow.get(&set_id)?
        };
        let start = span.0 as usize;
        Some(&self.set_ids_arena[start..start + span.1 as usize])
    }

    fn decode_token_text(&self, token_id: i32) -> Option<String> {
        serde_json::from_slice::<String>(self.token_bytes(token_id)?).ok()
    }

    fn materialize_override(
        &self,
        map: &mut Map<String, Value>,
        key: &str,
        override_val: &FieldOverride<'_>,
    ) -> bool {
        match override_val {
            FieldOverride::Absent => true,
            FieldOverride::Null => {
                map.insert(key.to_owned(), Value::Null);
                true
            }
            FieldOverride::TokenIds(ids) => {
                let mut arr = Vec::with_capacity(ids.len());
                for &tid in *ids {
                    let Some(text) = self.decode_token_text(tid) else {
                        return false;
                    };
                    arr.push(Value::String(text));
                }
                map.insert(key.to_owned(), Value::Array(arr));
                true
            }
            FieldOverride::StrSlice(entries) => {
                map.insert(
                    key.to_owned(),
                    Value::Array(entries.iter().cloned().map(Value::String).collect()),
                );
                true
            }
            FieldOverride::CanonicalUuids(uuids) => {
                let arr = uuids.iter().map(|u| format_canonical_uuid(u)).collect();
                map.insert(key.to_owned(), Value::Array(arr));
                true
            }
        }
    }

    fn insert_urls(&self, map: &mut Map<String, Value>, spec: &CompactCheckSpec<'_>) -> bool {
        if spec.url_mask == 0 {
            return true;
        }
        let Some(prefix) = spec.url_prefix.and_then(|id| self.decode_token_text(id)) else {
            return false;
        };
        let url = format!("{prefix}/{}/{}", spec.raw_rt, spec.raw_rid);
        if (spec.url_mask & 1) != 0 {
            map.insert("resource_url".to_owned(), Value::String(url.clone()));
        }
        if (spec.url_mask & 2) != 0 {
            map.insert("fhir_self_url".to_owned(), Value::String(url));
        }
        true
    }

    fn verify_full_map(&self, mut map: Map<String, Value>, spec: &CompactCheckSpec<'_>) -> bool {
        if !spec.has_acquired_sha256 && !self.insert_urls(&mut map, spec) {
            return false;
        }
        if !self.materialize_override(&mut map, "healthcare_service_refs", &spec.service_override)
            || !self.materialize_override(&mut map, "network_refs", &spec.network_override)
        {
            return false;
        }
        if spec.has_acquired_sha256 {
            return subset_payload_hash(&map) == spec.ph;
        }
        match spec.contract {
            Some(contract) => verify_payload_hash_for_contract(&map, contract, spec.rt)
                .is_ok_and(|expected| expected == spec.ph),
            None => verify_payload_hash_any_legacy_or_v3(&map, spec.ph).unwrap_or(false),
        }
    }

    fn verify_compact_map(&self, mut map: Map<String, Value>, spec: &CompactCheckSpec<'_>) -> bool {
        let Some(active_contract) = spec.contract else {
            return self.verify_full_map(map, spec);
        };
        if spec.has_acquired_sha256 || !is_fast_streaming_candidate(&map, active_contract, spec.rt)
        {
            return self.verify_full_map(map, spec);
        }
        if active_contract == "transport_bound_v1" {
            if !self.insert_urls(&mut map, spec) {
                return false;
            }
        } else {
            for field in TRANSPORT_FIELDS {
                map.remove(field);
            }
            if matches!(
                active_contract,
                "semantic_content_v3" | "semantic_content_v4"
            ) {
                strip_volatile_fhir_meta(&mut map);
            }
        }
        let lookup = |tid: i32| self.token_bytes(tid).unwrap_or(b"null");
        let mut virtuals: Vec<(&str, VirtualJsonValue<'_>)> = Vec::with_capacity(2);
        push_virtual(
            &mut map,
            &mut virtuals,
            "healthcare_service_refs",
            &spec.service_override,
            &lookup,
        );
        push_virtual(
            &mut map,
            &mut virtuals,
            "network_refs",
            &spec.network_override,
            &lookup,
        );
        sha256_object_with_virtuals(&map, &virtuals) == spec.ph
    }

    fn resolve_v2_override(&self, state: i16, set_id: Option<i32>) -> Option<FieldOverride<'_>> {
        match state {
            0 => Some(FieldOverride::Absent),
            1 => Some(FieldOverride::Null),
            2 => set_id
                .and_then(|id| self.set_tokens(id))
                .map(FieldOverride::TokenIds),
            _ => Some(FieldOverride::Absent),
        }
    }

    fn verify_v2_row(&self, entry: &CompactV2Row, contract: Option<&str>) -> RowOutcome {
        if entry.url_restore_mask != 0
            && entry
                .url_prefix_token_id
                .and_then(|id| self.token_bytes(id))
                .is_none()
        {
            return RowOutcome::Skipped;
        }
        let Some(service_override) =
            self.resolve_v2_override(entry.service_field_state, entry.service_set_id)
        else {
            return RowOutcome::Skipped;
        };
        let Some(network_override) =
            self.resolve_v2_override(entry.network_field_state, entry.network_set_id)
        else {
            return RowOutcome::Skipped;
        };
        let (rt, ph, identity_line, valid_id) = prepare_identity(
            &entry.resource_type,
            &entry.resource_id,
            &entry.payload_hash,
        );
        if !valid_id {
            return RowOutcome::Checked {
                resource_type: rt.to_owned(),
                identity_line,
                verified: false,
            };
        }
        let Some(mut map) = parse_and_merge_payload(&entry.payload_text, &entry.provenance_json)
        else {
            return RowOutcome::Checked {
                resource_type: rt.to_owned(),
                identity_line,
                verified: false,
            };
        };
        if entry.restore_resource_id {
            map.insert(
                "resource_id".to_owned(),
                Value::String(entry.resource_id.clone()),
            );
        }
        let spec = CompactCheckSpec {
            rt,
            raw_rt: &entry.resource_type,
            raw_rid: &entry.resource_id,
            ph,
            has_acquired_sha256: entry.has_acquired_sha256,
            contract,
            url_prefix: entry.url_prefix_token_id,
            url_mask: entry.url_restore_mask,
            service_override,
            network_override,
        };
        RowOutcome::Checked {
            resource_type: rt.to_owned(),
            identity_line,
            verified: self.verify_compact_map(map, &spec),
        }
    }

    fn verify_v1_row(&self, entry: &CompactV1Row, contract: Option<&str>) -> RowOutcome {
        let service_override = resolve_v1_service_override(entry);
        let mut net_ids_buf: Vec<i32> = Vec::new();
        let network_override = match entry.network_field_state {
            0 => FieldOverride::Absent,
            1 => FieldOverride::Null,
            2 => {
                let Some(maybe_ids) = entry.network_token_ids.as_deref() else {
                    return RowOutcome::Skipped;
                };
                net_ids_buf.reserve(maybe_ids.len());
                for maybe_id in maybe_ids {
                    match maybe_id {
                        Some(tid) if self.token_bytes(*tid).is_some() => net_ids_buf.push(*tid),
                        _ => return RowOutcome::Skipped,
                    }
                }
                FieldOverride::TokenIds(&net_ids_buf)
            }
            _ => FieldOverride::Absent,
        };
        let (rt, ph, identity_line, valid_id) = prepare_identity(
            &entry.resource_type,
            &entry.resource_id,
            &entry.payload_hash,
        );
        if !valid_id {
            return RowOutcome::Checked {
                resource_type: rt.to_owned(),
                identity_line,
                verified: false,
            };
        }
        let Some(mut map) = parse_and_merge_payload(&entry.payload_text, &entry.provenance_json)
        else {
            return RowOutcome::Checked {
                resource_type: rt.to_owned(),
                identity_line,
                verified: false,
            };
        };
        if entry.restore_resource_id {
            map.insert(
                "resource_id".to_owned(),
                Value::String(entry.resource_id.clone()),
            );
        }
        let spec = CompactCheckSpec {
            rt,
            raw_rt: &entry.resource_type,
            raw_rid: &entry.resource_id,
            ph,
            has_acquired_sha256: entry.has_acquired_sha256,
            contract,
            url_prefix: None,
            url_mask: 0,
            service_override,
            network_override,
        };
        RowOutcome::Checked {
            resource_type: rt.to_owned(),
            identity_line,
            verified: self.verify_compact_map(map, &spec),
        }
    }

    pub fn verify_v2_page(
        &self,
        entries: &[CompactV2Row],
        contract: Option<&str>,
    ) -> VerifiedContentPage {
        let outcomes: Vec<RowOutcome> = if entries.len() >= PARALLEL_THRESHOLD {
            entries
                .par_iter()
                .map(|entry| self.verify_v2_row(entry, contract))
                .collect()
        } else {
            entries
                .iter()
                .map(|entry| self.verify_v2_row(entry, contract))
                .collect()
        };
        fold_outcomes(outcomes)
    }

    pub fn verify_v1_page(
        &self,
        entries: &[CompactV1Row],
        contract: Option<&str>,
    ) -> VerifiedContentPage {
        let outcomes: Vec<RowOutcome> = if entries.len() >= PARALLEL_THRESHOLD {
            entries
                .par_iter()
                .map(|entry| self.verify_v1_row(entry, contract))
                .collect()
        } else {
            entries
                .iter()
                .map(|entry| self.verify_v1_row(entry, contract))
                .collect()
        };
        fold_outcomes(outcomes)
    }
}

fn format_canonical_uuid(uuid_text: &str) -> Value {
    let mut full = String::with_capacity(18 + uuid_text.len());
    full.push_str("HealthcareService/");
    for ch in uuid_text.chars() {
        if ch != '-' {
            full.push(ch);
        }
    }
    Value::String(full)
}

fn is_fast_streaming_candidate(map: &Map<String, Value>, contract: &str, rt: &str) -> bool {
    if !matches!(
        contract,
        "transport_bound_v1"
            | "transport_neutral_v2"
            | "semantic_content_v3"
            | "semantic_content_v4"
    ) {
        return false;
    }
    let is_semantic = matches!(contract, "semantic_content_v3" | "semantic_content_v4");
    if is_semantic
        && map
            .get("resource_id")
            .and_then(Value::as_str)
            .is_some_and(is_sha256_hex)
    {
        return false;
    }
    if contract == "semantic_content_v4" && rt == "Organization" {
        return false;
    }
    !(is_semantic && has_practitioner_name_fields(map))
}

fn prepare_identity<'a>(
    raw_type: &'a str,
    raw_id: &'a str,
    raw_hash: &'a str,
) -> (&'a str, &'a str, Vec<u8>, bool) {
    let rt = raw_type.trim_matches(python_whitespace);
    let rid = raw_id.trim_matches(python_whitespace);
    let ph = raw_hash.trim_matches(python_whitespace);
    let identity_line = format_identity_line(rt, rid, ph);
    let valid = !rt.is_empty() && !rid.is_empty() && is_sha256_hex(ph);
    (rt, ph, identity_line, valid)
}

fn resolve_v1_service_override(entry: &CompactV1Row) -> FieldOverride<'_> {
    match entry.service_field_state {
        0 => FieldOverride::Absent,
        1 => FieldOverride::Null,
        2 => {
            if let Some(uuids) = entry.canonical_refs.as_deref() {
                FieldOverride::CanonicalUuids(uuids)
            } else if let Some(fallback) = entry.fallback_refs.as_deref() {
                FieldOverride::StrSlice(fallback)
            } else {
                FieldOverride::StrSlice(&[])
            }
        }
        _ => FieldOverride::Absent,
    }
}

fn push_virtual<'a>(
    map: &mut Map<String, Value>,
    virtuals: &mut Vec<(&'a str, VirtualJsonValue<'a>)>,
    key: &'a str,
    override_val: &FieldOverride<'a>,
    lookup: &'a dyn Fn(i32) -> &'a [u8],
) {
    match override_val {
        FieldOverride::Absent => {}
        FieldOverride::Null => {
            map.remove(key);
            virtuals.push((key, VirtualJsonValue::Null));
        }
        FieldOverride::TokenIds(ids) => {
            map.remove(key);
            virtuals.push((key, VirtualJsonValue::AsciiTokenSlice { ids, lookup }));
        }
        FieldOverride::StrSlice(entries) => {
            map.remove(key);
            virtuals.push((key, VirtualJsonValue::StrSlice(entries)));
        }
        FieldOverride::CanonicalUuids(uuids) => {
            map.remove(key);
            virtuals.push((key, VirtualJsonValue::CanonicalServiceUuids(uuids)));
        }
    }
}

fn parse_and_merge_payload(
    payload_text: &str,
    provenance_json: &str,
) -> Option<Map<String, Value>> {
    let Value::Object(mut map) = serde_json::from_str::<Value>(payload_text).ok()? else {
        return None;
    };
    if provenance_json != "{}" && !provenance_json.is_empty() {
        let Value::Object(prov) = serde_json::from_str::<Value>(provenance_json).ok()? else {
            return None;
        };
        for (k, v) in prov {
            map.insert(k, v);
        }
    }
    if map.values().any(has_unsupported_python_number) {
        return None;
    }
    Some(map)
}

fn fold_outcomes(outcomes: Vec<RowOutcome>) -> VerifiedContentPage {
    let mut family_runs: Vec<(String, Vec<u8>, usize)> = Vec::new();
    let mut fallback_indices = Vec::new();
    for (index, outcome) in outcomes.into_iter().enumerate() {
        let RowOutcome::Checked {
            resource_type,
            identity_line,
            verified,
        } = outcome
        else {
            continue;
        };
        if !verified {
            fallback_indices.push(index);
        }
        if let Some(last) = family_runs.last_mut()
            && last.0 == resource_type
        {
            last.1.push(b'\n');
            last.1.extend_from_slice(&identity_line);
            last.2 += 1;
        } else {
            family_runs.push((resource_type, identity_line, 1));
        }
    }
    VerifiedContentPage {
        family_runs,
        fallback_indices,
    }
}

#[cfg(test)]
#[path = "provider_directory_compact_proof_tests.rs"]
mod tests;
