// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming PostgreSQL binary COPY leave-one-payer-out (LOO) scorer for `network_geo_search`.
//!
//! Consumes unfiltered ctid-range binary COPY rows from `network_geo_search_staged`,
//! evaluates per-parent LOO scores with exact PostgreSQL NULL/clamp/priority semantics,
//! and emits raw binary COPY tuple chunks for `network_geo_search_loo_scores`.
//! Any row outside the proven finite numeric fast path triggers a clean per-shard SQL
//! fallback before any rows are written, preserving PostgreSQL's authoritative math and errors.

mod codec;
#[cfg(test)]
mod tests;

use self::codec::{
    decode_pg_nullable_int4_array, decode_staged_row_fields, is_json_numeric_one,
    parse_json_finite_f64, pg_greatest_opt, pg_least_opt, trim_ascii_slice, ArrayDecodeOutcome,
    RawTupleChunkWriter, StagedRowFields,
};
use crate::fhir_typed_mapping::{feed_copy_rows, CopyStreamState, FastHashMap};
use serde::de::{DeserializeSeed, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

pub const LOO_SCORER_CONTRACT_VERSION: u32 = 2;
const MAX_DENSE_NETWORK_ID: i32 = 1_048_576;
const EXP_BOUNDARY_GUARD: f64 = 1e-9;

pub type ParentNetworkEntry = (String, Vec<i32>);
pub type LooShardFinishResult = (Vec<Vec<u8>>, i64, i64, bool, bool);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct NetParentMembership {
    parent_id: u32,
    match_priority: u8,
    card: u32,
}

#[derive(Debug)]
pub struct LooParentLookupInner {
    parent_id_by_key: FastHashMap<Box<str>, u32>,
    parent_count: usize,
    dense_offsets: Vec<u32>,
    sparse_ranges: FastHashMap<i32, (u32, u32)>,
    memberships: Vec<NetParentMembership>,
}

impl LooParentLookupInner {
    pub fn build(
        direct_entries: Vec<ParentNetworkEntry>,
        fallback_entries: Vec<ParentNetworkEntry>,
    ) -> Result<Self, &'static str> {
        let has_priority = !fallback_entries.is_empty();
        let mut parent_id_by_key: FastHashMap<Box<str>, u32> = FastHashMap::default();
        let mut by_net_dense: Vec<Vec<NetParentMembership>> = Vec::new();
        let mut by_net_sparse: FastHashMap<i32, Vec<NetParentMembership>> = FastHashMap::default();
        let mut max_dense: i32 = -1;

        let arms: [(u8, Vec<ParentNetworkEntry>); 2] = [
            (0, direct_entries),
            (
                1,
                if has_priority {
                    fallback_entries
                } else {
                    Vec::new()
                },
            ),
        ];

        for (priority, entries) in arms {
            let mut seen_in_arm: FastHashMap<u32, ()> = FastHashMap::default();
            for (parent_key, mut net_ids) in entries {
                if parent_key.starts_with('_') {
                    return Err(
                        "reserved underscore-prefixed parent_key unsupported by native LOO",
                    );
                }
                net_ids.sort_unstable();
                net_ids.dedup();
                if net_ids.is_empty() {
                    continue;
                }
                let card = u32::try_from(net_ids.len())
                    .map_err(|_| "LOO parent network cardinality overflow")?;
                let parent_id = if let Some(&existing) = parent_id_by_key.get(parent_key.as_str()) {
                    existing
                } else {
                    let next_id = u32::try_from(parent_id_by_key.len())
                        .map_err(|_| "LOO parent dictionary capacity exceeded")?;
                    parent_id_by_key.insert(parent_key.into_boxed_str(), next_id);
                    next_id
                };
                if seen_in_arm.insert(parent_id, ()).is_some() {
                    return Err("duplicate parent_key in LOO priority mapping");
                }
                let membership = NetParentMembership {
                    parent_id,
                    match_priority: priority,
                    card,
                };
                for nid in net_ids {
                    if (0..=MAX_DENSE_NETWORK_ID).contains(&nid) {
                        if nid > max_dense {
                            max_dense = nid;
                            by_net_dense.resize_with((nid as usize) + 1, Vec::new);
                        }
                        by_net_dense[nid as usize].push(membership);
                    } else {
                        by_net_sparse.entry(nid).or_default().push(membership);
                    }
                }
            }
        }

        let mut memberships: Vec<NetParentMembership> = Vec::new();
        let mut dense_offsets: Vec<u32> = Vec::with_capacity(by_net_dense.len() + 1);
        dense_offsets.push(0);
        for mut list in by_net_dense {
            list.sort_unstable_by_key(|m| (m.match_priority, m.card, m.parent_id));
            memberships.extend_from_slice(&list);
            let end =
                u32::try_from(memberships.len()).map_err(|_| "LOO membership index overflow")?;
            dense_offsets.push(end);
        }

        let mut sparse_ranges: FastHashMap<i32, (u32, u32)> = FastHashMap::default();
        for (nid, mut list) in by_net_sparse {
            list.sort_unstable_by_key(|m| (m.match_priority, m.card, m.parent_id));
            let start =
                u32::try_from(memberships.len()).map_err(|_| "LOO membership index overflow")?;
            memberships.extend_from_slice(&list);
            let end =
                u32::try_from(memberships.len()).map_err(|_| "LOO membership index overflow")?;
            sparse_ranges.insert(nid, (start, end));
        }

        Ok(Self {
            parent_count: parent_id_by_key.len(),
            parent_id_by_key,
            dense_offsets,
            sparse_ranges,
            memberships,
        })
    }

    #[inline]
    fn memberships_for(&self, network_id: i32) -> &[NetParentMembership] {
        if network_id >= 0 {
            let idx = network_id as usize;
            if idx + 1 < self.dense_offsets.len() {
                let start = self.dense_offsets[idx] as usize;
                let end = self.dense_offsets[idx + 1] as usize;
                return &self.memberships[start..end];
            }
        }
        if let Some(&(start, end)) = self.sparse_ranges.get(&network_id) {
            return &self.memberships[start as usize..end as usize];
        }
        &[]
    }
}

#[derive(Clone, Copy)]
enum RawLogitState {
    Absent,
    JsonNull,
    Present(f64),
}

struct JsonScanResult<'de> {
    complete_debit: Option<&'de str>,
    anchored: Option<&'de str>,
    raw_logit: Option<&'de str>,
    suite_pivotal_parent: Option<&'de str>,
    unmatched_score: Option<&'de str>,
    invalid_credit_value: bool,
}

struct JsonObjectScanner<'a> {
    lookup: &'a LooParentLookupInner,
    active_epoch: &'a [u64],
    row_epoch: u64,
    parsed_credits: &'a mut Vec<(u32, Option<f64>)>,
}

impl<'a, 'de> DeserializeSeed<'de> for JsonObjectScanner<'a> {
    type Value = JsonScanResult<'de>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_map(self)
    }
}

impl<'a, 'de> Visitor<'de> for JsonObjectScanner<'a> {
    type Value = JsonScanResult<'de>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        let mut scan_meta = JsonScanResult {
            complete_debit: None,
            anchored: None,
            raw_logit: None,
            suite_pivotal_parent: None,
            unmatched_score: None,
            invalid_credit_value: false,
        };
        while let Some(key) = access.next_key::<Cow<'de, str>>()? {
            let raw_val: &'de RawValue = access.next_value()?;
            let key_str = key.as_ref();
            if key_str.starts_with('_') {
                match key_str {
                    "_complete_debit" => scan_meta.complete_debit = Some(raw_val.get()),
                    "_anchored" => scan_meta.anchored = Some(raw_val.get()),
                    "_raw_logit" => scan_meta.raw_logit = Some(raw_val.get()),
                    "_suite_pivotal_parent" => scan_meta.suite_pivotal_parent = Some(raw_val.get()),
                    "_unmatched_score" => scan_meta.unmatched_score = Some(raw_val.get()),
                    _ => {}
                }
            } else if let Some(&pid) = self.lookup.parent_id_by_key.get(key_str)
                && self.active_epoch[pid as usize] == self.row_epoch
            {
                let trimmed_val = raw_val.get().trim();
                if trimmed_val == "null" {
                    self.parsed_credits.push((pid, None));
                } else if let Some(val) = parse_json_finite_f64(trimmed_val) {
                    self.parsed_credits.push((pid, Some(val)));
                } else {
                    scan_meta.invalid_credit_value = true;
                }
            }
        }
        Ok(scan_meta)
    }
}

#[inline]
fn checked_sub_two(base: f64, pos: f64, penalty: f64) -> Option<f64> {
    let step1 = base - pos;
    if !step1.is_finite() {
        return None;
    }
    let diff = step1 - penalty;
    diff.is_finite().then_some(diff)
}

#[inline]
fn parse_unmatched_score(raw_opt: Option<&str>, precision_code: i16) -> Result<Option<i16>, ()> {
    let Some(raw) = raw_opt else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(());
    }
    let parsed = trimmed.parse::<i32>().map_err(|_| ())?;
    if !(0..=100).contains(&parsed) {
        return Err(());
    }
    let clamped = match precision_code {
        0 => 0,
        1 => parsed.min(10),
        _ => parsed,
    };
    Ok(Some(clamped as i16))
}

#[inline]
fn eval_sigmoid_score(loo_logit: Option<f64>, precision_code: i16, cap_conf: i32) -> Option<i16> {
    if loo_logit.is_some_and(|val| !val.is_finite()) {
        return None;
    }
    let clamped = pg_greatest_opt(Some(-15.0), pg_least_opt(Some(15.0), loo_logit)).unwrap_or(15.0);
    let val = 100.0 / (1.0 + (-clamped).exp()) + 0.5;
    let frac = val.fract();
    let dist_to_int = frac.min(1.0 - frac);
    if !val.is_finite() || dist_to_int < EXP_BOUNDARY_GUARD {
        return None;
    }
    let raw_score = val.floor() as i32;
    let prec_score = if precision_code == 1 {
        raw_score.min(10)
    } else {
        raw_score
    };
    let clamped_prec = prec_score.clamp(0, 100);
    Some(cap_conf.min(clamped_prec) as i16)
}

pub struct LooShardCore {
    lookup: Arc<LooParentLookupInner>,
    forbid_legacy_null_logits: bool,
    stream: CopyStreamState,
    writer: RawTupleChunkWriter,
    scanned_rows: i64,
    emitted_rows: i64,
    saw_legacy_null_row: bool,
    fallback_to_sql: bool,
    finished: bool,
    row_epoch: u64,
    active_epoch: Vec<u64>,
    matched_epoch: Vec<u64>,
    matched_score: Vec<i16>,
    parsed_credits: Vec<(u32, Option<f64>)>,
    net_ids: Vec<Option<i32>>,
    scores_out: Vec<i16>,
}

impl LooShardCore {
    pub fn new(
        lookup: Arc<LooParentLookupInner>,
        forbid_legacy_null_logits: bool,
        max_chunk_bytes: usize,
        max_total_output_bytes: usize,
    ) -> Self {
        let parent_count = lookup.parent_count;
        Self {
            lookup,
            forbid_legacy_null_logits,
            stream: CopyStreamState::default(),
            writer: RawTupleChunkWriter::new(max_chunk_bytes, max_total_output_bytes),
            scanned_rows: 0,
            emitted_rows: 0,
            saw_legacy_null_row: false,
            fallback_to_sql: false,
            finished: false,
            row_epoch: 0,
            active_epoch: vec![0; parent_count],
            matched_epoch: vec![0; parent_count],
            matched_score: vec![0; parent_count],
            parsed_credits: Vec::with_capacity(16),
            net_ids: Vec::with_capacity(64),
            scores_out: Vec::with_capacity(64),
        }
    }

    fn trigger_fallback(&mut self) {
        self.fallback_to_sql = true;
        self.emitted_rows = 0;
        self.writer.clear();
    }

    fn next_epoch(&mut self) -> u64 {
        if self.row_epoch == u64::MAX {
            self.active_epoch.fill(0);
            self.matched_epoch.fill(0);
            self.row_epoch = 1;
        } else {
            self.row_epoch += 1;
        }
        self.row_epoch
    }

    pub fn feed_bytes(&mut self, chunk: &[u8]) -> Result<bool, &'static str> {
        if self.finished {
            return Err("LOO shard scorer already finalized");
        }
        let mut stream = std::mem::take(&mut self.stream);
        let res = feed_copy_rows(
            &mut stream,
            chunk,
            9,
            "expected 9 columns in LOO staged COPY stream",
            |buf, pos| {
                let Some(fields) = decode_staged_row_fields(buf, pos)? else {
                    return Ok(false);
                };
                self.process_row(fields)?;
                Ok(true)
            },
        );
        self.stream = stream;
        res?;
        Ok(self.fallback_to_sql)
    }

    fn score_matched_parents(
        &mut self,
        row: &StagedRowFields<'_>,
        meta: &JsonScanResult<'_>,
        global_logit: f64,
        cap_conf: i32,
        epoch: u64,
    ) -> bool {
        if row.precision_code == 0 {
            let fixed_score = cap_conf.min(0) as i16;
            for &(pid, _) in &self.parsed_credits {
                self.matched_epoch[pid as usize] = epoch;
                self.matched_score[pid as usize] = fixed_score;
            }
            return true;
        }

        let is_complete_debit = meta.complete_debit.is_some_and(is_json_numeric_one);
        let penalty = if is_complete_debit || !row.low_payer_count {
            0.0
        } else {
            let is_anchored = match meta.anchored.map(str::trim) {
                None | Some("null") => row.row_anchor_fallback,
                Some(raw_anc) => match parse_json_finite_f64(raw_anc) {
                    Some(val) => val != 0.0,
                    None => return false,
                },
            };
            if is_anchored {
                0.0
            } else {
                1.50
            }
        };

        let raw_logit_state = match meta.raw_logit.map(str::trim) {
            None => RawLogitState::Absent,
            Some("null") => RawLogitState::JsonNull,
            Some(raw_str) => match parse_json_finite_f64(raw_str) {
                Some(val) => RawLogitState::Present(val),
                None => return false,
            },
        };

        let pivotal_pid: Option<u32> = match meta.suite_pivotal_parent.map(str::trim) {
            None | Some("null") => None,
            Some(raw_piv) if raw_piv.starts_with('"') => {
                match serde_json::from_str::<Cow<'_, str>>(raw_piv) {
                    Ok(text) => self.lookup.parent_id_by_key.get(text.as_ref()).copied(),
                    Err(_) => return false,
                }
            }
            Some(_) => return false,
        };

        for &(pid, pos_logit_opt) in &self.parsed_credits {
            let base_logit = match raw_logit_state {
                RawLogitState::Absent => match pos_logit_opt {
                    None => None,
                    Some(pos) => match checked_sub_two(global_logit, pos, penalty) {
                        Some(val) => Some(val),
                        None => return false,
                    },
                },
                RawLogitState::JsonNull => pg_least_opt(Some(global_logit), None),
                RawLogitState::Present(raw_val) => {
                    let diff = match pos_logit_opt {
                        None => None,
                        Some(pos) => match checked_sub_two(raw_val, pos, penalty) {
                            Some(val) => Some(val),
                            None => return false,
                        },
                    };
                    pg_least_opt(Some(global_logit), diff)
                }
            };
            let loo_logit = if pivotal_pid == Some(pid) {
                pg_least_opt(base_logit, Some(-0.2412))
            } else {
                base_logit
            };
            let Some(final_score) = eval_sigmoid_score(loo_logit, row.precision_code, cap_conf)
            else {
                return false;
            };
            self.matched_epoch[pid as usize] = epoch;
            self.matched_score[pid as usize] = final_score;
        }
        true
    }

    fn emit_scored_row(
        &mut self,
        location_key: &[u8],
        fallback_score: i16,
        epoch: u64,
    ) -> Result<(), &'static str> {
        let mut max_score = i16::MIN;
        self.scores_out.clear();
        for nid_opt in &self.net_ids {
            let mut best: Option<(u8, u32, i16)> = None;
            if let Some(nid) = *nid_opt {
                for member in self.lookup.memberships_for(nid) {
                    if let Some((bp, bc, _)) = best
                        && (member.match_priority, member.card) > (bp, bc)
                    {
                        break;
                    }
                    if self.matched_epoch[member.parent_id as usize] == epoch {
                        let cand = (
                            member.match_priority,
                            member.card,
                            self.matched_score[member.parent_id as usize],
                        );
                        if best.is_none_or(|cur| cand < cur) {
                            best = Some(cand);
                        }
                    }
                }
            }
            let score = best.map_or(fallback_score, |cur| cur.2);
            self.scores_out.push(score);
            if score > max_score {
                max_score = score;
            }
        }
        if !self
            .writer
            .push_loo_row(location_key, &self.scores_out, max_score)
        {
            self.trigger_fallback();
            return Ok(());
        }
        self.emitted_rows = self
            .emitted_rows
            .checked_add(1)
            .ok_or("LOO emitted row counter overflow")?;
        Ok(())
    }

    fn process_row(&mut self, row: StagedRowFields<'_>) -> Result<(), &'static str> {
        self.scanned_rows = self
            .scanned_rows
            .checked_add(1)
            .ok_or("LOO scanned row counter overflow")?;

        if row.global_logit.is_some() && row.has_building_key && row.payer_positive_logits.is_none()
        {
            self.saw_legacy_null_row = true;
            return Ok(());
        }
        if self.fallback_to_sql {
            return Ok(());
        }
        let (Some(global_f32), true, Some(jsonb_bytes)) = (
            row.global_logit,
            row.has_building_key,
            row.payer_positive_logits,
        ) else {
            return Ok(());
        };
        if jsonb_bytes.is_empty() || jsonb_bytes[0] != 1 {
            return Err("unsupported PostgreSQL jsonb binary version in LOO COPY stream");
        }
        let Some(net_ids_bytes) = row.net_ids_bytes else {
            return Ok(());
        };
        let Some(location_key) = row.location_key else {
            self.trigger_fallback();
            return Ok(());
        };
        match decode_pg_nullable_int4_array(net_ids_bytes, &mut self.net_ids)? {
            ArrayDecodeOutcome::Ok => {}
            ArrayDecodeOutcome::Fallback => {
                self.trigger_fallback();
                return Ok(());
            }
        }
        if self.net_ids.is_empty() {
            return Ok(());
        }

        let epoch = self.next_epoch();
        let mut has_mapped_network = false;
        for nid_opt in &self.net_ids {
            if let Some(nid) = *nid_opt {
                let members = self.lookup.memberships_for(nid);
                if !members.is_empty() {
                    has_mapped_network = true;
                    for member in members {
                        self.active_epoch[member.parent_id as usize] = epoch;
                    }
                }
            }
        }
        let trimmed = trim_ascii_slice(&jsonb_bytes[1..]);
        let has_unmatched_hint = memchr::memmem::find(trimmed, b"\"_unmatched_score\"").is_some();
        if !has_mapped_network && !has_unmatched_hint {
            return Ok(());
        }

        let global_logit = f64::from(global_f32);
        if !global_logit.is_finite() {
            self.trigger_fallback();
            return Ok(());
        }

        if trimmed.first() != Some(&b'{') {
            self.trigger_fallback();
            return Ok(());
        }
        if trimmed == b"{}" {
            return Ok(());
        }

        self.parsed_credits.clear();
        let scanner = JsonObjectScanner {
            lookup: &self.lookup,
            active_epoch: &self.active_epoch,
            row_epoch: epoch,
            parsed_credits: &mut self.parsed_credits,
        };
        let mut de = serde_json::Deserializer::from_slice(trimmed);
        let Ok(meta) = scanner.deserialize(&mut de) else {
            self.trigger_fallback();
            return Ok(());
        };
        if de.end().is_err() || meta.invalid_credit_value {
            self.trigger_fallback();
            return Ok(());
        }
        let Ok(unmatched_clamped) = parse_unmatched_score(meta.unmatched_score, row.precision_code)
        else {
            self.trigger_fallback();
            return Ok(());
        };
        let base_fallback = row.confidence_score.unwrap_or(0).clamp(0, 100) as i16;
        let has_unmatched_reduction =
            unmatched_clamped.is_some_and(|unmatched| unmatched < base_fallback);
        if self.parsed_credits.is_empty() && !has_unmatched_reduction {
            return Ok(());
        }
        let effective_fallback =
            unmatched_clamped.map_or(base_fallback, |unmatched| base_fallback.min(unmatched));
        if !self.parsed_credits.is_empty() {
            let cap_conf = row.confidence_score.unwrap_or(100);
            if cap_conf < i32::from(i16::MIN) {
                self.trigger_fallback();
                return Ok(());
            }
            if !self.score_matched_parents(&row, &meta, global_logit, cap_conf, epoch) {
                self.trigger_fallback();
                return Ok(());
            }
        }
        self.emit_scored_row(location_key, effective_fallback, epoch)
    }

    pub fn finish(&mut self) -> Result<LooShardFinishResult, &'static str> {
        if self.finished {
            return Err("LOO shard scorer already finalized");
        }
        self.finished = true;
        self.stream.require_complete()?;
        let chunks = if self.fallback_to_sql {
            self.writer.clear();
            Vec::new()
        } else {
            self.writer.finish()
        };
        Ok((
            chunks,
            self.scanned_rows,
            self.emitted_rows,
            self.fallback_to_sql,
            self.forbid_legacy_null_logits && self.saw_legacy_null_row,
        ))
    }
}

#[cfg(feature = "python")]
mod py_bindings {
    use super::*;
    use crate::fhir_typed_mapping::feed_py_chunk;
    use pyo3::exceptions::{PyRuntimeError, PyValueError};
    use pyo3::prelude::*;
    use pyo3::types::PyBytes;

    #[pyclass(module = "ptg2_address_canon", frozen)]
    pub struct LooScoreLookup {
        inner: Arc<LooParentLookupInner>,
    }

    #[pymethods]
    impl LooScoreLookup {
        #[new]
        fn py_new(
            direct_entries: Vec<(String, Vec<i32>)>,
            fallback_entries: Vec<(String, Vec<i32>)>,
        ) -> PyResult<Self> {
            let inner = LooParentLookupInner::build(direct_entries, fallback_entries)
                .map_err(PyValueError::new_err)?;
            Ok(Self {
                inner: Arc::new(inner),
            })
        }

        #[staticmethod]
        fn contract_version() -> u32 {
            LOO_SCORER_CONTRACT_VERSION
        }

        #[pyo3(signature = (forbid_legacy_null_logits=false, max_chunk_bytes=4*1024*1024, max_total_output_bytes=64*1024*1024))]
        fn new_shard_scorer(
            &self,
            forbid_legacy_null_logits: bool,
            max_chunk_bytes: usize,
            max_total_output_bytes: usize,
        ) -> LooShardScorer {
            LooShardScorer {
                core: LooShardCore::new(
                    Arc::clone(&self.inner),
                    forbid_legacy_null_logits,
                    max_chunk_bytes,
                    max_total_output_bytes,
                ),
            }
        }
    }

    #[pyclass(module = "ptg2_address_canon")]
    pub struct LooShardScorer {
        core: LooShardCore,
    }

    #[pymethods]
    impl LooShardScorer {
        fn feed_staged_copy_bytes(
            &mut self,
            py: Python<'_>,
            chunk: &Bound<'_, PyAny>,
        ) -> PyResult<bool> {
            let fallback = feed_py_chunk(py, chunk, |bytes| self.core.feed_bytes(bytes))?;
            if self.core.forbid_legacy_null_logits && self.core.saw_legacy_null_row {
                return Err(PyRuntimeError::new_err(
                    "Parallel LOO inline pass encountered unscored legacy NULL-logit rows",
                ));
            }
            Ok(fallback)
        }

        fn finish_shard<'py>(
            &mut self,
            py: Python<'py>,
        ) -> PyResult<(Vec<Bound<'py, PyBytes>>, i64, i64, bool)> {
            let (chunks, scanned, emitted, fallback, has_forbidden_legacy) = py
                .detach(|| self.core.finish())
                .map_err(PyValueError::new_err)?;
            if has_forbidden_legacy {
                return Err(PyRuntimeError::new_err(
                    "Parallel LOO inline pass encountered unscored legacy NULL-logit rows",
                ));
            }
            let py_chunks = chunks
                .into_iter()
                .map(|buf| PyBytes::new(py, &buf))
                .collect();
            Ok((py_chunks, scanned, emitted, fallback))
        }
    }
}

#[cfg(feature = "python")]
pub use py_bindings::{LooScoreLookup, LooShardScorer};
