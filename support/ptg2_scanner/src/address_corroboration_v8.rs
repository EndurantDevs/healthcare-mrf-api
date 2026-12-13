//! V8 address corroboration helpers: regional state footprints, high-rho
//! peer maps, and row-level LOO metadata serialization.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;

use crate::address_corroboration::HighRhoPair;

/// Sampled building anchor and state flags captured during stage sharding.
#[derive(Clone, Copy, Default)]
pub struct SampleAnchorMeta {
    pub has_doc: bool,
    pub has_pri: bool,
    pub has_pecos: bool,
    pub state: [u8; 2],
}

impl SampleAnchorMeta {
    #[inline]
    pub fn is_any_anchor(self) -> bool {
        self.has_doc || self.has_pri || self.has_pecos
    }
}

/// Compute sorted 2-letter US state footprints per `(channel, parent_id)` from
/// post-clone-merge sample observations.
pub fn compute_covered_states(
    sample_fhir: &[(u64, u64, u16)],
    sample_mrf: &[(u64, u64, u16)],
    sample_anchors: &HashMap<u64, HashMap<u64, SampleAnchorMeta>>,
) -> HashMap<(u8, u16), Vec<[u8; 2]>> {
    let mut by_src: HashMap<(u8, u16), HashMap<[u8; 2], HashSet<u64>>> = HashMap::new();
    let mut all_npis: HashMap<(u8, u16), HashSet<u64>> = HashMap::new();

    for &(ch, pairs) in &[(b'f', sample_fhir), (b'm', sample_mrf)] {
        for &(npi, bh, pid) in pairs {
            let state = sample_anchors
                .get(&npi)
                .and_then(|bmap| bmap.get(&bh))
                .map(|m| m.state)
                .unwrap_or([0, 0]);
            if state == [0, 0] {
                continue;
            }
            by_src
                .entry((ch, pid))
                .or_default()
                .entry(state)
                .or_default()
                .insert(npi);
            all_npis.entry((ch, pid)).or_default().insert(npi);
        }
    }

    let mut out = HashMap::with_capacity(by_src.len());
    for (sk, state_map) in by_src {
        let total = all_npis.get(&sk).map_or(0, HashSet::len);
        if total == 0 {
            continue;
        }
        let mut states: Vec<[u8; 2]> = state_map
            .into_iter()
            .filter(|(_, npis)| {
                total < 20 || npis.len() >= 2 || (npis.len() as f64 / total as f64) >= 0.01
            })
            .map(|(st, _)| st)
            .collect();
        states.sort_unstable();
        if !states.is_empty() {
            out.insert(sk, states);
        }
    }
    out
}

/// Index symmetric same-channel high-rho peers (`rho >= HIGH_RHO_THRESHOLD`).
pub fn build_same_channel_rho_peers(
    high_rho: &[HighRhoPair],
) -> HashMap<(u8, u16), HashMap<u16, f64>> {
    let mut peers: HashMap<(u8, u16), HashMap<u16, f64>> = HashMap::new();
    for &(left, right, rho, _shared) in high_rho {
        if left.0 != right.0 || left.1 == right.1 {
            continue;
        }
        peers.entry(left).or_default().insert(right.1, rho);
        peers.entry(right).or_default().insert(left.1, rho);
    }
    peers
}

pub fn format_covered_states(states: &[[u8; 2]]) -> Vec<String> {
    states
        .iter()
        .filter_map(|st| std::str::from_utf8(st).ok().map(str::to_owned))
        .collect()
}

pub fn format_high_rho_peers(
    peers: Option<&HashMap<u16, f64>>,
    parent_names: &[String],
) -> Option<BTreeMap<String, f64>> {
    let map = peers?;
    if map.is_empty() {
        return None;
    }
    let mut out = BTreeMap::new();
    for (&peer_id, &rho) in map {
        let name = parent_names
            .get(peer_id as usize)
            .map(String::as_str)
            .unwrap_or("ORG:UNKNOWN");
        out.insert(name.to_owned(), (rho * 10_000.0).round() / 10_000.0);
    }
    Some(out)
}

#[derive(Serialize)]
#[serde(untagged)]
enum LogitJsonValue {
    Int(i32),
    Float(f64),
}

#[inline]
pub fn round5(val: f64) -> f64 {
    (val * 100_000.0).round_ties_even() / 100_000.0
}

/// Serialize per-row `payer_positive_logits` JSONB with optional reserved LOO
/// metadata (`_anchored` and `_raw_logit`) only when at least one payer is listed.
pub fn serialize_row_payer_logits(
    base_credits: &BTreeMap<&str, f64>,
    is_anchored: bool,
    capped_raw_logit: Option<f64>,
) -> Result<String, serde_json::Error> {
    if base_credits.is_empty() {
        return Ok("{}".to_owned());
    }
    let mut map: BTreeMap<&str, LogitJsonValue> = BTreeMap::new();
    for (&parent, &credit) in base_credits {
        map.insert(parent, LogitJsonValue::Float(credit));
    }
    if is_anchored {
        map.insert("_anchored", LogitJsonValue::Int(1));
    }
    if let Some(raw) = capped_raw_logit {
        map.insert("_raw_logit", LogitJsonValue::Float(round5(raw)));
    }
    serde_json::to_string(&map)
}
