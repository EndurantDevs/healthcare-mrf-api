//! V8 address corroboration helpers: regional state footprints, high-rho
//! peer maps, and row-level LOO metadata serialization.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;

use crate::address_corroboration::{HighRhoPair, REGIONAL_SILENCE_MIN_REL_PENETRATION};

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
/// post-clone-merge sample observations using relative state penetration.
pub fn compute_covered_states(
    sample_fhir: &[(u64, u64, u16)],
    sample_mrf: &[(u64, u64, u16)],
    sample_anchors: &HashMap<u64, HashMap<u64, SampleAnchorMeta>>,
) -> HashMap<(u8, u16), Vec<[u8; 2]>> {
    let mut global_by_state: HashMap<[u8; 2], usize> = HashMap::new();
    for bmap in sample_anchors.values() {
        let mut npi_states: Vec<[u8; 2]> = Vec::new();
        for meta in bmap.values() {
            if meta.state != [0, 0] && !npi_states.contains(&meta.state) {
                npi_states.push(meta.state);
            }
        }
        for st in npi_states {
            *global_by_state.entry(st).or_insert(0) += 1;
        }
    }
    let global_total: usize = global_by_state.values().sum();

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
        let state_total: usize = state_map.values().map(HashSet::len).sum();
        if total == 0 || state_total == 0 {
            continue;
        }
        let mut states: Vec<[u8; 2]> = state_map
            .into_iter()
            .filter(|(st, npis)| {
                if total < 20 {
                    return true;
                }
                if npis.len() < 2 {
                    return false;
                }
                let src_share = npis.len() as f64 / state_total as f64;
                if global_total > 0 {
                    let global_share =
                        global_by_state.get(st).copied().unwrap_or(0) as f64 / global_total as f64;
                    global_share > 0.0
                        && (src_share / global_share) >= REGIONAL_SILENCE_MIN_REL_PENETRATION
                } else {
                    src_share >= 0.01
                }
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
enum LogitJsonValue<'a> {
    Int(i32),
    Float(f64),
    Str(&'a str),
}

#[inline]
pub fn round5(val: f64) -> f64 {
    (val * 100_000.0).round() / 100_000.0
}

/// Serialize per-row `payer_positive_logits` JSONB with optional reserved LOO
/// metadata (`_anchored`, `_raw_logit`, `_suite_pivotal_parent`).
/// Emits explicit `"_anchored": 0` for revoked stale primaries even when zero
/// payers are listed so downstream LOO does not fall back to raw primary masks.
pub fn serialize_row_payer_logits(
    base_credits: &BTreeMap<&str, f64>,
    is_anchored: bool,
    emit_unanchored_zero: bool,
    capped_raw_logit: Option<f64>,
    suite_pivotal_parent: Option<&str>,
) -> Result<String, serde_json::Error> {
    if base_credits.is_empty() && !emit_unanchored_zero {
        return Ok("{}".to_owned());
    }
    let mut map: BTreeMap<&str, LogitJsonValue<'_>> = BTreeMap::new();
    for (&parent, &credit) in base_credits {
        map.insert(parent, LogitJsonValue::Float(credit));
    }
    if is_anchored {
        map.insert("_anchored", LogitJsonValue::Int(1));
    } else if emit_unanchored_zero {
        map.insert("_anchored", LogitJsonValue::Int(0));
    }
    if !base_credits.is_empty() {
        if let Some(raw) = capped_raw_logit {
            map.insert("_raw_logit", LogitJsonValue::Float(round5(raw)));
        }
        if let Some(pivotal) = suite_pivotal_parent {
            map.insert("_suite_pivotal_parent", LogitJsonValue::Str(pivotal));
        }
    }
    serde_json::to_string(&map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_covered_states_uses_relative_penetration_and_drops_stray_states() {
        let mut anchors: HashMap<u64, HashMap<u64, SampleAnchorMeta>> = HashMap::new();
        let mut fhir = Vec::new();
        // Global population: 100 NPIs in CA, 100 in MI, 4 in WY (204 total).
        for i in 0u64..100 {
            anchors.entry(1000 + i).or_default().insert(
                1,
                SampleAnchorMeta {
                    state: *b"CA",
                    ..Default::default()
                },
            );
            anchors.entry(2000 + i).or_default().insert(
                1,
                SampleAnchorMeta {
                    state: *b"MI",
                    ..Default::default()
                },
            );
        }
        for i in 0u64..4 {
            anchors.entry(3000 + i).or_default().insert(
                1,
                SampleAnchorMeta {
                    state: *b"WY",
                    ..Default::default()
                },
            );
        }
        // Regional source (pid=1): 90 in MI, 3 stray in CA (3/93=3.2% vs CA global 49% -> ratio 0.066 < 0.20).
        for i in 0u64..90 {
            fhir.push((2000 + i, 1, 1));
        }
        for i in 0u64..3 {
            fhir.push((1000 + i, 1, 1));
        }
        // National source (pid=2): 50 in CA, 50 in MI, 2 in WY (2/102=1.96% vs WY global 1.96% -> ratio 1.0 >= 0.20).
        for i in 0u64..50 {
            fhir.push((1000 + i, 1, 2));
            fhir.push((2000 + i, 1, 2));
        }
        for i in 0u64..2 {
            fhir.push((3000 + i, 1, 2));
        }

        let covered = compute_covered_states(&fhir, &[], &anchors);
        assert_eq!(covered.get(&(b'f', 1)), Some(&vec![*b"MI"]));
        assert_eq!(covered.get(&(b'f', 2)), Some(&vec![*b"CA", *b"MI", *b"WY"]));
    }
}
