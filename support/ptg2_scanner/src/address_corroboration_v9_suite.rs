//! Compact signature interning, per-NPI site resolution, and typed subpremise
//! suite-conflict / LOO pivotal-parent evaluation for the V9 Rust scorer.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use xxhash_rust::xxh3::xxh3_64;

use crate::address_corroboration_sites::{
    resolve_site_signatures, site_key_for_resolved_sig, SubpremiseParts,
};

/// Interns 5-field `compat_sig` strings (`house_suffix|pre|post|core|sfx`) to `u32` IDs.
/// ID `0` is permanently reserved for the empty signature `""`.
/// Uses `Arc<str>` so each unique signature is allocated once and shared between lookup and storage.
pub struct CompatSigInterner {
    to_id: HashMap<Arc<str>, u32>,
    sigs: Vec<Arc<str>>,
}

impl Default for CompatSigInterner {
    fn default() -> Self {
        Self::new()
    }
}

impl CompatSigInterner {
    pub fn new() -> Self {
        let empty: Arc<str> = Arc::from("");
        let mut to_id = HashMap::new();
        to_id.insert(Arc::clone(&empty), 0);
        Self {
            to_id,
            sigs: vec![empty],
        }
    }

    #[inline]
    pub fn intern(&mut self, sig: &str) -> u32 {
        if sig.is_empty() {
            return 0;
        }
        if let Some(&id) = self.to_id.get(sig) {
            return id;
        }
        let id = self.sigs.len() as u32;
        let shared: Arc<str> = Arc::from(sig);
        self.sigs.push(Arc::clone(&shared));
        self.to_id.insert(shared, id);
        id
    }

    #[inline]
    pub fn get(&self, id: u32) -> &str {
        self.sigs.get(id as usize).map(AsRef::as_ref).unwrap_or("")
    }

    pub fn lookup_id(&self, sig: &str) -> Option<u32> {
        self.to_id.get(sig).copied()
    }
}

/// Resolution result for a single `(base_bldg_hash, compat_sig_id)` pair inside one NPI.
#[derive(Debug, Clone)]
pub struct ResolvedSite {
    pub site_hash: u64,
    pub site_key: String,
    pub resolved_sig: String,
}

/// Resolve site splits for one base-building group of `(compat_sig_id)` observations.
/// Returns `None` on the O(N) conflict-free fast path (99%+ of groups).
pub fn resolve_base_building_group(
    base_bldg_key: &str,
    sig_ids: &[u32],
    interner: &CompatSigInterner,
) -> Option<HashMap<u32, ResolvedSite>> {
    // Fast path: check if at least two distinct non-zero signature IDs exist.
    let mut first_non_zero = 0u32;
    let mut has_multiple = false;
    for &id in sig_ids {
        if id == 0 {
            continue;
        }
        if first_non_zero == 0 {
            first_non_zero = id;
        } else if first_non_zero != id {
            has_multiple = true;
            break;
        }
    }
    if !has_multiple {
        return None;
    }

    let sig_strs: Vec<&str> = sig_ids
        .iter()
        .copied()
        .filter(|&id| id != 0)
        .map(|id| interner.get(id))
        .collect();
    let resolved_map = resolve_site_signatures(&sig_strs);
    if resolved_map.is_empty() {
        return None;
    }

    let mut by_id: HashMap<u32, ResolvedSite> = HashMap::with_capacity(resolved_map.len());
    for &id in sig_ids {
        if id == 0 || by_id.contains_key(&id) {
            continue;
        }
        let raw_sig = interner.get(id);
        let resolved_sig = resolved_map
            .get(raw_sig)
            .map(String::as_str)
            .unwrap_or(raw_sig);
        let site_key = site_key_for_resolved_sig(base_bldg_key, resolved_sig);
        let site_hash = xxh3_64(site_key.as_bytes());
        by_id.insert(
            id,
            ResolvedSite {
                site_hash,
                site_key,
                resolved_sig: resolved_sig.to_owned(),
            },
        );
    }
    Some(by_id)
}

/// Per-office typed subpremise and exact support summary within one resolved site.
pub struct SiteOfficeSupport {
    pub office_key: [u8; 16],
    pub subpremise: SubpremiseParts,
    pub has_exact_anchor: bool,
    pub exact_positive_parents: Vec<u16>,
}

/// Outcome of typed subpremise suite-conflict analysis for one office at one site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SuiteConflictDecision {
    pub should_dampen: bool,
    pub pivotal_parent_id: Option<u16>,
}

/// O(N) grouped support summary for one subpremise axis (`tenants_cmp` or `containers`).
struct AxisSupportSummary<'a> {
    sup_first: Option<&'a str>,
    sup_has_multi: bool,
    indep_first: Option<&'a str>,
    indep_has_multi: bool,
    sole_total_pairs: usize,
    sole_by_val: HashMap<&'a str, usize>,
    sole_by_parent: HashMap<u16, usize>,
}

impl<'a> AxisSupportSummary<'a> {
    fn build<F>(offices: &'a [SiteOfficeSupport], extract: F) -> Self
    where
        F: Fn(&'a SubpremiseParts) -> &'a str,
    {
        let mut sup_first: Option<&'a str> = None;
        let mut sup_has_multi = false;
        let mut indep_first: Option<&'a str> = None;
        let mut indep_has_multi = false;
        let mut sole_pairs: HashSet<(&'a str, u16)> = HashSet::new();
        for office in offices {
            let val = extract(&office.subpremise);
            if val.is_empty() {
                continue;
            }
            let n_parents = office.exact_positive_parents.len();
            let is_supported = office.has_exact_anchor || n_parents > 0;
            if !is_supported {
                continue;
            }
            match sup_first {
                None => sup_first = Some(val),
                Some(first) if first != val => sup_has_multi = true,
                _ => {}
            }
            if office.has_exact_anchor || n_parents >= 2 {
                match indep_first {
                    None => indep_first = Some(val),
                    Some(first) if first != val => indep_has_multi = true,
                    _ => {}
                }
            } else if n_parents == 1 {
                sole_pairs.insert((val, office.exact_positive_parents[0]));
            }
        }
        let mut sole_by_val: HashMap<&'a str, usize> = HashMap::with_capacity(sole_pairs.len());
        let mut sole_by_parent: HashMap<u16, usize> = HashMap::new();
        for &(val, pid) in &sole_pairs {
            *sole_by_val.entry(val).or_insert(0) += 1;
            *sole_by_parent.entry(pid).or_insert(0) += 1;
        }
        Self {
            sup_first,
            sup_has_multi,
            indep_first,
            indep_has_multi,
            sole_total_pairs: sole_pairs.len(),
            sole_by_val,
            sole_by_parent,
        }
    }

    #[inline]
    fn has_any_supported_conflict(&self, val: &str) -> bool {
        if val.is_empty() {
            return false;
        }
        self.sup_has_multi || matches!(self.sup_first, Some(first) if first != val)
    }

    #[inline]
    fn has_independent_conflict(&self, val: &str, sole_parent: u16) -> bool {
        if val.is_empty() {
            return false;
        }
        if self.indep_has_multi || matches!(self.indep_first, Some(first) if first != val) {
            return true;
        }
        let val_cnt = self.sole_by_val.get(val).copied().unwrap_or(0);
        let par_cnt = self.sole_by_parent.get(&sole_parent).copied().unwrap_or(0);
        // Query office `(val, sole_parent)` itself is in `sole_pairs`, so inclusion-exclusion adds 1.
        self.sole_total_pairs + 1 > val_cnt + par_cnt
    }
}

/// Evaluate global suite-conflict dampening and sole LOO pivotal parent across all
/// explicit-subpremise offices sharing one `(npi, resolved_site_key)` in O(N) time.
pub fn evaluate_site_suite_conflicts(
    offices: &[SiteOfficeSupport],
) -> HashMap<[u8; 16], SuiteConflictDecision> {
    if offices.len() < 2 {
        return HashMap::new();
    }
    let tenant_summary = AxisSupportSummary::build(offices, |s| s.tenants_cmp.as_str());
    let container_summary = AxisSupportSummary::build(offices, |s| s.containers.as_str());
    if tenant_summary.sup_first.is_none() && container_summary.sup_first.is_none() {
        return HashMap::new();
    }
    let mut decisions: HashMap<[u8; 16], SuiteConflictDecision> = HashMap::new();
    for office in offices {
        if !office.subpremise.has_explicit_subpremise() || office.has_exact_anchor {
            continue;
        }
        let ten = office.subpremise.tenants_cmp.as_str();
        let ctr = office.subpremise.containers.as_str();
        if office.exact_positive_parents.is_empty() {
            if tenant_summary.has_any_supported_conflict(ten)
                || container_summary.has_any_supported_conflict(ctr)
            {
                decisions.insert(
                    office.office_key,
                    SuiteConflictDecision {
                        should_dampen: true,
                        pivotal_parent_id: None,
                    },
                );
            }
        } else if office.exact_positive_parents.len() == 1 {
            let sole_parent = office.exact_positive_parents[0];
            if tenant_summary.has_independent_conflict(ten, sole_parent)
                || container_summary.has_independent_conflict(ctr, sole_parent)
            {
                decisions.insert(
                    office.office_key,
                    SuiteConflictDecision {
                        should_dampen: false,
                        pivotal_parent_id: Some(sole_parent),
                    },
                );
            }
        }
    }
    decisions
}

/// Deduplicate exact positive parent IDs for one office against the site's positive parents.
pub fn filter_exact_positive_parents(
    exact_parents: Option<&HashSet<u16>>,
    site_positive_parents: &HashSet<u16>,
) -> Vec<u16> {
    let Some(parents) = exact_parents else {
        return Vec::new();
    };
    let mut out: Vec<u16> = parents
        .iter()
        .copied()
        .filter(|pid| site_positive_parents.contains(pid))
        .collect();
    out.sort_unstable();
    out
}
