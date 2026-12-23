//! Deterministic same-site office collapse planner mirroring `api/npi_address_site_collapse.py`.

use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{OnceLock, RwLock};

const MAX_SIGNATURE_CACHE_ENTRIES: usize = 65_536;
const PARALLEL_MISS_THRESHOLD: usize = 128;
const PARALLEL_GROUP_THRESHOLD: usize = 256;

fn global_signature_cache() -> &'static RwLock<HashMap<(String, String), UnitSignature>> {
    static CACHE: OnceLock<RwLock<HashMap<(String, String), UnitSignature>>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(HashMap::with_capacity(1024)))
}

fn populate_batch_signature_cache<'a>(
    groups: &'a [SiteCollapseGroupInput],
) -> HashMap<(&'a str, &'a str), UnitSignature> {
    let mut unique_pairs: HashSet<(&'a str, &'a str)> = HashSet::new();
    for group in groups {
        for row in group
            .visible_rows
            .iter()
            .chain(group.extra_ambiguity_rows.iter())
        {
            unique_pairs.insert((row.first_line.as_str(), row.second_line.as_str()));
            for (v_l1, v_l2) in &row.deduped_line_variants {
                unique_pairs.insert((v_l1.as_str(), v_l2.as_str()));
            }
        }
    }
    let mut local_cache: HashMap<(&'a str, &'a str), UnitSignature> =
        HashMap::with_capacity(unique_pairs.len());
    let mut misses: Vec<(&'a str, &'a str)> = Vec::new();
    if let Ok(guard) = global_signature_cache().read() {
        for pair in unique_pairs {
            let lookup_key = (pair.0.to_string(), pair.1.to_string());
            if let Some(sig) = guard.get(&lookup_key) {
                local_cache.insert(pair, sig.clone());
            } else {
                misses.push(pair);
            }
        }
    } else {
        misses.extend(unique_pairs);
    }
    if misses.is_empty() {
        return local_cache;
    }
    let parsed_misses: Vec<((&'a str, &'a str), UnitSignature)> =
        if misses.len() >= PARALLEL_MISS_THRESHOLD {
            misses
                .into_par_iter()
                .map(|(l1, l2)| ((l1, l2), parse_unit_signature(l1, l2)))
                .collect()
        } else {
            misses
                .into_iter()
                .map(|(l1, l2)| ((l1, l2), parse_unit_signature(l1, l2)))
                .collect()
        };
    for (pair, sig) in &parsed_misses {
        local_cache.insert(*pair, sig.clone());
    }
    if let Ok(mut guard) = global_signature_cache().write() {
        if guard.len() + parsed_misses.len() > MAX_SIGNATURE_CACHE_ENTRIES {
            guard.clear();
        }
        if parsed_misses.len() <= MAX_SIGNATURE_CACHE_ENTRIES {
            for ((l1, l2), sig) in parsed_misses {
                guard.insert((l1.to_string(), l2.to_string()), sig);
            }
        }
    }
    local_cache
}

use super::range_scan::is_numeric_range;
use super::scan::deglue_num_token;
use super::scan::is_placeholder_unit_value;
use super::signature::{
    ascending_endpoint_suppliers, candidate_container_pair, candidate_hyphen_join,
    collect_observed_sig_tenants, compute_site_residue_flags, has_concrete_unit_parts,
    has_container_residue, has_extra_variant_container_conflict, has_hidden_extra_unit_variant,
    has_internal_container_conflict, has_leading_zero_pattern, has_pass2_container_conflict,
    has_qualifier_conflict, has_roman_container, has_unresolved_ascending_hyphen,
    is_ambiguous_range_or_compound, is_bare_unit_signature, merge_sig_qualifiers, norm_containers,
    norm_tenant_value, parse_unit_signature, qualifier_veto_keys, resolve_negative_tenants,
    tenant_family, unit_completeness_tier, ContainerKey, UnitSignature, VetoKey,
};

#[derive(Debug, Clone)]
pub struct SiteCollapseRowInput {
    pub row_index: usize,
    pub address_key: String,
    pub site_key: String,
    pub first_line: String,
    pub second_line: String,
    pub deduped_line_variants: Vec<(String, String)>,
    pub calibrated_score: Option<i64>,
    pub is_calibrated: bool,
    pub is_inferred: bool,
    /// 0 = active, 1 = unknown, 2 = inactive
    pub status_rank: u8,
    pub distinct_variant_fhir_payers: i64,
    pub srid_count: i64,
    pub source_count: i64,
    pub distinct_payer_count: i64,
    pub formatted_address_len: usize,
}

#[derive(Debug, Clone)]
pub struct SiteCollapseGroupInput {
    pub visible_rows: Vec<SiteCollapseRowInput>,
    pub extra_ambiguity_rows: Vec<SiteCollapseRowInput>,
}

#[derive(Debug, Clone)]
struct ParsedRow {
    order_pos: usize,
    row_index: usize,
    address_key: String,
    site_key: String,
    sig: UnitSignature,
    variant_sigs: Vec<UnitSignature>,
    is_bare: bool,
    calibrated_score: Option<i64>,
    is_calibrated: bool,
    is_inferred: bool,
    status_rank: u8,
    distinct_variant_fhir_payers: i64,
    srid_count: i64,
    source_count: i64,
    distinct_payer_count: i64,
    formatted_address_len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Pass1AliasKey {
    Tenant {
        family: String,
        containers: ContainerKey,
        tenant: String,
        residue: Vec<String>,
    },
    Container {
        containers: ContainerKey,
        residue: Vec<String>,
    },
    Floor {
        floors: Vec<String>,
        residue: Vec<String>,
    },
}

impl Pass1AliasKey {
    fn to_veto_key(&self) -> VetoKey {
        match self {
            Self::Tenant {
                family,
                containers,
                tenant,
                ..
            } => VetoKey::Tenant {
                family: family.clone(),
                containers: containers.clone(),
                tenant: tenant.clone(),
            },
            Self::Container {
                containers,
                residue,
            } => VetoKey::Container {
                containers: containers.clone(),
                residue: residue.clone(),
            },
            Self::Floor { floors, residue } => VetoKey::Floor {
                floors: floors.clone(),
                residue: residue.clone(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Pass1EffectiveKey {
    Plain(Pass1AliasKey),
    Qualified {
        alias: Pass1AliasKey,
        floors: Vec<String>,
        wings: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum NonBareKeyKind {
    Alias(Pass1AliasKey),
    Raw(String),
}

struct SiteAliasIndex {
    positive_tenants_by_key: BTreeMap<(String, ContainerKey, String), Vec<usize>>,
    positive_pair_suppliers_by_key: BTreeMap<(String, String), Vec<usize>>,
    all_tenants_by_container: BTreeMap<ContainerKey, BTreeSet<String>>,
    containers_by_tenant: HashMap<String, Vec<ContainerKey>>,
    container_by_pair: BTreeMap<(String, String), ContainerKey>,
    all_containers_by_pair: BTreeMap<(String, String), BTreeSet<ContainerKey>>,
    all_contained_tenants: BTreeSet<String>,
    all_multi_container_members: BTreeSet<(String, String)>,
    observed_tenants: BTreeSet<String>,
    container_residue_tenants: BTreeSet<String>,
    ascending_endpoint_suppliers: BTreeMap<(ContainerKey, String), BTreeSet<String>>,
    uncontained_shorthand_prefixes_by_tenant: BTreeMap<String, BTreeSet<String>>,
    bare_tenants: BTreeSet<String>,
    extra_non_bare_containers: Vec<ContainerKey>,
    allow_shorthand_rewrites: bool,
}

struct SiteFilterContext {
    parsed_rows: Vec<ParsedRow>,
    site_index: SiteAliasIndex,
    site_containers: BTreeSet<ContainerKey>,
    is_site_ambiguous: bool,
    ambiguous_floor_aliases: BTreeSet<VetoKey>,
    ambiguous_wing_aliases: BTreeSet<VetoKey>,
    has_site_qualifier_residue: bool,
    has_site_container_residue: bool,
}

fn residue_supplier_scope() -> ContainerKey {
    vec![("_residue".to_string(), String::new())]
}

#[inline]
fn can_merge_status(target_rank: u8, source_rank: u8) -> bool {
    if target_rank == 2 || source_rank == 2 {
        target_rank == source_rank
    } else {
        true
    }
}

#[inline]
fn can_symmetrically_merge_status(first_rank: u8, second_rank: u8) -> bool {
    if first_rank == 2 || second_rank == 2 {
        first_rank == second_rank
    } else {
        true
    }
}

#[inline]
fn is_score_compatible(first: &ParsedRow, second: &ParsedRow) -> bool {
    first.is_calibrated
        && second.is_calibrated
        && first.calibrated_score.is_some()
        && first.is_inferred == second.is_inferred
        && first.calibrated_score == second.calibrated_score
}

fn is_qualifier_compatible(first: &ParsedRow, second: &ParsedRow) -> bool {
    if !first.sig.floors.is_empty()
        && !second.sig.floors.is_empty()
        && first.sig.floors != second.sig.floors
    {
        return false;
    }
    if !first.sig.wings.is_empty()
        && !second.sig.wings.is_empty()
        && first.sig.wings != second.sig.wings
    {
        return false;
    }
    if first.variant_sigs.len() == 1 && second.variant_sigs.len() == 1 {
        return true;
    }
    !has_extra_variant_container_conflict(
        &first.sig,
        &first.variant_sigs,
        &second.sig,
        &second.variant_sigs,
    )
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WinnerSortKey<'a> {
    uncalibrated: u8,
    neg_score: i64,
    neg_completeness: i64,
    status_rank: u8,
    hygiene_penalty: i64,
    has_hyphen_tenant: u8,
    is_padded: u8,
    is_roman: u8,
    neg_fhir_payers: i64,
    neg_srid_count: i64,
    neg_source_count: i64,
    neg_payer_count: i64,
    not_ste: u8,
    formatted_len: usize,
    address_key: &'a str,
}

fn winner_sort_key(parsed: &ParsedRow) -> WinnerSortKey<'_> {
    let primary_prefix = parsed.sig.tenants.first().map_or("", |(p, _)| p.as_str());
    let primary_val = parsed.sig.tenants.first().map_or("", |(_, v)| v.as_str());
    let is_padded = !primary_val.is_empty() && has_leading_zero_pattern(primary_val);
    let is_roman = has_roman_container(&parsed.sig);
    WinnerSortKey {
        uncalibrated: u8::from(!parsed.is_calibrated),
        neg_score: -parsed.calibrated_score.unwrap_or(-1),
        neg_completeness: -unit_completeness_tier(parsed.is_bare, &parsed.sig),
        status_rank: parsed.status_rank,
        hygiene_penalty: parsed.sig.hygiene_penalty,
        has_hyphen_tenant: u8::from(primary_val.contains('-')),
        is_padded: u8::from(is_padded),
        is_roman: u8::from(is_roman),
        neg_fhir_payers: -parsed.distinct_variant_fhir_payers,
        neg_srid_count: -parsed.srid_count,
        neg_source_count: -parsed.source_count,
        neg_payer_count: -parsed.distinct_payer_count,
        not_ste: u8::from(primary_prefix != "ste"),
        formatted_len: parsed.formatted_address_len,
        address_key: &parsed.address_key,
    }
}

fn parse_cached_signature(
    cache: &HashMap<(&str, &str), UnitSignature>,
    first_line: &str,
    second_line: &str,
) -> UnitSignature {
    if let Some(cached) = cache.get(&(first_line, second_line)) {
        return cached.clone();
    }
    parse_unit_signature(first_line, second_line)
}

fn parse_site_row(
    order_pos: usize,
    input: &SiteCollapseRowInput,
    cache: &HashMap<(&str, &str), UnitSignature>,
) -> ParsedRow {
    let base_sig = parse_cached_signature(cache, &input.first_line, &input.second_line);
    let (sig, variant_sigs) = if input.deduped_line_variants.is_empty() {
        let vs = vec![base_sig.clone()];
        (base_sig, vs)
    } else {
        let extra_sigs: Vec<UnitSignature> = input
            .deduped_line_variants
            .iter()
            .map(|(v_l1, v_l2)| parse_cached_signature(cache, v_l1, v_l2))
            .collect();
        let merged = merge_sig_qualifiers(&base_sig, &extra_sigs);
        let mut all_vs = Vec::with_capacity(1 + extra_sigs.len());
        all_vs.push(base_sig);
        all_vs.extend(extra_sigs);
        (merged, all_vs)
    };
    let is_bare = is_bare_unit_signature(&input.address_key, &input.site_key, &sig);
    ParsedRow {
        order_pos,
        row_index: input.row_index,
        address_key: input.address_key.clone(),
        site_key: input.site_key.clone(),
        sig,
        variant_sigs,
        is_bare,
        calibrated_score: input.calibrated_score,
        is_calibrated: input.is_calibrated,
        is_inferred: input.is_inferred,
        status_rank: input.status_rank,
        distinct_variant_fhir_payers: input.distinct_variant_fhir_payers,
        srid_count: input.srid_count,
        source_count: input.source_count,
        distinct_payer_count: input.distinct_payer_count,
        formatted_address_len: input.formatted_address_len,
    }
}

fn all_row_sigs(parsed: &ParsedRow) -> Vec<&UnitSignature> {
    if parsed.variant_sigs.len() == 1 {
        vec![&parsed.variant_sigs[0]]
    } else {
        let mut out: Vec<&UnitSignature> = parsed.variant_sigs.iter().collect();
        out.push(&parsed.sig);
        out
    }
}

fn has_other_ascending_supplier(
    site_index: &SiteAliasIndex,
    container_key: &ContainerKey,
    tval: &str,
    self_token: &str,
) -> bool {
    if site_index.ascending_endpoint_suppliers.is_empty() {
        return false;
    }
    if let Some(suppliers) = site_index
        .ascending_endpoint_suppliers
        .get(&(container_key.clone(), tval.to_string()))
        && (suppliers.len() > 1 || !suppliers.contains(self_token))
    {
        return true;
    }
    site_index
        .ascending_endpoint_suppliers
        .get(&(residue_supplier_scope(), tval.to_string()))
        .is_some_and(|suppliers| suppliers.len() > 1 || !suppliers.contains(self_token))
}

fn has_compatible_positive_supplier(
    parsed: &ParsedRow,
    supplier_indices: &[usize],
    visible_rows: &[ParsedRow],
) -> bool {
    supplier_indices.iter().any(|&s_idx| {
        let supplier = &visible_rows[s_idx];
        is_score_compatible(parsed, supplier)
            && is_qualifier_compatible(parsed, supplier)
            && can_symmetrically_merge_status(parsed.status_rank, supplier.status_rank)
    })
}

fn guarded_hyphen_target(
    parsed: &ParsedRow,
    site_index: &SiteAliasIndex,
    visible_rows: &[ParsedRow],
) -> Option<String> {
    if !site_index.allow_shorthand_rewrites
        || parsed.sig.has_pmb
        || !parsed.sig.other_parts.is_empty()
        || parsed.sig.tenants.len() != 1
    {
        return None;
    }
    let (norm_left, norm_right, joined) =
        candidate_hyphen_join(&parsed.sig.tenants[0].1, parsed.sig.has_compound_sep)?;
    let self_token = format!("{norm_left}-{norm_right}");
    let family = tenant_family(&parsed.sig.tenants[0].0).to_string();
    let container_key = norm_containers(&parsed.sig);
    let positive_suppliers = site_index
        .positive_tenants_by_key
        .get(&(family, container_key.clone(), joined.clone()))
        .map_or(&[][..], Vec::as_slice);
    let all_siblings = site_index.all_tenants_by_container.get(&container_key);
    let residue_tenants = &site_index.container_residue_tenants;
    let in_sibs = |v: &str| all_siblings.is_some_and(|s| s.contains(v));
    if !has_compatible_positive_supplier(parsed, positive_suppliers, visible_rows)
        || in_sibs(&norm_left)
        || in_sibs(&norm_right)
        || (!residue_tenants.is_empty()
            && (residue_tenants.contains(&norm_left) || residue_tenants.contains(&norm_right)))
        || has_other_ascending_supplier(site_index, &container_key, &norm_left, &self_token)
        || has_other_ascending_supplier(site_index, &container_key, &norm_right, &self_token)
    {
        return None;
    }
    Some(joined)
}

fn match_guarded_container_pair(
    parsed: &ParsedRow,
    raw_val: &str,
    has_compound_sep: bool,
    site_index: &SiteAliasIndex,
    visible_rows: &[ParsedRow],
    expected_prefix: Option<&str>,
) -> Option<(ContainerKey, String)> {
    if has_compound_sep {
        return None;
    }
    if let Some((left, right)) = raw_val.split_once('-')
        && !left.is_empty()
        && !right.is_empty()
        && left.bytes().all(|b| b.is_ascii_digit())
        && right.bytes().all(|b| b.is_ascii_digit())
    {
        if is_numeric_range(left, right) {
            return None;
        }
        let norm_left = norm_tenant_value(left);
        let norm_right = norm_tenant_value(right);
        let self_token = format!("{norm_left}-{norm_right}");
        let empty_ck: ContainerKey = Vec::new();
        if site_index.bare_tenants.contains(&norm_left)
            || site_index.bare_tenants.contains(&norm_right)
            || has_other_ascending_supplier(site_index, &empty_ck, &norm_left, &self_token)
            || has_other_ascending_supplier(site_index, &empty_ck, &norm_right, &self_token)
        {
            return None;
        }
    }
    let cand_pair = candidate_container_pair(raw_val, has_compound_sep)?;
    let matched_container = site_index.container_by_pair.get(&cand_pair)?;
    if expected_prefix.is_some_and(|exp| matched_container[0].0 != exp) {
        return None;
    }
    let suppliers = site_index
        .positive_pair_suppliers_by_key
        .get(&cand_pair)
        .map_or(&[][..], Vec::as_slice);
    if has_compatible_positive_supplier(parsed, suppliers, visible_rows) {
        Some((matched_container.clone(), cand_pair.1))
    } else {
        None
    }
}

fn resolve_tenant_rewrite(
    parsed: &ParsedRow,
    family: &str,
    container_key: ContainerKey,
    raw_tenant_val: String,
    site_index: &SiteAliasIndex,
    visible_rows: &[ParsedRow],
) -> (ContainerKey, String) {
    let sig = &parsed.sig;
    let hyphen_target = guarded_hyphen_target(parsed, site_index, visible_rows);
    let hyphen_cand = candidate_hyphen_join(&sig.tenants[0].1, sig.has_compound_sep);
    let all_siblings = site_index.all_tenants_by_container.get(&container_key);
    let in_sibs = |v: &str| all_siblings.is_some_and(|s| s.contains(v));
    let residue_tenants = &site_index.container_residue_tenants;
    let has_any_hyphen = hyphen_target.is_some()
        || (site_index.allow_shorthand_rewrites
            && hyphen_cand.as_ref().is_some_and(|(l, r, j)| {
                let tok = format!("{l}-{r}");
                in_sibs(j)
                    && !in_sibs(l)
                    && !in_sibs(r)
                    && !(!residue_tenants.is_empty()
                        && (residue_tenants.contains(l) || residue_tenants.contains(r)))
                    && !has_other_ascending_supplier(site_index, &container_key, l, &tok)
                    && !has_other_ascending_supplier(site_index, &container_key, r, &tok)
            }));
    let is_bare_commercial = container_key.is_empty() && family == "commercial";
    let matched_pair = if is_bare_commercial {
        match_guarded_container_pair(
            parsed,
            &raw_tenant_val,
            sig.has_compound_sep,
            site_index,
            visible_rows,
            None,
        )
    } else {
        None
    };
    let pair_cand = if is_bare_commercial {
        candidate_container_pair(&raw_tenant_val, sig.has_compound_sep)
    } else {
        None
    };
    let has_any_pair = matched_pair.is_some()
        || pair_cand
            .as_ref()
            .is_some_and(|p| site_index.all_containers_by_pair.contains_key(p));
    let has_literal_contained =
        container_key.is_empty() && site_index.all_contained_tenants.contains(&raw_tenant_val);
    if (has_any_hyphen && has_any_pair)
        || (has_literal_contained && (hyphen_target.is_some() || matched_pair.is_some()))
    {
        return (container_key, raw_tenant_val);
    }
    if let Some(target) = hyphen_target {
        return (container_key, target);
    }
    if let Some(pair) = matched_pair {
        return pair;
    }
    (container_key, raw_tenant_val)
}

fn pass1_alias_key(
    parsed: &ParsedRow,
    site_index: &SiteAliasIndex,
    visible_rows: &[ParsedRow],
    allow_sibling_rewrites: bool,
) -> Option<Pass1AliasKey> {
    let sig = &parsed.sig;
    if parsed.is_bare
        || sig.is_placeholder_unit
        || sig.has_pmb
        || !sig.other_parts.is_empty()
        || sig.has_conflicting_residue
        || is_ambiguous_range_or_compound(sig)
    {
        return None;
    }
    let can_rewrite = allow_sibling_rewrites && sig.residue.is_empty();
    if sig.tenants.len() == 1 {
        let family = tenant_family(&sig.tenants[0].0).to_string();
        let container_key = norm_containers(sig);
        let raw_tenant_val = norm_tenant_value(&sig.tenants[0].1);
        let (resolved_ckey, resolved_tval) = if can_rewrite {
            resolve_tenant_rewrite(
                parsed,
                &family,
                container_key,
                raw_tenant_val,
                site_index,
                visible_rows,
            )
        } else {
            (container_key, raw_tenant_val)
        };
        return Some(Pass1AliasKey::Tenant {
            family,
            containers: resolved_ckey,
            tenant: resolved_tval,
            residue: sig.residue.clone(),
        });
    }
    if sig.tenants.is_empty()
        && sig.containers.len() == 1
        && sig.floors.is_empty()
        && sig.wings.is_empty()
    {
        let raw_cval = &sig.containers[0].1;
        let norm_ckey = norm_containers(sig);
        if can_rewrite
            && raw_cval.contains('-')
            && !site_index.all_tenants_by_container.contains_key(&norm_ckey)
            && !site_index
                .all_multi_container_members
                .contains(&norm_ckey[0])
            && let Some((matched_ck, matched_tv)) = match_guarded_container_pair(
                parsed,
                raw_cval,
                sig.has_compound_sep,
                site_index,
                visible_rows,
                Some(&sig.containers[0].0),
            )
        {
            return Some(Pass1AliasKey::Tenant {
                family: "commercial".to_string(),
                containers: matched_ck,
                tenant: matched_tv,
                residue: sig.residue.clone(),
            });
        }
        return Some(Pass1AliasKey::Container {
            containers: norm_ckey,
            residue: sig.residue.clone(),
        });
    }
    if sig.tenants.is_empty()
        && sig.containers.is_empty()
        && !sig.floors.is_empty()
        && sig.wings.is_empty()
    {
        return Some(Pass1AliasKey::Floor {
            floors: sig.floors.clone(),
            residue: sig.residue.clone(),
        });
    }
    None
}

struct NegativeIndexAccum {
    all_tenants_by_container: BTreeMap<ContainerKey, BTreeSet<String>>,
    all_container_sets_by_pair: BTreeMap<(String, String), BTreeSet<ContainerKey>>,
    all_contained_tenants: BTreeSet<String>,
    all_multi_container_members: BTreeSet<(String, String)>,
    container_residue_tenants: BTreeSet<String>,
    ascending_endpoint_suppliers: BTreeMap<(ContainerKey, String), BTreeSet<String>>,
    shorthand_prefixes_by_tenant: BTreeMap<String, BTreeSet<String>>,
    bare_tenants: BTreeSet<String>,
    observed_tenants: BTreeSet<String>,
}

fn record_negative_sig_evidence(
    sig: &UnitSignature,
    accum: &mut NegativeIndexAccum,
    force_container_residue: bool,
) {
    if sig.has_pmb {
        return;
    }
    let ckey = norm_containers(sig);
    if ckey.len() > 1 {
        for entry in &ckey {
            accum.all_multi_container_members.insert(entry.clone());
        }
    }
    let tenants: Vec<(String, String)> = if sig.unparsed_tenants.is_empty() {
        sig.tenants.clone()
    } else {
        sig.tenants
            .iter()
            .chain(sig.unparsed_tenants.iter())
            .cloned()
            .collect()
    };
    if tenants.is_empty() {
        return;
    }
    let has_c_residue = force_container_residue || has_container_residue(sig);
    let expanded_tenants = if tenants.len() == 1 && !tenants[0].1.contains(['-', '/', '&']) && {
        let l = tenants[0].1.to_ascii_lowercase();
        !(l.starts_with("no") || l.starts_with("num") || l.starts_with("nbr"))
    } {
        let norm_single = norm_tenant_value(&tenants[0].1);
        if !norm_single.is_empty() && !is_placeholder_unit_value(&norm_single) {
            vec![(tenants[0].0.clone(), norm_single)]
        } else {
            Vec::new()
        }
    } else {
        let resolved = resolve_negative_tenants(&tenants, &accum.observed_tenants, false);
        let is_compound_src = sig.has_compound_sep
            || sig.has_unparsed_multi_unit
            || is_ambiguous_range_or_compound(sig);
        for (t_prefix, endpoint_val, supplier) in
            ascending_endpoint_suppliers(&tenants, is_compound_src)
        {
            accum
                .ascending_endpoint_suppliers
                .entry((ckey.clone(), endpoint_val.clone()))
                .or_default()
                .insert(supplier.clone());
            if has_c_residue {
                accum
                    .ascending_endpoint_suppliers
                    .entry((residue_supplier_scope(), endpoint_val.clone()))
                    .or_default()
                    .insert(supplier.clone());
            }
            if ckey.len() > 1 {
                for single in &ckey {
                    accum
                        .ascending_endpoint_suppliers
                        .entry((vec![single.clone()], endpoint_val.clone()))
                        .or_default()
                        .insert(supplier.clone());
                }
            }
            if !ckey.is_empty() && tenant_family(&t_prefix) == "commercial" {
                for (_, c_val) in &ckey {
                    accum
                        .all_container_sets_by_pair
                        .entry((c_val.clone(), endpoint_val.clone()))
                        .or_default()
                        .insert(ckey.clone());
                }
            }
        }
        resolved
    };
    if has_c_residue {
        for (_, tval) in &expanded_tenants {
            accum.container_residue_tenants.insert(tval.clone());
        }
    }
    for (t_prefix, tval) in expanded_tenants {
        accum
            .all_tenants_by_container
            .entry(ckey.clone())
            .or_default()
            .insert(tval.clone());
        if ckey.is_empty() {
            accum.bare_tenants.insert(tval.clone());
            if tenant_family(&t_prefix) == "commercial"
                && let Some((c_pfx, t_rhs)) = candidate_container_pair(&tval, false)
            {
                accum
                    .shorthand_prefixes_by_tenant
                    .entry(t_rhs)
                    .or_default()
                    .insert(c_pfx);
            }
            continue;
        }
        accum.all_contained_tenants.insert(tval.clone());
        if ckey.len() > 1 {
            for single in &ckey {
                accum
                    .all_tenants_by_container
                    .entry(vec![single.clone()])
                    .or_default()
                    .insert(tval.clone());
            }
        }
        if tenant_family(&t_prefix) == "commercial" {
            for (_, c_val) in &ckey {
                accum
                    .all_container_sets_by_pair
                    .entry((c_val.clone(), tval.clone()))
                    .or_default()
                    .insert(ckey.clone());
            }
        }
    }
}

fn build_site_alias_index(
    visible_rows: &[ParsedRow],
    extra_rows: &[ParsedRow],
    allow_container_pair_rewrites: bool,
    allow_shorthand_rewrites: bool,
) -> SiteAliasIndex {
    let sig_groups: Vec<Vec<&UnitSignature>> = visible_rows
        .iter()
        .chain(extra_rows.iter())
        .map(all_row_sigs)
        .collect();
    let observed_tenants = collect_observed_sig_tenants(&sig_groups);
    let mut accum = NegativeIndexAccum {
        all_tenants_by_container: BTreeMap::new(),
        all_container_sets_by_pair: BTreeMap::new(),
        all_contained_tenants: BTreeSet::new(),
        all_multi_container_members: BTreeSet::new(),
        container_residue_tenants: BTreeSet::new(),
        ascending_endpoint_suppliers: BTreeMap::new(),
        shorthand_prefixes_by_tenant: BTreeMap::new(),
        bare_tenants: BTreeSet::new(),
        observed_tenants,
    };
    for parsed in visible_rows.iter().chain(extra_rows.iter()) {
        let row_has_c_residue = parsed
            .variant_sigs
            .iter()
            .any(|vs| !vs.has_pmb && has_container_residue(vs));
        for vs in all_row_sigs(parsed) {
            record_negative_sig_evidence(vs, &mut accum, row_has_c_residue);
        }
    }
    let mut positive_tenants_by_key: BTreeMap<(String, ContainerKey, String), Vec<usize>> =
        BTreeMap::new();
    let mut positive_pair_suppliers_by_key: BTreeMap<(String, String), Vec<usize>> =
        BTreeMap::new();
    let mut container_sets_by_pair: BTreeMap<(String, String), BTreeSet<ContainerKey>> =
        BTreeMap::new();
    for (idx, parsed) in visible_rows.iter().enumerate() {
        if parsed.sig.tenants.len() != 1
            || parsed.sig.has_pmb
            || !parsed.sig.other_parts.is_empty()
            || parsed.sig.is_placeholder_unit
            || !parsed.sig.residue.is_empty()
            || parsed.sig.has_conflicting_residue
        {
            continue;
        }
        let fam = tenant_family(&parsed.sig.tenants[0].0).to_string();
        let ckey = norm_containers(&parsed.sig);
        let tval = norm_tenant_value(&parsed.sig.tenants[0].1);
        positive_tenants_by_key
            .entry((fam.clone(), ckey.clone(), tval.clone()))
            .or_default()
            .push(idx);
        if ckey.len() == 1 && fam == "commercial" {
            let pair_key = (ckey[0].1.clone(), tval);
            container_sets_by_pair
                .entry(pair_key.clone())
                .or_default()
                .insert(ckey);
            positive_pair_suppliers_by_key
                .entry(pair_key)
                .or_default()
                .push(idx);
        }
    }
    let container_by_pair = if allow_container_pair_rewrites {
        container_sets_by_pair
            .into_iter()
            .filter_map(|(pair, ckeys)| {
                if ckeys.len() == 1
                    && accum
                        .all_container_sets_by_pair
                        .get(&pair)
                        .is_some_and(|all| all.len() == 1)
                {
                    Some((pair, ckeys.into_iter().next().expect("len 1")))
                } else {
                    None
                }
            })
            .collect()
    } else {
        BTreeMap::new()
    };
    let extra_non_bare_containers: Vec<ContainerKey> = extra_rows
        .iter()
        .filter(|r| !r.is_bare)
        .flat_map(|r| all_row_sigs(r).into_iter().map(norm_containers))
        .collect();
    let mut containers_by_tenant: HashMap<String, Vec<ContainerKey>> = HashMap::new();
    for (ckey, tvals) in &accum.all_tenants_by_container {
        if ckey.is_empty() {
            continue;
        }
        for tval in tvals {
            containers_by_tenant
                .entry(tval.clone())
                .or_default()
                .push(ckey.clone());
        }
    }
    SiteAliasIndex {
        positive_tenants_by_key,
        positive_pair_suppliers_by_key,
        all_tenants_by_container: accum.all_tenants_by_container,
        containers_by_tenant,
        container_by_pair,
        all_containers_by_pair: accum.all_container_sets_by_pair,
        all_contained_tenants: accum.all_contained_tenants,
        all_multi_container_members: accum.all_multi_container_members,
        observed_tenants: accum.observed_tenants,
        container_residue_tenants: accum.container_residue_tenants,
        ascending_endpoint_suppliers: accum.ascending_endpoint_suppliers,
        uncontained_shorthand_prefixes_by_tenant: accum.shorthand_prefixes_by_tenant,
        bare_tenants: accum.bare_tenants,
        extra_non_bare_containers,
        allow_shorthand_rewrites,
    }
}

fn projected_container_scopes_for_tenant(
    v_ckey: &ContainerKey,
    tenant: &str,
    site_index: &SiteAliasIndex,
) -> Vec<ContainerKey> {
    if v_ckey.is_empty() {
        let mut out = vec![Vec::new()];
        if let Some(ckeys) = site_index.containers_by_tenant.get(tenant) {
            out.extend(ckeys.iter().cloned());
        }
        return out;
    }
    let mut scopes = vec![v_ckey.clone()];
    if v_ckey.len() > 1 {
        for single in v_ckey {
            scopes.push(vec![single.clone()]);
        }
    }
    scopes.push(Vec::new());
    scopes
}

fn append_veto_variants(
    veto_key: VetoKey,
    site_containers: &BTreeSet<ContainerKey>,
    site_index: &SiteAliasIndex,
    check_keys: &mut Vec<VetoKey>,
) {
    let mut push_unique = |k: VetoKey| {
        if !check_keys.contains(&k) {
            check_keys.push(k);
        }
    };
    push_unique(veto_key.clone());
    let VetoKey::Tenant {
        family: fam,
        containers: ckey,
        tenant: tval,
    } = veto_key
    else {
        return;
    };
    if !ckey.is_empty() && site_containers.len() == 1 {
        push_unique(VetoKey::Tenant {
            family: fam.clone(),
            containers: Vec::new(),
            tenant: tval.clone(),
        });
    }
    let deglued = norm_tenant_value(&deglue_num_token(&tval));
    if !deglued.is_empty() && deglued != tval {
        push_unique(VetoKey::Tenant {
            family: fam.clone(),
            containers: ckey.clone(),
            tenant: deglued.clone(),
        });
        if !ckey.is_empty() && site_containers.len() == 1 {
            push_unique(VetoKey::Tenant {
                family: fam.clone(),
                containers: Vec::new(),
                tenant: deglued.clone(),
            });
        }
    }
    let probe_val = if deglued.is_empty() { &tval } else { &deglued };
    if let Some((h0, h1, h2)) = candidate_hyphen_join(probe_val, false) {
        let residue_tenants = &site_index.container_residue_tenants;
        for scope in projected_container_scopes_for_tenant(&ckey, &h2, site_index) {
            let all_sibs = site_index.all_tenants_by_container.get(&scope);
            let in_sibs = |v: &str| all_sibs.is_some_and(|s| s.contains(v));
            if !in_sibs(&h2)
                || in_sibs(&h0)
                || in_sibs(&h1)
                || residue_tenants.contains(&h0)
                || residue_tenants.contains(&h1)
            {
                continue;
            }
            push_unique(VetoKey::Tenant {
                family: fam.clone(),
                containers: scope.clone(),
                tenant: h2.clone(),
            });
            if !scope.is_empty() && site_containers.len() == 1 {
                push_unique(VetoKey::Tenant {
                    family: fam.clone(),
                    containers: Vec::new(),
                    tenant: h2.clone(),
                });
            }
        }
    }
    if fam == "commercial"
        && ckey.is_empty()
        && let Some(p_cand) = candidate_container_pair(probe_val, false)
        && let Some(target_ckeys) = site_index.all_containers_by_pair.get(&p_cand)
    {
        for target_ckey in target_ckeys {
            push_unique(VetoKey::Tenant {
                family: fam.clone(),
                containers: target_ckey.clone(),
                tenant: p_cand.1.clone(),
            });
        }
    }
}

fn is_ambiguous_mixed_container_variant(
    parsed: &ParsedRow,
    alias_key: &Pass1AliasKey,
    site_ctx: &SiteFilterContext,
    allow_sibling_rewrites: bool,
) -> bool {
    let distinct_containers: BTreeSet<ContainerKey> =
        parsed.variant_sigs.iter().map(norm_containers).collect();
    if distinct_containers.len() <= 1 {
        return false;
    }
    let Pass1AliasKey::Tenant { family, tenant, .. } = alias_key else {
        return true;
    };
    if !allow_sibling_rewrites
        || site_ctx.site_containers.len() != 1
        || site_ctx.has_site_container_residue
    {
        return true;
    }
    let sole_container = site_ctx.site_containers.iter().next().expect("len 1");
    let sole_val = if sole_container.len() == 1 {
        Some(sole_container[0].1.as_str())
    } else {
        None
    };
    if family != "commercial" {
        return false;
    }
    if let Some(pair) = candidate_container_pair(tenant, parsed.sig.has_compound_sep)
        && site_ctx
            .site_index
            .all_containers_by_pair
            .contains_key(&pair)
    {
        return true;
    }
    sole_val.is_some_and(|sv| {
        site_ctx
            .site_index
            .uncontained_shorthand_prefixes_by_tenant
            .get(tenant)
            .is_some_and(|prefixes| prefixes.iter().any(|p| p != sv))
    })
}

fn ambiguity_check_keys(
    parsed: &ParsedRow,
    alias_key: &Pass1AliasKey,
    site_ctx: &SiteFilterContext,
    allow_sibling_rewrites: bool,
) -> Vec<VetoKey> {
    let mut candidate_keys = vec![alias_key.clone()];
    if !allow_sibling_rewrites
        && let Some(rewritten) =
            pass1_alias_key(parsed, &site_ctx.site_index, &site_ctx.parsed_rows, true)
        && rewritten != *alias_key
    {
        candidate_keys.push(rewritten);
    }
    let mut check_keys = Vec::new();
    for cand in candidate_keys {
        append_veto_variants(
            cand.to_veto_key(),
            &site_ctx.site_containers,
            &site_ctx.site_index,
            &mut check_keys,
        );
    }
    check_keys
}

fn resolve_pass1_effective_key(
    parsed: &ParsedRow,
    alias_key: Pass1AliasKey,
    site_ctx: &SiteFilterContext,
    allow_sibling_rewrites: bool,
) -> Option<Pass1EffectiveKey> {
    let (is_explicit_floor_amb, is_explicit_wing_amb) = if site_ctx
        .ambiguous_floor_aliases
        .is_empty()
        && site_ctx.ambiguous_wing_aliases.is_empty()
    {
        (false, false)
    } else {
        let check_keys = ambiguity_check_keys(parsed, &alias_key, site_ctx, allow_sibling_rewrites);
        (
            check_keys
                .iter()
                .any(|k| site_ctx.ambiguous_floor_aliases.contains(k)),
            check_keys
                .iter()
                .any(|k| site_ctx.ambiguous_wing_aliases.contains(k)),
        )
    };
    if (is_explicit_floor_amb && parsed.sig.floors.is_empty())
        || (is_explicit_wing_amb && parsed.sig.wings.is_empty())
    {
        return None;
    }
    if !allow_sibling_rewrites {
        if parsed.variant_sigs.len() > 1 {
            let distinct_fl: BTreeSet<&Vec<String>> =
                parsed.variant_sigs.iter().map(|vs| &vs.floors).collect();
            let distinct_wg: BTreeSet<&Vec<String>> =
                parsed.variant_sigs.iter().map(|vs| &vs.wings).collect();
            if distinct_fl.len() > 1 || distinct_wg.len() > 1 {
                return None;
            }
        }
        return Some(Pass1EffectiveKey::Qualified {
            alias: alias_key,
            floors: parsed.sig.floors.clone(),
            wings: parsed.sig.wings.clone(),
        });
    }
    let is_floor_amb = site_ctx.has_site_qualifier_residue || is_explicit_floor_amb;
    let is_wing_amb = site_ctx.has_site_qualifier_residue || is_explicit_wing_amb;
    if !(is_floor_amb || is_wing_amb) {
        return Some(Pass1EffectiveKey::Plain(alias_key));
    }
    let has_mixed_floors = is_floor_amb
        && parsed
            .variant_sigs
            .iter()
            .map(|vs| &vs.floors)
            .collect::<BTreeSet<_>>()
            .len()
            > 1;
    let has_mixed_wings = is_wing_amb
        && parsed
            .variant_sigs
            .iter()
            .map(|vs| &vs.wings)
            .collect::<BTreeSet<_>>()
            .len()
            > 1;
    if has_mixed_floors || has_mixed_wings {
        return None;
    }
    Some(Pass1EffectiveKey::Qualified {
        alias: alias_key,
        floors: if is_floor_amb {
            parsed.sig.floors.clone()
        } else {
            Vec::new()
        },
        wings: if is_wing_amb {
            parsed.sig.wings.clone()
        } else {
            Vec::new()
        },
    })
}

fn build_pass1_clusters(
    site_ctx: &SiteFilterContext,
    allow_sibling_rewrites: bool,
) -> Vec<Vec<usize>> {
    let mut clusters: Vec<Vec<usize>> = Vec::new();
    let mut cluster_indices_by_alias: BTreeMap<Pass1EffectiveKey, Vec<usize>> = BTreeMap::new();
    for (p_idx, parsed) in site_ctx.parsed_rows.iter().enumerate() {
        let Some(alias_key) = pass1_alias_key(
            parsed,
            &site_ctx.site_index,
            &site_ctx.parsed_rows,
            allow_sibling_rewrites,
        ) else {
            clusters.push(vec![p_idx]);
            continue;
        };
        if is_ambiguous_mixed_container_variant(
            parsed,
            &alias_key,
            site_ctx,
            allow_sibling_rewrites,
        ) {
            clusters.push(vec![p_idx]);
            continue;
        }
        let Some(effective_key) =
            resolve_pass1_effective_key(parsed, alias_key, site_ctx, allow_sibling_rewrites)
        else {
            clusters.push(vec![p_idx]);
            continue;
        };
        let mut is_placed = false;
        if let Some(c_indices) = cluster_indices_by_alias.get(&effective_key) {
            for &c_idx in c_indices {
                let anchor = &site_ctx.parsed_rows[clusters[c_idx][0]];
                if is_score_compatible(anchor, parsed)
                    && can_symmetrically_merge_status(anchor.status_rank, parsed.status_rank)
                    && clusters[c_idx]
                        .iter()
                        .all(|&e_idx| is_qualifier_compatible(&site_ctx.parsed_rows[e_idx], parsed))
                {
                    clusters[c_idx].push(p_idx);
                    is_placed = true;
                    break;
                }
            }
        }
        if !is_placed {
            cluster_indices_by_alias
                .entry(effective_key)
                .or_default()
                .push(clusters.len());
            clusters.push(vec![p_idx]);
        }
    }
    split_status_mixed_alias_clusters(clusters, &site_ctx.parsed_rows)
}

fn sort_cluster_members(members: &mut [usize], rows: &[ParsedRow]) {
    members.sort_by(|&a, &b| {
        winner_sort_key(&rows[a])
            .cmp(&winner_sort_key(&rows[b]))
            .then_with(|| rows[a].order_pos.cmp(&rows[b].order_pos))
    });
}

fn split_status_mixed_alias_clusters(
    clusters: Vec<Vec<usize>>,
    rows: &[ParsedRow],
) -> Vec<Vec<usize>> {
    let mut refined: Vec<Vec<usize>> = Vec::with_capacity(clusters.len());
    for mut cluster in clusters {
        if cluster.len() <= 1 {
            refined.push(cluster);
            continue;
        }
        sort_cluster_members(&mut cluster, rows);
        let winner_idx = cluster[0];
        let winner_status = rows[winner_idx].status_rank;
        let mut kept = vec![winner_idx];
        let mut split = Vec::new();
        for &m_idx in &cluster[1..] {
            if can_merge_status(winner_status, rows[m_idx].status_rank) {
                kept.push(m_idx);
            } else {
                split.push(m_idx);
            }
        }
        refined.push(kept);
        if !split.is_empty() {
            refined.push(split);
        }
    }
    refined
}

struct Pass2State<'a> {
    rows: &'a [ParsedRow],
    clusters: Vec<Vec<usize>>,
    reps: Vec<usize>,
    floors_by_cluster: Vec<BTreeSet<String>>,
    wings_by_cluster: Vec<BTreeSet<String>>,
    containers_by_cluster: Vec<BTreeSet<ContainerKey>>,
    ambiguous_by_cluster: Vec<bool>,
    residues_by_cluster: Vec<bool>,
    absorbed_indices: BTreeSet<usize>,
    site_containers: &'a BTreeSet<ContainerKey>,
    site_index: &'a SiteAliasIndex,
    ambiguous_floor_aliases: &'a BTreeSet<VetoKey>,
    ambiguous_wing_aliases: &'a BTreeSet<VetoKey>,
    has_site_qualifier_residue: bool,
    has_site_container_residue: bool,
    is_site_ambiguous: bool,
}

fn can_absorb_state(state: &Pass2State<'_>, target_idx: usize, src_idx: usize) -> bool {
    let target = &state.rows[state.reps[target_idx]];
    let src = &state.rows[state.reps[src_idx]];
    if target.sig.has_pmb || src.sig.has_pmb {
        return false;
    }
    if state.ambiguous_by_cluster[target_idx] || state.ambiguous_by_cluster[src_idx] {
        return false;
    }
    if state.residues_by_cluster[target_idx] || state.residues_by_cluster[src_idx] {
        return false;
    }
    if !is_score_compatible(target, src) {
        return false;
    }
    if has_qualifier_conflict(
        &state.floors_by_cluster[target_idx],
        &state.floors_by_cluster[src_idx],
    ) {
        return false;
    }
    if has_qualifier_conflict(
        &state.wings_by_cluster[target_idx],
        &state.wings_by_cluster[src_idx],
    ) {
        return false;
    }
    if has_pass2_container_conflict(
        &norm_containers(&target.sig),
        &state.containers_by_cluster[target_idx],
        &state.containers_by_cluster[src_idx],
    ) {
        return false;
    }
    if target.sig.is_placeholder_unit && !src.sig.is_placeholder_unit {
        can_merge_status(src.status_rank, target.status_rank)
    } else {
        can_merge_status(target.status_rank, src.status_rank)
    }
}

fn absorb_cluster(state: &mut Pass2State<'_>, target_idx: usize, src_idx: usize) {
    let src_members = state.clusters[src_idx].clone();
    state.clusters[target_idx].extend(src_members);
    let src_floors = state.floors_by_cluster[src_idx].clone();
    state.floors_by_cluster[target_idx].extend(src_floors);
    let src_wings = state.wings_by_cluster[src_idx].clone();
    state.wings_by_cluster[target_idx].extend(src_wings);
    let src_containers = state.containers_by_cluster[src_idx].clone();
    state.containers_by_cluster[target_idx].extend(src_containers);
    state.ambiguous_by_cluster[target_idx] =
        state.ambiguous_by_cluster[target_idx] || state.ambiguous_by_cluster[src_idx];
    state.residues_by_cluster[target_idx] =
        state.residues_by_cluster[target_idx] || state.residues_by_cluster[src_idx];
    state.absorbed_indices.insert(src_idx);
}

fn has_conflicting_group_qualifiers(state: &Pass2State<'_>, indices: &[usize]) -> bool {
    let mut first_fl: Option<&BTreeSet<String>> = None;
    for &idx in indices {
        let fl = &state.floors_by_cluster[idx];
        if !fl.is_empty() {
            if let Some(prev) = first_fl {
                if prev != fl {
                    return true;
                }
            } else {
                first_fl = Some(fl);
            }
        }
    }
    let mut first_wg: Option<&BTreeSet<String>> = None;
    for &idx in indices {
        let wg = &state.wings_by_cluster[idx];
        if !wg.is_empty() {
            if let Some(prev) = first_wg {
                if prev != wg {
                    return true;
                }
            } else {
                first_wg = Some(wg);
            }
        }
    }
    false
}

fn has_shorthand_promotion_conflict(
    rep: &ParsedRow,
    family: &str,
    raw_tval: &str,
    sole_container_val: Option<&str>,
    site_index: &SiteAliasIndex,
) -> bool {
    if let Some((h0, h1, h2)) =
        candidate_hyphen_join(&rep.sig.tenants[0].1, rep.sig.has_compound_sep)
    {
        let empty_ck: ContainerKey = Vec::new();
        let bare_sibs = site_index.all_tenants_by_container.get(&empty_ck);
        let in_bare = |v: &str| bare_sibs.is_some_and(|s| s.contains(v));
        let self_token = format!("{h0}-{h1}");
        if in_bare(&h2)
            && !in_bare(&h0)
            && !in_bare(&h1)
            && !has_other_ascending_supplier(site_index, &empty_ck, &h0, &self_token)
            && !has_other_ascending_supplier(site_index, &empty_ck, &h1, &self_token)
        {
            return true;
        }
    }
    if family != "commercial" {
        return false;
    }
    if let Some(pair_cand) = candidate_container_pair(raw_tval, rep.sig.has_compound_sep)
        && site_index.all_containers_by_pair.contains_key(&pair_cand)
    {
        return true;
    }
    sole_container_val.is_some_and(|sv| {
        site_index
            .uncontained_shorthand_prefixes_by_tenant
            .get(raw_tval)
            .is_some_and(|pfxs| pfxs.iter().any(|p| p != sv))
    })
}

fn has_pass2_qualifier_veto(
    state: &Pass2State<'_>,
    src_idx: usize,
    target_idx: usize,
    veto_keys: &[VetoKey],
) -> bool {
    let is_explicit_floor_amb = veto_keys
        .iter()
        .any(|k| state.ambiguous_floor_aliases.contains(k));
    if is_explicit_floor_amb
        && (state.floors_by_cluster[src_idx].is_empty()
            || state.floors_by_cluster[target_idx].is_empty())
    {
        return true;
    }
    let is_floor_amb = state.has_site_qualifier_residue || is_explicit_floor_amb;
    if is_floor_amb
        && (state.floors_by_cluster[src_idx] != state.floors_by_cluster[target_idx]
            || state.clusters[src_idx]
                .iter()
                .chain(state.clusters[target_idx].iter())
                .any(|&m_idx| {
                    let m = &state.rows[m_idx];
                    m.variant_sigs.len() > 1
                        && m.variant_sigs
                            .iter()
                            .map(|vs| &vs.floors)
                            .collect::<BTreeSet<_>>()
                            .len()
                            > 1
                }))
    {
        return true;
    }
    let is_explicit_wing_amb = veto_keys
        .iter()
        .any(|k| state.ambiguous_wing_aliases.contains(k));
    if is_explicit_wing_amb
        && (state.wings_by_cluster[src_idx].is_empty()
            || state.wings_by_cluster[target_idx].is_empty())
    {
        return true;
    }
    let is_wing_amb = state.has_site_qualifier_residue || is_explicit_wing_amb;
    is_wing_amb
        && (state.wings_by_cluster[src_idx] != state.wings_by_cluster[target_idx]
            || state.clusters[src_idx]
                .iter()
                .chain(state.clusters[target_idx].iter())
                .any(|&m_idx| {
                    let m = &state.rows[m_idx];
                    m.variant_sigs.len() > 1
                        && m.variant_sigs
                            .iter()
                            .map(|vs| &vs.wings)
                            .collect::<BTreeSet<_>>()
                            .len()
                            > 1
                }))
}

fn fold_tenant_into_container_tenant(state: &mut Pass2State<'_>) {
    if state.site_containers.len() != 1
        || state.has_site_container_residue
        || !state.site_index.allow_shorthand_rewrites
    {
        return;
    }
    let sole_container = state.site_containers.iter().next().expect("len 1");
    let sole_val = if sole_container.len() == 1 {
        Some(sole_container[0].1.as_str())
    } else {
        None
    };
    let mut targets_by_tenant: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
    for (idx, &rep_idx) in state.reps.iter().enumerate() {
        let rep = &state.rows[rep_idx];
        if state.absorbed_indices.contains(&idx)
            || rep.sig.containers.is_empty()
            || rep.sig.tenants.len() != 1
            || rep.sig.is_placeholder_unit
            || !rep.sig.other_parts.is_empty()
        {
            continue;
        }
        let tkey = (
            tenant_family(&rep.sig.tenants[0].0).to_string(),
            norm_tenant_value(&rep.sig.tenants[0].1),
        );
        targets_by_tenant.entry(tkey).or_default().push(idx);
    }
    if targets_by_tenant.is_empty() {
        return;
    }
    let mut sources_by_target: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (idx, &rep_idx) in state.reps.iter().enumerate() {
        let rep = &state.rows[rep_idx];
        if state.absorbed_indices.contains(&idx)
            || rep.is_bare
            || !rep.sig.containers.is_empty()
            || rep.sig.tenants.len() != 1
            || rep.sig.is_placeholder_unit
            || !rep.sig.other_parts.is_empty()
        {
            continue;
        }
        let family = tenant_family(&rep.sig.tenants[0].0).to_string();
        let raw_tval = norm_tenant_value(&rep.sig.tenants[0].1);
        if has_shorthand_promotion_conflict(rep, &family, &raw_tval, sole_val, state.site_index) {
            continue;
        }
        let matching: Vec<usize> = targets_by_tenant
            .get(&(family.clone(), raw_tval.clone()))
            .map_or_else(Vec::new, |v| {
                v.iter().copied().filter(|&t_idx| t_idx != idx).collect()
            });
        if matching.len() != 1 {
            continue;
        }
        let target_idx = matching[0];
        let mut pass2_veto_keys = Vec::new();
        for base_key in [
            VetoKey::Tenant {
                family: family.clone(),
                containers: Vec::new(),
                tenant: raw_tval.clone(),
            },
            VetoKey::Tenant {
                family,
                containers: sole_container.clone(),
                tenant: raw_tval,
            },
        ] {
            append_veto_variants(
                base_key,
                state.site_containers,
                state.site_index,
                &mut pass2_veto_keys,
            );
        }
        if !has_pass2_qualifier_veto(state, idx, target_idx, &pass2_veto_keys) {
            sources_by_target.entry(target_idx).or_default().push(idx);
        }
    }
    for (target_idx, source_indices) in sources_by_target {
        let mut group = Vec::with_capacity(1 + source_indices.len());
        group.push(target_idx);
        group.extend_from_slice(&source_indices);
        if has_conflicting_group_qualifiers(state, &group) {
            continue;
        }
        for src_idx in source_indices {
            if can_absorb_state(state, target_idx, src_idx) {
                absorb_cluster(state, target_idx, src_idx);
            }
        }
    }
}

fn push_container_overlap_keys(ckey: &ContainerKey, out: &mut Vec<(String, String)>) {
    for (prefix, val) in ckey {
        out.push((prefix.clone(), val.clone()));
        for (dash_idx, byte) in val.bytes().enumerate() {
            if byte == b'-' {
                out.push((prefix.clone(), val[..dash_idx].to_string()));
            }
        }
        let bytes = val.as_bytes();
        if bytes.len() > 1 && bytes[0].is_ascii_alphabetic() && bytes[1].is_ascii_digit() {
            out.push((prefix.clone(), val[..1].to_string()));
        }
    }
}

fn fold_container_into_tenant(state: &mut Pass2State<'_>) {
    let mut container_only_indices: Vec<usize> = Vec::new();
    let mut tenants_by_container: BTreeMap<ContainerKey, Vec<usize>> = BTreeMap::new();
    for (idx, &rep_idx) in state.reps.iter().enumerate() {
        let rep = &state.rows[rep_idx];
        if state.absorbed_indices.contains(&idx) || rep.sig.containers.is_empty() {
            continue;
        }
        if !rep.sig.tenants.is_empty() && !rep.sig.is_placeholder_unit {
            tenants_by_container
                .entry(norm_containers(&rep.sig))
                .or_default()
                .push(idx);
        } else if !rep.is_bare
            && rep.sig.containers.len() == 1
            && rep.sig.tenants.is_empty()
            && !rep.sig.is_placeholder_unit
            && rep.sig.floors.is_empty()
            && rep.sig.wings.is_empty()
            && rep.sig.other_parts.is_empty()
        {
            container_only_indices.push(idx);
        }
    }
    if container_only_indices.is_empty() || tenants_by_container.is_empty() {
        return;
    }

    // Pre-index visible non-bare overlap competitors in O(N) instead of scanning all reps per source.
    let mut visible_empty_ckey_clusters: Vec<usize> = Vec::new();
    let mut visible_overlap_clusters: HashMap<(String, String), Vec<usize>> = HashMap::new();
    let mut scratch_keys: Vec<(String, String)> = Vec::new();
    for (other_idx, &rep_idx) in state.reps.iter().enumerate() {
        let other = &state.rows[rep_idx];
        if state.absorbed_indices.contains(&other_idx) || other.is_bare {
            continue;
        }
        let mut has_empty = false;
        let mut seen_keys: HashSet<(String, String)> = HashSet::new();
        for vs in all_row_sigs(other) {
            let ckey = norm_containers(vs);
            if ckey.is_empty() {
                has_empty = true;
            } else {
                scratch_keys.clear();
                push_container_overlap_keys(&ckey, &mut scratch_keys);
                for key in scratch_keys.drain(..) {
                    if seen_keys.insert(key.clone()) {
                        visible_overlap_clusters
                            .entry(key)
                            .or_default()
                            .push(other_idx);
                    }
                }
            }
        }
        if has_empty {
            visible_empty_ckey_clusters.push(other_idx);
        }
    }

    let mut extra_has_empty_ckey = false;
    let mut extra_overlap_keys: HashSet<(String, String)> = HashSet::new();
    for ec in &state.site_index.extra_non_bare_containers {
        if ec.is_empty() {
            extra_has_empty_ckey = true;
            break;
        }
        scratch_keys.clear();
        push_container_overlap_keys(ec, &mut scratch_keys);
        extra_overlap_keys.extend(scratch_keys.drain(..));
    }

    let mut superset_tenants_by_src: HashMap<(String, String), BTreeSet<&str>> = HashMap::new();
    for (row_ckey, tvals) in &state.site_index.all_tenants_by_container {
        if row_ckey.is_empty() || tvals.is_empty() {
            continue;
        }
        scratch_keys.clear();
        push_container_overlap_keys(row_ckey, &mut scratch_keys);
        scratch_keys.sort();
        scratch_keys.dedup();
        for key in scratch_keys.drain(..) {
            let entry = superset_tenants_by_src.entry(key).or_default();
            if entry.len() >= 2 {
                continue;
            }
            for tval in tvals {
                entry.insert(tval.as_str());
                if entry.len() >= 2 {
                    break;
                }
            }
        }
    }

    for idx in container_only_indices {
        if state.absorbed_indices.contains(&idx) {
            continue;
        }
        let rep = &state.rows[state.reps[idx]];
        let ckey = norm_containers(&rep.sig);
        let src_container = ckey[0].clone();
        if src_container.1.contains('-')
            && let Some(pair_cand) =
                candidate_container_pair(&src_container.1, rep.sig.has_compound_sep)
            && state
                .site_index
                .all_containers_by_pair
                .contains_key(&pair_cand)
        {
            continue;
        }
        let matching: Vec<usize> = tenants_by_container.get(&ckey).map_or_else(Vec::new, |v| {
            v.iter().copied().filter(|&t_idx| t_idx != idx).collect()
        });
        if matching.len() != 1 {
            continue;
        }
        let target_idx = matching[0];
        let has_visible_comp = visible_empty_ckey_clusters.iter().any(|&other_idx| {
            other_idx != idx
                && other_idx != target_idx
                && !state.absorbed_indices.contains(&other_idx)
        }) || visible_overlap_clusters.get(&src_container).is_some_and(
            |others| {
                others.iter().any(|&other_idx| {
                    other_idx != idx
                        && other_idx != target_idx
                        && !state.absorbed_indices.contains(&other_idx)
                })
            },
        );
        if has_visible_comp {
            continue;
        }
        if extra_has_empty_ckey || extra_overlap_keys.contains(&src_container) {
            continue;
        }
        let superset_ok = superset_tenants_by_src
            .get(&src_container)
            .is_none_or(|tvals| tvals.len() <= 1);
        if superset_ok && can_absorb_state(state, target_idx, idx) {
            absorb_cluster(state, target_idx, idx);
        }
    }
}

fn fold_floor_into_tenant(state: &mut Pass2State<'_>) {
    if state.is_site_ambiguous {
        return;
    }
    let non_bare: Vec<usize> = state
        .reps
        .iter()
        .enumerate()
        .filter(|&(idx, &rep_idx)| {
            !state.absorbed_indices.contains(&idx) && !state.rows[rep_idx].is_bare
        })
        .map(|(idx, _)| idx)
        .collect();
    if non_bare.len() != 2 {
        return;
    }
    let tenant_indices: Vec<usize> = non_bare
        .iter()
        .copied()
        .filter(|&idx| {
            let r = &state.rows[state.reps[idx]];
            !r.sig.tenants.is_empty() && !r.sig.is_placeholder_unit
        })
        .collect();
    if tenant_indices.len() != 1 {
        return;
    }
    let target_idx = tenant_indices[0];
    let floor_idx = if non_bare[0] == target_idx {
        non_bare[1]
    } else {
        non_bare[0]
    };
    let floor_rep = &state.rows[state.reps[floor_idx]];
    if !floor_rep.sig.containers.is_empty()
        || !floor_rep.sig.tenants.is_empty()
        || !floor_rep.sig.wings.is_empty()
        || !floor_rep.sig.other_parts.is_empty()
        || floor_rep.sig.floors.is_empty()
    {
        return;
    }
    if can_absorb_state(state, target_idx, floor_idx) {
        absorb_cluster(state, target_idx, floor_idx);
    }
}

fn fold_bare_into_single_cluster(state: &mut Pass2State<'_>) {
    if state.is_site_ambiguous {
        return;
    }
    let non_bare: Vec<usize> = state
        .reps
        .iter()
        .enumerate()
        .filter(|&(idx, &rep_idx)| {
            !state.absorbed_indices.contains(&idx) && !state.rows[rep_idx].is_bare
        })
        .map(|(idx, _)| idx)
        .collect();
    if non_bare.len() != 1 {
        return;
    }
    let target_idx = non_bare[0];
    let target_rep = &state.rows[state.reps[target_idx]];
    if target_rep.sig.is_placeholder_unit && has_concrete_unit_parts(&target_rep.sig) {
        return;
    }
    for idx in 0..state.reps.len() {
        if state.absorbed_indices.contains(&idx)
            || idx == target_idx
            || !state.rows[state.reps[idx]].is_bare
        {
            continue;
        }
        if can_absorb_state(state, target_idx, idx) {
            absorb_cluster(state, target_idx, idx);
        }
    }
}

fn fold_pass2_subsumptions(
    clusters: Vec<Vec<usize>>,
    site_ctx: &SiteFilterContext,
) -> Vec<Vec<usize>> {
    if clusters.len() <= 1 {
        return clusters;
    }
    let rows = &site_ctx.parsed_rows;
    let reps: Vec<usize> = clusters
        .iter()
        .map(|cluster| {
            if cluster.len() == 1 {
                cluster[0]
            } else {
                *cluster
                    .iter()
                    .min_by(|&&a, &&b| {
                        winner_sort_key(&rows[a])
                            .cmp(&winner_sort_key(&rows[b]))
                            .then_with(|| rows[a].order_pos.cmp(&rows[b].order_pos))
                    })
                    .expect("non-empty cluster")
            }
        })
        .collect();
    let floors_by_cluster: Vec<BTreeSet<String>> = clusters
        .iter()
        .map(|c| {
            c.iter()
                .flat_map(|&m| rows[m].sig.floors.iter().cloned())
                .collect()
        })
        .collect();
    let wings_by_cluster: Vec<BTreeSet<String>> = clusters
        .iter()
        .map(|c| {
            c.iter()
                .flat_map(|&m| rows[m].sig.wings.iter().cloned())
                .collect()
        })
        .collect();
    let containers_by_cluster: Vec<BTreeSet<ContainerKey>> = clusters
        .iter()
        .map(|c| {
            c.iter()
                .flat_map(|&m| {
                    rows[m]
                        .variant_sigs
                        .iter()
                        .filter(|vs| !vs.containers.is_empty())
                        .map(norm_containers)
                })
                .collect()
        })
        .collect();
    let ambiguous_by_cluster: Vec<bool> = clusters
        .iter()
        .enumerate()
        .map(|(idx, c)| {
            has_unresolved_ascending_hyphen(&rows[reps[idx]].sig)
                || c.iter().any(|&m| {
                    is_ambiguous_range_or_compound(&rows[m].sig)
                        || has_internal_container_conflict(&rows[m].variant_sigs)
                })
        })
        .collect();
    let residues_by_cluster: Vec<bool> = clusters
        .iter()
        .map(|c| {
            c.iter()
                .any(|&m| !rows[m].sig.residue.is_empty() || rows[m].sig.has_conflicting_residue)
        })
        .collect();
    let mut state = Pass2State {
        rows,
        clusters,
        reps,
        floors_by_cluster,
        wings_by_cluster,
        containers_by_cluster,
        ambiguous_by_cluster,
        residues_by_cluster,
        absorbed_indices: BTreeSet::new(),
        site_containers: &site_ctx.site_containers,
        site_index: &site_ctx.site_index,
        ambiguous_floor_aliases: &site_ctx.ambiguous_floor_aliases,
        ambiguous_wing_aliases: &site_ctx.ambiguous_wing_aliases,
        has_site_qualifier_residue: site_ctx.has_site_qualifier_residue,
        has_site_container_residue: site_ctx.has_site_container_residue,
        is_site_ambiguous: site_ctx.is_site_ambiguous,
    };
    fold_tenant_into_container_tenant(&mut state);
    fold_container_into_tenant(&mut state);
    fold_floor_into_tenant(&mut state);
    fold_bare_into_single_cluster(&mut state);
    state
        .clusters
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| !state.absorbed_indices.contains(idx))
        .map(|(_, c)| c)
        .collect()
}

fn enrich_visible_rows_from_ambiguity(
    mut parsed_rows: Vec<ParsedRow>,
    extra_ambiguity_rows: &[SiteCollapseRowInput],
    cache: &HashMap<(&str, &str), UnitSignature>,
) -> (Vec<ParsedRow>, Vec<ParsedRow>) {
    let visible_keys: BTreeSet<String> =
        parsed_rows.iter().map(|r| r.address_key.clone()).collect();
    let mut same_key_sigs: BTreeMap<String, Vec<UnitSignature>> = BTreeMap::new();
    let mut extra_parsed_rows: Vec<ParsedRow> = Vec::new();
    for (idx, extra_in) in extra_ambiguity_rows.iter().enumerate() {
        let parsed_extra = parse_site_row(idx, extra_in, cache);
        if visible_keys.contains(&parsed_extra.address_key) {
            same_key_sigs
                .entry(parsed_extra.address_key)
                .or_default()
                .extend(parsed_extra.variant_sigs);
        } else {
            extra_parsed_rows.push(parsed_extra);
        }
    }
    if same_key_sigs.is_empty() {
        return (parsed_rows, extra_parsed_rows);
    }
    for parsed in &mut parsed_rows {
        if let Some(extra_sigs) = same_key_sigs.get(&parsed.address_key) {
            let merged_sig = merge_sig_qualifiers(&parsed.sig, extra_sigs);
            parsed.variant_sigs.extend(extra_sigs.iter().cloned());
            parsed.is_bare =
                is_bare_unit_signature(&parsed.address_key, &parsed.site_key, &merged_sig);
            parsed.sig = merged_sig;
        }
    }
    (parsed_rows, extra_parsed_rows)
}

fn add_scoped_hyphen_veto_keys(
    fam: &str,
    raw_unit_val: &str,
    v_ckey: &ContainerKey,
    site_index: &SiteAliasIndex,
    keys: &mut BTreeSet<VetoKey>,
) {
    let Some((h0, h1, h2)) = candidate_hyphen_join(raw_unit_val, false) else {
        return;
    };
    let residue_tenants = &site_index.container_residue_tenants;
    for scope in projected_container_scopes_for_tenant(v_ckey, &h2, site_index) {
        let scope_sibs = site_index.all_tenants_by_container.get(&scope);
        let in_sibs = |v: &str| scope_sibs.is_some_and(|s| s.contains(v));
        if in_sibs(&h2)
            && !in_sibs(&h0)
            && !in_sibs(&h1)
            && !(!residue_tenants.is_empty()
                && (residue_tenants.contains(&h0) || residue_tenants.contains(&h1)))
        {
            keys.insert(VetoKey::Tenant {
                family: fam.to_string(),
                containers: scope,
                tenant: h2.clone(),
            });
        }
    }
}

fn add_tenant_rewritten_veto_keys(
    variant_sig: &UnitSignature,
    v_ckey: &ContainerKey,
    site_index: &SiteAliasIndex,
    keys: &mut BTreeSet<VetoKey>,
) {
    if variant_sig.other_parts.is_empty() {
        let combined: Vec<(String, String)> = variant_sig
            .tenants
            .iter()
            .chain(variant_sig.unparsed_tenants.iter())
            .cloned()
            .collect();
        let resolved = resolve_negative_tenants(&combined, &site_index.observed_tenants, true);
        for (t_prefix, tval) in resolved {
            let fam = tenant_family(&t_prefix);
            add_scoped_hyphen_veto_keys(fam, &tval, v_ckey, site_index, keys);
            if fam != "commercial" {
                continue;
            }
            if let Some(pair_cand) = candidate_container_pair(&tval, false)
                && let Some(target_ckeys) = site_index.all_containers_by_pair.get(&pair_cand)
            {
                for target_ckey in target_ckeys {
                    keys.insert(VetoKey::Tenant {
                        family: fam.to_string(),
                        containers: target_ckey.clone(),
                        tenant: pair_cand.1.clone(),
                    });
                }
            }
            for (_, c_val) in v_ckey {
                if c_val.len() == 1
                    && c_val.as_bytes()[0].is_ascii_alphabetic()
                    && tval.as_bytes().first().is_some_and(u8::is_ascii_digit)
                {
                    keys.insert(VetoKey::Tenant {
                        family: "commercial".to_string(),
                        containers: Vec::new(),
                        tenant: format!("{c_val}{tval}"),
                    });
                }
                if !c_val.is_empty() {
                    keys.insert(VetoKey::Tenant {
                        family: "commercial".to_string(),
                        containers: Vec::new(),
                        tenant: format!("{c_val}-{tval}"),
                    });
                }
            }
        }
    }
    for (_, raw_cval) in &variant_sig.containers {
        if raw_cval.contains('-')
            && let Some(pair_cand) = candidate_container_pair(raw_cval, false)
            && let Some(target_ckeys) = site_index.all_containers_by_pair.get(&pair_cand)
        {
            for target_ckey in target_ckeys {
                keys.insert(VetoKey::Tenant {
                    family: "commercial".to_string(),
                    containers: target_ckey.clone(),
                    tenant: pair_cand.1.clone(),
                });
            }
        }
    }
}

fn variant_qualifier_veto_keys(
    variant_sig: &UnitSignature,
    site_index: &SiteAliasIndex,
) -> BTreeSet<VetoKey> {
    let mut keys: BTreeSet<VetoKey> =
        qualifier_veto_keys(variant_sig, &site_index.observed_tenants)
            .into_iter()
            .collect();
    let v_ckey = norm_containers(variant_sig);
    add_tenant_rewritten_veto_keys(variant_sig, &v_ckey, site_index, &mut keys);
    let mut projected: BTreeSet<VetoKey> = BTreeSet::new();
    for vkey in &keys {
        if let VetoKey::Tenant {
            family,
            containers,
            tenant,
        } = vkey
        {
            if !containers.is_empty() {
                projected.insert(VetoKey::Tenant {
                    family: family.clone(),
                    containers: Vec::new(),
                    tenant: tenant.clone(),
                });
            }
            if containers.len() > 1 {
                for single in containers {
                    projected.insert(VetoKey::Tenant {
                        family: family.clone(),
                        containers: vec![single.clone()],
                        tenant: tenant.clone(),
                    });
                }
            }
            if v_ckey.is_empty()
                && containers.is_empty()
                && let Some(target_ckeys) = site_index.containers_by_tenant.get(tenant)
            {
                for target_ckey in target_ckeys {
                    projected.insert(VetoKey::Tenant {
                        family: family.clone(),
                        containers: target_ckey.clone(),
                        tenant: tenant.clone(),
                    });
                }
            }
        }
    }
    keys.extend(projected);
    keys
}

fn ambiguous_qualifier_aliases(
    visible_rows: &[ParsedRow],
    extra_rows: &[ParsedRow],
    site_index: &SiteAliasIndex,
    allow_sibling_rewrites: bool,
) -> (BTreeSet<VetoKey>, BTreeSet<VetoKey>) {
    let mut floors_by_alias: BTreeMap<VetoKey, BTreeSet<String>> = BTreeMap::new();
    let mut wings_by_alias: BTreeMap<VetoKey, BTreeSet<String>> = BTreeMap::new();
    for parsed in visible_rows.iter().chain(extra_rows.iter()) {
        if parsed.sig.floors.is_empty() && parsed.sig.wings.is_empty() {
            continue;
        }
        let mut veto_keys: BTreeSet<VetoKey> = BTreeSet::new();
        if let Some(akey) =
            pass1_alias_key(parsed, site_index, visible_rows, allow_sibling_rewrites)
        {
            let base_key = akey.to_veto_key();
            if let VetoKey::Tenant {
                ref family,
                ref containers,
                ref tenant,
            } = base_key
                && !containers.is_empty()
            {
                veto_keys.insert(VetoKey::Tenant {
                    family: family.clone(),
                    containers: Vec::new(),
                    tenant: tenant.clone(),
                });
            }
            veto_keys.insert(base_key);
        }
        for vs in &parsed.variant_sigs {
            if vs.has_pmb {
                continue;
            }
            for vkey in variant_qualifier_veto_keys(vs, site_index) {
                if !vs.floors.is_empty() {
                    floors_by_alias
                        .entry(vkey.clone())
                        .or_default()
                        .extend(vs.floors.iter().cloned());
                }
                if !vs.wings.is_empty() {
                    wings_by_alias
                        .entry(vkey.clone())
                        .or_default()
                        .extend(vs.wings.iter().cloned());
                }
                veto_keys.insert(vkey);
            }
        }
        for vkey in veto_keys {
            if !parsed.sig.floors.is_empty() {
                floors_by_alias
                    .entry(vkey.clone())
                    .or_default()
                    .extend(parsed.sig.floors.iter().cloned());
            }
            if !parsed.sig.wings.is_empty() {
                wings_by_alias
                    .entry(vkey)
                    .or_default()
                    .extend(parsed.sig.wings.iter().cloned());
            }
        }
    }
    let amb_floors = floors_by_alias
        .into_iter()
        .filter(|(_, vals)| vals.len() > 1)
        .map(|(k, _)| k)
        .collect();
    let amb_wings = wings_by_alias
        .into_iter()
        .filter(|(_, vals)| vals.len() > 1)
        .map(|(k, _)| k)
        .collect();
    (amb_floors, amb_wings)
}

fn has_hidden_non_bare_office(
    enriched_rows: &[ParsedRow],
    extra_rows: &[ParsedRow],
    site_index: &SiteAliasIndex,
    allow_sibling_rewrites: bool,
) -> bool {
    if extra_rows.is_empty() {
        return false;
    }
    let visible_non_bare_keys: BTreeSet<(NonBareKeyKind, Vec<String>, Vec<String>)> = enriched_rows
        .iter()
        .filter(|parsed| {
            !parsed.is_bare
                && !is_bare_unit_signature(
                    &parsed.address_key,
                    &parsed.site_key,
                    &parsed.variant_sigs[0],
                )
        })
        .map(|parsed| {
            let k = pass1_alias_key(parsed, site_index, enriched_rows, allow_sibling_rewrites)
                .map_or_else(
                    || NonBareKeyKind::Raw(parsed.address_key.clone()),
                    NonBareKeyKind::Alias,
                );
            (
                k,
                parsed.variant_sigs[0].floors.clone(),
                parsed.variant_sigs[0].wings.clone(),
            )
        })
        .collect();
    extra_rows.iter().any(|hidden| {
        if has_hidden_extra_unit_variant(&hidden.variant_sigs, hidden.is_bare) {
            return true;
        }
        if hidden.is_bare {
            return false;
        }
        let k = pass1_alias_key(hidden, site_index, enriched_rows, allow_sibling_rewrites)
            .map_or_else(
                || NonBareKeyKind::Raw(hidden.address_key.clone()),
                NonBareKeyKind::Alias,
            );
        !visible_non_bare_keys.contains(&(
            k,
            hidden.variant_sigs[0].floors.clone(),
            hidden.variant_sigs[0].wings.clone(),
        ))
    })
}

fn site_pre_filter_context(
    parsed_rows: Vec<ParsedRow>,
    extra_ambiguity_rows: &[SiteCollapseRowInput],
    allow_sibling_rewrites: bool,
    cache: &HashMap<(&str, &str), UnitSignature>,
) -> SiteFilterContext {
    let (enriched_rows, extra_parsed_rows) =
        enrich_visible_rows_from_ambiguity(parsed_rows, extra_ambiguity_rows, cache);
    let (has_site_qualifier_residue, has_site_container_residue, has_site_multi_unit) =
        compute_site_residue_flags(
            enriched_rows
                .iter()
                .chain(extra_parsed_rows.iter())
                .map(all_row_sigs),
        );
    let site_index = build_site_alias_index(
        &enriched_rows,
        &extra_parsed_rows,
        !has_site_container_residue && !has_site_multi_unit,
        !has_site_multi_unit,
    );
    let site_containers: BTreeSet<ContainerKey> = enriched_rows
        .iter()
        .chain(extra_parsed_rows.iter())
        .flat_map(|p| p.variant_sigs.iter())
        .filter(|vs| !vs.containers.is_empty())
        .map(norm_containers)
        .collect();
    let (ambiguous_floor_aliases, ambiguous_wing_aliases) = ambiguous_qualifier_aliases(
        &enriched_rows,
        &extra_parsed_rows,
        &site_index,
        allow_sibling_rewrites,
    );
    let is_site_ambiguous = has_hidden_non_bare_office(
        &enriched_rows,
        &extra_parsed_rows,
        &site_index,
        allow_sibling_rewrites,
    );
    SiteFilterContext {
        parsed_rows: enriched_rows,
        site_index,
        site_containers,
        is_site_ambiguous,
        ambiguous_floor_aliases,
        ambiguous_wing_aliases,
        has_site_qualifier_residue,
        has_site_container_residue,
    }
}

fn plan_single_site_group(
    group: &SiteCollapseGroupInput,
    allow_specificity_fold: bool,
    cache: &HashMap<(&str, &str), UnitSignature>,
) -> Vec<Vec<usize>> {
    if group.visible_rows.len() <= 1 {
        return group
            .visible_rows
            .iter()
            .map(|r| vec![r.row_index])
            .collect();
    }
    let parsed_rows: Vec<ParsedRow> = group
        .visible_rows
        .iter()
        .enumerate()
        .map(|(order_pos, r)| parse_site_row(order_pos, r, cache))
        .collect();
    let site_ctx = site_pre_filter_context(
        parsed_rows,
        &group.extra_ambiguity_rows,
        allow_specificity_fold,
        cache,
    );
    let mut clusters = build_pass1_clusters(&site_ctx, allow_specificity_fold);
    if allow_specificity_fold && !site_ctx.is_site_ambiguous {
        clusters = fold_pass2_subsumptions(clusters, &site_ctx);
    }
    clusters
        .into_iter()
        .map(|mut cluster| {
            if cluster.len() > 1 {
                sort_cluster_members(&mut cluster, &site_ctx.parsed_rows);
            }
            cluster
                .into_iter()
                .map(|p_idx| site_ctx.parsed_rows[p_idx].row_index)
                .collect()
        })
        .collect()
}

pub fn plan_same_site_collapse(
    groups: &[SiteCollapseGroupInput],
    allow_specificity_fold: bool,
) -> Vec<Vec<Vec<usize>>> {
    let sig_cache = populate_batch_signature_cache(groups);
    if groups.len() >= PARALLEL_GROUP_THRESHOLD {
        groups
            .par_iter()
            .map(|group| plan_single_site_group(group, allow_specificity_fold, &sig_cache))
            .collect()
    } else {
        groups
            .iter()
            .map(|group| plan_single_site_group(group, allow_specificity_fold, &sig_cache))
            .collect()
    }
}
