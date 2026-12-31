use super::process_compact_rate_lites_worker_inner;
use super::CompactContext;
use super::EmittedProviderNpis;
use super::SourceRateWitnessInput;
use crate::compact_model::build_provider_entry_audited;
use crate::compact_model::combine_provider_entries;
use crate::compact_model::provider_entry_view_from_ref_keys;
use crate::compact_model::provider_set_from_ref_keys;
use crate::compact_model::to_io_error;
use crate::compact_model::ManifestGlobalIdCache;
use crate::compact_model::PriceSetLite;
use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderEntryView;
use crate::compact_model::ProviderRefKey;
use crate::compact_model::RateLite;
use crate::compact_model::DEFAULT_LOCAL_DEDUPE_ENTRIES;
use crate::copy_sinks::CompactCopySink;
use crate::copy_sinks::DictionaryCopySinks;
use crate::copy_sinks::V3ServingRunSink;
use crate::manifest_sidecars::ManifestSidecarCollector;
use crate::v4_factor_cache::v4_inline_provider_transform_digest;
use crate::v4_factor_cache::ProviderSetScopeCache;
use crate::v4_factor_cache::V4InlineProviderTransform;
use crate::v4_factor_cache::V4InlineProviderTransformCacheKeyKind;
use crate::v4_factor_cache::V4InlineProviderTransformSharedCache;
use crate::v4_factor_cache::V4ProviderSetFactorCacheEntry;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::hashing::hash_text;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::normalize::normalize_catalog_code;
use ptg2_scanner::normalize::normalize_code;
use ptg2_scanner::normalize::normalize_code_system;
use ptg2_scanner::normalize::strict_npi_partition;
use ptg2_scanner::normalize::strict_npi_partition_allow_empty_tin_only;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::io::Write;
use std::sync::Arc;
use std::sync::Mutex;

type ProviderEntryComponents = BTreeMap<i64, Vec<i64>>;

pub(crate) struct GroupedPriceSet {
    pub(crate) price_set: PriceSetLite,
    pub(crate) provider_entry_hashes: HashSet<i64>,
    pub(crate) provider_group_hashes: HashSet<i64>,
    pub(crate) provider_npis: HashSet<i64>,
    pub(crate) provider_count: i64,
    pub(crate) network_names: HashSet<String>,
    pub(crate) provider_entry_components: ProviderEntryComponents,
}

impl
    From<(
        PriceSetLite,
        HashSet<i64>,
        HashSet<i64>,
        HashSet<i64>,
        i64,
        HashSet<String>,
        ProviderEntryComponents,
    )> for GroupedPriceSet
{
    fn from(
        value: (
            PriceSetLite,
            HashSet<i64>,
            HashSet<i64>,
            HashSet<i64>,
            i64,
            HashSet<String>,
            ProviderEntryComponents,
        ),
    ) -> Self {
        Self {
            price_set: value.0,
            provider_entry_hashes: value.1,
            provider_group_hashes: value.2,
            provider_npis: value.3,
            provider_count: value.4,
            network_names: value.5,
            provider_entry_components: value.6,
        }
    }
}

pub(crate) struct LegacyServingIdentity {
    pub(crate) rate_pack_hash: String,
    pub(crate) serving_rate_id: String,
}

pub(crate) fn legacy_serving_identity(
    suppress_legacy_row_output: bool,
    context: &CompactContext,
    procedure_hash: &str,
    provider_set_hash: &str,
    price_set_hash: &str,
    billing_code: &str,
) -> Option<LegacyServingIdentity> {
    if suppress_legacy_row_output {
        return None;
    }
    let rate_pack_hash = hash_text(
        "serving_rate_pack",
        &[
            context.snapshot_id.clone(),
            procedure_hash.to_string(),
            provider_set_hash.to_string(),
            price_set_hash.to_string(),
        ],
    );
    let serving_rate_id = hash_text(
        "serving_rate_id",
        &[
            context.snapshot_id.clone(),
            context.plan_id.clone(),
            billing_code.to_string(),
            rate_pack_hash.clone(),
        ],
    );
    Some(LegacyServingIdentity {
        rate_pack_hash,
        serving_rate_id,
    })
}

pub(crate) fn procedure_identity_payload(procedure_value: &Value) -> Value {
    let billing_code_type = normalize_code_system(procedure_value.get("billing_code_type"));
    let billing_code = normalize_catalog_code(
        procedure_value.get("billing_code"),
        billing_code_type.as_deref(),
    );
    json!({
        "billing_code_type": billing_code_type,
        "billing_code_type_version": normalize_code(procedure_value.get("billing_code_type_version")),
        "billing_code": billing_code,
        "negotiation_arrangement": normalize_code(procedure_value.get("negotiation_arrangement")),
    })
}

pub(crate) fn strict_optional_source_metadata_text(
    procedure_value: &Value,
    field_name: &str,
) -> io::Result<Option<String>> {
    match procedure_value.get(field_name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.trim().to_string())),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("procedure {field_name} must be a string or null"),
        )),
    }
}

pub(crate) struct SharedCompactState<'a, W: Write> {
    pub(crate) writer: &'a mut W,
    pub(crate) compact_copy_writer: &'a mut Option<CompactCopySink>,
    pub(crate) manifest_serving_copy_writer: &'a mut Option<V3ServingRunSink>,
    pub(crate) dictionary_copy_sinks: &'a mut DictionaryCopySinks,
    pub(crate) manifest_sidecars: Option<Arc<Mutex<ManifestSidecarCollector>>>,
    pub(crate) record_price_forward_sidecar: bool,
    pub(crate) suppress_legacy_row_output: bool,
    pub(crate) provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    pub(crate) dedupe: &'a SharedDedupe,
    pub(crate) worker_dedupe_cache: &'a mut WorkerDedupeCache,
    pub(crate) provider_set_scope_cache: &'a mut ProviderSetScopeCache,
    pub(crate) manifest_global_id_cache: &'a mut ManifestGlobalIdCache,
    pub(crate) context: &'a CompactContext,
}

pub(crate) struct WorkerDedupeCache {
    pub(crate) max_entries: usize,
    pub(crate) price_atoms: HashSet<GlobalId128>,
    pub(crate) price_sets: HashSet<GlobalId128>,
    pub(crate) provider_sets: HashSet<GlobalId128>,
    pub(crate) price_atom_hits: u64,
    pub(crate) price_set_hits: u64,
    pub(crate) provider_set_hits: u64,
    pub(crate) price_atom_resets: u64,
    pub(crate) price_set_resets: u64,
    pub(crate) provider_set_resets: u64,
}

impl WorkerDedupeCache {
    pub(crate) fn new(max_entries: usize) -> Self {
        let initial_capacity = max_entries.min(4_096);
        Self {
            max_entries,
            price_atoms: HashSet::with_capacity(initial_capacity),
            price_sets: HashSet::with_capacity(initial_capacity),
            provider_sets: HashSet::with_capacity(initial_capacity),
            price_atom_hits: 0,
            price_set_hits: 0,
            provider_set_hits: 0,
            price_atom_resets: 0,
            price_set_resets: 0,
            provider_set_resets: 0,
        }
    }

    pub(crate) fn from_env() -> Self {
        Self::new(DEFAULT_LOCAL_DEDUPE_ENTRIES)
    }

    pub(crate) fn insert_price_set(&mut self, dedupe: &SharedDedupe, key: GlobalId128) -> bool {
        if self.max_entries == 0 {
            return dedupe.insert_price_set(key);
        }
        if !self.price_sets.insert(key) {
            self.price_set_hits = self.price_set_hits.saturating_add(1);
            return false;
        }
        if self.price_sets.len() > self.max_entries {
            self.price_sets.clear();
            self.price_sets.insert(key);
            self.price_set_resets = self.price_set_resets.saturating_add(1);
        }
        dedupe.insert_price_set(key)
    }

    pub(crate) fn insert_price_atom(&mut self, dedupe: &SharedDedupe, key: GlobalId128) -> bool {
        if self.max_entries == 0 {
            return dedupe.insert_price_atom(key);
        }
        if !self.price_atoms.insert(key) {
            self.price_atom_hits = self.price_atom_hits.saturating_add(1);
            return false;
        }
        if self.price_atoms.len() > self.max_entries {
            self.price_atoms.clear();
            self.price_atoms.insert(key);
            self.price_atom_resets = self.price_atom_resets.saturating_add(1);
        }
        dedupe.insert_price_atom(key)
    }

    pub(crate) fn insert_provider_set(&mut self, dedupe: &SharedDedupe, key: GlobalId128) -> bool {
        if self.max_entries == 0 {
            return dedupe.insert_provider_set(key);
        }
        if !self.provider_sets.insert(key) {
            self.provider_set_hits = self.provider_set_hits.saturating_add(1);
            return false;
        }
        if self.provider_sets.len() > self.max_entries {
            self.provider_sets.clear();
            self.provider_sets.insert(key);
            self.provider_set_resets = self.provider_set_resets.saturating_add(1);
        }
        dedupe.insert_provider_set(key)
    }

    pub(crate) fn flush_duplicate_counts(&self, dedupe: &SharedDedupe) {
        dedupe.record_local_price_atom_duplicates(self.price_atom_hits);
        dedupe.record_local_price_set_duplicates(self.price_set_hits);
        dedupe.record_local_provider_set_duplicates(self.provider_set_hits);
    }
}

pub(crate) fn provider_entry_view_for_worker_rate<'a>(
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    rate: &RateLite,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
) -> io::Result<Option<ProviderEntryView<'a>>> {
    if rate.provider_groups.is_empty() {
        return provider_entry_view_from_ref_keys(provider_map, &rate.provider_refs);
    }

    let provider_ref = json!({"provider_groups": rate.provider_groups});
    dictionary_copy_sinks.write_provider_group_members_shared(&provider_ref, dedupe, false)?;
    let inline_entry = build_provider_entry_audited(&provider_ref, false)
        .map(|(entry, _normalization_count)| entry)?;
    dedupe.record_quarantined_provider_identifiers(&inline_entry.quarantined_npi)?;
    dedupe.record_quarantined_provider_identifier_texts(&inline_entry.quarantined_npi_text)?;
    if rate.provider_refs.is_empty() {
        return Ok(Some(ProviderEntryView::Owned(inline_entry)));
    }
    let Some(referenced_entry) = provider_set_from_ref_keys(provider_map, &rate.provider_refs)?
    else {
        return Ok(None);
    };
    Ok(Some(ProviderEntryView::Owned(combine_provider_entries(
        referenced_entry,
        inline_entry,
    ))))
}

fn resolve_v4_inline_provider_transform_with_key(
    cache_key_kind: V4InlineProviderTransformCacheKeyKind,
    cache_key: &[u8],
    parsed_provider_groups: Option<&[Value]>,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    cache: &V4InlineProviderTransformSharedCache,
) -> io::Result<Arc<V4InlineProviderTransform>> {
    let digest = v4_inline_provider_transform_digest(cache_key_kind, cache_key);
    let (transform, cache_hit) =
        cache.resolve_or_insert(digest, cache_key_kind, cache_key, || {
            let provider_groups = match parsed_provider_groups {
                Some(provider_groups) => provider_groups.to_vec(),
                None => serde_json::from_slice::<Vec<Value>>(cache_key).map_err(to_io_error)?,
            };
            let provider_ref = json!({"provider_groups": &provider_groups});
            dictionary_copy_sinks.write_provider_group_members_shared(
                &provider_ref,
                dedupe,
                true,
            )?;
            let (entry, empty_npi_tin_only_normalization_count) =
                build_provider_entry_audited(&provider_ref, true)?;
            let provider_group_attempts = provider_groups.len() as u64;
            Ok((
                provider_groups,
                entry,
                empty_npi_tin_only_normalization_count,
                provider_group_attempts,
            ))
        })?;
    if cache_hit {
        dedupe.record_cached_provider_group_attempts(transform.provider_group_attempts);
    }
    dedupe
        .record_empty_npi_tin_only_normalizations(transform.empty_npi_tin_only_normalization_count);
    dedupe.record_quarantined_provider_identifiers(&transform.entry.quarantined_npi)?;
    dedupe.record_quarantined_provider_identifier_texts(&transform.entry.quarantined_npi_text)?;
    Ok(transform)
}

pub(crate) fn resolve_v4_inline_provider_transform(
    rate: &RateLite,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    cache: &V4InlineProviderTransformSharedCache,
) -> io::Result<Arc<V4InlineProviderTransform>> {
    if let Some(raw_provider_groups) = rate.provider_groups_raw.as_deref() {
        return resolve_v4_inline_provider_transform_with_key(
            V4InlineProviderTransformCacheKeyKind::ExactRawJson,
            raw_provider_groups.get().as_bytes(),
            None,
            dictionary_copy_sinks,
            dedupe,
            cache,
        );
    }
    let canonical_provider_groups =
        serde_json::to_vec(&rate.provider_groups).map_err(to_io_error)?;
    resolve_v4_inline_provider_transform_with_key(
        V4InlineProviderTransformCacheKeyKind::ParsedCanonicalJson,
        &canonical_provider_groups,
        Some(&rate.provider_groups),
        dictionary_copy_sinks,
        dedupe,
        cache,
    )
}

pub(crate) enum ResolvedWorkerProvider<'a> {
    Legacy {
        entry: ProviderEntryView<'a>,
        component_hashes: [i64; 1],
    },
    V4Factor {
        entry: Arc<V4ProviderSetFactorCacheEntry>,
        inline_transform: Option<Arc<V4InlineProviderTransform>>,
    },
}

impl ResolvedWorkerProvider<'_> {
    pub(crate) fn component_hashes(&self) -> &[i64] {
        match self {
            Self::Legacy {
                component_hashes, ..
            } => component_hashes,
            Self::V4Factor { entry, .. } => &entry.component_hashes,
        }
    }

    pub(crate) fn provider_group_hashes(&self) -> &[i64] {
        match self {
            Self::Legacy { entry, .. } => entry.provider_group_hashes(),
            Self::V4Factor { .. } => &[],
        }
    }

    pub(crate) fn provider_npis(&self) -> &[i64] {
        match self {
            Self::Legacy { entry, .. } => entry.npi(),
            Self::V4Factor { .. } => &[],
        }
    }

    pub(crate) fn provider_count(&self) -> i64 {
        match self {
            Self::Legacy { entry, .. } => entry.provider_count(),
            Self::V4Factor { entry, .. } => entry.provider_count,
        }
    }

    pub(crate) fn is_v4_factor(&self) -> bool {
        matches!(self, Self::V4Factor { .. })
    }

    pub(crate) fn inline_component(&self) -> Option<(i64, &[i64])> {
        match self {
            Self::V4Factor {
                inline_transform: Some(transform),
                ..
            } => Some((
                transform.entry.entry_hash,
                &transform.entry.provider_group_hashes,
            )),
            _ => None,
        }
    }

    pub(crate) fn legacy_entry(&self) -> Option<&ProviderEntryView<'_>> {
        match self {
            Self::Legacy { entry, .. } => Some(entry),
            Self::V4Factor { .. } => None,
        }
    }

    pub(crate) fn factor_entry(&self) -> Option<&V4ProviderSetFactorCacheEntry> {
        match self {
            Self::V4Factor { entry, .. } => Some(entry),
            Self::Legacy { .. } => None,
        }
    }

    pub(crate) fn factor_inline_npis(&self) -> &[i64] {
        match self {
            Self::V4Factor {
                inline_transform: Some(transform),
                ..
            } => &transform.entry.npi,
            _ => &[],
        }
    }

    pub(crate) fn inline_provider_groups(&self) -> &[Value] {
        match self {
            Self::V4Factor {
                inline_transform: Some(transform),
                ..
            } => &transform.provider_groups,
            _ => &[],
        }
    }

    pub(crate) fn emitted_npis(&self) -> EmittedProviderNpis<'_> {
        match self {
            Self::Legacy { entry, .. } => EmittedProviderNpis::Exact(entry.npi()),
            Self::V4Factor { entry, .. } => EmittedProviderNpis::Factor {
                provider_count: u64::try_from(entry.provider_count).unwrap_or(u64::MAX),
                inline_npis: self.factor_inline_npis(),
            },
        }
    }
}

pub(crate) fn resolve_worker_provider<'a>(
    provider_map: &'a HashMap<ProviderRefKey, ProviderEntry>,
    rate: &RateLite,
    dictionary_copy_sinks: &mut DictionaryCopySinks,
    dedupe: &SharedDedupe,
    provider_set_scope_cache: &mut ProviderSetScopeCache,
    context: &CompactContext,
) -> io::Result<Option<ResolvedWorkerProvider<'a>>> {
    if !provider_set_scope_cache.v4_factor_mode() {
        let Some(entry) =
            provider_entry_view_for_worker_rate(provider_map, rate, dictionary_copy_sinks, dedupe)?
        else {
            return Ok(None);
        };
        let component_hashes = [entry.entry_hash()];
        return Ok(Some(ResolvedWorkerProvider::Legacy {
            entry,
            component_hashes,
        }));
    }

    let inline_entry = if !rate.has_inline_provider_groups() {
        None
    } else {
        Some(resolve_v4_inline_provider_transform(
            rate,
            dictionary_copy_sinks,
            dedupe,
            &provider_set_scope_cache.v4_factors.shared.inline_transforms,
        )?)
    };
    let Some(entry) = provider_set_scope_cache.v4_factors.resolve(
        provider_map,
        &rate.provider_refs,
        inline_entry.as_ref().map(|entry| &entry.entry),
        rate,
        context,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(ResolvedWorkerProvider::V4Factor {
        entry,
        inline_transform: inline_entry,
    }))
}

pub(crate) fn record_skipped_inline_provider_quarantine(
    rate: &RateLite,
    dedupe: &SharedDedupe,
    allow_empty_npi_tin_only: bool,
) -> io::Result<()> {
    let parsed_provider_groups;
    let provider_groups = if let Some(raw_provider_groups) = rate.provider_groups_raw.as_deref() {
        parsed_provider_groups =
            serde_json::from_str::<Vec<Value>>(raw_provider_groups.get()).map_err(to_io_error)?;
        parsed_provider_groups.as_slice()
    } else {
        rate.provider_groups.as_slice()
    };
    if provider_groups.is_empty() {
        return Ok(());
    }
    for provider_group in provider_groups {
        let partition = if allow_empty_npi_tin_only {
            strict_npi_partition_allow_empty_tin_only(provider_group.get("npi"))?
        } else {
            strict_npi_partition(provider_group.get("npi"))?
        };
        dedupe.record_quarantined_provider_identifiers(&partition.quarantined)?;
        dedupe.record_quarantined_provider_identifier_texts(&partition.quarantined_text)?;
    }
    Ok(())
}

pub(crate) fn process_compact_rate_lites_worker<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
) -> io::Result<()> {
    process_compact_rate_lites_worker_inner(state, rates, procedure_value, false, None)
}

pub(crate) fn process_compact_rate_lites_worker_with_source<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
    source_inputs: &[SourceRateWitnessInput<'_>],
) -> io::Result<()> {
    process_compact_rate_lites_worker_inner(
        state,
        rates,
        procedure_value,
        false,
        Some(source_inputs),
    )
}

#[cfg(test)]
pub(crate) fn process_compact_rate_lites_worker_with_grouping<W: Write>(
    state: &mut SharedCompactState<'_, W>,
    rates: &[RateLite],
    procedure_value: &Value,
    group_negotiated_rate_chunks: bool,
) -> io::Result<()> {
    process_compact_rate_lites_worker_inner(
        state,
        rates,
        procedure_value,
        group_negotiated_rate_chunks,
        None,
    )
}

pub(crate) fn validate_unreferenced_provider_group_conflicts(
    rates: &[RateLite],
    provider_group_conflicts: &HashSet<ProviderRefKey>,
) -> io::Result<()> {
    if let Some(referenced_conflict) = rates.iter().find_map(|rate| {
        rate.provider_refs
            .iter()
            .find(|key| provider_group_conflicts.contains(*key))
    }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("referenced conflicting provider_group_id definition: {referenced_conflict}"),
        ));
    }
    Ok(())
}
