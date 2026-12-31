use crate::compact_model::ProviderEntry;
use crate::compact_model::ProviderEntryView;
use crate::compact_model::ProviderRefKey;
use crate::compact_model::RateLite;
use crate::compact_scan::rate_network_names;
use crate::compact_scan::CompactContext;
use crate::runtime_env as env;
use ptg2_scanner::hashing::checksum_i64_list;
use ptg2_scanner::hashing::hash_i64_list;
use ptg2_scanner::hashing::hash_string_list;
use ptg2_scanner::hashing::hash_text;
use ptg2_scanner::hashing::update_hash_string_list;
use ptg2_scanner::hashing::xxh3_63;
use ptg2_scanner::manifest::provider_set_global_id_from_group_hashes_and_network_names;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::normalize::canonical_text_list;
use ptg2_scanner::progress::ScannerSemanticProgress;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use xxhash_rust::xxh3::Xxh3;

mod inline_transform;

pub(crate) use inline_transform::*;

pub(crate) fn provider_set_scope_hash(
    sorted_provider_group_hashes: &[i64],
    sorted_network_names: &[String],
) -> String {
    hash_text(
        "provider_set_network_scope_v1",
        &[
            hash_i64_list("provider_set_members_v1", sorted_provider_group_hashes),
            hash_string_list("provider_set_network_names_v1", sorted_network_names),
        ],
    )
}

pub(crate) struct ProviderSetScopeCache {
    pub(crate) buckets: HashMap<i64, Vec<ProviderSetScopeCacheEntry>>,
    pub(crate) entry_count: usize,
    pub(crate) v4_factors: V4ProviderSetFactorCache,
}

const PROVIDER_SET_SCOPE_CACHE_MAX_ENTRIES: usize = 131_072;

impl Default for ProviderSetScopeCache {
    fn default() -> Self {
        Self::with_v4_factor_mode(false)
    }
}

impl ProviderSetScopeCache {
    pub(crate) fn configured(
        shared: Arc<V4ProviderSetFactorSharedCache>,
        provider_graph_v4_factor_mode: bool,
    ) -> Self {
        Self {
            buckets: HashMap::new(),
            entry_count: 0,
            v4_factors: V4ProviderSetFactorCache::new(provider_graph_v4_factor_mode, shared),
        }
    }

    pub(crate) fn with_v4_factor_mode(enabled: bool) -> Self {
        let shared = Arc::new(V4ProviderSetFactorSharedCache::new(u64::MAX));
        Self {
            buckets: HashMap::new(),
            entry_count: 0,
            v4_factors: V4ProviderSetFactorCache::new(enabled, shared),
        }
    }

    pub(crate) fn v4_factor_mode(&self) -> bool {
        self.v4_factors.enabled
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct V4ProviderSetFactorMetrics {
    pub(crate) reference_only_rates: u64,
    pub(crate) inline_only_rates: u64,
    pub(crate) mixed_rates: u64,
    pub(crate) cache_hits: u64,
    pub(crate) cache_misses: u64,
    pub(crate) cache_resets: u64,
    pub(crate) npi_union_attempts: u64,
    pub(crate) flat_group_union_attempts: u64,
}

#[derive(Debug)]
pub(crate) struct V4ProviderSetFactorCacheEntry {
    pub(crate) component_hashes: Vec<i64>,
    pub(crate) network_names: Vec<String>,
    pub(crate) provider_set_hash: String,
    pub(crate) provider_set_global_id: GlobalId128,
    pub(crate) provider_count: i64,
}

const V4_PROVIDER_FACTOR_CACHE_SHARDS: usize = 64;
pub(crate) const DEFAULT_V4_PROVIDER_FACTOR_CACHE_MAX_BYTES: usize = 1024 * 1024 * 1024;
pub(crate) const V4_INLINE_PROVIDER_TRANSFORM_CACHE_SHARDS: usize = 16;
pub(crate) const DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;

pub(crate) struct V4ProviderSetFactorSharedCache {
    pub(crate) buckets: Vec<Mutex<HashMap<i64, Vec<Arc<V4ProviderSetFactorCacheEntry>>>>>,
    pub(crate) entry_count: AtomicU64,
    pub(crate) estimated_bytes: AtomicU64,
    pub(crate) max_estimated_bytes: u64,
    pub(crate) semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    pub(crate) inline_transforms: V4InlineProviderTransformSharedCache,
}

impl V4ProviderSetFactorSharedCache {
    #[cfg(test)]
    pub(crate) fn configured() -> io::Result<Self> {
        Self::configured_for_mode(true)
    }

    pub(crate) fn configured_for_mode(provider_graph_v4_factor_mode: bool) -> io::Result<Self> {
        let name = "HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES";
        let max_bytes = match env::var(name) {
            Ok(raw) => {
                let Some(max_bytes) = raw.trim().parse::<u64>().ok().filter(|value| *value > 0)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{name} must be a positive integer byte count"),
                    ));
                };
                max_bytes
            }
            Err(env::VarError::NotPresent) => DEFAULT_V4_PROVIDER_FACTOR_CACHE_MAX_BYTES as u64,
            Err(error) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} is unreadable: {error}"),
                ));
            }
        };
        let inline_transforms = if provider_graph_v4_factor_mode {
            V4InlineProviderTransformSharedCache::configured()?
        } else {
            V4InlineProviderTransformSharedCache::new(0)
        };
        Ok(Self::new_with_inline_transforms_for_mode(
            max_bytes,
            inline_transforms,
            provider_graph_v4_factor_mode,
        ))
    }

    pub(crate) fn new(max_estimated_bytes: u64) -> Self {
        Self::new_with_inline_transforms(
            max_estimated_bytes,
            V4InlineProviderTransformSharedCache::new(
                DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES as u64,
            ),
        )
    }

    pub(crate) fn new_with_inline_transforms(
        max_estimated_bytes: u64,
        inline_transforms: V4InlineProviderTransformSharedCache,
    ) -> Self {
        Self::new_with_inline_transforms_for_mode(max_estimated_bytes, inline_transforms, true)
    }

    pub(crate) fn new_with_inline_transforms_for_mode(
        max_estimated_bytes: u64,
        inline_transforms: V4InlineProviderTransformSharedCache,
        provider_graph_v4_factor_mode: bool,
    ) -> Self {
        Self {
            buckets: (0..V4_PROVIDER_FACTOR_CACHE_SHARDS)
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
            entry_count: AtomicU64::new(0),
            estimated_bytes: AtomicU64::new(0),
            max_estimated_bytes,
            semantic_progress: provider_graph_v4_factor_mode
                .then(|| Arc::new(ScannerSemanticProgress::default())),
            inline_transforms,
        }
    }

    pub(crate) fn insert_reserved_bytes(&self, amount: u64) -> io::Result<()> {
        let previous = self.estimated_bytes.fetch_add(amount, Ordering::AcqRel);
        if previous.saturating_add(amount) > self.max_estimated_bytes {
            self.estimated_bytes.fetch_sub(amount, Ordering::AcqRel);
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "V4 provider factor cache admission rejected estimated {} bytes above configured limit {}",
                    previous.saturating_add(amount),
                    self.max_estimated_bytes,
                ),
            ));
        }
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.entry_count.load(Ordering::Acquire),
            self.estimated_bytes.load(Ordering::Acquire),
            self.max_estimated_bytes,
        )
    }

    pub(crate) fn semantic_progress_if_enabled(&self) -> Option<Arc<ScannerSemanticProgress>> {
        self.semantic_progress.as_ref().map(Arc::clone)
    }
}

pub(crate) struct V4ProviderSetFactorCache {
    pub(crate) enabled: bool,
    pub(crate) buckets: HashMap<i64, Vec<Arc<V4ProviderSetFactorCacheEntry>>>,
    pub(crate) shared: Arc<V4ProviderSetFactorSharedCache>,
    pub(crate) metrics: V4ProviderSetFactorMetrics,
}

impl V4ProviderSetFactorCache {
    pub(crate) fn new(enabled: bool, shared: Arc<V4ProviderSetFactorSharedCache>) -> Self {
        Self {
            enabled,
            buckets: HashMap::new(),
            shared,
            metrics: V4ProviderSetFactorMetrics::default(),
        }
    }

    pub(crate) fn resolve(
        &mut self,
        provider_map: &HashMap<ProviderRefKey, ProviderEntry>,
        provider_refs: &[ProviderRefKey],
        inline: Option<&ProviderEntry>,
        rate: &RateLite,
        context: &CompactContext,
    ) -> io::Result<Option<Arc<V4ProviderSetFactorCacheEntry>>> {
        debug_assert!(self.enabled);
        let semantic_progress = self
            .shared
            .semantic_progress
            .as_deref()
            .expect("enabled V4 factor cache must retain semantic progress");
        match (provider_refs.is_empty(), inline.is_some()) {
            (false, false) => {
                self.metrics.reference_only_rates =
                    self.metrics.reference_only_rates.saturating_add(1)
            }
            (true, true) => {
                self.metrics.inline_only_rates = self.metrics.inline_only_rates.saturating_add(1)
            }
            (false, true) => self.metrics.mixed_rates = self.metrics.mixed_rates.saturating_add(1),
            (true, false) => return Ok(None),
        }

        // Only component IDs and small network labels participate in the hot
        // cache probe. The exact group/NPI unions run only on a shared cache
        // miss and are streamed without retaining the expanded vectors.
        let mut component_hashes =
            Vec::with_capacity(provider_refs.len() + usize::from(inline.is_some()));
        let mut provider_network_names = Vec::new();
        for key in provider_refs {
            let Some(entry) = provider_map.get(key) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unresolved provider reference: {key}"),
                ));
            };
            component_hashes.push(entry.entry_hash);
            provider_network_names.extend(entry.network_names.iter().cloned());
        }
        if let Some(entry) = inline {
            component_hashes.push(entry.entry_hash);
            provider_network_names.extend(entry.network_names.iter().cloned());
        }
        component_hashes.sort_unstable();
        component_hashes.dedup();
        provider_network_names = canonical_text_list(provider_network_names, false);
        if component_hashes.is_empty() {
            return Ok(None);
        }
        let network_names = rate_network_names(rate, &provider_network_names, context);
        let component_key =
            checksum_i64_list("provider_set_factor_components_v1", &component_hashes);
        let network_key = hash_string_list("provider_set_factor_networks_v1", &network_names);
        let mut key_payload = component_key.to_string();
        key_payload.push('\x1f');
        key_payload.push_str(&network_key);
        let bucket_key = xxh3_63(key_payload.as_bytes()) as i64;
        if let Some(entry_index) = self.buckets.get(&bucket_key).and_then(|bucket| {
            bucket.iter().position(|entry| {
                entry.component_hashes == component_hashes && entry.network_names == network_names
            })
        }) {
            self.metrics.cache_hits = self.metrics.cache_hits.saturating_add(1);
            return Ok(self
                .buckets
                .get(&bucket_key)
                .and_then(|bucket| bucket.get(entry_index))
                .cloned());
        }

        // References were validated above; preserve first-entry selection before the shared lock.
        let mut components = BTreeMap::new();
        for key in provider_refs {
            let entry = &provider_map[key];
            components.entry(entry.entry_hash).or_insert(entry);
        }
        if let Some(entry) = inline {
            components.entry(entry.entry_hash).or_insert(entry);
        }
        self.metrics.cache_misses = self.metrics.cache_misses.saturating_add(1);
        let shared_index = (bucket_key as u64 as usize) % self.shared.buckets.len();
        let mut shared_bucket = crate::lock_mutex(
            &self.shared.buckets[shared_index],
            "provider set factor cache",
        )?;
        let shared_entry = if let Some(entry) = shared_bucket
            .get(&bucket_key)
            .and_then(|bucket| {
                bucket.iter().find(|entry| {
                    entry.component_hashes == component_hashes
                        && entry.network_names == network_names
                })
            })
            .cloned()
        {
            entry
        } else {
            let group_lists = components
                .values()
                .map(|entry| entry.provider_group_hashes.as_slice())
                .collect::<Vec<_>>();
            let npi_lists = components
                .values()
                .map(|entry| entry.npi.as_slice())
                .collect::<Vec<_>>();
            let (provider_set_hash, provider_set_global_id) =
                legacy_provider_set_identity_from_sorted_lists(
                    &group_lists,
                    &network_names,
                    semantic_progress,
                )?;
            let provider_count =
                i64::try_from(sorted_unique_i64_count_with_visits(&npi_lists, |amount| {
                    semantic_progress.record_provider_npi_union_visits(amount);
                }))
                .unwrap_or(i64::MAX);
            let entry = Arc::new(V4ProviderSetFactorCacheEntry {
                component_hashes: component_hashes.clone(),
                network_names: network_names.clone(),
                provider_set_hash,
                provider_set_global_id,
                provider_count,
            });
            let estimated_bytes = estimated_v4_factor_entry_bytes(&entry);
            self.shared.insert_reserved_bytes(estimated_bytes)?;
            shared_bucket
                .entry(bucket_key)
                .or_default()
                .push(Arc::clone(&entry));
            self.shared.entry_count.fetch_add(1, Ordering::AcqRel);
            self.metrics.flat_group_union_attempts =
                self.metrics.flat_group_union_attempts.saturating_add(1);
            self.metrics.npi_union_attempts = self.metrics.npi_union_attempts.saturating_add(1);
            entry
        };
        drop(shared_bucket);
        self.buckets
            .entry(bucket_key)
            .or_default()
            .push(Arc::clone(&shared_entry));
        Ok(Some(shared_entry))
    }
}

fn estimated_v4_factor_entry_bytes(entry: &V4ProviderSetFactorCacheEntry) -> u64 {
    let strings = entry
        .network_names
        .iter()
        .map(|value| value.capacity() as u64)
        .sum::<u64>();
    (std::mem::size_of::<V4ProviderSetFactorCacheEntry>() as u64)
        .saturating_add((entry.component_hashes.capacity() * std::mem::size_of::<i64>()) as u64)
        .saturating_add((entry.network_names.capacity() * std::mem::size_of::<String>()) as u64)
        .saturating_add(strings)
        .saturating_add(entry.provider_set_hash.capacity() as u64)
        // Conservatively cover the shared HashMap bucket plus per-worker
        // front-cache Arc/map entries without retaining any union members.
        .saturating_add(1024)
}

const SEMANTIC_UNION_VISIT_BATCH: u64 = 65_536;

fn for_each_sorted_unique_i64_with_visits(
    lists: &[&[i64]],
    mut consume: impl FnMut(i64),
    mut record_visits: impl FnMut(u64),
) -> u64 {
    let mut heap = BinaryHeap::new();
    for (list_index, list) in lists.iter().enumerate() {
        if let Some(&value) = list.first() {
            heap.push(Reverse((value, list_index, 0usize)));
        }
    }
    let mut previous = None;
    let mut count = 0u64;
    let mut pending_visits = 0u64;
    while let Some(Reverse((value, list_index, item_index))) = heap.pop() {
        pending_visits = pending_visits.saturating_add(1);
        if pending_visits >= SEMANTIC_UNION_VISIT_BATCH {
            record_visits(pending_visits);
            pending_visits = 0;
        }
        if previous != Some(value) {
            consume(value);
            count = count.saturating_add(1);
            previous = Some(value);
        }
        let next_index = item_index + 1;
        if let Some(&next) = lists[list_index].get(next_index) {
            heap.push(Reverse((next, list_index, next_index)));
        }
    }
    record_visits(pending_visits);
    count
}

fn sorted_unique_i64_count_with_visits(lists: &[&[i64]], record_visits: impl FnMut(u64)) -> u64 {
    for_each_sorted_unique_i64_with_visits(lists, |_| {}, record_visits)
}

pub(crate) fn sorted_unique_i64_nth(lists: &[&[i64]], wanted: u64) -> Option<i64> {
    let mut heap = BinaryHeap::new();
    for (list_index, list) in lists.iter().enumerate() {
        if let Some(&value) = list.first() {
            heap.push(Reverse((value, list_index, 0usize)));
        }
    }
    let mut previous = None;
    let mut ordinal = 0u64;
    while let Some(Reverse((value, list_index, item_index))) = heap.pop() {
        if previous != Some(value) {
            if ordinal == wanted {
                return Some(value);
            }
            ordinal = ordinal.saturating_add(1);
            previous = Some(value);
        }
        let next_index = item_index + 1;
        if let Some(&next) = lists[list_index].get(next_index) {
            heap.push(Reverse((next, list_index, next_index)));
        }
    }
    None
}

fn update_v4_factor_hash_field(hasher: &mut Xxh3, value: &[u8]) {
    let mut length = itoa::Buffer::new();
    hasher.update(b"\x1f");
    hasher.update(length.format(value.len()).as_bytes());
    hasher.update(b":");
    hasher.update(value);
}

fn legacy_provider_set_identity_from_sorted_lists(
    group_lists: &[&[i64]],
    network_names: &[String],
    semantic_progress: &ScannerSemanticProgress,
) -> io::Result<(String, GlobalId128)> {
    let group_count = sorted_unique_i64_count_with_visits(group_lists, |amount| {
        semantic_progress.record_provider_group_union_visits(amount);
    });
    let group_count = match usize::try_from(group_count) {
        Ok(group_count) => group_count,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 provider group union exceeds addressable identity width",
            ));
        }
    };
    let mut member_hasher = Xxh3::new();
    member_hasher.update(b"provider_set_members_v1");
    member_hasher.update(b"I");
    let mut count_buffer = itoa::Buffer::new();
    update_v4_factor_hash_field(
        &mut member_hasher,
        count_buffer.format(group_count).as_bytes(),
    );
    let mut global_hasher = Xxh3::new();
    global_hasher.update(b"provider_set_network_manifest_v1");
    for_each_sorted_unique_i64_with_visits(
        group_lists,
        |group| {
            let mut value_buffer = itoa::Buffer::new();
            update_v4_factor_hash_field(&mut member_hasher, value_buffer.format(group).as_bytes());
            global_hasher.update(b"\x1fgroup:");
            global_hasher.update(&group.to_le_bytes());
        },
        |amount| {
            semantic_progress.record_provider_group_union_visits(amount);
        },
    );
    let group_digest = format!("{:016x}", member_hasher.digest() & ((1u64 << 63) - 1));
    let provider_set_hash = hash_text(
        "provider_set_network_scope_v1",
        &[
            group_digest,
            hash_string_list("provider_set_network_names_v1", network_names),
        ],
    );
    update_hash_string_list(&mut global_hasher, network_names);
    Ok((
        provider_set_hash,
        GlobalId128(global_hasher.digest128().to_le_bytes()),
    ))
}

pub(crate) struct ProviderSetScopeCacheEntry {
    pub(crate) provider_group_hashes: Vec<i64>,
    pub(crate) provider_network_names: Vec<String>,
    pub(crate) rate_network_names: Vec<String>,
    pub(crate) provider_set_hash: String,
    pub(crate) provider_set_global_id: GlobalId128,
    pub(crate) network_names: Vec<String>,
}

pub(crate) struct CachedProviderSetScope<'a> {
    pub(crate) provider_set_hash: &'a str,
    pub(crate) provider_set_global_id: GlobalId128,
    pub(crate) network_names: &'a [String],
}

impl ProviderSetScopeCache {
    pub(crate) fn resolve<'a>(
        &'a mut self,
        provider_entry: &ProviderEntryView<'_>,
        rate: &RateLite,
        context: &CompactContext,
    ) -> CachedProviderSetScope<'a> {
        if self.entry_count >= PROVIDER_SET_SCOPE_CACHE_MAX_ENTRIES {
            self.buckets.clear();
            self.entry_count = 0;
        }
        let bucket = self.buckets.entry(provider_entry.entry_hash()).or_default();
        let entry_index = bucket.iter().position(|entry| {
            entry.provider_group_hashes == provider_entry.provider_group_hashes()
                && entry.provider_network_names == provider_entry.network_names()
                && entry.rate_network_names == rate.network_names
        });
        let entry_index = match entry_index {
            Some(entry_index) => entry_index,
            None => {
                let network_names =
                    rate_network_names(rate, provider_entry.network_names(), context);
                let provider_set_hash =
                    provider_set_scope_hash(provider_entry.provider_group_hashes(), &network_names);
                let provider_set_global_id =
                    provider_set_global_id_from_group_hashes_and_network_names(
                        provider_entry.provider_group_hashes(),
                        &network_names,
                    );
                bucket.push(ProviderSetScopeCacheEntry {
                    provider_group_hashes: provider_entry.provider_group_hashes().to_vec(),
                    provider_network_names: provider_entry.network_names().to_vec(),
                    rate_network_names: rate.network_names.clone(),
                    provider_set_hash,
                    provider_set_global_id,
                    network_names,
                });
                self.entry_count += 1;
                bucket.len() - 1
            }
        };
        let entry = &bucket[entry_index];
        CachedProviderSetScope {
            provider_set_hash: &entry.provider_set_hash,
            provider_set_global_id: entry.provider_set_global_id,
            network_names: &entry.network_names,
        }
    }
}
