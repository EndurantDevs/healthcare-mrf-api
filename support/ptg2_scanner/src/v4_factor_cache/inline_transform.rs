use super::DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES;
use super::V4_INLINE_PROVIDER_TRANSFORM_CACHE_SHARDS;
use crate::compact_model::ProviderEntry;
use crate::runtime_env as env;
use serde_json::Value;
use std::collections::HashMap;
use std::io;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use xxhash_rust::xxh3::Xxh3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum V4InlineProviderTransformCacheKeyKind {
    ExactRawJson,
    ParsedCanonicalJson,
}

pub(crate) fn v4_inline_provider_transform_digest(
    kind: V4InlineProviderTransformCacheKeyKind,
    bytes: &[u8],
) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(b"ptg2_v4_inline_provider_groups_raw_v1");
    hasher.update(&[match kind {
        V4InlineProviderTransformCacheKeyKind::ExactRawJson => 1,
        V4InlineProviderTransformCacheKeyKind::ParsedCanonicalJson => 2,
    }]);
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
    hasher.digest()
}

#[derive(Debug)]
pub(crate) struct V4InlineProviderTransform {
    pub(crate) cache_key_kind: V4InlineProviderTransformCacheKeyKind,
    pub(crate) cache_key: Arc<[u8]>,
    pub(crate) provider_groups: Arc<[Value]>,
    pub(crate) entry: ProviderEntry,
    pub(crate) empty_npi_tin_only_normalization_count: u64,
    pub(crate) provider_group_attempts: u64,
}

fn estimated_json_value_heap_bytes(value: &Value) -> u64 {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(value) => value.capacity() as u64,
        Value::Array(values) => {
            (values.capacity() * std::mem::size_of::<Value>()) as u64
                + values
                    .iter()
                    .map(estimated_json_value_heap_bytes)
                    .sum::<u64>()
        }
        Value::Object(values) => values
            .iter()
            .map(|(key, value)| {
                (std::mem::size_of::<String>() + std::mem::size_of::<Value>() + 64) as u64
                    + key.capacity() as u64
                    + estimated_json_value_heap_bytes(value)
            })
            .sum(),
    }
}

pub(crate) fn estimated_v4_inline_provider_transform_bytes(
    transform: &V4InlineProviderTransform,
) -> u64 {
    let network_name_bytes = transform
        .entry
        .network_names
        .iter()
        .map(|value| value.capacity() as u64)
        .sum::<u64>();
    let quarantined_npi_text_bytes = transform
        .entry
        .quarantined_npi_text
        .iter()
        .map(|value| value.capacity() as u64)
        .sum::<u64>();
    (std::mem::size_of::<V4InlineProviderTransform>() as u64)
        .saturating_add(transform.cache_key.len() as u64)
        .saturating_add((transform.provider_groups.len() * std::mem::size_of::<Value>()) as u64)
        .saturating_add(
            transform
                .provider_groups
                .iter()
                .map(estimated_json_value_heap_bytes)
                .sum::<u64>(),
        )
        .saturating_add(
            (transform.entry.provider_group_hashes.capacity() * std::mem::size_of::<i64>()) as u64,
        )
        .saturating_add((transform.entry.npi.capacity() * std::mem::size_of::<i64>()) as u64)
        .saturating_add(
            (transform.entry.quarantined_npi.capacity() * std::mem::size_of::<i64>()) as u64,
        )
        .saturating_add(
            (transform.entry.quarantined_npi_text.capacity() * std::mem::size_of::<String>())
                as u64,
        )
        .saturating_add(quarantined_npi_text_bytes)
        .saturating_add(
            (transform.entry.network_names.capacity() * std::mem::size_of::<String>()) as u64,
        )
        .saturating_add(network_name_bytes)
        // Conservatively cover the Arc, collision bucket, and HashMap entry.
        .saturating_add(512)
}

#[derive(Default)]
pub(crate) struct V4InlineProviderTransformCacheShard {
    pub(crate) buckets: HashMap<u64, Vec<Arc<V4InlineProviderTransform>>>,
    pub(crate) entry_count: u64,
    pub(crate) estimated_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct V4InlineProviderTransformCacheSnapshot {
    pub(crate) hits: u64,
    pub(crate) misses: u64,
    pub(crate) transforms: u64,
    pub(crate) evictions: u64,
    pub(crate) evicted_entries: u64,
    pub(crate) bypasses: u64,
    pub(crate) entries: u64,
    pub(crate) estimated_bytes: u64,
    pub(crate) peak_estimated_bytes: u64,
    pub(crate) max_estimated_bytes: u64,
}

pub(crate) struct V4InlineProviderTransformSharedCache {
    pub(crate) shards: Vec<Mutex<V4InlineProviderTransformCacheShard>>,
    pub(crate) shard_max_estimated_bytes: Vec<u64>,
    pub(crate) hits: AtomicU64,
    pub(crate) misses: AtomicU64,
    pub(crate) transforms: AtomicU64,
    pub(crate) evictions: AtomicU64,
    pub(crate) evicted_entries: AtomicU64,
    pub(crate) bypasses: AtomicU64,
    pub(crate) entry_count: AtomicU64,
    pub(crate) estimated_bytes: AtomicU64,
    pub(crate) peak_estimated_bytes: AtomicU64,
    pub(crate) max_estimated_bytes: u64,
}

impl V4InlineProviderTransformSharedCache {
    pub(crate) fn configured() -> io::Result<Self> {
        let name = "HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES";
        let max_bytes = match env::var(name) {
            Ok(raw) => raw.trim().parse::<u64>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be a non-negative integer byte count"),
                )
            })?,
            Err(env::VarError::NotPresent) => {
                DEFAULT_V4_INLINE_PROVIDER_TRANSFORM_CACHE_MAX_BYTES as u64
            }
            Err(error) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} is unreadable: {error}"),
                ));
            }
        };
        Ok(Self::new(max_bytes))
    }

    pub(crate) fn new(max_estimated_bytes: u64) -> Self {
        Self::new_with_shards(
            max_estimated_bytes,
            V4_INLINE_PROVIDER_TRANSFORM_CACHE_SHARDS,
        )
    }

    pub(crate) fn new_with_shards(max_estimated_bytes: u64, shard_count: usize) -> Self {
        let shard_count = shard_count.max(1);
        let base = max_estimated_bytes / shard_count as u64;
        let remainder = max_estimated_bytes % shard_count as u64;
        let shard_max_estimated_bytes = (0..shard_count)
            .map(|index| base + u64::from((index as u64) < remainder))
            .collect();
        Self {
            shards: (0..shard_count)
                .map(|_| Mutex::new(V4InlineProviderTransformCacheShard::default()))
                .collect(),
            shard_max_estimated_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            transforms: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            evicted_entries: AtomicU64::new(0),
            bypasses: AtomicU64::new(0),
            entry_count: AtomicU64::new(0),
            estimated_bytes: AtomicU64::new(0),
            peak_estimated_bytes: AtomicU64::new(0),
            max_estimated_bytes,
        }
    }

    pub(crate) fn resolve_or_insert(
        &self,
        digest: u64,
        cache_key_kind: V4InlineProviderTransformCacheKeyKind,
        cache_key: &[u8],
        build: impl FnOnce() -> io::Result<(Vec<Value>, ProviderEntry, u64, u64)>,
    ) -> io::Result<(Arc<V4InlineProviderTransform>, bool)> {
        let shard_index = digest as usize % self.shards.len();
        let mut shard = self.shards[shard_index]
            .lock()
            .map_err(|_| io::Error::other("V4 inline transform cache lock poisoned"))?;
        if let Some(transform) = shard.buckets.get(&digest).and_then(|bucket| {
            bucket.iter().find(|entry| {
                entry.cache_key_kind == cache_key_kind && entry.cache_key.as_ref() == cache_key
            })
        }) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok((Arc::clone(transform), true));
        }

        self.misses.fetch_add(1, Ordering::Relaxed);
        self.transforms.fetch_add(1, Ordering::Relaxed);
        let (
            provider_groups,
            entry,
            empty_npi_tin_only_normalization_count,
            provider_group_attempts,
        ) = build()?;
        let transform = Arc::new(V4InlineProviderTransform {
            cache_key_kind,
            cache_key: Arc::from(cache_key),
            provider_groups: provider_groups.into(),
            entry,
            empty_npi_tin_only_normalization_count,
            provider_group_attempts,
        });
        let estimated_bytes = estimated_v4_inline_provider_transform_bytes(&transform);
        let shard_max_estimated_bytes = self.shard_max_estimated_bytes[shard_index];
        if estimated_bytes > shard_max_estimated_bytes {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            return Ok((transform, false));
        }

        if shard.estimated_bytes.saturating_add(estimated_bytes) > shard_max_estimated_bytes {
            let evicted_entries = shard.entry_count;
            let evicted_bytes = shard.estimated_bytes;
            shard.buckets.clear();
            shard.entry_count = 0;
            shard.estimated_bytes = 0;
            self.entry_count
                .fetch_sub(evicted_entries, Ordering::AcqRel);
            self.estimated_bytes
                .fetch_sub(evicted_bytes, Ordering::AcqRel);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            self.evicted_entries
                .fetch_add(evicted_entries, Ordering::Relaxed);
        }

        shard
            .buckets
            .entry(digest)
            .or_default()
            .push(Arc::clone(&transform));
        shard.entry_count = shard.entry_count.saturating_add(1);
        shard.estimated_bytes = shard.estimated_bytes.saturating_add(estimated_bytes);
        self.entry_count.fetch_add(1, Ordering::AcqRel);
        let total_estimated_bytes = self
            .estimated_bytes
            .fetch_add(estimated_bytes, Ordering::AcqRel)
            .saturating_add(estimated_bytes);
        self.peak_estimated_bytes
            .fetch_max(total_estimated_bytes, Ordering::AcqRel);
        debug_assert!(total_estimated_bytes <= self.max_estimated_bytes);
        Ok((transform, false))
    }

    pub(crate) fn snapshot(&self) -> V4InlineProviderTransformCacheSnapshot {
        V4InlineProviderTransformCacheSnapshot {
            hits: self.hits.load(Ordering::Acquire),
            misses: self.misses.load(Ordering::Acquire),
            transforms: self.transforms.load(Ordering::Acquire),
            evictions: self.evictions.load(Ordering::Acquire),
            evicted_entries: self.evicted_entries.load(Ordering::Acquire),
            bypasses: self.bypasses.load(Ordering::Acquire),
            entries: self.entry_count.load(Ordering::Acquire),
            estimated_bytes: self.estimated_bytes.load(Ordering::Acquire),
            peak_estimated_bytes: self.peak_estimated_bytes.load(Ordering::Acquire),
            max_estimated_bytes: self.max_estimated_bytes,
        }
    }
}
