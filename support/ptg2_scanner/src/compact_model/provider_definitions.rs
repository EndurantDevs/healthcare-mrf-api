use super::combine_provider_entries;
use super::to_io_error;
use crate::ProviderSourceLocator;
use ptg2_scanner::normalize::strict_integer_text;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;

#[derive(Clone, Debug)]
pub(crate) struct ProviderEntry {
    pub(crate) entry_hash: i64,
    pub(crate) provider_group_scope_hash: i64,
    pub(crate) provider_count: i64,
    pub(crate) provider_group_hashes: Vec<i64>,
    pub(crate) npi: Vec<i64>,
    pub(crate) quarantined_npi: Vec<i64>,
    pub(crate) quarantined_npi_text: Vec<String>,
    pub(crate) network_names: Vec<String>,
    pub(crate) source_locators: Vec<ProviderSourceLocator>,
}

impl PartialEq for ProviderEntry {
    fn eq(&self, other: &Self) -> bool {
        self.entry_hash == other.entry_hash
            && self.provider_group_scope_hash == other.provider_group_scope_hash
            && self.provider_count == other.provider_count
            && self.provider_group_hashes == other.provider_group_hashes
            && self.npi == other.npi
            && self.quarantined_npi == other.quarantined_npi
            && self.quarantined_npi_text == other.quarantined_npi_text
            && self.network_names == other.network_names
    }
}

impl Eq for ProviderEntry {}

const PROVIDER_GROUP_CONFLICT_HASH_DOMAIN: &[u8] = b"PTG2_PROVIDER_GROUP_CONFLICT_SOURCE_ID_V1\0";
const PROVIDER_GROUP_DEFINITION_HASH_DOMAIN: &[u8] =
    b"PTG2_PROVIDER_GROUP_CONFLICT_DEFINITION_V1\0";
pub(crate) const MAX_PROVIDER_GROUP_CONFLICTS: usize = 1024;
pub(crate) const MAX_PROVIDER_GROUP_CONFLICTING_DEFINITIONS: usize = 4096;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) enum ProviderRefKey {
    Signed(i64),
    Unsigned(u64),
    Text(Box<str>),
}

impl ProviderRefKey {
    pub(crate) fn from_number(number: serde_json::Number, field_name: &str) -> io::Result<Self> {
        if let Some(value) = number.as_i64() {
            return Ok(Self::Signed(value));
        }
        if let Some(value) = number.as_u64() {
            return Ok(Self::Unsigned(value));
        }
        let canonical = strict_integer_text(&Value::Number(number), field_name)?;
        Ok(Self::from(canonical))
    }
}

impl<'de> Deserialize<'de> for ProviderRefKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::value::{
            F64Deserializer, I128Deserializer, MapAccessDeserializer, U128Deserializer,
        };

        fn number_key<'de, D>(deserializer: D) -> Result<ProviderRefKey, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            let number = serde_json::Number::deserialize(deserializer)?;
            ProviderRefKey::from_number(number, "provider_references element")
                .map_err(serde::de::Error::custom)
        }

        struct ProviderRefKeyVisitor;

        impl<'de> serde::de::Visitor<'de> for ProviderRefKeyVisitor {
            type Value = ProviderRefKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON number")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(ProviderRefKey::Signed(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(match i64::try_from(value) {
                    Ok(signed) => ProviderRefKey::Signed(signed),
                    Err(_) => ProviderRefKey::Unsigned(value),
                })
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                number_key(I128Deserializer::<E>::new(value))
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                number_key(U128Deserializer::<E>::new(value))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                number_key(F64Deserializer::<E>::new(value))
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                number_key(MapAccessDeserializer::new(map))
            }
        }

        deserializer.deserialize_any(ProviderRefKeyVisitor)
    }
}

impl From<String> for ProviderRefKey {
    fn from(value: String) -> Self {
        if let Ok(integer) = value.parse::<i64>() {
            Self::Signed(integer)
        } else if let Ok(integer) = value.parse::<u64>() {
            Self::Unsigned(integer)
        } else {
            Self::Text(value.into_boxed_str())
        }
    }
}

impl From<&str> for ProviderRefKey {
    fn from(value: &str) -> Self {
        Self::from(value.to_owned())
    }
}

impl std::fmt::Display for ProviderRefKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Signed(value) => value.fmt(formatter),
            Self::Unsigned(value) => value.fmt(formatter),
            Self::Text(value) => value.fmt(formatter),
        }
    }
}

fn domain_sha256_hex(domain: &[u8], payload: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(payload);
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) fn provider_ref_key_sha256(
    raw_source_sha256: &[u8; 32],
    key: &ProviderRefKey,
) -> String {
    let mut digest = Sha256::new();
    digest.update(PROVIDER_GROUP_CONFLICT_HASH_DOMAIN);
    digest.update(raw_source_sha256);
    digest.update(key.to_string().as_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn provider_entry_definition_sha256(entry: &ProviderEntry) -> io::Result<String> {
    let payload = serde_json::to_vec(&json!({
        "entry_hash": entry.entry_hash,
        "network_names": entry.network_names,
        "npi": entry.npi,
        "provider_count": entry.provider_count,
        "provider_group_hashes": entry.provider_group_hashes,
        "provider_group_scope_hash": entry.provider_group_scope_hash,
        "quarantined_npi": entry.quarantined_npi,
        "quarantined_npi_text": entry.quarantined_npi_text,
    }))
    .map_err(to_io_error)?;
    Ok(domain_sha256_hex(
        PROVIDER_GROUP_DEFINITION_HASH_DOMAIN,
        &payload,
    ))
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ProviderGroupDefinitionConflicts {
    pub(crate) definitions_by_key: HashMap<ProviderRefKey, BTreeMap<i64, ProviderEntry>>,
    pub(crate) definition_count: usize,
}

impl ProviderGroupDefinitionConflicts {
    pub(crate) fn record_entry(
        &mut self,
        key: ProviderRefKey,
        entry: ProviderEntry,
    ) -> io::Result<()> {
        if !self.definitions_by_key.contains_key(&key)
            && self.definitions_by_key.len() >= MAX_PROVIDER_GROUP_CONFLICTS
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider group conflicts exceed 1024 identifiers",
            ));
        }
        let scope_hash = entry.provider_group_scope_hash;
        let definitions = self.definitions_by_key.entry(key).or_default();
        if let Some(existing) = definitions.get(&scope_hash).cloned() {
            if existing != entry {
                definitions.insert(scope_hash, combine_provider_entries(existing, entry));
            }
            return Ok(());
        }
        if self.definition_count >= MAX_PROVIDER_GROUP_CONFLICTING_DEFINITIONS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider group conflicts exceed 4096 definitions",
            ));
        }
        definitions.insert(scope_hash, entry);
        self.definition_count += 1;
        Ok(())
    }

    pub(crate) fn keys(&self) -> HashSet<ProviderRefKey> {
        self.definitions_by_key.keys().cloned().collect()
    }

    pub(crate) fn payload(
        &self,
        raw_source_sha256: &[u8; 32],
    ) -> io::Result<Vec<(String, BTreeSet<String>)>> {
        let mut entries = self
            .definitions_by_key
            .iter()
            .map(|(key, definitions)| -> io::Result<_> {
                if definitions.len() < 2 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider group conflict has fewer than two definitions",
                    ));
                }
                let definition_sha256 = definitions
                    .values()
                    .map(provider_entry_definition_sha256)
                    .collect::<io::Result<BTreeSet<_>>>()?;
                if definition_sha256.len() < 2 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider group conflict definitions are not distinct",
                    ));
                }
                Ok((
                    provider_ref_key_sha256(raw_source_sha256, key),
                    definition_sha256,
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;
        entries.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        Ok(entries)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ProviderDefinitions {
    pub(crate) definitions_by_key:
        HashMap<ProviderRefKey, BTreeMap<i64, BTreeMap<String, ProviderEntry>>>,
    pub(crate) conflict_count: usize,
    pub(crate) conflicting_definition_count: usize,
}

impl ProviderDefinitions {
    pub(crate) fn insert(
        &mut self,
        key: ProviderRefKey,
        mut entry: ProviderEntry,
    ) -> io::Result<()> {
        let definition_sha256 = provider_entry_definition_sha256(&entry)?;
        let scope_hash = entry.provider_group_scope_hash;
        let prior_scope_count = self.definitions_by_key.get(&key).map_or(0, BTreeMap::len);
        let is_new_scope = !self
            .definitions_by_key
            .get(&key)
            .is_some_and(|scopes| scopes.contains_key(&scope_hash));
        if is_new_scope {
            let next_conflict_count = self
                .conflict_count
                .saturating_add(usize::from(prior_scope_count == 1));
            let next_definition_count =
                self.conflicting_definition_count
                    .saturating_add(match prior_scope_count {
                        0 => 0,
                        1 => 2,
                        _ => 1,
                    });
            if next_conflict_count > MAX_PROVIDER_GROUP_CONFLICTS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider group conflicts exceed 1024 identifiers",
                ));
            }
            if next_definition_count > MAX_PROVIDER_GROUP_CONFLICTING_DEFINITIONS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider group conflicts exceed 4096 definitions",
                ));
            }
            self.conflict_count = next_conflict_count;
            self.conflicting_definition_count = next_definition_count;
        }
        let definitions = self
            .definitions_by_key
            .entry(key)
            .or_default()
            .entry(scope_hash)
            .or_default();
        if let Some(existing) = definitions.get_mut(&definition_sha256) {
            if *existing != entry {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider definition digest collision",
                ));
            }
            existing.source_locators.append(&mut entry.source_locators);
            existing
                .source_locators
                .sort_unstable_by_key(|locator| (locator.shard, locator.offset, locator.length));
            existing.source_locators.dedup();
            existing.source_locators.truncate(1);
            return Ok(());
        }
        entry
            .source_locators
            .sort_unstable_by_key(|locator| (locator.shard, locator.offset, locator.length));
        entry.source_locators.dedup();
        entry.source_locators.truncate(1);
        definitions.insert(definition_sha256, entry);
        Ok(())
    }

    pub(crate) fn into_materialized(
        self,
    ) -> io::Result<(
        HashMap<ProviderRefKey, ProviderEntry>,
        ProviderGroupDefinitionConflicts,
    )> {
        let mut provider_map = HashMap::new();
        let mut conflicts = ProviderGroupDefinitionConflicts::default();
        for (key, scopes) in self.definitions_by_key {
            let is_conflict = scopes.len() > 1;
            for definitions in scopes.into_values() {
                let mut entries = definitions.into_values();
                let first = entries.next().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "provider definition scope is empty",
                    )
                })?;
                let entry = entries.fold(first, combine_provider_entries);
                if is_conflict {
                    conflicts.record_entry(key.clone(), entry)?;
                } else {
                    provider_map.insert(key.clone(), entry);
                }
            }
        }
        Ok((provider_map, conflicts))
    }
}

pub(crate) enum ProviderEntryView<'a> {
    Borrowed(&'a ProviderEntry),
    Owned(ProviderEntry),
}

impl<'a> ProviderEntryView<'a> {
    pub(crate) fn entry_hash(&self) -> i64 {
        match self {
            Self::Borrowed(entry) => entry.entry_hash,
            Self::Owned(entry) => entry.entry_hash,
        }
    }

    pub(crate) fn provider_count(&self) -> i64 {
        match self {
            Self::Borrowed(entry) => entry.provider_count,
            Self::Owned(entry) => entry.provider_count,
        }
    }

    pub(crate) fn provider_group_hashes(&self) -> &[i64] {
        match self {
            Self::Borrowed(entry) => &entry.provider_group_hashes,
            Self::Owned(entry) => &entry.provider_group_hashes,
        }
    }

    pub(crate) fn npi(&self) -> &[i64] {
        match self {
            Self::Borrowed(entry) => &entry.npi,
            Self::Owned(entry) => &entry.npi,
        }
    }

    pub(crate) fn network_names(&self) -> &[String] {
        match self {
            Self::Borrowed(entry) => &entry.network_names,
            Self::Owned(entry) => &entry.network_names,
        }
    }
}
