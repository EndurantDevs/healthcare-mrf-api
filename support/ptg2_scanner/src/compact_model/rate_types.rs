use super::ProviderRefKey;
#[cfg(test)]
use ptg2_scanner::hashing::hash_string_list;
use ptg2_scanner::manifest::price_set_global_id_from_sorted_atom_ids;
use ptg2_scanner::manifest::provider_set_global_id_from_group_hashes_and_network_names;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::manifest::PriceAtomParts;
use ptg2_scanner::normalize::compare_canonical_decimal_text;
use ptg2_scanner::normalize::deserialize_service_codes;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::Value;
use std::collections::HashMap;
use std::io;

#[derive(Clone, Debug)]
pub(crate) struct RateLite {
    pub(crate) provider_refs: Vec<ProviderRefKey>,
    pub(crate) provider_groups: Vec<Value>,
    pub(crate) provider_groups_raw: Option<Box<RawValue>>,
    pub(crate) network_names: Vec<String>,
    pub(crate) prices: Vec<PriceLite>,
    pub(crate) prepared_price_set: Option<PriceSetLite>,
}

impl PartialEq for RateLite {
    fn eq(&self, other: &Self) -> bool {
        self.provider_refs == other.provider_refs
            && self.provider_groups == other.provider_groups
            && self.provider_groups_raw.as_deref().map(RawValue::get)
                == other.provider_groups_raw.as_deref().map(RawValue::get)
            && self.network_names == other.network_names
            && self.prices == other.prices
            && self.prepared_price_set == other.prepared_price_set
    }
}

impl Eq for RateLite {}

impl RateLite {
    pub(crate) fn price_count(&self) -> usize {
        self.prepared_price_set
            .as_ref()
            .map_or(self.prices.len(), |price_set| price_set.atoms.len())
    }

    pub(crate) fn has_inline_provider_groups(&self) -> bool {
        self.provider_groups_raw
            .as_deref()
            .is_some_and(|raw| !raw_provider_groups_is_empty(raw))
            || !self.provider_groups.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PriceLite {
    pub(crate) negotiated_type: Option<String>,
    pub(crate) negotiated_rate: String,
    pub(crate) expiration_date: Option<String>,
    pub(crate) service_code: Vec<String>,
    pub(crate) billing_class: Option<String>,
    pub(crate) setting: Option<String>,
    pub(crate) billing_code_modifier: Vec<String>,
    pub(crate) additional_information: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct RateLiteWire {
    #[serde(default)]
    pub(crate) provider_references: Vec<serde_json::Number>,
    #[serde(default)]
    pub(crate) provider_groups: Vec<Value>,
    #[serde(default)]
    pub(crate) negotiated_prices: Vec<PriceLiteWire>,
    #[serde(default)]
    pub(crate) network_name: StringOrStrings,
    #[serde(default)]
    pub(crate) network_names: StringOrStrings,
}

#[derive(Deserialize)]
pub(crate) struct V4RateLiteWire {
    #[serde(default)]
    pub(crate) provider_references: Vec<ProviderRefKey>,
    #[serde(default)]
    pub(crate) provider_groups: Option<Box<RawValue>>,
    #[serde(default)]
    pub(crate) negotiated_prices: Vec<PriceLiteWire>,
    #[serde(default)]
    pub(crate) network_name: StringOrStrings,
    #[serde(default)]
    pub(crate) network_names: StringOrStrings,
}

fn raw_provider_groups_is_empty(raw: &RawValue) -> bool {
    let bytes = raw.get().as_bytes();
    let start = bytes.iter().position(|byte| !byte.is_ascii_whitespace());
    let end = bytes.iter().rposition(|byte| !byte.is_ascii_whitespace());
    matches!(
        (start, end),
        (Some(start), Some(end))
            if bytes[start] == b'['
                && bytes[end] == b']'
                && bytes[start + 1..end].iter().all(u8::is_ascii_whitespace)
    )
}

pub(crate) fn validate_raw_provider_groups_array(raw: &RawValue) -> io::Result<bool> {
    let bytes = raw.get().as_bytes();
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "provider_groups is empty"))?;
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .expect("nonempty JSON has a final byte");
    if bytes[start] != b'[' || bytes[end] != b']' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider_groups must be a JSON array",
        ));
    }
    Ok(!bytes[start + 1..end].iter().all(u8::is_ascii_whitespace))
}

#[derive(Deserialize)]
pub(crate) struct PriceLiteWire {
    #[serde(default)]
    pub(crate) negotiated_type: Option<String>,
    pub(crate) negotiated_rate: serde_json::Number,
    #[serde(default)]
    pub(crate) expiration_date: Option<String>,
    #[serde(default, deserialize_with = "deserialize_service_codes")]
    pub(crate) service_code: Vec<String>,
    #[serde(default)]
    pub(crate) billing_class: Option<String>,
    #[serde(default)]
    pub(crate) setting: Option<String>,
    #[serde(default)]
    pub(crate) billing_code_modifier: Vec<String>,
    #[serde(default)]
    pub(crate) additional_information: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(untagged)]
pub(crate) enum StringOrStrings {
    String(String),
    Strings(Vec<String>),
    #[default]
    Missing,
}

impl StringOrStrings {
    pub(crate) fn append_to(self, values: &mut Vec<String>) {
        match self {
            Self::String(value) => values.push(value),
            Self::Strings(items) => values.extend(items),
            Self::Missing => {}
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PriceAtomLite {
    pub(crate) global_id: GlobalId128,
    pub(crate) source_ordinal: u64,
    pub(crate) negotiated_type: Option<String>,
    pub(crate) negotiated_rate: String,
    pub(crate) expiration_date: Option<String>,
    pub(crate) service_code: Vec<String>,
    pub(crate) billing_class: Option<String>,
    pub(crate) setting: Option<String>,
    pub(crate) billing_code_modifier: Vec<String>,
    pub(crate) additional_information: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PriceSetLite {
    pub(crate) global_id: GlobalId128,
    pub(crate) atoms: Vec<PriceAtomLite>,
    pub(crate) atom_ids: Vec<GlobalId128>,
}

impl PriceSetLite {
    pub(crate) fn minimum_negotiated_rate(&self) -> &str {
        if self.atoms.len() == 1 {
            return &self.atoms[0].negotiated_rate;
        }
        self.atoms
            .iter()
            .min_by(|left, right| {
                compare_canonical_decimal_text(&left.negotiated_rate, &right.negotiated_rate)
            })
            .expect("price sets are nonempty")
            .negotiated_rate
            .as_str()
    }
}

#[derive(Default)]
pub(crate) struct ManifestGlobalIdCache {
    pub(crate) provider_sets: HashMap<String, GlobalId128>,
}

impl ManifestGlobalIdCache {
    pub(crate) fn provider_set_id(
        &mut self,
        provider_set_hash: &str,
        sorted_provider_group_hashes: &[i64],
        sorted_network_names: &[String],
    ) -> GlobalId128 {
        if let Some(global_id) = self.provider_sets.get(provider_set_hash) {
            return *global_id;
        }
        let global_id = provider_set_global_id_from_group_hashes_and_network_names(
            sorted_provider_group_hashes,
            sorted_network_names,
        );
        self.provider_sets
            .insert(provider_set_hash.to_string(), global_id);
        global_id
    }
}

pub(crate) fn price_atom_from_lite(price: &PriceLite, source_ordinal: usize) -> PriceAtomLite {
    let global_id = GlobalId128::from_price_atom_parts(PriceAtomParts {
        negotiated_type: price.negotiated_type.as_deref(),
        negotiated_rate: Some(&price.negotiated_rate),
        expiration_date: price.expiration_date.as_deref(),
        service_code: &price.service_code,
        billing_class: price.billing_class.as_deref(),
        setting: price.setting.as_deref(),
        billing_code_modifier: &price.billing_code_modifier,
        additional_information: price.additional_information.as_deref(),
    });
    PriceAtomLite {
        global_id,
        source_ordinal: source_ordinal as u64,
        negotiated_type: price.negotiated_type.clone(),
        negotiated_rate: price.negotiated_rate.clone(),
        expiration_date: price.expiration_date.clone(),
        service_code: price.service_code.clone(),
        billing_class: price.billing_class.clone(),
        setting: price.setting.clone(),
        billing_code_modifier: price.billing_code_modifier.clone(),
        additional_information: price.additional_information.clone(),
    }
}

pub(crate) fn price_atom_from_validated_owned_lite(
    price: PriceLite,
    source_ordinal: usize,
) -> PriceAtomLite {
    let global_id = GlobalId128::from_price_atom_parts(PriceAtomParts {
        negotiated_type: price.negotiated_type.as_deref(),
        negotiated_rate: Some(&price.negotiated_rate),
        expiration_date: price.expiration_date.as_deref(),
        service_code: &price.service_code,
        billing_class: price.billing_class.as_deref(),
        setting: price.setting.as_deref(),
        billing_code_modifier: &price.billing_code_modifier,
        additional_information: price.additional_information.as_deref(),
    });
    PriceAtomLite {
        global_id,
        source_ordinal: source_ordinal as u64,
        negotiated_type: price.negotiated_type,
        negotiated_rate: price.negotiated_rate,
        expiration_date: price.expiration_date,
        service_code: price.service_code,
        billing_class: price.billing_class,
        setting: price.setting,
        billing_code_modifier: price.billing_code_modifier,
        additional_information: price.additional_information,
    }
}

#[cfg(test)]
pub(crate) fn price_code_set_hash(codes: &[String]) -> String {
    hash_string_list("price_code_set", codes)
}

pub(crate) fn price_set_from_atoms(atoms: Vec<PriceAtomLite>) -> Option<PriceSetLite> {
    if atoms.is_empty() {
        return None;
    }
    let mut atom_ids = atoms.iter().map(|atom| atom.global_id).collect::<Vec<_>>();
    atom_ids.sort_unstable();
    let global_id = price_set_global_id_from_sorted_atom_ids(&atom_ids);
    Some(PriceSetLite {
        global_id,
        atoms,
        atom_ids,
    })
}

#[cfg(test)]
pub(crate) fn price_lite_set(prices: &[PriceLite]) -> Option<PriceSetLite> {
    price_set_from_atoms(
        prices
            .iter()
            .enumerate()
            .map(|(ordinal, price)| price_atom_from_lite(price, ordinal))
            .collect(),
    )
}

pub(crate) enum RatePriceSet<'a> {
    Borrowed(&'a PriceSetLite),
    Owned(PriceSetLite),
}

impl std::ops::Deref for RatePriceSet<'_> {
    type Target = PriceSetLite;

    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

impl RatePriceSet<'_> {
    pub(crate) fn as_ref(&self) -> &PriceSetLite {
        match self {
            Self::Borrowed(price_set) => price_set,
            Self::Owned(price_set) => price_set,
        }
    }

    pub(crate) fn into_owned(self) -> PriceSetLite {
        match self {
            Self::Borrowed(price_set) => price_set.clone(),
            Self::Owned(price_set) => price_set,
        }
    }
}

pub(crate) fn rate_price_set(rate: &RateLite) -> Option<RatePriceSet<'_>> {
    match rate.prepared_price_set.as_ref() {
        Some(price_set) => Some(RatePriceSet::Borrowed(price_set)),
        None => price_set_from_atoms(
            rate.prices
                .iter()
                .enumerate()
                .map(|(ordinal, price)| price_atom_from_lite(price, ordinal))
                .collect(),
        )
        .map(RatePriceSet::Owned),
    }
}

#[cfg(test)]
pub(crate) fn price_atom_global_id(atom: &PriceAtomLite) -> GlobalId128 {
    atom.global_id
}

pub(crate) fn price_set_global_id(price_set: &PriceSetLite) -> GlobalId128 {
    price_set.global_id
}
