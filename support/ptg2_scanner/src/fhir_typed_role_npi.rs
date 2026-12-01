// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Streaming serde visitor that resolves a PractitionerRole NPI from normalized `identifiers`.

use crate::npi_identifier::{npi_validity, NpiValidity};
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::fmt;

#[derive(Default)]
pub(crate) enum RoleIdentifierNpi {
    #[default]
    Unchanged,
    Resolved(Option<String>),
}

#[inline]
fn has_nul(text: &str) -> bool {
    text.as_bytes().contains(&0)
}

fn push_space_part(buf: &mut String, part: &str) {
    if !buf.is_empty() {
        buf.push(' ');
    }
    buf.push_str(part);
}

struct IgnoreNonStrSeed;

impl<'de> DeserializeSeed<'de> for IgnoreNonStrSeed {
    type Value = Option<Cow<'de, str>>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct IgnoreNonStrVisitor;
        impl<'de> Visitor<'de> for IgnoreNonStrVisitor {
            type Value = Option<Cow<'de, str>>;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("any JSON value")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_bool<E: de::Error>(self, _v: bool) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_i64<E: de::Error>(self, _v: i64) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_u64<E: de::Error>(self, _v: u64) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_f64<E: de::Error>(self, _v: f64) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_borrowed_str<E: de::Error>(self, text: &'de str) -> Result<Self::Value, E> {
                if has_nul(text) {
                    return Err(E::custom("nul"));
                }
                Ok(Some(Cow::Borrowed(text)))
            }
            fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
                if has_nul(text) {
                    return Err(E::custom("nul"));
                }
                Ok(Some(Cow::Owned(text.to_owned())))
            }
            fn visit_string<E: de::Error>(self, text: String) -> Result<Self::Value, E> {
                if has_nul(&text) {
                    return Err(E::custom("nul"));
                }
                Ok(Some(Cow::Owned(text)))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(None)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(None)
            }
        }
        deserializer.deserialize_any(IgnoreNonStrVisitor)
    }
}

#[derive(Default)]
struct IdentifierTexts {
    full: String,
    label: String,
}

struct TypeCodeItemSeed;

impl<'de> DeserializeSeed<'de> for TypeCodeItemSeed {
    type Value = IdentifierTexts;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct TypeCodeItemVisitor;
        impl<'de> Visitor<'de> for TypeCodeItemVisitor {
            type Value = IdentifierTexts;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("type_codes item")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_bool<E: de::Error>(self, _v: bool) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_i64<E: de::Error>(self, _v: i64) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_u64<E: de::Error>(self, _v: u64) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_f64<E: de::Error>(self, _v: f64) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(IdentifierTexts::default())
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut texts = IdentifierTexts::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "system" => {
                            if let Some(value) = map.next_value_seed(IgnoreNonStrSeed)? {
                                push_space_part(&mut texts.full, &value);
                            }
                        }
                        "code" | "display" | "text" => {
                            if let Some(value) = map.next_value_seed(IgnoreNonStrSeed)? {
                                push_space_part(&mut texts.full, &value);
                                push_space_part(&mut texts.label, &value);
                            }
                        }
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(texts)
            }
        }
        deserializer.deserialize_any(TypeCodeItemVisitor)
    }
}

struct TypeCodesSeed;

impl<'de> DeserializeSeed<'de> for TypeCodesSeed {
    type Value = IdentifierTexts;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct TypeCodesVisitor;
        impl<'de> Visitor<'de> for TypeCodesVisitor {
            type Value = IdentifierTexts;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("type_codes array or other JSON value")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_bool<E: de::Error>(self, _v: bool) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_i64<E: de::Error>(self, _v: i64) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_u64<E: de::Error>(self, _v: u64) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_f64<E: de::Error>(self, _v: f64) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
                Ok(IdentifierTexts::default())
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(IdentifierTexts::default())
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut combined = IdentifierTexts::default();
                while let Some(item) = seq.next_element_seed(TypeCodeItemSeed)? {
                    if !item.full.is_empty() {
                        push_space_part(&mut combined.full, &item.full);
                    }
                    if !item.label.is_empty() {
                        push_space_part(&mut combined.label, &item.label);
                    }
                }
                Ok(combined)
            }
        }
        deserializer.deserialize_any(TypeCodesVisitor)
    }
}

struct ParsedIdentifier<'de> {
    system: Option<Cow<'de, str>>,
    value: Option<Cow<'de, str>>,
    texts: IdentifierTexts,
}

struct IdentifierEntrySeed;

impl<'de> DeserializeSeed<'de> for IdentifierEntrySeed {
    type Value = Option<ParsedIdentifier<'de>>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct IdentifierEntryVisitor;
        impl<'de> Visitor<'de> for IdentifierEntryVisitor {
            type Value = Option<ParsedIdentifier<'de>>;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("identifier entry")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_bool<E: de::Error>(self, _v: bool) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_i64<E: de::Error>(self, _v: i64) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_u64<E: de::Error>(self, _v: u64) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_f64<E: de::Error>(self, _v: f64) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(None)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut system = None;
                let mut value = None;
                let mut texts = IdentifierTexts::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "system" => {
                            system = map.next_value_seed(IgnoreNonStrSeed)?;
                        }
                        "value" => {
                            value = map.next_value_seed(IgnoreNonStrSeed)?;
                        }
                        "type_codes" => {
                            texts = map.next_value_seed(TypeCodesSeed)?;
                        }
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(Some(ParsedIdentifier {
                    system,
                    value,
                    texts,
                }))
            }
        }
        deserializer.deserialize_any(IdentifierEntryVisitor)
    }
}

pub(crate) struct RoleIdentifiersSeed;

impl<'de> DeserializeSeed<'de> for RoleIdentifiersSeed {
    type Value = RoleIdentifierNpi;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct RoleIdentifiersVisitor;
        impl<'de> Visitor<'de> for RoleIdentifiersVisitor {
            type Value = RoleIdentifierNpi;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("null or array of normalized identifiers")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(RoleIdentifierNpi::Unchanged)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut has_labeled = false;
                let mut best: Option<(u8, u8, usize, String)> = None;
                let mut index = 0usize;
                while let Some(entry_opt) = seq.next_element_seed(IdentifierEntrySeed)? {
                    let entry_index = index;
                    index += 1;
                    let Some(entry) = entry_opt else {
                        continue;
                    };
                    let Some(value) = entry.value.as_deref() else {
                        continue;
                    };
                    if value.is_empty() || !value.bytes().all(|byte| (0x20..=0x7E).contains(&byte))
                    {
                        continue;
                    }
                    let digits: String = value.chars().filter(char::is_ascii_digit).collect();
                    if digits.len() != 10 || npi_validity(&digits) != NpiValidity::Valid {
                        continue;
                    }
                    let mut full_text = String::new();
                    if let Some(system) = entry.system.as_deref() {
                        push_space_part(&mut full_text, system);
                    }
                    if !entry.texts.full.is_empty() {
                        push_space_part(&mut full_text, &entry.texts.full);
                    }
                    let full_lower = full_text.to_lowercase();
                    if !full_lower.contains("npi") && !full_lower.contains("national provider") {
                        continue;
                    }
                    let label_lower = entry.texts.label.to_lowercase();
                    let has_practitioner = label_lower.contains("practitioner");
                    let has_organization = label_lower.contains("organization");
                    if has_organization != has_practitioner {
                        has_labeled = true;
                    }
                    if has_organization && !has_practitioner {
                        continue;
                    }
                    let role_rank = u8::from(!has_practitioner || has_organization);
                    let normalized_system = entry
                        .system
                        .as_deref()
                        .unwrap_or("")
                        .trim_matches(|ch| matches!(ch, ' ' | '\t' | '\r' | '\n'))
                        .to_lowercase();
                    let system_rank =
                        u8::from(normalized_system != "http://hl7.org/fhir/sid/us-npi");
                    let candidate = (role_rank, system_rank, entry_index, digits);
                    if best.as_ref().is_none_or(|current| &candidate < current) {
                        best = Some(candidate);
                    }
                }
                if !has_labeled {
                    Ok(RoleIdentifierNpi::Unchanged)
                } else {
                    Ok(RoleIdentifierNpi::Resolved(best.map(|item| item.3)))
                }
            }
        }
        deserializer.deserialize_any(RoleIdentifiersVisitor)
    }
}
