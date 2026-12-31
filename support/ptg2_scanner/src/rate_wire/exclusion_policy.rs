use super::trim_optional_wire_text;
use crate::compact_model::price_atom_from_validated_owned_lite;
use crate::compact_model::to_io_error;
use crate::compact_model::PriceAtomLite;
use crate::compact_model::PriceLite;
use crate::compact_model::INVALID_PRICE_EXCLUSION_ENV;
use crate::compact_model::INVALID_PRICE_EXCLUSION_MAX_JSON_BYTES;
use crate::runtime_env as env;
use crate::v3_finalizer::decode_v4_finalizer_pack_sha256;
use crate::v3_finalizer::sha256_hex;
use crate::SourceWitnessCoordinate;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::io;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct InvalidPriceExclusionObservation {
    pub(crate) coordinate: SourceWitnessCoordinate,
    pub(crate) price_ordinal: u64,
    pub(crate) invalid_value_sha256: [u8; 32],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvalidPriceExclusionEntryWire {
    pub(crate) object_ordinal: u64,
    pub(crate) rate_ordinal: u64,
    pub(crate) price_ordinal: u64,
    pub(crate) invalid_value_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvalidPriceExclusionExpectationWire {
    pub(crate) contract: String,
    pub(crate) reason: String,
    pub(crate) raw_source_sha256: String,
    pub(crate) excluded_price_count: u64,
    pub(crate) emptied_rate_count: u64,
    pub(crate) entries: Vec<InvalidPriceExclusionEntryWire>,
    pub(crate) sha256: String,
}

#[derive(Clone)]
pub(crate) struct InvalidPriceExclusionPolicy {
    pub(crate) expected: Vec<InvalidPriceExclusionObservation>,
    pub(crate) emptied_rate_count: u64,
    pub(crate) sha256: String,
}

impl InvalidPriceExclusionPolicy {
    pub(crate) fn from_env(raw_source_sha256: &str) -> io::Result<Option<Self>> {
        let raw_policy = match env::var(INVALID_PRICE_EXCLUSION_ENV) {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => return Ok(None),
            Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
        };
        if raw_policy.len() > INVALID_PRICE_EXCLUSION_MAX_JSON_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid price exclusion expectation exceeds transport limit",
            ));
        }
        let wire: InvalidPriceExclusionExpectationWire =
            serde_json::from_str(&raw_policy).map_err(to_io_error)?;
        if wire.contract != "ptg2_invalid_price_exclusion_source_v1"
            || wire.reason != "invalid_iso_calendar_date"
            || wire.raw_source_sha256 != raw_source_sha256
            || wire.entries.is_empty()
            || wire.entries.len() > 1024
            || wire.excluded_price_count != wire.entries.len() as u64
            || wire.emptied_rate_count > wire.excluded_price_count
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid price exclusion expectation is incompatible",
            ));
        }
        decode_v4_finalizer_pack_sha256(&wire.raw_source_sha256, "raw source SHA-256")?;
        let mut expected = wire
            .entries
            .into_iter()
            .map(|entry| {
                Ok(InvalidPriceExclusionObservation {
                    coordinate: SourceWitnessCoordinate::new(
                        entry.object_ordinal,
                        entry.rate_ordinal,
                    ),
                    price_ordinal: entry.price_ordinal,
                    invalid_value_sha256: decode_v4_finalizer_pack_sha256(
                        &entry.invalid_value_sha256,
                        "invalid price value SHA-256",
                    )?,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let supplied_order = expected.clone();
        expected.sort_unstable();
        if expected != supplied_order
            || expected.windows(2).any(|entries| entries[0] == entries[1])
            || invalid_price_exclusion_source_sha256(&expected) != wire.sha256
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid price exclusion expectation digest or order does not match",
            ));
        }
        Ok(Some(Self {
            expected,
            emptied_rate_count: wire.emptied_rate_count,
            sha256: wire.sha256,
        }))
    }

    pub(crate) fn authorize(
        &self,
        coordinate: SourceWitnessCoordinate,
        price_ordinal: u64,
        invalid_value: &str,
    ) -> Option<InvalidPriceExclusionObservation> {
        let observation = InvalidPriceExclusionObservation {
            coordinate,
            price_ordinal,
            invalid_value_sha256: invalid_price_value_sha256(invalid_value),
        };
        self.expected
            .binary_search(&observation)
            .is_ok()
            .then_some(observation)
    }

    pub(crate) fn validate_observed(
        &self,
        mut observed: Vec<InvalidPriceExclusionObservation>,
        emptied_rate_count: u64,
    ) -> io::Result<Value> {
        observed.sort_unstable();
        if observed != self.expected || emptied_rate_count != self.emptied_rate_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "observed invalid price exclusions do not match the exact expectation",
            ));
        }
        Ok(json!({
            "contract": "ptg2_invalid_price_exclusion_source_v1",
            "reason": "invalid_iso_calendar_date",
            "excluded_price_count": observed.len(),
            "emptied_rate_count": emptied_rate_count,
            "sha256": self.sha256,
        }))
    }
}

pub(crate) fn invalid_price_value_sha256(value: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"PTG2_INVALID_PRICE_EXCLUSION_VALUE_V1\0");
    digest.update(value.as_bytes());
    digest.finalize().into()
}

pub(crate) fn invalid_price_exclusion_source_sha256(
    observations: &[InvalidPriceExclusionObservation],
) -> String {
    let mut digest = Sha256::new();
    digest.update(b"PTG2_INVALID_PRICE_EXCLUSION_SOURCE_V1\0");
    for observation in observations {
        digest.update(observation.coordinate.object_ordinal.to_be_bytes());
        digest.update(observation.coordinate.rate_ordinal.to_be_bytes());
        digest.update(observation.price_ordinal.to_be_bytes());
        digest.update(observation.invalid_value_sha256);
    }
    sha256_hex(&digest.finalize())
}

pub(crate) enum ParsedPriceAtom {
    Retained(PriceAtomLite),
    Excluded(InvalidPriceExclusionObservation),
}

pub(crate) fn price_atom_from_owned_lite_with_exclusion(
    mut price: PriceLite,
    source_ordinal: usize,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedPriceAtom> {
    let normalized_expiration = trim_optional_wire_text(price.expiration_date);
    match strict_optional_iso_calendar_date(normalized_expiration.clone()) {
        Ok(expiration_date) => {
            price.expiration_date = expiration_date;
            Ok(ParsedPriceAtom::Retained(
                price_atom_from_validated_owned_lite(price, source_ordinal),
            ))
        }
        Err(error) => {
            let Some(observation) = policy.and_then(|policy| {
                policy.authorize(
                    coordinate,
                    source_ordinal as u64,
                    normalized_expiration.as_deref().unwrap_or_default(),
                )
            }) else {
                return Err(error);
            };
            Ok(ParsedPriceAtom::Excluded(observation))
        }
    }
}

pub(crate) fn strict_optional_iso_calendar_date(
    value: Option<String>,
) -> io::Result<Option<String>> {
    let Some(value) = trim_optional_wire_text(value) else {
        return Ok(None);
    };
    let mut parts = value.split('-');
    let (Some(year), Some(month), Some(day), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid_expiration_date());
    };
    if year.len() != 4
        || month.len() != 2
        || day.len() != 2
        || !year.bytes().all(|byte| byte.is_ascii_digit())
        || !month.bytes().all(|byte| byte.is_ascii_digit())
        || !day.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(invalid_expiration_date());
    }
    let (Ok(year), Ok(month), Ok(day)) = (
        year.parse::<u32>(),
        month.parse::<u32>(),
        day.parse::<u32>(),
    ) else {
        return Err(invalid_expiration_date());
    };
    let leap_year =
        year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let maximum_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap_year => 29,
        2 => 28,
        _ => return Err(invalid_expiration_date()),
    };
    if year == 0 || day == 0 || day > maximum_day {
        return Err(invalid_expiration_date());
    }
    Ok(Some(value))
}

fn invalid_expiration_date() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "expiration_date must be an exact ISO calendar date",
    )
}
