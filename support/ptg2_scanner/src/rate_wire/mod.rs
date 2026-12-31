use crate::compact_model::price_set_from_atoms;
use crate::compact_model::to_io_error;
use crate::compact_model::validate_optional_string_value;
use crate::compact_model::validate_raw_provider_groups_array;
use crate::compact_model::PriceAtomLite;
use crate::compact_model::PriceLite;
use crate::compact_model::ProviderRefKey;
use crate::compact_model::RateLite;
use crate::compact_model::RateLiteWire;
use crate::compact_model::V4RateLiteWire;
use crate::SourceWitnessCoordinate;
#[cfg(test)]
use ptg2_scanner::input::buffered_json_reader;
use ptg2_scanner::normalize::canonical_modifier_list;
use ptg2_scanner::normalize::canonical_text_list;
use ptg2_scanner::normalize::service_codes_from_reader;
use ptg2_scanner::normalize::strict_money_number;
use ptg2_scanner::normalize::strict_money_number_from_reader;
use ptg2_scanner::normalize::strict_npi_list;
use ptg2_scanner::normalize::strict_npi_partition_allow_empty_tin_only;
use ptg2_scanner::normalize::strict_string_array_from_reader;
use serde_json::Map;
use serde_json::Value;
use std::io;
use std::io::Read;
use struson::reader::JsonReader;
use struson::reader::JsonStreamReader;
use struson::reader::ValueType;
use struson::writer::JsonStreamWriter;
use struson::writer::JsonWriter;

mod exclusion_policy;

pub(crate) use exclusion_policy::*;

pub(crate) struct ParsedRateLite {
    pub(crate) rate: RateLite,
    pub(crate) exclusions: Vec<InvalidPriceExclusionObservation>,
    pub(crate) emptied_rate: bool,
}

pub(crate) fn read_rate_lite_struson<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    allow_empty_npi_tin_only: bool,
) -> io::Result<Option<RateLite>> {
    read_rate_lite_struson_with_exclusion(
        json_reader,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|parsed| Some(parsed.rate))
}

fn read_rate_lite_struson_with_exclusion<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    let mut provider_refs: Vec<ProviderRefKey> = Vec::new();
    let mut provider_groups: Vec<Value> = Vec::new();
    let mut network_names: Vec<String> = Vec::new();
    let mut price_atoms: Vec<PriceAtomLite> = Vec::new();
    let mut exclusions = Vec::new();
    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let field = match json_reader.next_name().map_err(to_io_error)? {
            "provider_groups" => 1,
            "provider_references" => 2,
            "negotiated_prices" => 3,
            "network_name" | "network_names" => 4,
            _ => 0,
        };
        match field {
            1 => {
                json_reader.begin_array().map_err(to_io_error)?;
                while json_reader.has_next().map_err(to_io_error)? {
                    let value: Value = json_reader.deserialize_next().map_err(to_io_error)?;
                    if allow_empty_npi_tin_only {
                        strict_npi_partition_allow_empty_tin_only(value.get("npi"))?;
                    } else {
                        strict_npi_list(value.get("npi"))?;
                    }
                    provider_groups.push(value);
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            2 => {
                json_reader.begin_array().map_err(to_io_error)?;
                while json_reader.has_next().map_err(to_io_error)? {
                    let value: Value = json_reader.deserialize_next().map_err(to_io_error)?;
                    let Value::Number(number) = value else {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "provider_references element must be a JSON integer",
                        ));
                    };
                    provider_refs.push(ProviderRefKey::from_number(
                        number,
                        "provider_references element",
                    )?);
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            3 => {
                json_reader.begin_array().map_err(to_io_error)?;
                let mut price_ordinal = 0usize;
                while json_reader.has_next().map_err(to_io_error)? {
                    if let Some(price) = read_price_lite_struson(json_reader)? {
                        match price_atom_from_owned_lite_with_exclusion(
                            price,
                            price_ordinal,
                            coordinate,
                            policy,
                        )? {
                            ParsedPriceAtom::Retained(atom) => price_atoms.push(atom),
                            ParsedPriceAtom::Excluded(observation) => exclusions.push(observation),
                        }
                        price_ordinal = price_ordinal.saturating_add(1);
                    }
                }
                json_reader.end_array().map_err(to_io_error)?;
            }
            4 => {
                network_names.extend(strict_string_or_array_from_reader(
                    json_reader,
                    "network_name",
                )?);
            }
            _ => {
                json_reader.skip_value().map_err(to_io_error)?;
            }
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    if provider_refs.is_empty() && provider_groups.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one provider reference or inline provider group",
        ));
    }
    if price_atoms.is_empty() && exclusions.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one negotiated price",
        ));
    }
    let emptied_rate = price_atoms.is_empty();
    Ok(ParsedRateLite {
        rate: RateLite {
            provider_refs,
            provider_groups,
            provider_groups_raw: None,
            network_names: canonical_text_list(network_names, false),
            prices: Vec::new(),
            prepared_price_set: price_set_from_atoms(price_atoms),
        },
        exclusions,
        emptied_rate,
    })
}

pub(crate) fn transfer_next_value_to_bytes_append<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    bytes: &mut Vec<u8>,
) -> io::Result<()> {
    {
        let mut json_writer = JsonStreamWriter::new(bytes);
        json_reader
            .transfer_to(&mut json_writer)
            .map_err(to_io_error)?;
        json_writer.finish_document().map_err(to_io_error)?;
    }
    Ok(())
}

pub(crate) fn parse_json_value_from_raw_bytes(raw: &[u8]) -> io::Result<Value> {
    serde_json::from_slice(raw).map_err(to_io_error)
}

pub(crate) fn trim_optional_wire_text(value: Option<String>) -> Option<String> {
    let value = value?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else if trimmed.len() == value.len() {
        Some(value)
    } else {
        Some(trimmed.to_owned())
    }
}

#[cfg(test)]
pub(crate) fn read_rate_lite_bytes_typed(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
) -> io::Result<Option<RateLite>> {
    read_rate_lite_bytes_typed_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|parsed| Some(parsed.rate))
}

pub(crate) fn read_rate_lite_bytes_typed_with_exclusion(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    if allow_empty_npi_tin_only {
        return read_rate_lite_bytes_typed_v4_with_exclusion(raw, coordinate, policy);
    }
    let wire: RateLiteWire = serde_json::from_slice(raw).map_err(to_io_error)?;
    let mut provider_refs = Vec::with_capacity(wire.provider_references.len());
    for provider_reference in wire.provider_references {
        provider_refs.push(ProviderRefKey::from_number(
            provider_reference,
            "provider_references element",
        )?);
    }
    for provider_group in &wire.provider_groups {
        strict_npi_list(provider_group.get("npi"))?;
    }
    if provider_refs.is_empty() && wire.provider_groups.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one provider reference or inline provider group",
        ));
    }
    if wire.negotiated_prices.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one negotiated price",
        ));
    }

    let mut network_names = Vec::new();
    wire.network_name.append_to(&mut network_names);
    wire.network_names.append_to(&mut network_names);
    let mut price_atoms = Vec::with_capacity(wire.negotiated_prices.len());
    let mut exclusions = Vec::new();
    for (price_ordinal, price) in wire.negotiated_prices.into_iter().enumerate() {
        let price = PriceLite {
            negotiated_type: trim_optional_wire_text(price.negotiated_type),
            negotiated_rate: strict_money_number(&Value::Number(price.negotiated_rate))?,
            expiration_date: trim_optional_wire_text(price.expiration_date),
            service_code: canonical_text_list(price.service_code, false),
            billing_class: trim_optional_wire_text(price.billing_class),
            setting: trim_optional_wire_text(price.setting),
            billing_code_modifier: canonical_modifier_list(price.billing_code_modifier),
            additional_information: trim_optional_wire_text(price.additional_information),
        };
        match price_atom_from_owned_lite_with_exclusion(price, price_ordinal, coordinate, policy)? {
            ParsedPriceAtom::Retained(atom) => price_atoms.push(atom),
            ParsedPriceAtom::Excluded(observation) => exclusions.push(observation),
        }
    }
    let emptied_rate = price_atoms.is_empty();
    Ok(ParsedRateLite {
        rate: RateLite {
            provider_refs,
            provider_groups: wire.provider_groups,
            provider_groups_raw: None,
            network_names: canonical_text_list(network_names, false),
            prices: Vec::new(),
            prepared_price_set: price_set_from_atoms(price_atoms),
        },
        exclusions,
        emptied_rate,
    })
}

fn read_rate_lite_bytes_typed_v4_with_exclusion(
    raw: &[u8],
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    let wire: V4RateLiteWire = serde_json::from_slice(raw).map_err(to_io_error)?;
    let has_inline_provider_groups = wire
        .provider_groups
        .as_deref()
        .map(validate_raw_provider_groups_array)
        .transpose()?
        .unwrap_or(false);
    let provider_refs = wire.provider_references;
    if provider_refs.is_empty() && !has_inline_provider_groups {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one provider reference or inline provider group",
        ));
    }
    if wire.negotiated_prices.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated rate must contain at least one negotiated price",
        ));
    }

    let mut network_names = Vec::new();
    wire.network_name.append_to(&mut network_names);
    wire.network_names.append_to(&mut network_names);
    let mut price_atoms = Vec::with_capacity(wire.negotiated_prices.len());
    let mut exclusions = Vec::new();
    for (price_ordinal, price) in wire.negotiated_prices.into_iter().enumerate() {
        let price = PriceLite {
            negotiated_type: trim_optional_wire_text(price.negotiated_type),
            negotiated_rate: strict_money_number(&Value::Number(price.negotiated_rate))?,
            expiration_date: trim_optional_wire_text(price.expiration_date),
            service_code: canonical_text_list(price.service_code, false),
            billing_class: trim_optional_wire_text(price.billing_class),
            setting: trim_optional_wire_text(price.setting),
            billing_code_modifier: canonical_modifier_list(price.billing_code_modifier),
            additional_information: trim_optional_wire_text(price.additional_information),
        };
        match price_atom_from_owned_lite_with_exclusion(price, price_ordinal, coordinate, policy)? {
            ParsedPriceAtom::Retained(atom) => price_atoms.push(atom),
            ParsedPriceAtom::Excluded(observation) => exclusions.push(observation),
        }
    }
    let emptied_rate = price_atoms.is_empty();
    Ok(ParsedRateLite {
        rate: RateLite {
            provider_refs,
            provider_groups: Vec::new(),
            provider_groups_raw: wire.provider_groups,
            network_names: canonical_text_list(network_names, false),
            prices: Vec::new(),
            prepared_price_set: price_set_from_atoms(price_atoms),
        },
        exclusions,
        emptied_rate,
    })
}

#[cfg(test)]
pub(crate) fn read_rate_lite_bytes_streaming(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
) -> io::Result<Option<RateLite>> {
    read_rate_lite_bytes_streaming_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|parsed| Some(parsed.rate))
}

pub(crate) fn read_rate_lite_bytes_streaming_with_exclusion(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<ParsedRateLite> {
    std::str::from_utf8(raw).map_err(to_io_error)?;
    let mut json_reader = JsonStreamReader::new(raw);
    let rate = read_rate_lite_struson_with_exclusion(
        &mut json_reader,
        allow_empty_npi_tin_only,
        coordinate,
        policy,
    )?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;
    Ok(rate)
}

#[cfg(test)]
pub(crate) fn read_rate_lite_bytes_profiled_with_policy(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
) -> io::Result<(Option<RateLite>, bool)> {
    read_rate_lite_bytes_profiled_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        SourceWitnessCoordinate::new(0, 0),
        None,
    )
    .map(|(parsed, typed)| (Some(parsed.rate), typed))
}

pub(crate) fn read_rate_lite_bytes_profiled_with_exclusion(
    raw: &[u8],
    allow_empty_npi_tin_only: bool,
    coordinate: SourceWitnessCoordinate,
    policy: Option<&InvalidPriceExclusionPolicy>,
) -> io::Result<(ParsedRateLite, bool)> {
    match read_rate_lite_bytes_typed_with_exclusion(
        raw,
        allow_empty_npi_tin_only,
        coordinate,
        policy,
    ) {
        Ok(rate) => Ok((rate, true)),
        Err(_) => read_rate_lite_bytes_streaming_with_exclusion(
            raw,
            allow_empty_npi_tin_only,
            coordinate,
            policy,
        )
        .map(|rate| (rate, false)),
    }
}

#[cfg(test)]
fn read_rate_lite_bytes_profiled(raw: &[u8]) -> io::Result<(Option<RateLite>, bool)> {
    read_rate_lite_bytes_profiled_with_policy(raw, false)
}

#[cfg(test)]
pub(crate) fn read_rate_lite_bytes(raw: &[u8]) -> io::Result<Option<RateLite>> {
    read_rate_lite_bytes_profiled(raw).map(|(rate, _typed)| rate)
}

#[cfg(test)]
pub(crate) fn read_rate_lite_from_reader<R: Read>(reader: R) -> io::Result<Option<RateLite>> {
    let mut json_reader = buffered_json_reader(reader);
    let rate = read_rate_lite_struson(&mut json_reader, false)?;
    json_reader
        .consume_trailing_whitespace()
        .map_err(to_io_error)?;
    Ok(rate)
}

pub(crate) fn read_price_lite_struson<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
) -> io::Result<Option<PriceLite>> {
    let mut negotiated_type: Option<String> = None;
    let mut negotiated_rate: Option<String> = None;
    let mut expiration_date: Option<String> = None;
    let mut service_code: Vec<String> = Vec::new();
    let mut billing_class: Option<String> = None;
    let mut setting: Option<String> = None;
    let mut billing_code_modifier: Vec<String> = Vec::new();
    let mut additional_information: Option<String> = None;

    json_reader.begin_object().map_err(to_io_error)?;
    while json_reader.has_next().map_err(to_io_error)? {
        let field = match json_reader.next_name().map_err(to_io_error)? {
            "negotiated_type" => 1,
            "negotiated_rate" => 2,
            "expiration_date" => 3,
            "service_code" => 4,
            "billing_class" => 5,
            "setting" => 6,
            "billing_code_modifier" => 7,
            "additional_information" => 8,
            _ => 0,
        };
        match field {
            1 => {
                negotiated_type =
                    strict_nullable_string_from_reader(json_reader, "negotiated_type")?;
            }
            2 => {
                negotiated_rate = strict_money_number_from_reader(json_reader)?;
            }
            3 => {
                expiration_date =
                    strict_nullable_string_from_reader(json_reader, "expiration_date")?;
            }
            4 => {
                service_code = canonical_text_list(service_codes_from_reader(json_reader)?, false);
            }
            5 => {
                billing_class = strict_nullable_string_from_reader(json_reader, "billing_class")?;
            }
            6 => {
                setting = strict_nullable_string_from_reader(json_reader, "setting")?;
            }
            7 => {
                billing_code_modifier = canonical_modifier_list(strict_string_array_from_reader(
                    json_reader,
                    "billing_code_modifier",
                )?);
            }
            8 => {
                additional_information =
                    strict_nullable_string_from_reader(json_reader, "additional_information")?;
            }
            _ => {
                json_reader.skip_value().map_err(to_io_error)?;
            }
        }
    }
    json_reader.end_object().map_err(to_io_error)?;
    let negotiated_rate = negotiated_rate.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated price is missing required negotiated_rate",
        )
    })?;
    Ok(Some(PriceLite {
        negotiated_type,
        negotiated_rate,
        expiration_date,
        service_code,
        billing_class,
        setting,
        billing_code_modifier,
        additional_information,
    }))
}

fn strict_nullable_string_from_reader<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    field_name: &str,
) -> io::Result<Option<String>> {
    match json_reader.peek().map_err(to_io_error)? {
        ValueType::String => {
            let value = json_reader.next_string().map_err(to_io_error)?;
            let trimmed = value.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
        }
        ValueType::Null => {
            json_reader.next_null().map_err(to_io_error)?;
            Ok(None)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{field_name} must be a JSON string or null"),
        )),
    }
}

fn strict_string_or_array_from_reader<R: Read>(
    json_reader: &mut JsonStreamReader<R>,
    field_name: &str,
) -> io::Result<Vec<String>> {
    match json_reader.peek().map_err(to_io_error)? {
        ValueType::String => Ok(vec![json_reader.next_string().map_err(to_io_error)?]),
        ValueType::Array => strict_string_array_from_reader(json_reader, field_name),
        ValueType::Null => {
            json_reader.next_null().map_err(to_io_error)?;
            Ok(Vec::new())
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{field_name} must be a JSON string, an array of strings, or null"),
        )),
    }
}

pub(crate) fn procedure_has_queryable_code(procedure: &Map<String, Value>) -> bool {
    ["billing_code_type", "billing_code"]
        .iter()
        .all(|field_name| {
            matches!(
                procedure.get(*field_name),
                Some(Value::String(value)) if !value.trim().is_empty()
            )
        })
}

pub(crate) fn validate_procedure_for_rate_dispatch(
    procedure: &Map<String, Value>,
) -> io::Result<()> {
    if !procedure.contains_key("billing_code_type") || !procedure.contains_key("billing_code") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiated_rates reached a dispatch boundary before billing_code_type and billing_code",
        ));
    }
    for field_name in ["billing_code_type", "billing_code"] {
        match procedure.get(field_name) {
            Some(Value::String(_)) => {}
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{field_name} must be a JSON string"),
                ));
            }
            None => unreachable!("required procedure fields were checked above"),
        }
    }
    if let Some(value) = procedure.get("negotiation_arrangement")
        && !matches!(value, Value::String(_) | Value::Null)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "negotiation_arrangement must be a JSON string or null",
        ));
    }
    for field_name in ["billing_code_type_version", "name", "description"] {
        validate_optional_string_value(procedure.get(field_name), field_name)?;
    }
    Ok(())
}

pub(crate) fn reject_late_procedure_field(name: &str, rates_dispatched: bool) -> io::Result<()> {
    if !rates_dispatched {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("procedure field {name} appeared after negotiated rates were dispatched"),
    ))
}
