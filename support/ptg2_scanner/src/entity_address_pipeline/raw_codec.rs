//! Source TSV parsing, sanitization, archive/alias enrichment, MD5 checksum,
//! and SHA-256 location_key derivation.

use std::collections::HashMap;

use sha2::{Digest, Sha256};

use crate::address_canon::{canonicalize_address, decode_copy_field, CanonicalAddress};
use crate::entity_address_pipeline::archive_index::{
    AliasViolation, ArchiveGapRecord, ArchiveIndex, ArchiveResolveOptions, EvidenceMatchKey,
    SourceAddressText,
};
use crate::entity_address_pipeline::geohash::{
    md5_prefix_i32, parse_pg_int_array, parse_pg_text_array, parse_pg_timestamp_micros,
};
use crate::entity_address_rows::{
    nullish_slice, pg_lower_char, pg_upper_char, prepare_address_group_fields_with_locale,
    prepare_contact_with_locale, trim_slice, AddressGroupFields,
};

pub const ALIAS_BASE_ADDRESS_VERSION_PREFIX: &str =
    "address_archive_v2:v2+canon-v9+fmt-v2+alias-v1:g";
const MAX_CANON_CACHE_ENTRIES: usize = 65_536;

#[derive(Debug, Clone)]
pub struct RawBucketEntry {
    pub entity_type: String,
    pub entity_id: String,
    pub npi: Option<i64>,
    pub inferred_npi: Option<i64>,
    pub inference_confidence: Option<String>,
    pub inference_method: Option<String>,
    pub entity_name: Option<String>,
    pub entity_subtype: Option<String>,
    pub row_type: String,
    pub taxonomy_array: Vec<i32>,
    pub plans_network_array: Vec<i32>,
    pub procedures_array: Vec<i32>,
    pub medications_array: Vec<i32>,
    pub aca_plan_array: Vec<String>,
    pub aca_network_array: Vec<String>,
    pub ptg_plan_array: Vec<String>,
    pub ptg_source_array: Vec<String>,
    pub group_plan_array: Vec<String>,
    pub first_line: Option<String>,
    pub second_line: Option<String>,
    pub city_name: Option<String>,
    pub state_name: Option<String>,
    pub postal_code: Option<String>,
    pub country_code: String,
    pub telephone_number: Option<String>,
    pub fax_number: Option<String>,
    pub phone_number: Option<String>,
    pub phone_extension: Option<String>,
    pub fax_number_digits: Option<String>,
    pub fax_extension: Option<String>,
    pub lat_text: Option<String>,
    pub lon_text: Option<String>,
    pub date_added: Option<String>,
    pub place_id: Option<String>,
    pub updated_at: Option<String>,
    pub updated_at_micros: Option<i64>,
    pub source_priority: i32,
    pub address_source: String,
    pub source_record_id: String,
    pub address_key: Option<String>,
    pub address_is_aliased: bool,
    pub needs_npi_context: bool,
    pub is_telehealth_only: Option<bool>,
    pub premise_key: Option<String>,
    pub archive_identity_version: String,
    pub address_precision: String,
    pub zip5: Option<String>,
    pub state_code: Option<String>,
    pub city_norm: Option<String>,
    pub source_id: i16,
    pub source_mask: i64,
    pub address_source_mask: i64,
    pub address_role_id: i16,
    pub location_confidence_id: i16,
    pub row_origin: String,
    pub base_address_version: String,
    pub location_key: String,
    pub checksum: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct ParseSourceOptions {
    pub archive_resolve: ArchiveResolveOptions,
    pub pg_unicode_space: bool,
    pub pg_unicode_case: bool,
    pub needs_npi_context: bool,
}

pub enum ParseLineOutcome {
    Enriched(Box<RawBucketEntry>, Option<AliasViolation>),
    Skipped,
}

pub type CanonTupleKey = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub struct CachedCanonFields {
    pub address_key: Option<String>,
    pub identity_key: Option<String>,
    pub entity_zip5: Option<String>,
    pub entity_state_code: Option<String>,
    pub entity_city_norm: Option<String>,
    pub entity_country_norm: Option<String>,
    pub entity_line1_norm: Option<String>,
    pub entity_line2_norm: Option<String>,
}

impl CachedCanonFields {
    fn from_parts(canonical: CanonicalAddress, entity: AddressGroupFields) -> Self {
        Self {
            address_key: canonical.address_key,
            identity_key: canonical.identity_key,
            entity_zip5: entity.zip5,
            entity_state_code: entity.state_code,
            entity_city_norm: entity.city_norm,
            entity_country_norm: entity.country_norm,
            entity_line1_norm: entity.line1_norm,
            entity_line2_norm: entity.line2_norm,
        }
    }
}

pub struct ParseLineCaches<'a> {
    pub canon_cache: &'a mut HashMap<CanonTupleKey, CachedCanonFields>,
    pub evidence_cache: &'a mut HashMap<EvidenceMatchKey, bool>,
    pub archive_gaps: Option<&'a mut std::collections::HashSet<ArchiveGapRecord>>,
}

pub fn source_priority(address_source: &str) -> i32 {
    match address_source {
        "nppes" => 0,
        "cms_doctors" => 1,
        "provider_enrollment_ffs" => 2,
        "provider_enrollment_ffs_address" => 3,
        "mrf" => 5,
        "provider_directory_fhir" => 6,
        "cms_npd" => 7,
        other if other.starts_with("facility_anchor:") => 4,
        _ => 9,
    }
}

pub fn source_id(address_source: &str) -> i16 {
    match address_source {
        "nppes" => 1,
        "mrf" => 2,
        "cms_doctors" => 3,
        "provider_enrollment_ffs" => 4,
        "provider_enrollment_ffs_address" => 5,
        "ptg" => 7,
        "provider_directory_fhir" => 8,
        "cms_npd" => 9,
        other if other.starts_with("facility_anchor:") => 6,
        _ => 0,
    }
}

pub fn source_mask(address_source: &str) -> i64 {
    match address_source {
        "nppes" => 1,
        "mrf" => 2,
        "cms_doctors" => 4,
        "provider_enrollment_ffs" => 8,
        "provider_enrollment_ffs_address" => 16,
        "ptg" => 64,
        "provider_directory_fhir" => 128,
        "cms_npd" => 256,
        other if other.starts_with("facility_anchor:") => 32,
        _ => 0,
    }
}

pub fn address_role_id(row_type: &str) -> i16 {
    match row_type {
        "primary" => 1,
        "mail" => 2,
        "secondary" => 3,
        "practice" => 4,
        "site" => 5,
        "billing" => 6,
        "inferred" => 7,
        _ => 0,
    }
}

pub fn location_confidence_id(src_id: i16, address_precision: &str) -> i16 {
    if src_id == 7 {
        4
    } else if address_precision == "city_zip" {
        6
    } else if src_id == 1 {
        2
    } else if (2..=6).contains(&src_id) {
        1
    } else {
        0
    }
}

fn decode_field(raw: &str) -> Option<String> {
    if raw == r"\N" {
        return None;
    }
    decode_copy_field(raw)
}

fn parse_opt_bool(raw: &str) -> Option<bool> {
    match raw {
        r"\N" | "" => None,
        "t" | "true" | "T" | "TRUE" | "1" => Some(true),
        "f" | "false" | "F" | "FALSE" | "0" => Some(false),
        _ => None,
    }
}

fn sha256_hex(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn pg_lower(text: &str, unicode_case: bool) -> String {
    if unicode_case {
        text.chars().map(pg_lower_char).collect()
    } else {
        text.to_ascii_lowercase()
    }
}

fn compute_checksum(
    entity_type: &str,
    entity_id: &str,
    row_type: &str,
    canon: &CachedCanonFields,
    telephone_number: Option<&str>,
    unicode_locale: bool,
) -> i64 {
    let phone_digits: String = telephone_number
        .unwrap_or("")
        .bytes()
        .filter(u8::is_ascii_digit)
        .map(char::from)
        .collect();
    let joined = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        pg_lower(entity_type, unicode_locale),
        pg_lower(entity_id, unicode_locale),
        pg_lower(row_type, unicode_locale),
        canon.entity_line1_norm.as_deref().unwrap_or(""),
        canon.entity_line2_norm.as_deref().unwrap_or(""),
        canon.entity_city_norm.as_deref().unwrap_or(""),
        pg_lower(
            canon.entity_state_code.as_deref().unwrap_or(""),
            unicode_locale,
        ),
        canon.entity_zip5.as_deref().unwrap_or(""),
        pg_lower(
            canon.entity_country_norm.as_deref().unwrap_or(""),
            unicode_locale,
        ),
        phone_digits,
    );
    i64::from(md5_prefix_i32(joined.as_bytes()))
}

struct LocationKeyParts<'a> {
    entity_type: &'a str,
    entity_id: &'a str,
    npi: Option<i64>,
    inferred_npi: Option<i64>,
    role_id: i16,
    row_origin: &'a str,
    address_key: Option<&'a str>,
    src_id: i16,
    source_record_id: &'a str,
    zip5: Option<&'a str>,
    state_code: Option<&'a str>,
    city_norm: Option<&'a str>,
}

fn compute_location_key(parts: &LocationKeyParts<'_>) -> String {
    let npi_str = parts.npi.map(|v| v.to_string()).unwrap_or_default();
    let inf_str = parts
        .inferred_npi
        .map(|v| v.to_string())
        .unwrap_or_default();
    let identity = if let Some(addr_key) = parts.address_key {
        format!(
            "v1|{}|{}|{}|{}||{}|{}|{}",
            parts.entity_type,
            parts.entity_id,
            npi_str,
            inf_str,
            parts.role_id,
            parts.row_origin,
            addr_key,
        )
    } else {
        format!(
            "v1|fallback|{}|{}|{}|{}||{}|{}|{}|{}|{}|{}|{}",
            parts.entity_type,
            parts.entity_id,
            npi_str,
            inf_str,
            parts.role_id,
            parts.row_origin,
            parts.src_id,
            parts.source_record_id,
            parts.zip5.unwrap_or(""),
            parts.state_code.unwrap_or(""),
            parts.city_norm.unwrap_or(""),
        )
    };
    sha256_hex(&identity)
}

fn first_two_upper(text: Option<&str>, unicode_case: bool) -> Option<String> {
    let raw = text?;
    let upper: String = if unicode_case {
        raw.chars().take(2).map(pg_upper_char).collect()
    } else {
        raw.chars()
            .take(2)
            .map(|ch| ch.to_ascii_uppercase())
            .collect()
    };
    (!upper.is_empty()).then_some(upper)
}

/// Parse one 36-column source TSV line, sanitize, enrich from archive+aliases,
/// and return an enriched `RawBucketEntry` for all valid UTF-8 rows.
pub fn parse_and_enrich_source_line(
    line: &str,
    archive: &ArchiveIndex,
    base_address_version: &str,
    options: ParseSourceOptions,
    caches: &mut ParseLineCaches<'_>,
) -> ParseLineOutcome {
    let cols: Vec<&str> = line.split('\t').collect();
    if cols.len() < 36 {
        return ParseLineOutcome::Skipped;
    }
    let Some(entity_type) = decode_field(cols[0]) else {
        return ParseLineOutcome::Skipped;
    };
    let Some(entity_id) = decode_field(cols[1]) else {
        return ParseLineOutcome::Skipped;
    };
    let unicode_space = options.pg_unicode_space;
    let unicode_case = options.pg_unicode_case;
    let raw_type = decode_field(cols[8]);
    let raw_first = decode_field(cols[19]);
    let raw_second = decode_field(cols[20]);
    let raw_city = decode_field(cols[21]);
    let raw_state = decode_field(cols[22]);
    let raw_postal = decode_field(cols[23]);
    let raw_country = decode_field(cols[24]);
    let raw_tel = decode_field(cols[25]);
    let raw_fax = decode_field(cols[26]);

    let row_type = trim_slice(raw_type.as_deref())
        .unwrap_or("primary")
        .to_owned();
    let first_line = trim_slice(raw_first.as_deref()).map(str::to_owned);
    let second_line = trim_slice(raw_second.as_deref()).map(str::to_owned);
    let city_name = trim_slice(raw_city.as_deref()).map(str::to_owned);
    let state_name = trim_slice(raw_state.as_deref()).map(str::to_owned);
    let postal_code = trim_slice(raw_postal.as_deref()).map(str::to_owned);
    let country_code = trim_slice(raw_country.as_deref())
        .unwrap_or("US")
        .to_owned();
    let telephone_number = nullish_slice(raw_tel.as_deref()).map(str::to_owned);
    let fax_number = nullish_slice(raw_fax.as_deref()).map(str::to_owned);
    let (phone_number, phone_extension) = prepare_contact_with_locale(
        raw_tel.as_deref(),
        raw_country.as_deref(),
        unicode_space,
        unicode_case,
    );
    let (fax_number_digits, fax_extension) = prepare_contact_with_locale(
        raw_fax.as_deref(),
        raw_country.as_deref(),
        unicode_space,
        unicode_case,
    );

    let tuple_key: CanonTupleKey = (
        first_line.clone(),
        second_line.clone(),
        city_name.clone(),
        state_name.clone(),
        postal_code.clone(),
        Some(country_code.clone()),
    );
    let canon = if caches.canon_cache.contains_key(&tuple_key) {
        caches.canon_cache.get(&tuple_key).expect("checked present")
    } else {
        if caches.canon_cache.len() >= MAX_CANON_CACHE_ENTRIES {
            caches.canon_cache.clear();
        }
        let raw_fields = [
            first_line.as_deref(),
            second_line.as_deref(),
            city_name.as_deref(),
            state_name.as_deref(),
            postal_code.as_deref(),
            Some(country_code.as_str()),
        ];
        let canonical = canonicalize_address(
            raw_fields[0],
            raw_fields[1],
            raw_fields[2],
            raw_fields[3],
            raw_fields[4],
            raw_fields[5],
        );
        let entity = prepare_address_group_fields_with_locale(raw_fields, unicode_case);
        caches
            .canon_cache
            .entry(tuple_key)
            .or_insert_with(|| CachedCanonFields::from_parts(canonical, entity))
    };

    let address_source = decode_field(cols[31]).unwrap_or_default();
    let source_record_id = decode_field(cols[32]).unwrap_or_default();
    let stored_key = decode_field(cols[34])
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let computed_key = if address_source == "ptg" {
        None
    } else {
        canon.address_key.clone()
    };
    let source_raw = SourceAddressText {
        first_line: first_line.as_deref(),
        second_line: second_line.as_deref(),
        city_name: city_name.as_deref(),
        state_name: state_name.as_deref(),
        postal_code: postal_code.as_deref(),
        country_code: country_code.as_str(),
    };
    if let Some(gaps_set) = caches.archive_gaps.as_deref_mut()
        && let Some(gap) = archive.detect_archive_gap(
            &address_source,
            source_raw,
            stored_key.as_deref(),
            computed_key.as_deref(),
        )
    {
        gaps_set.insert(gap);
    }
    let matched_archive = archive.resolve_archive_match(
        stored_key.as_deref(),
        computed_key.as_deref(),
        canon.identity_key.as_deref(),
        source_raw,
        options.archive_resolve,
        caches.evidence_cache,
    );

    let (
        eff_address_key,
        address_is_aliased,
        premise_key,
        archive_identity_version,
        address_precision,
        arch_zip5,
        arch_state,
        arch_city,
        arch_lat,
        arch_lon,
        arch_place_id,
    ) = if let Some((arch, aliased)) = matched_archive {
        (
            Some(arch.address_key.clone()),
            aliased,
            arch.premise_key.clone(),
            format!("v{}", arch.identity_version),
            arch.precision.clone(),
            arch.zip5.clone(),
            first_two_upper(arch.state_code.as_deref(), unicode_case),
            arch.city_norm.clone(),
            arch.lat_text.clone(),
            arch.lon_text.clone(),
            arch.place_id.clone(),
        )
    } else if archive.is_available {
        (
            None,
            false,
            None,
            "v2".to_owned(),
            "unknown".to_owned(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
    } else {
        let prec = if stored_key.is_some() {
            "street"
        } else {
            "unknown"
        };
        (
            stored_key.clone(),
            false,
            None,
            "v2".to_owned(),
            prec.to_owned(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
    };
    let violation = archive.check_alias_integrity(
        eff_address_key.as_deref(),
        computed_key.as_deref(),
        canon.identity_key.as_deref(),
    );

    let zip5 = arch_zip5.or_else(|| canon.entity_zip5.clone());
    let state_code =
        arch_state.or_else(|| first_two_upper(canon.entity_state_code.as_deref(), unicode_case));
    let city_norm = arch_city.or_else(|| canon.entity_city_norm.clone());
    let src_id = source_id(&address_source);
    let src_mask = source_mask(&address_source);
    let addr_src_mask = if matches!(src_id, 1 | 2 | 3 | 4 | 5 | 6 | 8 | 9) {
        src_mask
    } else {
        0
    };
    let role_id = address_role_id(&row_type);
    let row_origin = if src_id == 7 { "ptg_overlay" } else { "base" }.to_owned();
    let loc_conf_id = location_confidence_id(src_id, &address_precision);
    let npi = decode_field(cols[2]).and_then(|s| s.parse::<i64>().ok());
    let inferred_npi = decode_field(cols[3]).and_then(|s| s.parse::<i64>().ok());
    let loc_key = compute_location_key(&LocationKeyParts {
        entity_type: &entity_type,
        entity_id: &entity_id,
        npi,
        inferred_npi,
        role_id,
        row_origin: &row_origin,
        address_key: eff_address_key.as_deref(),
        src_id,
        source_record_id: &source_record_id,
        zip5: zip5.as_deref(),
        state_code: state_code.as_deref(),
        city_norm: city_norm.as_deref(),
    });
    let checksum = compute_checksum(
        &entity_type,
        &entity_id,
        &row_type,
        canon,
        telephone_number.as_deref(),
        unicode_case,
    );

    let mut ptg_source_array = decode_field(cols[16])
        .map(|s| parse_pg_text_array(&s))
        .unwrap_or_default();
    if src_id == 7 && ptg_source_array.is_empty() {
        ptg_source_array.push(address_source.clone());
    }
    let updated_at = decode_field(cols[33]);
    let updated_at_micros = updated_at.as_deref().and_then(parse_pg_timestamp_micros);
    let raw_lat = decode_field(cols[27]);
    let raw_lon = decode_field(cols[28]);
    let raw_place = decode_field(cols[30]).and_then(|s| trim_slice(Some(&s)).map(str::to_owned));
    let (
        entity_name,
        entity_subtype,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
    ) = if options.needs_npi_context {
        (None, None, Vec::new(), Vec::new(), Vec::new(), Vec::new())
    } else {
        (
            decode_field(cols[6]).and_then(|s| trim_slice(Some(&s)).map(str::to_owned)),
            decode_field(cols[7]).and_then(|s| trim_slice(Some(&s)).map(str::to_owned)),
            decode_field(cols[9])
                .map(|s| parse_pg_int_array(&s))
                .filter(|arr| !arr.is_empty())
                .unwrap_or_else(|| vec![0]),
            decode_field(cols[10])
                .map(|s| parse_pg_int_array(&s))
                .filter(|arr| !arr.is_empty())
                .unwrap_or_else(|| vec![0]),
            decode_field(cols[11])
                .map(|s| parse_pg_int_array(&s))
                .filter(|arr| !arr.is_empty())
                .unwrap_or_else(|| vec![0]),
            decode_field(cols[12])
                .map(|s| parse_pg_int_array(&s))
                .filter(|arr| !arr.is_empty())
                .unwrap_or_else(|| vec![0]),
        )
    };

    let entry = RawBucketEntry {
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence: decode_field(cols[4]),
        inference_method: decode_field(cols[5]),
        entity_name,
        entity_subtype,
        row_type,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
        aca_plan_array: decode_field(cols[13])
            .map(|s| parse_pg_text_array(&s))
            .unwrap_or_default(),
        aca_network_array: decode_field(cols[14])
            .map(|s| parse_pg_text_array(&s))
            .unwrap_or_default(),
        ptg_plan_array: decode_field(cols[15])
            .map(|s| parse_pg_text_array(&s))
            .unwrap_or_default(),
        ptg_source_array,
        group_plan_array: decode_field(cols[17])
            .map(|s| parse_pg_text_array(&s))
            .unwrap_or_default(),
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        phone_extension,
        fax_number_digits,
        fax_extension,
        lat_text: arch_lat.or(raw_lat),
        lon_text: arch_lon.or(raw_lon),
        date_added: decode_field(cols[29]),
        place_id: arch_place_id.or(raw_place),
        updated_at,
        updated_at_micros,
        source_priority: source_priority(&address_source),
        address_source,
        source_record_id,
        address_key: eff_address_key,
        address_is_aliased,
        needs_npi_context: options.needs_npi_context,
        is_telehealth_only: parse_opt_bool(cols[35]),
        premise_key,
        archive_identity_version,
        address_precision,
        zip5,
        state_code,
        city_norm,
        source_id: src_id,
        source_mask: src_mask,
        address_source_mask: addr_src_mask,
        address_role_id: role_id,
        location_confidence_id: loc_conf_id,
        row_origin,
        base_address_version: base_address_version.to_owned(),
        location_key: loc_key,
        checksum,
    };
    ParseLineOutcome::Enriched(Box::new(entry), violation)
}
