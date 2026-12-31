//! High-throughput CSV parser and canonicalizer for client-managed custom networks.

mod address;

pub use address::{
    compute_street_match_key, is_mailbox_address, is_po_box_street_norm, normalize_house_number,
};

use crate::address_canon::{
    canonicalize_address, pub28_sha256, ADDRESS_CANON_RULESET_VERSION, ADDRESS_IDENTITY_VERSION,
};
use crate::npi_identifier::{npi_validity, NpiValidity};
use address::format_display_address;
use flate2::read::MultiGzDecoder;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Read;

pub const DEFAULT_MAX_ROWS: usize = 100_000;
pub const MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_DIAGNOSTIC_ITEMS: usize = 5_000;

const MAX_BUSINESS_NAME_CHARS: usize = 512;
const MAX_TIN_CHARS: usize = 64;
const MAX_NOTES_CHARS: usize = 1024;
const MAX_DISPLAY_FIELD_CHARS: usize = 512;
const MAX_CITY_NAME_CHARS: usize = 128;

fn strip_nul(value: &str) -> String {
    if value.contains('\0') {
        value.chars().filter(|&ch| ch != '\0').collect()
    } else {
        value.to_owned()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CustomNetworkCsvError {
    pub code: &'static str,
    pub message: String,
}

impl CustomNetworkCsvError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: strip_nul(&message.into()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParsedMember {
    pub npi: i64,
    pub csv_business_name: Option<String>,
    pub tin: Option<String>,
    pub notes: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParsedLocation {
    pub npi: i64,
    pub address_key: String,
    pub premise_key: Option<String>,
    pub location_key: String,
    pub location_id: String,
    pub first_line: Option<String>,
    pub second_line: Option<String>,
    pub city_name: Option<String>,
    pub city_norm: Option<String>,
    pub state_code: Option<String>,
    pub zip5: Option<String>,
    pub zip4: Option<String>,
    pub country_code: String,
    pub formatted_address: Option<String>,
    pub house_number: Option<String>,
    pub street_match_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CsvDiagnosticItem {
    pub row: usize,
    pub severity: &'static str,
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub npi: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParsedCustomNetworkCsv {
    pub total_rows: usize,
    pub valid_rows: usize,
    pub invalid_rows: usize,
    pub duplicate_member_rows: usize,
    pub duplicate_location_rows: usize,
    pub skipped_po_box_count: usize,
    pub unparseable_address_count: usize,
    pub roster_sha256: String,
    pub address_keys_sha256: String,
    pub content_sha256: String,
    pub canon_ruleset_version: u8,
    pub members: Vec<ParsedMember>,
    pub locations: Vec<ParsedLocation>,
    pub diagnostics: Vec<CsvDiagnosticItem>,
    pub diagnostics_truncated: bool,
}

#[derive(Default)]
struct ColumnMap {
    npi: Option<usize>,
    business_name: Option<usize>,
    entity_name: Option<usize>,
    first_line: Option<usize>,
    second_line: Option<usize>,
    city: Option<usize>,
    state: Option<usize>,
    zip: Option<usize>,
    tin: Option<usize>,
    notes: Option<usize>,
}

fn lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn sha256_hex(bytes: &[u8]) -> String {
    lower_hex(&Sha256::digest(bytes))
}

pub fn deterministic_location_key(npi: i64, address_key: &str) -> String {
    let payload = format!("custom_network_location:v1:{npi}:{address_key}");
    sha256_hex(payload.as_bytes())
}

pub fn deterministic_location_id(npi: i64, address_key: &str) -> String {
    let payload = format!("custom_network_location_id:v1:{npi}:{address_key}");
    let digest = Sha256::digest(payload.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // Set RFC 4122 version 5 and variant 1 bits so UUID is guaranteed valid and non-nil.
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn normalize_header_token(header: &str) -> String {
    header
        .trim_start_matches('\u{feff}')
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

fn resolve_columns(headers: &csv::StringRecord) -> Result<ColumnMap, CustomNetworkCsvError> {
    let mut map = ColumnMap::default();
    for (idx, raw) in headers.iter().enumerate() {
        match normalize_header_token(raw).as_str() {
            "npi" | "npinumber" | "providernpi" | "nationalprovideridentifier" => {
                map.npi.get_or_insert(idx);
            }
            "businessname" | "providername" | "organizationname" | "orgname" | "name"
            | "practicename" | "facilityname" => {
                map.business_name.get_or_insert(idx);
            }
            "entity" | "entityname" => {
                map.entity_name.get_or_insert(idx);
            }
            "address" | "address1" | "addressline1" | "street" | "street1" | "streetaddress"
            | "firstline" | "practiceaddress" | "locationaddress" => {
                map.first_line.get_or_insert(idx);
            }
            "address2" | "addressline2" | "street2" | "suite" | "unit" | "apt" | "secondline" => {
                map.second_line.get_or_insert(idx);
            }
            "city" | "cityname" => {
                map.city.get_or_insert(idx);
            }
            "state" | "statecode" | "statename" | "st" => {
                map.state.get_or_insert(idx);
            }
            "zip" | "zipcode" | "postalcode" | "postal" | "zip5" => {
                map.zip.get_or_insert(idx);
            }
            "tin" | "taxid" | "ein" | "fein" | "taxidentificationnumber" | "federalid" => {
                map.tin.get_or_insert(idx);
            }
            "notes" | "note" | "comments" | "comment" | "memo" => {
                map.notes.get_or_insert(idx);
            }
            _ => {}
        }
    }
    if map.npi.is_none() {
        return Err(CustomNetworkCsvError::new(
            "missing_npi_column",
            "CSV header must include an NPI column",
        ));
    }
    Ok(map)
}

fn clean_field(record: &csv::StringRecord, idx: Option<usize>, max_chars: usize) -> Option<String> {
    let raw = record.get(idx?)?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let cleaned: String = trimmed
        .chars()
        .filter(|&ch| ch != '\0')
        .take(max_chars)
        .collect();
    let final_trimmed = cleaned.trim();
    if final_trimmed.is_empty() {
        None
    } else {
        Some(final_trimmed.to_owned())
    }
}

fn decompress_if_gzip(input: &[u8]) -> Result<Vec<u8>, CustomNetworkCsvError> {
    let is_gzip = input.len() >= 2 && input[0] == 0x1f && input[1] == 0x8b;
    if !is_gzip {
        if input.len() > MAX_DECOMPRESSED_BYTES {
            return Err(CustomNetworkCsvError::new(
                "decompressed_size_exceeded",
                "CSV payload exceeds 64 MiB limit",
            ));
        }
        return Ok(input.to_vec());
    }
    let decoder = MultiGzDecoder::new(input);
    let mut limited = decoder.take((MAX_DECOMPRESSED_BYTES + 1) as u64);
    let mut out = Vec::new();
    limited.read_to_end(&mut out).map_err(|_| {
        CustomNetworkCsvError::new(
            "invalid_gzip",
            "Uploaded gzip payload is invalid or corrupted",
        )
    })?;
    if out.len() > MAX_DECOMPRESSED_BYTES {
        return Err(CustomNetworkCsvError::new(
            "decompressed_size_exceeded",
            "Decompressed CSV payload exceeds 64 MiB limit",
        ));
    }
    Ok(out)
}

pub fn parse_custom_network_csv(
    input: &[u8],
    max_rows: usize,
) -> Result<ParsedCustomNetworkCsv, CustomNetworkCsvError> {
    let effective_max_rows = if max_rows == 0 {
        DEFAULT_MAX_ROWS
    } else {
        max_rows
    };
    let raw_bytes = decompress_if_gzip(input)?;
    let text = std::str::from_utf8(&raw_bytes).map_err(|_| {
        CustomNetworkCsvError::new("invalid_utf8", "CSV payload must be valid UTF-8")
    })?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    if text.trim().is_empty() {
        return Err(CustomNetworkCsvError::new(
            "empty_csv",
            "CSV payload is empty",
        ));
    }

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .trim(csv::Trim::None)
        .from_reader(text.as_bytes());

    let headers = reader.headers().map_err(|err| {
        CustomNetworkCsvError::new(
            "malformed_csv",
            format!("Failed to read CSV headers: {err}"),
        )
    })?;
    let col_map = resolve_columns(headers)?;

    let mut total_rows: usize = 0;
    let mut valid_rows: usize = 0;
    let mut invalid_rows: usize = 0;
    let mut duplicate_member_rows: usize = 0;
    let mut duplicate_location_rows: usize = 0;
    let mut skipped_po_box_count: usize = 0;
    let mut unparseable_address_count: usize = 0;

    let mut members_by_npi: BTreeMap<i64, ParsedMember> = BTreeMap::new();
    let mut locations_by_key: BTreeMap<(i64, String), ParsedLocation> = BTreeMap::new();
    let mut diagnostics: Vec<CsvDiagnosticItem> = Vec::new();
    let mut diagnostics_truncated = false;

    let mut push_diag = |mut item: CsvDiagnosticItem| {
        if diagnostics.len() < MAX_DIAGNOSTIC_ITEMS {
            item.message = strip_nul(&item.message);
            item.npi = item.npi.map(|val| strip_nul(&val));
            diagnostics.push(item);
        } else {
            diagnostics_truncated = true;
        }
    };

    for record_res in reader.records() {
        let record = record_res.map_err(|err| {
            CustomNetworkCsvError::new("malformed_csv", format!("CSV parse error: {err}"))
        })?;
        total_rows += 1;
        if total_rows > effective_max_rows {
            return Err(CustomNetworkCsvError::new(
                "row_limit_exceeded",
                format!("CSV exceeds the maximum limit of {effective_max_rows} rows"),
            ));
        }

        let raw_npi = record
            .get(col_map.npi.expect("npi column verified"))
            .unwrap_or("")
            .trim();
        if raw_npi.is_empty() {
            invalid_rows += 1;
            push_diag(CsvDiagnosticItem {
                row: total_rows,
                severity: "error",
                code: "missing_npi",
                message: "Row is missing an NPI value".to_owned(),
                npi: None,
            });
            continue;
        }
        match npi_validity(raw_npi) {
            NpiValidity::Valid => {}
            NpiValidity::ChecksumInvalid => {
                invalid_rows += 1;
                push_diag(CsvDiagnosticItem {
                    row: total_rows,
                    severity: "error",
                    code: "invalid_npi_checksum",
                    message: "NPI failed Luhn check-digit validation".to_owned(),
                    npi: Some(strip_nul(raw_npi).chars().take(32).collect()),
                });
                continue;
            }
            NpiValidity::StructuralInvalid | NpiValidity::Invalid => {
                invalid_rows += 1;
                push_diag(CsvDiagnosticItem {
                    row: total_rows,
                    severity: "error",
                    code: "invalid_npi_format",
                    message: "NPI must be a valid 10-digit identifier starting with 1 or 2"
                        .to_owned(),
                    npi: Some(strip_nul(raw_npi).chars().take(32).collect()),
                });
                continue;
            }
        }
        let npi: i64 = raw_npi.parse().expect("validated 10-digit NPI fits in i64");
        valid_rows += 1;

        let business_name = clean_field(&record, col_map.business_name, MAX_BUSINESS_NAME_CHARS)
            .or_else(|| clean_field(&record, col_map.entity_name, MAX_BUSINESS_NAME_CHARS));
        let tin = clean_field(&record, col_map.tin, MAX_TIN_CHARS);
        let notes = clean_field(&record, col_map.notes, MAX_NOTES_CHARS);

        if let Some(existing) = members_by_npi.get_mut(&npi) {
            duplicate_member_rows += 1;
            if existing.csv_business_name.is_none() && business_name.is_some() {
                existing.csv_business_name = business_name;
            }
            if existing.tin.is_none() && tin.is_some() {
                existing.tin = tin;
            }
            if existing.notes.is_none() && notes.is_some() {
                existing.notes = notes;
            }
        } else {
            members_by_npi.insert(
                npi,
                ParsedMember {
                    npi,
                    csv_business_name: business_name,
                    tin,
                    notes,
                },
            );
        }

        let first_line = clean_field(&record, col_map.first_line, MAX_DISPLAY_FIELD_CHARS);
        let second_line = clean_field(&record, col_map.second_line, MAX_DISPLAY_FIELD_CHARS);
        let city = clean_field(&record, col_map.city, MAX_CITY_NAME_CHARS);
        let state = clean_field(&record, col_map.state, 64);
        let zip = clean_field(&record, col_map.zip, 32);

        if first_line.is_none()
            && second_line.is_none()
            && city.is_none()
            && state.is_none()
            && zip.is_none()
        {
            // NPI-only row: valid member, no CSV office candidate.
            continue;
        }

        let canon = canonicalize_address(
            first_line.as_deref(),
            second_line.as_deref(),
            city.as_deref(),
            state.as_deref(),
            zip.as_deref(),
            Some("US"),
        );

        if is_mailbox_address(
            canon.line1_norm.as_deref(),
            &canon.unit_norm,
            first_line.as_deref(),
        ) {
            skipped_po_box_count += 1;
            push_diag(CsvDiagnosticItem {
                row: total_rows,
                severity: "warning",
                code: "skipped_po_box",
                message: "Skipped PO Box or PMB as physical office; NPI retained as network member"
                    .to_owned(),
                npi: Some(raw_npi.to_owned()),
            });
            continue;
        }

        let is_street_precision = canon
            .identity_key
            .as_deref()
            .is_some_and(|key| key.ends_with("|street"));
        let (Some(address_key), true) = (canon.address_key.clone(), is_street_precision) else {
            unparseable_address_count += 1;
            let code = if canon
                .identity_key
                .as_deref()
                .is_some_and(|key| key.ends_with("|city_zip"))
            {
                "city_zip_rejected"
            } else {
                "unparseable_street_address"
            };
            push_diag(CsvDiagnosticItem {
                row: total_rows,
                severity: "warning",
                code,
                message: "Address lacked a valid street, state, or ZIP and was skipped as an office; NPI retained as network member".to_owned(),
                npi: Some(raw_npi.to_owned()),
            });
            continue;
        };

        let dedupe_key = (npi, address_key.clone());
        if locations_by_key.contains_key(&dedupe_key) {
            duplicate_location_rows += 1;
            continue;
        }

        let formatted_address = format_display_address(
            first_line.as_deref(),
            second_line.as_deref(),
            city.as_deref(),
            state.as_deref(),
            zip.as_deref(),
            canon.state_code.as_deref(),
            canon.zip5.as_deref(),
        );
        let house_number = normalize_house_number(first_line.as_deref());
        let street_match_key =
            compute_street_match_key(first_line.as_deref(), second_line.as_deref());
        let location_key = deterministic_location_key(npi, &address_key);
        let location_id = deterministic_location_id(npi, &address_key);

        locations_by_key.insert(
            dedupe_key,
            ParsedLocation {
                npi,
                address_key,
                premise_key: canon.premise_key,
                location_key,
                location_id,
                first_line,
                second_line,
                city_name: city,
                city_norm: canon.city_norm,
                state_code: canon.state_code,
                zip5: canon.zip5,
                zip4: canon.zip4,
                country_code: canon.country_code,
                formatted_address,
                house_number,
                street_match_key,
            },
        );
    }

    let members: Vec<ParsedMember> = members_by_npi.into_values().collect();
    let locations: Vec<ParsedLocation> = locations_by_key.into_values().collect();

    let mut roster_hasher = Sha256::new();
    roster_hasher.update(b"v1\n");
    for member in &members {
        roster_hasher.update(member.npi.to_string().as_bytes());
        roster_hasher.update(b"\n");
    }
    let roster_sha256 = lower_hex(&roster_hasher.finalize());

    let mut addr_hasher = Sha256::new();
    addr_hasher.update(b"v1\n");
    for loc in &locations {
        addr_hasher.update(loc.npi.to_string().as_bytes());
        addr_hasher.update(b"|");
        addr_hasher.update(loc.address_key.as_bytes());
        addr_hasher.update(b"\n");
    }
    let address_keys_sha256 = lower_hex(&addr_hasher.finalize());

    let mut content_hasher = Sha256::new();
    content_hasher.update(
        format!(
            "v1\n{}:{}:{}\n{}\n{}\n",
            ADDRESS_IDENTITY_VERSION,
            ADDRESS_CANON_RULESET_VERSION,
            pub28_sha256(),
            roster_sha256,
            address_keys_sha256
        )
        .as_bytes(),
    );
    for member in &members {
        content_hasher.update(
            format!(
                "M|{}|{}|{}|{}\n",
                member.npi,
                member.csv_business_name.as_deref().unwrap_or(""),
                member.tin.as_deref().unwrap_or(""),
                member.notes.as_deref().unwrap_or(""),
            )
            .as_bytes(),
        );
    }
    for loc in &locations {
        content_hasher.update(
            format!(
                "L|{}|{}|{}|{}\n",
                loc.npi,
                loc.address_key,
                loc.zip4.as_deref().unwrap_or(""),
                loc.formatted_address.as_deref().unwrap_or(""),
            )
            .as_bytes(),
        );
    }
    let content_sha256 = lower_hex(&content_hasher.finalize());

    Ok(ParsedCustomNetworkCsv {
        total_rows,
        valid_rows,
        invalid_rows,
        duplicate_member_rows,
        duplicate_location_rows,
        skipped_po_box_count,
        unparseable_address_count,
        roster_sha256,
        address_keys_sha256,
        content_sha256,
        canon_ruleset_version: ADDRESS_CANON_RULESET_VERSION,
        members,
        locations,
        diagnostics,
        diagnostics_truncated,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};
    use std::io::Write;

    #[test]
    fn parses_bom_headers_luhn_pobox_dedupe_and_non_ascii_display() {
        let csv = concat!(
            "\u{feff}Entity,Business Name,Address,City,State,Zip,TIN,NPI,Notes\n",
            "Group A,Clinic Café,100 Main St Suite 200,Austin,Texas,78701-1234,12-3456789, 1000000004 ,Main office\n",
            "Group A,Clinic Café,100 Main Street Ste 200,Austin,TX,78701,12-3456789,1000000004,Duplicate office\n",
            "Group B,Mail Clinic,PO Box 420,Portland,ME,04101,98-7654321,1000000012,PO Box only\n",
            "Group C,PMB Clinic,250 Oak Ave PMB 84,Austin,TX,78702,,1000000020,PMB skipped\n",
            "Group D,City Only,,Austin,TX,78701,,1000000038,City zip rejected\n",
            "Group E,Bad NPI,300 Pine Rd,Austin,TX,78701,,1000000005,Bad checksum\n",
        );
        let parsed = parse_custom_network_csv(csv.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        assert_eq!(parsed.total_rows, 6);
        assert_eq!(parsed.valid_rows, 5);
        assert_eq!(parsed.invalid_rows, 1);
        assert_eq!(parsed.members.len(), 4);
        assert_eq!(parsed.duplicate_member_rows, 1);
        assert_eq!(parsed.duplicate_location_rows, 1);
        assert_eq!(parsed.skipped_po_box_count, 2);
        assert_eq!(parsed.unparseable_address_count, 1);
        assert_eq!(parsed.locations.len(), 1);

        let loc = &parsed.locations[0];
        assert_eq!(loc.npi, 1000000004);
        assert_eq!(loc.state_code.as_deref(), Some("TX"));
        assert_eq!(loc.zip5.as_deref(), Some("78701"));
        assert_eq!(loc.zip4.as_deref(), Some("1234"));
        assert_eq!(loc.house_number.as_deref(), Some("100"));
        assert_eq!(loc.street_match_key.as_deref(), Some("mainst"));
        assert_eq!(loc.location_key.len(), 64);
        assert!(loc
            .location_key
            .chars()
            .all(|c| matches!(c, '0'..='9' | 'a'..='f')));
        assert_eq!(loc.location_id.len(), 36);
        assert_ne!(loc.location_id, "00000000-0000-0000-0000-000000000000");
        assert!(loc.formatted_address.is_some());
    }

    #[test]
    fn supports_gzip_and_rejects_corrupted_gzip() {
        let csv = "NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n";
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(csv.as_bytes()).unwrap();
        let gz = encoder.finish().unwrap();
        let parsed = parse_custom_network_csv(&gz, DEFAULT_MAX_ROWS).unwrap();
        assert_eq!(parsed.members.len(), 1);
        assert_eq!(parsed.locations.len(), 1);

        let bad_gz = [0x1f, 0x8b, 0x08, 0x00, 0xde, 0xad, 0xbe, 0xef];
        let err = parse_custom_network_csv(&bad_gz, DEFAULT_MAX_ROWS).unwrap_err();
        assert_eq!(err.code, "invalid_gzip");
    }

    #[test]
    fn enforces_row_limit_before_deduplication() {
        let csv = "NPI\n1000000004\n1000000004\n1000000004\n";
        let err = parse_custom_network_csv(csv.as_bytes(), 2).unwrap_err();
        assert_eq!(err.code, "row_limit_exceeded");
    }

    #[test]
    fn content_sha256_changes_when_private_notes_or_tin_change() {
        let csv1 = "NPI,TIN,Notes\n1000000004,11-1111111,Note A\n";
        let csv2 = "NPI,TIN,Notes\n1000000004,11-1111111,Note B\n";
        let p1 = parse_custom_network_csv(csv1.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        let p2 = parse_custom_network_csv(csv2.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        assert_eq!(p1.roster_sha256, p2.roster_sha256);
        assert_eq!(p1.address_keys_sha256, p2.address_keys_sha256);
        assert_ne!(p1.content_sha256, p2.content_sha256);
    }

    #[test]
    fn non_ascii_street_uses_ascii_folding_fallback_for_display() {
        let csv = "NPI,Address,City,State,Zip\n1000000004,120 José Café Blvd,San José,CA,95113\n";
        let parsed = parse_custom_network_csv(csv.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        assert_eq!(parsed.locations.len(), 1);
        let formatted = parsed.locations[0].formatted_address.as_deref().unwrap();
        assert!(formatted.contains("120"));
        assert!(formatted.contains("CA 95113"));
    }

    #[test]
    fn openaddresses_house_number_and_street_match_key_parity() {
        assert_eq!(
            normalize_house_number(Some("42B North Main Street")).as_deref(),
            Some("42b")
        );
        assert_eq!(
            compute_street_match_key(Some("42B North Main Street Suite 300"), None).as_deref(),
            Some("nmainst")
        );
        assert!(is_po_box_street_norm(Some("pobox123")));
        assert!(is_po_box_street_norm(Some("postofficebox456-7a")));
        assert!(!is_po_box_street_norm(Some("100boxelderrd")));
    }

    #[test]
    fn zip4_change_alters_content_sha256_city_is_capped_and_nul_stripped_from_diags() {
        let csv_zip4_a =
            "NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701-1234\n";
        let csv_zip4_b =
            "NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701-5678\n";
        let parsed_a = parse_custom_network_csv(csv_zip4_a.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        let parsed_b = parse_custom_network_csv(csv_zip4_b.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        assert_eq!(parsed_a.address_keys_sha256, parsed_b.address_keys_sha256);
        assert_ne!(parsed_a.content_sha256, parsed_b.content_sha256);

        let long_city = "A".repeat(200);
        let csv_city = format!(
            "NPI,Address,City,State,Zip\n1000000004,100 Main St,{long_city},TX,78701\n1000\0BAD,100 Main St,Austin,TX,78701\n"
        );
        let parsed_city = parse_custom_network_csv(csv_city.as_bytes(), DEFAULT_MAX_ROWS).unwrap();
        assert_eq!(
            parsed_city.locations[0].city_name.as_deref().map(str::len),
            Some(128)
        );
        assert_eq!(parsed_city.invalid_rows, 1);
        let bad_diag = &parsed_city.diagnostics[0];
        assert!(!bad_diag.message.contains('\0'));
        assert_eq!(bad_diag.npi.as_deref(), Some("1000BAD"));
    }

    #[test]
    fn covers_aliases_backfill_empty_and_error_paths() {
        // Invalid UTF-8, empty CSV, and missing NPI header.
        assert_eq!(
            parse_custom_network_csv(&[0xff, 0xfe], 0).unwrap_err().code,
            "invalid_utf8"
        );
        assert_eq!(
            parse_custom_network_csv(b"\xef\xbb\xbf   \n", 0)
                .unwrap_err()
                .code,
            "empty_csv"
        );
        assert_eq!(
            parse_custom_network_csv(b"Entity,City\nAlpha,Austin\n", 0)
                .unwrap_err()
                .code,
            "missing_npi_column"
        );

        // Header aliases (Address 2, unknown column), entity fallback, duplicate backfill,
        // NUL-only cell cleaning, missing NPI, NPI-only row, and unparseable street address.
        let csv = concat!(
            "Entity,Business Name,Address,Address 2,City,State,Zip,TIN,NPI,Notes,ExtraCol\n",
            ",,\0\0,,,,,,1000000004,,ignored\n",
            "Fallback Entity,Clinic Name,100 Main St,Suite 200,Austin,TX,78701,12-3456789,1000000004,Backfilled note,x\n",
            "Only Entity,,,,,,,,1000000012,,\n",
            "No State,No State,100 Main St,,,,,,1000000020,,\n",
            "Blank NPI,,,,,,,,,\n",
        );
        let parsed = parse_custom_network_csv(csv.as_bytes(), 0).unwrap();
        assert_eq!(parsed.total_rows, 5);
        assert_eq!(parsed.valid_rows, 4);
        assert_eq!(parsed.invalid_rows, 1);
        assert_eq!(parsed.duplicate_member_rows, 1);
        assert_eq!(parsed.unparseable_address_count, 1);
        let member_0 = parsed.members.iter().find(|m| m.npi == 1000000004).unwrap();
        assert_eq!(member_0.csv_business_name.as_deref(), Some("Clinic Name"));
        assert_eq!(member_0.tin.as_deref(), Some("12-3456789"));
        assert_eq!(member_0.notes.as_deref(), Some("Backfilled note"));
        let member_1 = parsed.members.iter().find(|m| m.npi == 1000000012).unwrap();
        assert_eq!(member_1.csv_business_name.as_deref(), Some("Only Entity"));
        assert!(parsed.diagnostics.iter().any(|d| d.code == "missing_npi"));
        assert!(parsed
            .diagnostics
            .iter()
            .any(|d| d.code == "unparseable_street_address"));
    }

    #[test]
    fn truncates_diagnostics_and_rejects_oversized_payloads() {
        let mut many_invalid = String::from("NPI\n");
        for _ in 0..(MAX_DIAGNOSTIC_ITEMS + 5) {
            many_invalid.push_str("bad\n");
        }
        let parsed = parse_custom_network_csv(many_invalid.as_bytes(), 0).unwrap();
        assert_eq!(parsed.diagnostics.len(), MAX_DIAGNOSTIC_ITEMS);
        assert!(parsed.diagnostics_truncated);

        let oversized_raw = vec![b'a'; MAX_DECOMPRESSED_BYTES + 1];
        assert_eq!(
            decompress_if_gzip(&oversized_raw).unwrap_err().code,
            "decompressed_size_exceeded"
        );

        let mut gz_encoder = GzEncoder::new(Vec::new(), Compression::fast());
        let zero_chunk = vec![b'0'; 1024 * 1024];
        for _ in 0..65 {
            gz_encoder.write_all(&zero_chunk).unwrap();
        }
        let gzip_bomb = gz_encoder.finish().unwrap();
        assert_eq!(
            decompress_if_gzip(&gzip_bomb).unwrap_err().code,
            "decompressed_size_exceeded"
        );
    }
}
