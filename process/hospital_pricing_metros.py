# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""OMB Top 25 U.S. metro CBSA county-FIPS mapping and hospital geography resolution."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text

from process.hospital_hpt_registry import hospital_hpt_registry_groups
from process.hospital_pricing_catalog import HospitalPricingSourceUnavailableError
from process.provider_quality_parts.sql_helpers import _US_STATE_NAME_TO_CODE

US_STATE_CODES_51: frozenset[str] = frozenset(
    {
        "AL",
        "AK",
        "AZ",
        "AR",
        "CA",
        "CO",
        "CT",
        "DE",
        "DC",
        "FL",
        "GA",
        "HI",
        "ID",
        "IL",
        "IN",
        "IA",
        "KS",
        "KY",
        "LA",
        "ME",
        "MD",
        "MA",
        "MI",
        "MN",
        "MS",
        "MO",
        "MT",
        "NE",
        "NV",
        "NH",
        "NJ",
        "NM",
        "NY",
        "NC",
        "ND",
        "OH",
        "OK",
        "OR",
        "PA",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VT",
        "VA",
        "WA",
        "WV",
        "WI",
        "WY",
    }
)

_STATE_NAME_TO_US_51: Mapping[str, str] = {
    name: code for name, code in _US_STATE_NAME_TO_CODE.items() if code in US_STATE_CODES_51
}
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")
_STATE_ZIP_TAIL_RE = re.compile(
    r"(?:,|\s)([A-Za-z]{2})[\s,]+([0-9]{5})(?:-[0-9]{4})?(?:[\s,]*(?:US|USA|UNITED STATES))?\s*$",
    re.IGNORECASE,
)
_ZIP_TAIL_RE = re.compile(
    r"(?:,|\s)([0-9]{5})(?:-[0-9]{4})?(?:[\s,]*(?:US|USA|UNITED STATES))?\s*$",
    re.IGNORECASE,
)
_STATE_TAIL_RE = re.compile(
    r"(?:,|\s)([A-Za-z]{2})(?:[\s,]*(?:US|USA|UNITED STATES))?\s*$",
    re.IGNORECASE,
)
_NPI_BATCH_SIZE = 1000
_ZIP_BATCH_SIZE = 2000


@dataclass(frozen=True, slots=True)
class MetroDefinition:
    """OMB Core-Based Statistical Area definition for one major U.S. metro."""

    cbsa_code: str
    metro_name: str
    short_name: str
    primary_state: str
    states: tuple[str, ...]
    county_fips_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class HospitalGeoProfile:
    """Resolved publication and geographic identity for one canonical hospital."""

    hospital_id: str
    version_id: str
    source_format: str
    payer_charge_count: int
    fact_block_count: int
    state: str | None
    county_fips: str | None
    cbsa_code: str | None
    has_packed_root: bool = True


TOP_25_METROS: tuple[MetroDefinition, ...] = (
    MetroDefinition(
        cbsa_code="35620",
        metro_name="New York-Newark-Jersey City, NY-NJ",
        short_name="New York",
        primary_state="NY",
        states=("NY", "NJ"),
        county_fips_codes=(
            "34003",
            "34013",
            "34017",
            "34019",
            "34023",
            "34025",
            "34027",
            "34029",
            "34031",
            "34035",
            "34037",
            "34039",
            "36005",
            "36047",
            "36059",
            "36061",
            "36079",
            "36081",
            "36085",
            "36087",
            "36103",
            "36119",
        ),
    ),
    MetroDefinition(
        cbsa_code="31080",
        metro_name="Los Angeles-Long Beach-Anaheim, CA",
        short_name="Los Angeles",
        primary_state="CA",
        states=("CA",),
        county_fips_codes=("06037", "06059"),
    ),
    MetroDefinition(
        cbsa_code="16980",
        metro_name="Chicago-Naperville-Elgin, IL-IN",
        short_name="Chicago",
        primary_state="IL",
        states=("IL", "IN"),
        county_fips_codes=(
            "17031",
            "17037",
            "17043",
            "17063",
            "17089",
            "17093",
            "17097",
            "17111",
            "17197",
            "18073",
            "18089",
            "18111",
            "18127",
        ),
    ),
    MetroDefinition(
        cbsa_code="19100",
        metro_name="Dallas-Fort Worth-Arlington, TX",
        short_name="Dallas-Fort Worth",
        primary_state="TX",
        states=("TX",),
        county_fips_codes=(
            "48085",
            "48113",
            "48121",
            "48139",
            "48231",
            "48251",
            "48257",
            "48367",
            "48397",
            "48439",
            "48497",
        ),
    ),
    MetroDefinition(
        cbsa_code="26420",
        metro_name="Houston-Pasadena-The Woodlands, TX",
        short_name="Houston",
        primary_state="TX",
        states=("TX",),
        county_fips_codes=(
            "48015",
            "48039",
            "48071",
            "48157",
            "48167",
            "48201",
            "48291",
            "48339",
            "48407",
            "48473",
        ),
    ),
    MetroDefinition(
        cbsa_code="47900",
        metro_name="Washington-Arlington-Alexandria, DC-VA-MD-WV",
        short_name="Washington DC",
        primary_state="DC",
        states=("DC", "VA", "MD", "WV"),
        county_fips_codes=(
            "11001",
            "24009",
            "24017",
            "24021",
            "24031",
            "24033",
            "51013",
            "51043",
            "51047",
            "51059",
            "51061",
            "51107",
            "51113",
            "51153",
            "51157",
            "51177",
            "51179",
            "51187",
            "51510",
            "51600",
            "51610",
            "51630",
            "51683",
            "51685",
            "54037",
        ),
    ),
    MetroDefinition(
        cbsa_code="37980",
        metro_name="Philadelphia-Camden-Wilmington, PA-NJ-DE-MD",
        short_name="Philadelphia",
        primary_state="PA",
        states=("PA", "NJ", "DE", "MD"),
        county_fips_codes=(
            "10003",
            "24015",
            "34005",
            "34007",
            "34015",
            "34033",
            "42017",
            "42029",
            "42045",
            "42091",
            "42101",
        ),
    ),
    MetroDefinition(
        cbsa_code="12060",
        metro_name="Atlanta-Sandy Springs-Roswell, GA",
        short_name="Atlanta",
        primary_state="GA",
        states=("GA",),
        county_fips_codes=(
            "13013",
            "13015",
            "13035",
            "13045",
            "13057",
            "13063",
            "13067",
            "13077",
            "13085",
            "13089",
            "13097",
            "13113",
            "13117",
            "13121",
            "13135",
            "13143",
            "13149",
            "13151",
            "13159",
            "13171",
            "13187",
            "13199",
            "13211",
            "13217",
            "13223",
            "13227",
            "13231",
            "13247",
            "13255",
            "13297",
        ),
    ),
    MetroDefinition(
        cbsa_code="33100",
        metro_name="Miami-Fort Lauderdale-West Palm Beach, FL",
        short_name="Miami",
        primary_state="FL",
        states=("FL",),
        county_fips_codes=("12011", "12086", "12099"),
    ),
    MetroDefinition(
        cbsa_code="38060",
        metro_name="Phoenix-Mesa-Chandler, AZ",
        short_name="Phoenix",
        primary_state="AZ",
        states=("AZ",),
        county_fips_codes=("04013", "04021"),
    ),
    MetroDefinition(
        cbsa_code="14460",
        metro_name="Boston-Cambridge-Newton, MA-NH",
        short_name="Boston",
        primary_state="MA",
        states=("MA", "NH"),
        county_fips_codes=("25009", "25017", "25021", "25023", "25025", "33015", "33017"),
    ),
    MetroDefinition(
        cbsa_code="40140",
        metro_name="Riverside-San Bernardino-Ontario, CA",
        short_name="Riverside-San Bernardino",
        primary_state="CA",
        states=("CA",),
        county_fips_codes=("06065", "06071"),
    ),
    MetroDefinition(
        cbsa_code="41860",
        metro_name="San Francisco-Oakland-Fremont, CA",
        short_name="San Francisco",
        primary_state="CA",
        states=("CA",),
        county_fips_codes=("06001", "06013", "06041", "06075", "06081"),
    ),
    MetroDefinition(
        cbsa_code="19820",
        metro_name="Detroit-Warren-Dearborn, MI",
        short_name="Detroit",
        primary_state="MI",
        states=("MI",),
        county_fips_codes=("26087", "26093", "26099", "26125", "26147", "26163"),
    ),
    MetroDefinition(
        cbsa_code="42660",
        metro_name="Seattle-Tacoma-Bellevue, WA",
        short_name="Seattle",
        primary_state="WA",
        states=("WA",),
        county_fips_codes=("53033", "53053", "53061"),
    ),
    MetroDefinition(
        cbsa_code="33460",
        metro_name="Minneapolis-St. Paul-Bloomington, MN-WI",
        short_name="Minneapolis-St. Paul",
        primary_state="MN",
        states=("MN", "WI"),
        county_fips_codes=(
            "27003",
            "27019",
            "27025",
            "27037",
            "27053",
            "27059",
            "27079",
            "27095",
            "27123",
            "27139",
            "27141",
            "27163",
            "27171",
            "55093",
            "55109",
        ),
    ),
    MetroDefinition(
        cbsa_code="41740",
        metro_name="San Diego-Chula Vista-Carlsbad, CA",
        short_name="San Diego",
        primary_state="CA",
        states=("CA",),
        county_fips_codes=("06073",),
    ),
    MetroDefinition(
        cbsa_code="45300",
        metro_name="Tampa-St. Petersburg-Clearwater, FL",
        short_name="Tampa",
        primary_state="FL",
        states=("FL",),
        county_fips_codes=("12053", "12057", "12101", "12103"),
    ),
    MetroDefinition(
        cbsa_code="19740",
        metro_name="Denver-Aurora-Centennial, CO",
        short_name="Denver",
        primary_state="CO",
        states=("CO",),
        county_fips_codes=(
            "08001",
            "08005",
            "08014",
            "08019",
            "08031",
            "08035",
            "08039",
            "08047",
            "08059",
            "08093",
        ),
    ),
    MetroDefinition(
        cbsa_code="12580",
        metro_name="Baltimore-Columbia-Towson, MD",
        short_name="Baltimore",
        primary_state="MD",
        states=("MD",),
        county_fips_codes=("24003", "24005", "24013", "24025", "24027", "24035", "24510"),
    ),
    MetroDefinition(
        cbsa_code="41180",
        metro_name="St. Louis, MO-IL",
        short_name="St. Louis",
        primary_state="MO",
        states=("MO", "IL"),
        county_fips_codes=(
            "17005",
            "17013",
            "17027",
            "17083",
            "17117",
            "17119",
            "17133",
            "17163",
            "29071",
            "29099",
            "29113",
            "29183",
            "29189",
            "29219",
            "29510",
        ),
    ),
    MetroDefinition(
        cbsa_code="36740",
        metro_name="Orlando-Kissimmee-Sanford, FL",
        short_name="Orlando",
        primary_state="FL",
        states=("FL",),
        county_fips_codes=("12069", "12095", "12097", "12117"),
    ),
    MetroDefinition(
        cbsa_code="16740",
        metro_name="Charlotte-Concord-Gastonia, NC-SC",
        short_name="Charlotte",
        primary_state="NC",
        states=("NC", "SC"),
        county_fips_codes=(
            "37007",
            "37025",
            "37071",
            "37097",
            "37109",
            "37119",
            "37159",
            "37179",
            "45023",
            "45057",
            "45091",
        ),
    ),
    MetroDefinition(
        cbsa_code="41700",
        metro_name="San Antonio-New Braunfels, TX",
        short_name="San Antonio",
        primary_state="TX",
        states=("TX",),
        county_fips_codes=("48013", "48019", "48029", "48091", "48187", "48259", "48325", "48493"),
    ),
    MetroDefinition(
        cbsa_code="38900",
        metro_name="Portland-Vancouver-Hillsboro, OR-WA",
        short_name="Portland",
        primary_state="OR",
        states=("OR", "WA"),
        county_fips_codes=("41005", "41009", "41051", "41067", "41071", "53011", "53059"),
    ),
)

METRO_BY_CBSA: Mapping[str, MetroDefinition] = {metro.cbsa_code: metro for metro in TOP_25_METROS}
CBSA_BY_COUNTY_FIPS: Mapping[str, str] = {
    county_fips: metro.cbsa_code for metro in TOP_25_METROS for county_fips in metro.county_fips_codes
}


def normalize_us_state(raw_state: object) -> str | None:
    """Normalize a 2-letter U.S./DC state abbreviation or full name."""
    if not isinstance(raw_state, str):
        return None
    cleaned = raw_state.strip().upper()
    if cleaned in US_STATE_CODES_51:
        return cleaned
    return _STATE_NAME_TO_US_51.get(cleaned)


def normalize_county_fips(raw_code: object) -> str | None:
    """Normalize a county FIPS code to a zero-padded 5-digit string."""
    if raw_code is None or isinstance(raw_code, bool):
        return None
    digits = "".join(ch for ch in str(raw_code).strip() if ch.isdigit())
    if len(digits) not in {4, 5}:
        return None
    padded = digits.zfill(5)
    return None if padded == "00000" else padded


def cbsa_for_county_fips(county_fips: object) -> str | None:
    """Map one county FIPS code to its Top 25 CBSA code when covered."""
    normalized = normalize_county_fips(county_fips)
    if normalized is None:
        return None
    return CBSA_BY_COUNTY_FIPS.get(normalized)


def extract_address_zip_and_state(address: str | None) -> tuple[str | None, str | None]:
    """Parse trailing 5-digit ZIP and optional 2-letter state from a hospital address."""
    if not isinstance(address, str):
        return (None, None)
    cleaned = " ".join(address.strip().split())
    if not cleaned:
        return (None, None)
    state_zip_match = _STATE_ZIP_TAIL_RE.search(cleaned)
    if state_zip_match is not None:
        state_code = normalize_us_state(state_zip_match.group(1))
        if state_code is not None:
            return (state_zip_match.group(2), state_code)
    zip_match = _ZIP_TAIL_RE.search(cleaned)
    if zip_match is not None:
        return (zip_match.group(1), None)
    state_match = _STATE_TAIL_RE.search(cleaned)
    if state_match is not None:
        return (None, normalize_us_state(state_match.group(1)))
    return (None, None)


def _qualified(schema_name: str, table_name: str) -> str:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        raise ValueError("Relation identifier is invalid")
    return f'"{schema_name}"."{table_name}"'


async def _can_select_table(session: Any, schema_name: str, table_name: str) -> bool:
    if _IDENTIFIER_RE.fullmatch(schema_name) is None or _IDENTIFIER_RE.fullmatch(table_name) is None:
        return False
    query_result = await session.execute(
        text("SELECT to_regclass(:rel) IS NOT NULL AND has_table_privilege(current_user, to_regclass(:rel), 'SELECT')"),
        {"rel": _qualified(schema_name, table_name)},
    )
    return query_result.scalar() is True


def _canonical_hospital_id_map() -> dict[str, str]:
    canonical_by_alias: dict[str, str] = {}
    try:
        groups = hospital_hpt_registry_groups()
    except Exception:
        return canonical_by_alias
    for group in groups:
        canonical_id = group[0]["hospital_id"]
        for member in group:
            canonical_by_alias[member["hospital_id"]] = canonical_id
    return canonical_by_alias


def _registry_state_hints_by_id() -> dict[str, str]:
    hints_by_id: dict[str, str] = {}
    try:
        groups = hospital_hpt_registry_groups()
    except Exception:
        return hints_by_id
    for group in groups:
        canonical_id = group[0]["hospital_id"]
        for member in group:
            for field_name in ("locator_name", "name"):
                _zip5, state_hint = extract_address_zip_and_state(member.get(field_name))
                if state_hint is not None:
                    hints_by_id.setdefault(canonical_id, state_hint)
                    break
    return hints_by_id


async def _fetch_published_bindings(session: Any, db_schema: str) -> list[Mapping[str, Any]]:
    if not await _can_select_table(session, db_schema, "hospital_price_current"):
        raise HospitalPricingSourceUnavailableError(
            "hospital_price_current is unavailable for hospital pricing analytics"
        )
    query = text(
        f"""SELECT current.hospital_id,
                   current.version_id,
                   current.last_success_at,
                   current.payer_charge_count,
                   version.source_format,
                   (root.version_id IS NOT NULL) AS has_packed_root,
                   COALESCE(root.fact_block_count, 0)::bigint AS fact_block_count,
                   location.hospital_address,
                   ARRAY(
                       SELECT DISTINCT license.state
                       FROM {_qualified(db_schema, "hospital_price_version_license")} AS license
                       WHERE license.version_id = current.version_id
                       ORDER BY license.state
                   ) AS license_states
            FROM {_qualified(db_schema, "hospital_price_current")} AS current
            JOIN {_qualified(db_schema, "hospital_price_version")} AS version
              ON version.version_id = current.version_id
            LEFT JOIN {_qualified(db_schema, "hospital_price_packed_root")} AS root
              ON root.version_id = current.version_id
            LEFT JOIN {_qualified(db_schema, "hospital_price_version_hospital")} AS binding
              ON binding.version_id = current.version_id
             AND binding.hospital_id = current.hospital_id
            LEFT JOIN {_qualified(db_schema, "hospital_price_version_location")} AS location
              ON location.version_id = binding.version_id
             AND location.location_ordinal = binding.source_location_ordinal
            WHERE current.version_id IS NOT NULL
            ORDER BY current.last_success_at DESC NULLS LAST, current.hospital_id"""
    )
    return list((await session.execute(query)).mappings().all())


async def _fetch_zip_lookup(
    session: Any,
    db_schema: str,
    zip_codes: Sequence[str],
) -> dict[str, tuple[str | None, str | None]]:
    unique_zips = sorted({zip_code for zip_code in zip_codes if len(zip_code) == 5 and zip_code.isdigit()})
    if not unique_zips or not await _can_select_table(session, db_schema, "geo_zip_lookup"):
        return {}
    geo_by_zip: dict[str, tuple[str | None, str | None]] = {}
    zip_table = _qualified(db_schema, "geo_zip_lookup")
    for offset in range(0, len(unique_zips), _ZIP_BATCH_SIZE):
        batch_zips = unique_zips[offset : offset + _ZIP_BATCH_SIZE]
        zip_records = (
            (
                await session.execute(
                    text(
                        f"SELECT zip_code, state, county_code FROM {zip_table} "
                        "WHERE zip_code = ANY(CAST(:zip_codes AS varchar[]))"
                    ),
                    {"zip_codes": batch_zips},
                )
            )
            .mappings()
            .all()
        )
        for zip_record in zip_records:
            zip_key = str(zip_record.get("zip_code") or "").strip()
            if zip_key:
                geo_by_zip[zip_key] = (
                    normalize_us_state(zip_record.get("state")),
                    normalize_county_fips(zip_record.get("county_code")),
                )
    return geo_by_zip


async def _fetch_npi_addresses(
    session: Any,
    db_schema: str,
    unresolved_bindings: Sequence[Mapping[str, Any]],
) -> dict[tuple[str, str], list[tuple[str | None, str | None, str | None]]]:
    if (
        not unresolved_bindings
        or not await _can_select_table(session, db_schema, "hospital_price_hospital_npi")
        or not await _can_select_table(session, db_schema, "entity_address_unified")
    ):
        return {}
    hospital_ids = sorted({str(entry["hospital_id"]) for entry in unresolved_bindings})
    npi_records = (
        (
            await session.execute(
                text(
                    f"SELECT hospital_id, version_id, npi "
                    f"FROM {_qualified(db_schema, 'hospital_price_hospital_npi')} "
                    "WHERE hospital_id = ANY(CAST(:hospital_ids AS varchar[])) "
                    "ORDER BY hospital_id, version_id, source_ordinal"
                ),
                {"hospital_ids": hospital_ids},
            )
        )
        .mappings()
        .all()
    )
    npis_by_binding: dict[tuple[str, str], list[int]] = {}
    unique_npi_set: set[int] = set()
    for npi_record in npi_records:
        raw_npi = str(npi_record.get("npi") or "").strip()
        if len(raw_npi) == 10 and raw_npi.isdigit():
            npi_int = int(raw_npi)
            pair = (str(npi_record["hospital_id"]), str(npi_record["version_id"]))
            npis_by_binding.setdefault(pair, []).append(npi_int)
            unique_npi_set.add(npi_int)
    if not unique_npi_set:
        return {}
    address_by_npi = await _fetch_entity_addresses_by_npi(session, db_schema, sorted(unique_npi_set))
    resolved_by_binding: dict[tuple[str, str], list[tuple[str | None, str | None, str | None]]] = {}
    for pair, npi_list in npis_by_binding.items():
        matched_candidates = [address_by_npi[npi_int] for npi_int in npi_list if npi_int in address_by_npi]
        if matched_candidates:
            resolved_by_binding[pair] = matched_candidates
    return resolved_by_binding


async def _fetch_entity_addresses_by_npi(
    session: Any,
    db_schema: str,
    sorted_npis: Sequence[int],
) -> dict[int, tuple[str | None, str | None, str | None]]:
    address_by_npi: dict[int, tuple[str | None, str | None, str | None]] = {}
    addr_table = _qualified(db_schema, "entity_address_unified")
    for offset in range(0, len(sorted_npis), _NPI_BATCH_SIZE):
        batch_npis = list(sorted_npis[offset : offset + _NPI_BATCH_SIZE])
        addr_records = (
            (
                await session.execute(
                    text(
                        f"SELECT DISTINCT ON (npi) npi, zip5, state_name, state_code, county_fips "
                        f"FROM {addr_table} "
                        "WHERE npi = ANY(CAST(:npis AS bigint[])) "
                        "AND type IN ('primary', 'practice', 'site', 'secondary') "
                        "ORDER BY npi, "
                        "CASE type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 ELSE 3 END, "
                        "confidence_score DESC NULLS LAST"
                    ),
                    {"npis": batch_npis},
                )
            )
            .mappings()
            .all()
        )
        for addr_record in addr_records:
            npi_val = addr_record.get("npi")
            if npi_val is None:
                continue
            zip5 = str(addr_record.get("zip5") or "").strip()[:5]
            clean_zip = zip5 if len(zip5) == 5 and zip5.isdigit() else None
            state_code = normalize_us_state(addr_record.get("state_code")) or normalize_us_state(
                addr_record.get("state_name")
            )
            county_fips = normalize_county_fips(addr_record.get("county_fips"))
            address_by_npi[int(npi_val)] = (clean_zip, state_code, county_fips)
    return address_by_npi


def _unambiguous_license_state(license_states: Any) -> str | None:
    if not license_states:
        return None
    valid_states = {
        normalized for raw_state in license_states if (normalized := normalize_us_state(raw_state)) is not None
    }
    return next(iter(valid_states)) if len(valid_states) == 1 else None


def _parsed_success_timestamp(raw_timestamp: Any) -> float | None:
    if isinstance(raw_timestamp, datetime):
        utc_dt = (
            raw_timestamp.replace(tzinfo=timezone.utc)
            if raw_timestamp.tzinfo is None
            else raw_timestamp.astimezone(timezone.utc)
        )
        return utc_dt.timestamp()
    if isinstance(raw_timestamp, str) and raw_timestamp.strip():
        try:
            parsed = datetime.fromisoformat(raw_timestamp.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        utc_dt = parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        return utc_dt.timestamp()
    return None


def _binding_priority_key(binding: Mapping[str, Any], canonical_id: str) -> tuple[int, float, int, int, str]:
    raw_id = str(binding["hospital_id"])
    success_ts = _parsed_success_timestamp(binding.get("last_success_at"))
    ts_rank = 0 if success_ts is not None else 1
    neg_ts = -success_ts if success_ts is not None else 0.0
    canonical_rank = 0 if raw_id == canonical_id else 1
    address_rank = 0 if binding.get("hospital_address") else 1
    return (ts_rank, neg_ts, canonical_rank, address_rank, raw_id)


def _collapse_canonical_bindings(
    raw_bindings: Sequence[Mapping[str, Any]],
    canonical_by_alias: Mapping[str, str],
) -> list[tuple[str, Mapping[str, Any]]]:
    selected_by_canonical: dict[str, Mapping[str, Any]] = {}
    for binding in raw_bindings:
        raw_id = str(binding["hospital_id"])
        canonical_id = canonical_by_alias.get(raw_id, raw_id)
        existing = selected_by_canonical.get(canonical_id)
        if existing is None or _binding_priority_key(binding, canonical_id) < _binding_priority_key(
            existing, canonical_id
        ):
            selected_by_canonical[canonical_id] = binding
    return [(cid, selected_by_canonical[cid]) for cid in sorted(selected_by_canonical)]


def _resolve_npi_geo_candidate(
    known_state: str | None,
    npi_candidates: Sequence[tuple[str | None, str | None, str | None]],
    geo_by_zip: Mapping[str, tuple[str | None, str | None]],
) -> tuple[str | None, str | None]:
    fallback_state = known_state
    for npi_zip, npi_state, npi_fips in npi_candidates:
        zip_state, zip_fips = geo_by_zip.get(npi_zip, (None, None)) if npi_zip is not None else (None, None)
        candidate_state = zip_state or npi_state
        candidate_fips = zip_fips or npi_fips
        if known_state is not None:
            if candidate_state == known_state and candidate_fips is not None:
                return known_state, candidate_fips
            continue
        if candidate_fips is not None:
            return candidate_state, candidate_fips
        if fallback_state is None and candidate_state is not None:
            fallback_state = candidate_state
    return fallback_state, None


def _assemble_hospital_geo_profile(
    canonical_id: str,
    binding: Mapping[str, Any],
    parsed_addr: tuple[str | None, str | None],
    geo_by_zip: Mapping[str, tuple[str | None, str | None]],
    npi_candidates_by_binding: Mapping[tuple[str, str], Sequence[tuple[str | None, str | None, str | None]]],
    registry_state_by_id: Mapping[str, str],
) -> HospitalGeoProfile:
    zip5, addr_state = parsed_addr
    tier1_state, county_fips = geo_by_zip.get(zip5, (None, None)) if zip5 is not None else (None, None)
    known_state = (
        tier1_state
        or addr_state
        or _unambiguous_license_state(binding.get("license_states"))
        or registry_state_by_id.get(canonical_id)
    )
    state_code = known_state
    if county_fips is None:
        npi_pair = (str(binding["hospital_id"]), str(binding["version_id"]))
        state_code, county_fips = _resolve_npi_geo_candidate(
            known_state, npi_candidates_by_binding.get(npi_pair, ()), geo_by_zip
        )
    has_packed_root = (
        bool(binding["has_packed_root"])
        if "has_packed_root" in binding
        else binding.get("fact_block_count") is not None
    )
    return HospitalGeoProfile(
        hospital_id=canonical_id,
        version_id=str(binding["version_id"]),
        source_format=str(binding.get("source_format") or "unknown"),
        payer_charge_count=int(binding.get("payer_charge_count") or 0),
        fact_block_count=int(binding.get("fact_block_count") or 0),
        state=state_code,
        county_fips=county_fips,
        cbsa_code=cbsa_for_county_fips(county_fips),
        has_packed_root=has_packed_root,
    )


def _validate_packed_roots(profiles: Sequence[HospitalGeoProfile]) -> None:
    for profile in profiles:
        if profile.payer_charge_count > 0 and (not profile.has_packed_root or profile.fact_block_count <= 0):
            raise HospitalPricingSourceUnavailableError(
                f"Published hospital version {profile.version_id} is missing packed root fact blocks"
            )


async def resolve_hospital_geographies(session: Any, db_schema: str) -> list[HospitalGeoProfile]:
    """Resolve every published canonical hospital to (state, county_fips, cbsa_code)."""
    raw_bindings = await _fetch_published_bindings(session, db_schema)
    if not raw_bindings:
        return []
    canonical_pairs = _collapse_canonical_bindings(raw_bindings, _canonical_hospital_id_map())
    parsed_by_id = {
        cid: extract_address_zip_and_state(binding.get("hospital_address")) for cid, binding in canonical_pairs
    }
    tier1_geo_by_zip = await _fetch_zip_lookup(
        session, db_schema, [zip5 for zip5, _st in parsed_by_id.values() if zip5 is not None]
    )
    unresolved_bindings = [
        binding
        for cid, binding in canonical_pairs
        if parsed_by_id[cid][0] is None or tier1_geo_by_zip.get(parsed_by_id[cid][0], (None, None))[1] is None
    ]
    npi_candidates_by_binding = await _fetch_npi_addresses(session, db_schema, unresolved_bindings)
    tier2_zips = [
        zip5
        for candidates in npi_candidates_by_binding.values()
        for zip5, _st, fips in candidates
        if zip5 is not None and fips is None
    ]
    geo_by_zip = {**tier1_geo_by_zip, **(await _fetch_zip_lookup(session, db_schema, tier2_zips))}
    registry_state_by_id = _registry_state_hints_by_id()
    profiles = [
        _assemble_hospital_geo_profile(
            cid, binding, parsed_by_id[cid], geo_by_zip, npi_candidates_by_binding, registry_state_by_id
        )
        for cid, binding in canonical_pairs
    ]
    _validate_packed_roots(profiles)
    return profiles
