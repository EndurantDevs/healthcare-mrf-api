# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, selector table, and strict edition contracts for NYSDOH PNDS."""

from __future__ import annotations

import calendar
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import quote, unquote, urlsplit

ORG_NAME = "NYSDOH PNDS Provider Directory"
PREFIX = "nysdoh_pnds_directory"
URN = "nysdoh-pnds"
OWNER_ID = "nysdoh-pnds"
COVERAGE_MODE = "state_open_data_quarterly_bulk"
SOURCE_ID = "nysdoh-pnds-directory"
ENTRY_ID = "nysdoh-pnds-provider-directory"
ADAPTER_ID = "nysdoh-pnds-directory-zip-v1"
TRANSPORT = "nysdoh_pnds_directory_zip"
API_BASE = "https://health.data.ny.gov/"
ENDPOINT_SCOPE = API_BASE.rstrip("/")
CATALOG_HOST = "api.us.socrata.com"
PUBLISHER_HOST = "health.data.ny.gov"
ALLOWED_HOSTS = frozenset({CATALOG_HOST, PUBLISHER_HOST})
ALLOWED_ARCHIVE_REDIRECT_HOSTS = frozenset(
    {
        "sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com",
        "sa-core-blob-storage-us-east-1-fedramp-prod.s3.us-east-1.amazonaws.com",
    }
)
CATALOG_SEARCH_URL = (
    "https://api.us.socrata.com/api/catalog/v1"
    "?search_context=health.data.ny.gov&domains=health.data.ny.gov"
    "&q=Provider+Network+Data&limit=100"
)
VIEW_METADATA_URL_TEMPLATE = "https://health.data.ny.gov/api/views/{view_id}.json"
BLOB_DOWNLOAD_URL_TEMPLATE = "https://health.data.ny.gov/api/views/{view_id}/files/{blob_id}?filename={filename}"
USER_AGENT = "HealthPorta-Directory-Importer/1.0"

MAX_METADATA_BYTES = 16 * 1024 * 1024
MAX_ARCHIVE_BYTES = 4 * 1024 * 1024 * 1024
DOWNLOAD_CHUNK_BYTES = 4 * 1024 * 1024
REQUEST_TIMEOUT_SECONDS = 120.0
MAX_DOWNLOAD_ATTEMPTS = 6
MAX_REDIRECTS = 5

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

BASE_PROVIDER_COLUMNS = frozenset(
    {
        "LastName",
        "FirstName",
        "NationalProviderID",
        "SiteName",
        "RoomOrSuite",
        "StreetAddress",
        "City",
        "State",
        "ZipCode",
        "Latitude",
        "Longitude",
        "AreaCode",
        "PhoneNumber",
        "WheelChairAccessibility",
        "TelehealthIndicator",
        "ProviderType",
        "PrimarySpecialty",
        "SecondarySpecialty",
        "ProviderGender",
        "Language1",
        "Language2",
        "Language3",
        "Language4",
        "Language5",
        "Language6",
        "Language7",
        "SiteNPI",
        "PlanName",
        "PNDSID",
        "QuarterYear",
    }
)
ANCILLARY_STREET_ALIASES = ("StreetAddres", "StreetAddress")
BASE_ANCILLARY_COLUMNS = frozenset(
    {
        "SiteName",
        "RoomNo",
        "City",
        "State",
        "Zip",
        "Latitude",
        "Longitude",
        "AreaCode",
        "PhoneNumber",
        "DesignatedService",
        "NPI",
        "LicenseNumber",
        "PFI",
        "PlanName",
        "ProviderNetworkDataSystemID",
        "QuarterYear",
    }
)
ANCILLARY_SERVICE_COLUMNS = tuple(f"Service{index}" for index in range(1, 26))
PROVIDER_LANGUAGE_COLUMNS = tuple(f"Language{index}" for index in range(1, 8))

_VIEW_ID_RE = re.compile(r"^[a-z0-9]{4}-[a-z0-9]{4}$")
_BLOB_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,128}$")
_BLOB_FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,180}\.zip$", re.IGNORECASE)
_VIEW_TITLE_RE = re.compile(r"^Provider Network Data:\s*(\d{4})\s+Quarter\s+([1-4])$")
_CSV_QUARTER_RE = re.compile(r"^Quarter\s+([1-4])\s+(\d{4})$")
_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_DIGITS_RE = re.compile(r"\d+")
_SUITE_SENTINELS = frozenset({"", "NA", "N/A", "NONE", "NULL"})
_PROVIDER_MEMBER_RE = re.compile(r"^opendataproviders[^/]*\.csv$", re.IGNORECASE)
_ANCILLARY_MEMBER_RE = re.compile(r"^opendataancillary[^/]*\.csv$", re.IGNORECASE)

_EMBLEM_HIP_PLAN = "Health Insurance Plan of Greater New York, Inc."
_HEALTHFIRST_NY_PLAN = "Healthfirst Health Plan, Inc. / Healthfirst PHSP, Inc."
_METROPLUS_NY_PLAN = "MetroPlus Health Plan, Inc."
_METROPLUS_HIV_PLAN = "MetroPlus Health Plan, Inc. (HIV/SNP)"
_METLIFE_PDP_PLUS_PLAN = "Met Life/ Metropolitian Life Insurance Company: PDP Plus"
_METLIFE_DHMO_PLAN = "Met Life/ Metropolitian Life Insurance Company: DHMO"
_METLIFE_UNMAPPED_PLAN = "Metropolitan Life Insurance Company"
_WELLFLEET_MAGNACARE_PLAN = "Wellfleet New York Insurance Company: MagnaCare"


class NysdohPndsDirectoryError(ValueError):
    """Expose static NYSDOH PNDS errors without URLs, credentials, or provider details."""


def require(is_valid: bool, code: str) -> None:
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise NysdohPndsDirectoryError(code)


@dataclass(frozen=True)
class PndsNetworkSelector:
    """Authoritative full-triple selector (PNDSID, verbatim PlanName, active indicator)."""

    key: str
    org_id: str
    payer_group: str
    display_name: str
    pndsid: str
    plan_name: str
    provider_indicator: str
    ancillary_indicator: str | None = None


@dataclass(frozen=True)
class PndsRetainedPlan:
    """Plan retained and counted in capture receipts without emitting any FHIR resources."""

    key: str
    pndsid: str
    plan_name: str
    reason: str


@dataclass(frozen=True)
class PndsEdition:
    """Frozen Socrata view and archive identity for one quarterly PNDS capture root."""

    view_id: str
    title: str
    quarter_year: str
    year: int
    quarter: int
    period_start: str
    period_end: str
    blob_id: str
    blob_filename: str
    blob_size: int
    rows_updated_at: int | None
    view_last_modified: int | None
    download_url: str

    def to_dict(self) -> dict[str, object]:
        """Serialize frozen edition metadata for durable capture state."""
        return {
            "view_id": self.view_id,
            "title": self.title,
            "quarter_year": self.quarter_year,
            "year": self.year,
            "quarter": self.quarter,
            "period_start": self.period_start,
            "period_end": self.period_end,
            "blob_id": self.blob_id,
            "blob_filename": self.blob_filename,
            "blob_size": self.blob_size,
            "rows_updated_at": self.rows_updated_at,
            "view_last_modified": self.view_last_modified,
            "download_url": self.download_url,
        }

    @classmethod
    def from_dict(cls, mapping: Mapping[str, Any]) -> PndsEdition:
        """Validate and reload a frozen quarterly edition from JSON state."""
        require(isinstance(mapping, dict), "nysdoh_pnds_edition_invalid")
        view_id = _require_str(mapping.get("view_id"), "nysdoh_pnds_view_id_invalid", _VIEW_ID_RE)
        title = _require_str(mapping.get("title"), "nysdoh_pnds_view_title_invalid")
        blob_id = _require_str(mapping.get("blob_id"), "nysdoh_pnds_blob_invalid", _BLOB_ID_RE)
        blob_filename = _require_str(mapping.get("blob_filename"), "nysdoh_pnds_blob_invalid", _BLOB_FILENAME_RE)
        blob_size = _require_pos_int(mapping.get("blob_size"), "nysdoh_pnds_blob_size_invalid", MAX_ARCHIVE_BYTES)
        rows_updated_at, view_last_modified = mapping.get("rows_updated_at"), mapping.get("view_last_modified")
        year, quarter, quarter_year = parse_view_title_quarter(title)
        period_start, period_end = quarter_date_bounds(year, quarter)
        require(
            (mapping.get("quarter_year"), mapping.get("year"), mapping.get("quarter")) == (quarter_year, year, quarter)
            and (mapping.get("period_start"), mapping.get("period_end")) == (period_start, period_end),
            "nysdoh_pnds_edition_invalid",
        )
        require(
            all(ts is None or (type(ts) is int and ts >= 0) for ts in (rows_updated_at, view_last_modified)),
            "nysdoh_pnds_edition_invalid",
        )
        expected_url = build_blob_download_url(view_id, blob_id, blob_filename)
        download_url = _require_str(mapping.get("download_url"), "nysdoh_pnds_download_url_invalid")
        require(validated_url(download_url) == expected_url, "nysdoh_pnds_download_url_invalid")
        return cls(
            view_id=view_id,
            title=title,
            quarter_year=quarter_year,
            year=year,
            quarter=quarter,
            period_start=period_start,
            period_end=period_end,
            blob_id=blob_id,
            blob_filename=blob_filename,
            blob_size=blob_size,
            rows_updated_at=rows_updated_at,
            view_last_modified=view_last_modified,
            download_url=expected_url,
        )


def _require_str(value: Any, error_code: str, pattern: re.Pattern[str] | None = None) -> str:
    if type(value) is not str or (pattern is not None and pattern.fullmatch(value) is None):
        raise NysdohPndsDirectoryError(error_code)
    return value


def _require_pos_int(value: Any, error_code: str, max_value: int) -> int:
    if type(value) is not int or not (0 < value <= max_value):
        raise NysdohPndsDirectoryError(error_code)
    return value


def _selector(
    key: str,
    payer_group: str,
    display_name: str,
    pndsid: str,
    plan_name: str,
    provider_indicator: str,
    ancillary_indicator: str | None = None,
) -> PndsNetworkSelector:
    return PndsNetworkSelector(
        key=key,
        org_id=f"nysdoh-pnds-net-{key}",
        payer_group=payer_group,
        display_name=display_name,
        pndsid=pndsid,
        plan_name=plan_name,
        provider_indicator=provider_indicator,
        ancillary_indicator=ancillary_indicator,
    )


EMITTED_SELECTORS: tuple[PndsNetworkSelector, ...] = (
    # EmblemHealth (HIP — Health Insurance Plan of Greater New York, Inc.)
    _selector(
        "emblemhealth-hip-commercial-mco",
        "emblemhealth",
        "EmblemHealth (HIP) Commercial MCO",
        "0050",
        _EMBLEM_HIP_PLAN,
        "CommercialProviderIndicator",
        "CommercialProviderIndicator",
    ),
    _selector(
        "emblemhealth-hip-non-mco-med-1",
        "emblemhealth",
        "EmblemHealth (HIP) Non-MCO Medical Network 1",
        "0050",
        _EMBLEM_HIP_PLAN,
        "NonMCOMedicalIndicator1",
        "CommercialNon-MCOMedicalIndicator1",
    ),
    _selector(
        "emblemhealth-hip-non-mco-dental-1",
        "emblemhealth",
        "EmblemHealth (HIP) Non-MCO Dental Network 1",
        "0050",
        _EMBLEM_HIP_PLAN,
        "NonMCODentalIndicator1",
        None,
    ),
    _selector(
        "emblemhealth-hip-nysoh-med-1",
        "emblemhealth",
        "EmblemHealth (HIP) NYSOH Medical Network 1",
        "0050",
        _EMBLEM_HIP_PLAN,
        "NYSOHMedicalNetwork1Indicator",
        "NYSoHMedicalNetworkIndicator1",
    ),
    _selector(
        "emblemhealth-hip-nysoh-med-2",
        "emblemhealth",
        "EmblemHealth (HIP) NYSOH Medical Network 2",
        "0050",
        _EMBLEM_HIP_PLAN,
        "NYSOHMedicalNetwork2Indicator",
        "NYSoHMedicalNetworkIndicator2",
    ),
    _selector(
        "emblemhealth-hip-nysoh-med-3",
        "emblemhealth",
        "EmblemHealth (HIP) NYSOH Medical Network 3",
        "0050",
        _EMBLEM_HIP_PLAN,
        "NYSOHMedicalNetwork3Indicator",
        "NYSoHMedicalNetworkIndicator3",
    ),
    _selector(
        "emblemhealth-hip-nysoh-med-4",
        "emblemhealth",
        "EmblemHealth (HIP) NYSOH Medical Network 4",
        "0050",
        _EMBLEM_HIP_PLAN,
        "NYSOHMedicalNetwork4Indicator",
        "NYSoHMedicalNetworkIndicator4",
    ),
    _selector(
        "emblemhealth-hip-bhp-plus",
        "emblemhealth",
        "EmblemHealth (HIP) Essential Plan Plus (BHP+)",
        "0050",
        _EMBLEM_HIP_PLAN,
        "BHPPlusIndicator",
        "NYSOHEPPlusAdultVisionDentalIndicator",
    ),
    _selector(
        "emblemhealth-hip-medicaid",
        "emblemhealth",
        "EmblemHealth (HIP) Medicaid",
        "0050",
        _EMBLEM_HIP_PLAN,
        "MedicaidProviderIndicator",
        "MedicaidProviderIndicator",
    ),
    _selector(
        "emblemhealth-hip-chp",
        "emblemhealth",
        "EmblemHealth (HIP) Child Health Plus",
        "0050",
        _EMBLEM_HIP_PLAN,
        "ChildHealthPlusProviderIndicator",
        "CHPIndicator",
    ),
    _selector(
        "emblemhealth-hip-harp",
        "emblemhealth",
        "EmblemHealth (HIP) HARP",
        "0050",
        _EMBLEM_HIP_PLAN,
        "HARPIndicator",
        "HARPIndicator",
    ),
    _selector(
        "emblemhealth-hip-medicaid-adv",
        "emblemhealth",
        "EmblemHealth (HIP) Medicaid Advantage",
        "0050",
        _EMBLEM_HIP_PLAN,
        "MedicaidAdvantageIndicator",
        "MedicaidAdvantageIndicator",
    ),
    # Healthfirst NY
    _selector(
        "healthfirst-ny-commercial-mco",
        "healthfirst-ny",
        "Healthfirst NY Commercial MCO",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "CommercialProviderIndicator",
        "CommercialProviderIndicator",
    ),
    _selector(
        "healthfirst-ny-nysoh-med-1",
        "healthfirst-ny",
        "Healthfirst NY NYSOH Medical Network 1",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "NYSOHMedicalNetwork1Indicator",
        "NYSoHMedicalNetworkIndicator1",
    ),
    _selector(
        "healthfirst-ny-bhp-plus",
        "healthfirst-ny",
        "Healthfirst NY Essential Plan Plus (BHP+)",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "BHPPlusIndicator",
        "NYSOHEPPlusAdultVisionDentalIndicator",
    ),
    _selector(
        "healthfirst-ny-medicaid",
        "healthfirst-ny",
        "Healthfirst NY Medicaid",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "MedicaidProviderIndicator",
        "MedicaidProviderIndicator",
    ),
    _selector(
        "healthfirst-ny-chp",
        "healthfirst-ny",
        "Healthfirst NY Child Health Plus",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "ChildHealthPlusProviderIndicator",
        "CHPIndicator",
    ),
    _selector(
        "healthfirst-ny-harp",
        "healthfirst-ny",
        "Healthfirst NY HARP",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "HARPIndicator",
        "HARPIndicator",
    ),
    _selector(
        "healthfirst-ny-map",
        "healthfirst-ny",
        "Healthfirst NY Medicaid Advantage Plus",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "MAPIndicator",
        "MAPIndicator",
    ),
    _selector(
        "healthfirst-ny-partial-caps",
        "healthfirst-ny",
        "Healthfirst NY Partial Capitation (MLTC)",
        "0052",
        _HEALTHFIRST_NY_PLAN,
        "PartialCAPSIndicator",
        "PartialCAPSIndicator",
    ),
    # MetroPlus NY
    _selector(
        "metroplus-ny-commercial-mco",
        "metroplus-ny",
        "MetroPlus NY Commercial MCO",
        "0066",
        _METROPLUS_NY_PLAN,
        "CommercialProviderIndicator",
        "CommercialProviderIndicator",
    ),
    _selector(
        "metroplus-ny-nysoh-med-1",
        "metroplus-ny",
        "MetroPlus NY NYSOH Medical Network 1",
        "0066",
        _METROPLUS_NY_PLAN,
        "NYSOHMedicalNetwork1Indicator",
        "NYSoHMedicalNetworkIndicator1",
    ),
    _selector(
        "metroplus-ny-bhp-plus",
        "metroplus-ny",
        "MetroPlus NY Essential Plan Plus (BHP+)",
        "0066",
        _METROPLUS_NY_PLAN,
        "BHPPlusIndicator",
        "NYSOHEPPlusAdultVisionDentalIndicator",
    ),
    _selector(
        "metroplus-ny-medicaid",
        "metroplus-ny",
        "MetroPlus NY Medicaid",
        "0066",
        _METROPLUS_NY_PLAN,
        "MedicaidProviderIndicator",
        "MedicaidProviderIndicator",
    ),
    _selector(
        "metroplus-ny-chp",
        "metroplus-ny",
        "MetroPlus NY Child Health Plus",
        "0066",
        _METROPLUS_NY_PLAN,
        "ChildHealthPlusProviderIndicator",
        "CHPIndicator",
    ),
    _selector(
        "metroplus-ny-harp",
        "metroplus-ny",
        "MetroPlus NY HARP",
        "0066",
        _METROPLUS_NY_PLAN,
        "HARPIndicator",
        "HARPIndicator",
    ),
    _selector(
        "metroplus-ny-map",
        "metroplus-ny",
        "MetroPlus NY Medicaid Advantage Plus",
        "0066",
        _METROPLUS_NY_PLAN,
        "MAPIndicator",
        "MAPIndicator",
    ),
    _selector(
        "metroplus-ny-partial-caps",
        "metroplus-ny",
        "MetroPlus NY Partial Capitation (MLTC)",
        "0066",
        _METROPLUS_NY_PLAN,
        "PartialCAPSIndicator",
        "PartialCAPSIndicator",
    ),
    _selector(
        "metroplus-ny-hiv-snp",
        "metroplus-ny",
        "MetroPlus NY HIV Special Needs Plan",
        "0095",
        _METROPLUS_HIV_PLAN,
        "HIVSNPIndicator",
        "HIVSNPIndicator",
    ),
    # MetLife Dental NY (verbatim publisher spelling preserved)
    _selector(
        "metlife-pdp-plus",
        "metlife-dental",
        "MetLife Dental NY PDP Plus",
        "0065",
        _METLIFE_PDP_PLUS_PLAN,
        "NonMCODentalIndicator1",
        None,
    ),
    _selector(
        "metlife-dhmo",
        "metlife-dental",
        "MetLife Dental NY DHMO",
        "0192",
        _METLIFE_DHMO_PLAN,
        "NonMCODentalIndicator1",
        None,
    ),
    # Wellfleet New York: MagnaCare
    _selector(
        "wellfleet-magnacare",
        "wellfleet-magnacare",
        "Wellfleet New York MagnaCare",
        "0169",
        _WELLFLEET_MAGNACARE_PLAN,
        "NonMCOMedicalIndicator1",
        "CommercialNon-MCOMedicalIndicator1",
    ),
)

RETAINED_UNEMITTED_PLANS: tuple[PndsRetainedPlan, ...] = (
    PndsRetainedPlan(
        key="metlife-0262-unresolved",
        pndsid="0262",
        plan_name=_METLIFE_UNMAPPED_PLAN,
        reason="no_active_indicator_unmapped",
    ),
)


def validate_selector_table(
    selectors: tuple[PndsNetworkSelector, ...],
    retained_plans: tuple[PndsRetainedPlan, ...],
) -> None:
    """Enforce unique keys, valid FHIR IDs, unique triples, and no overlap with retained-unemitted plans."""
    require(bool(selectors), "nysdoh_pnds_selectors_empty")
    seen_keys: set[str] = set()
    seen_org_ids: set[str] = set()
    seen_triples: set[tuple[str, str, str]] = set()
    emitted_plan_pairs: set[tuple[str, str]] = set()
    for selector in selectors:
        require(selector.key not in seen_keys and bool(selector.key), "nysdoh_pnds_selector_duplicate_key")
        require(
            selector.org_id not in seen_org_ids and _FHIR_ID_RE.fullmatch(selector.org_id) is not None,
            "nysdoh_pnds_selector_org_id_invalid",
        )
        normalized_id = normalize_pndsid(selector.pndsid)
        require(normalized_id == selector.pndsid and bool(selector.plan_name), "nysdoh_pnds_selector_plan_invalid")
        triple = (selector.pndsid, selector.plan_name, selector.provider_indicator)
        require(triple not in seen_triples, "nysdoh_pnds_selector_duplicate_triple")
        seen_keys.add(selector.key)
        seen_org_ids.add(selector.org_id)
        seen_triples.add(triple)
        emitted_plan_pairs.add((selector.pndsid, selector.plan_name))
    seen_retained_keys: set[str] = set()
    seen_retained_pairs: set[tuple[str, str]] = set()
    for retained in retained_plans:
        require(
            retained.key not in seen_retained_keys and retained.key not in seen_keys, "nysdoh_pnds_retained_invalid"
        )
        pair = (normalize_pndsid(retained.pndsid), retained.plan_name)
        require(pair == (retained.pndsid, retained.plan_name), "nysdoh_pnds_retained_invalid")
        require(pair not in emitted_plan_pairs and pair not in seen_retained_pairs, "nysdoh_pnds_retained_overlap")
        seen_retained_keys.add(retained.key)
        seen_retained_pairs.add(pair)


def normalize_pndsid(raw_pndsid: str) -> str:
    """Return the canonical 4-digit zero-padded PNDS submitter identifier."""
    cleaned = str(raw_pndsid or "").strip()
    return cleaned.zfill(4) if cleaned.isascii() and cleaned.isdigit() else cleaned


def validated_url(raw_url: str, *, allow_archive_redirect: bool = False) -> str:
    """Allow only clean HTTPS URLs targeting allow-listed Socrata or archive blob hosts."""
    require(type(raw_url) is str and bool(raw_url), "nysdoh_pnds_url_invalid")
    require(
        not any(ord(char) <= 32 or ord(char) == 127 for char in raw_url) and "#" not in raw_url,
        "nysdoh_pnds_url_invalid",
    )
    parsed = urlsplit(raw_url)
    host = (parsed.hostname or "").lower()
    is_allowed_host = host in ALLOWED_HOSTS or (allow_archive_redirect and host in ALLOWED_ARCHIVE_REDIRECT_HOSTS)
    require(
        parsed.scheme == "https"
        and is_allowed_host
        and parsed.username is None
        and parsed.password is None
        and parsed.port in (None, 443),
        "nysdoh_pnds_url_host_forbidden",
    )
    decoded_path = unquote(parsed.path, errors="strict")
    require(
        "\\" not in decoded_path
        and "//" not in decoded_path
        and not any(segment in {".", ".."} for segment in decoded_path.split("/"))
        and (host in ALLOWED_HOSTS or decoded_path.startswith("/files/")),
        "nysdoh_pnds_url_path_invalid",
    )
    return raw_url


def build_view_metadata_url(view_id: str) -> str:
    """Construct the allow-listed Socrata view metadata JSON URL."""
    require(type(view_id) is str and _VIEW_ID_RE.fullmatch(view_id) is not None, "nysdoh_pnds_view_id_invalid")
    return validated_url(VIEW_METADATA_URL_TEMPLATE.format(view_id=view_id))


def build_blob_download_url(view_id: str, blob_id: str, blob_filename: str) -> str:
    """Construct the allow-listed direct Socrata ZIP download URL."""
    require(type(view_id) is str and _VIEW_ID_RE.fullmatch(view_id) is not None, "nysdoh_pnds_view_id_invalid")
    require(type(blob_id) is str and _BLOB_ID_RE.fullmatch(blob_id) is not None, "nysdoh_pnds_blob_invalid")
    require(
        type(blob_filename) is str and _BLOB_FILENAME_RE.fullmatch(blob_filename) is not None,
        "nysdoh_pnds_blob_invalid",
    )
    safe_name = quote(blob_filename, safe="._-")
    return validated_url(BLOB_DOWNLOAD_URL_TEMPLATE.format(view_id=view_id, blob_id=blob_id, filename=safe_name))


def parse_view_title_quarter(title: str) -> tuple[int, int, str]:
    """Parse 'Provider Network Data: YYYY Quarter N' into (year, quarter, 'Quarter N YYYY')."""
    require(type(title) is str, "nysdoh_pnds_view_title_invalid")
    match = _VIEW_TITLE_RE.fullmatch(title.strip())
    if match is None:
        raise NysdohPndsDirectoryError("nysdoh_pnds_view_title_invalid")
    year = int(match.group(1))
    quarter = int(match.group(2))
    require(2015 <= year <= 2100, "nysdoh_pnds_view_title_invalid")
    return year, quarter, f"Quarter {quarter} {year}"


def parse_csv_quarter_year(raw_quarter: str) -> tuple[int, int, str]:
    """Parse CSV QuarterYear column 'Quarter N YYYY' strictly."""
    require(type(raw_quarter) is str, "nysdoh_pnds_quarter_invalid")
    match = _CSV_QUARTER_RE.fullmatch(raw_quarter.strip())
    if match is None:
        raise NysdohPndsDirectoryError("nysdoh_pnds_quarter_invalid")
    quarter = int(match.group(1))
    year = int(match.group(2))
    require(2015 <= year <= 2100, "nysdoh_pnds_quarter_invalid")
    return year, quarter, f"Quarter {quarter} {year}"


def quarter_date_bounds(year: int, quarter: int) -> tuple[str, str]:
    """Return inclusive ISO start and end dates for a calendar quarter."""
    require(1 <= quarter <= 4 and 2015 <= year <= 2100, "nysdoh_pnds_quarter_invalid")
    start_month = (quarter - 1) * 3 + 1
    end_month = start_month + 2
    last_day = calendar.monthrange(year, end_month)[1]
    return f"{year:04d}-{start_month:02d}-01", f"{year:04d}-{end_month:02d}-{last_day:02d}"


def select_latest_catalog_view(catalog_by_field: Mapping[str, Any]) -> dict[str, Any]:
    """Select the newest 'Provider Network Data: YYYY Quarter N' file view from Socrata catalog JSON."""
    require(isinstance(catalog_by_field, Mapping), "nysdoh_pnds_catalog_invalid")
    entries = catalog_by_field.get("results")
    if not isinstance(entries, list):
        raise NysdohPndsDirectoryError("nysdoh_pnds_catalog_invalid")
    candidates: list[tuple[tuple[int, int, str, str], dict[str, Any]]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        resource_meta = entry.get("resource")
        if not isinstance(resource_meta, dict):
            continue
        title = resource_meta.get("name")
        view_id = resource_meta.get("id")
        asset_type = resource_meta.get("type")
        if type(title) is not str or _VIEW_TITLE_RE.fullmatch(title.strip()) is None:
            continue
        if asset_type not in (None, "file"):
            continue
        domain = entry.get("metadata", {}).get("domain") if isinstance(entry.get("metadata"), dict) else None
        if domain is not None and str(domain).lower() != PUBLISHER_HOST:
            continue
        require(type(view_id) is str and _VIEW_ID_RE.fullmatch(view_id) is not None, "nysdoh_pnds_view_id_invalid")
        year, quarter, quarter_year = parse_view_title_quarter(title)
        updated_at = str(resource_meta.get("updatedAt") or "")
        sort_key = (year, quarter, updated_at, view_id)
        candidates.append(
            (
                sort_key,
                {
                    "view_id": view_id,
                    "title": title.strip(),
                    "year": year,
                    "quarter": quarter,
                    "quarter_year": quarter_year,
                    "updated_at": updated_at,
                },
            )
        )
    require(bool(candidates), "nysdoh_pnds_catalog_no_matching_view")
    candidates.sort(key=lambda pair: pair[0], reverse=True)
    top_year, top_quarter = candidates[0][1]["year"], candidates[0][1]["quarter"]
    same_quarter_ids = {
        candidate["view_id"]
        for _, candidate in candidates
        if candidate["year"] == top_year and candidate["quarter"] == top_quarter
    }
    require(len(same_quarter_ids) == 1, "nysdoh_pnds_catalog_ambiguous_latest_view")
    return candidates[0][1]


def parse_view_metadata(metadata_by_field: Mapping[str, Any], *, expected_view_id: str) -> PndsEdition:
    """Validate Socrata /api/views/<id>.json metadata, ignoring stale description text."""
    require(isinstance(metadata_by_field, Mapping), "nysdoh_pnds_view_metadata_invalid")
    view_id = _require_str(metadata_by_field.get("id"), "nysdoh_pnds_view_id_mismatch", _VIEW_ID_RE)
    require(view_id == expected_view_id, "nysdoh_pnds_view_id_mismatch")
    asset_type = metadata_by_field.get("assetType")
    view_type = metadata_by_field.get("viewType")
    require(asset_type in (None, "file") and view_type in (None, "blobby"), "nysdoh_pnds_view_not_file")
    title = _require_str(metadata_by_field.get("name"), "nysdoh_pnds_view_title_invalid")
    year, quarter, quarter_year = parse_view_title_quarter(title)
    period_start, period_end = quarter_date_bounds(year, quarter)
    blob_id = _require_str(metadata_by_field.get("blobId"), "nysdoh_pnds_blob_invalid", _BLOB_ID_RE)
    blob_filename = _require_str(metadata_by_field.get("blobFilename"), "nysdoh_pnds_blob_invalid", _BLOB_FILENAME_RE)
    blob_size = _require_pos_int(
        metadata_by_field.get("blobFileSize"), "nysdoh_pnds_blob_size_invalid", MAX_ARCHIVE_BYTES
    )
    rows_updated_at = metadata_by_field.get("rowsUpdatedAt")
    view_last_modified = metadata_by_field.get("viewLastModified")
    require(
        rows_updated_at is None or (type(rows_updated_at) is int and rows_updated_at >= 0),
        "nysdoh_pnds_view_metadata_invalid",
    )
    require(
        view_last_modified is None or (type(view_last_modified) is int and view_last_modified >= 0),
        "nysdoh_pnds_view_metadata_invalid",
    )
    download_url = build_blob_download_url(view_id, blob_id, blob_filename)
    return PndsEdition(
        view_id=view_id,
        title=title.strip(),
        quarter_year=quarter_year,
        year=year,
        quarter=quarter,
        period_start=period_start,
        period_end=period_end,
        blob_id=blob_id,
        blob_filename=blob_filename,
        blob_size=blob_size,
        rows_updated_at=rows_updated_at,
        view_last_modified=view_last_modified,
        download_url=download_url,
    )


def normalize_etag(raw_etag: str | None) -> str:
    """Normalize strong/weak Socrata ETags (including trailing --gzip on range replies)."""
    if not raw_etag:
        return ""
    cleaned = raw_etag.strip()
    if cleaned.startswith("W/"):
        cleaned = cleaned[2:].strip()
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        cleaned = cleaned[1:-1]
    if cleaned.endswith("--gzip"):
        cleaned = cleaned[:-6]
    return cleaned


def select_zip_members(member_names: list[str] | tuple[str, ...]) -> tuple[str, str | None]:
    """Identify the single provider CSV and optional single ancillary CSV in a PNDS archive."""
    provider_matches: list[str] = []
    ancillary_matches: list[str] = []
    for raw_name in member_names:
        if type(raw_name) is not str or not raw_name or raw_name.endswith("/"):
            continue
        require(
            not raw_name.startswith("/")
            and "\\" not in raw_name
            and not any(part in {"", ".", ".."} for part in PurePosixPath(raw_name).parts),
            "nysdoh_pnds_archive_member_unsafe",
        )
        basename = PurePosixPath(raw_name).name
        if _PROVIDER_MEMBER_RE.fullmatch(basename):
            provider_matches.append(raw_name)
        elif _ANCILLARY_MEMBER_RE.fullmatch(basename):
            ancillary_matches.append(raw_name)
    require(len(provider_matches) == 1, "nysdoh_pnds_provider_member_missing_or_ambiguous")
    require(len(ancillary_matches) <= 1, "nysdoh_pnds_ancillary_member_ambiguous")
    return provider_matches[0], (ancillary_matches[0] if ancillary_matches else None)


def required_provider_columns(selectors: tuple[PndsNetworkSelector, ...]) -> frozenset[str]:
    """Return every stripped column header required in the PNDS individual provider CSV."""
    indicator_cols = {selector.provider_indicator for selector in selectors}
    return BASE_PROVIDER_COLUMNS | indicator_cols


def required_ancillary_columns(selectors: tuple[PndsNetworkSelector, ...]) -> frozenset[str]:
    """Return every stripped column header required in the PNDS institutional ancillary CSV."""
    indicator_cols = {
        selector.ancillary_indicator for selector in selectors if selector.ancillary_indicator is not None
    }
    return BASE_ANCILLARY_COLUMNS | indicator_cols


def resolve_ancillary_street_column(stripped_headers: list[str] | set[str] | frozenset[str]) -> str:
    """Resolve the PNDS ancillary street column ('StreetAddres' or 'StreetAddress')."""
    for candidate in ANCILLARY_STREET_ALIASES:
        if candidate in stripped_headers:
            return candidate
    raise NysdohPndsDirectoryError("nysdoh_pnds_ancillary_header_missing")


def collapse_upper(raw_text: str) -> str:
    """Collapse internal whitespace and uppercase text for deterministic address hashing."""
    return " ".join(str(raw_text or "").upper().split())


def collapse_text(raw_text: str) -> str:
    """Collapse internal whitespace while preserving case for display fields."""
    return " ".join(str(raw_text or "").split())


def normalize_zip5(raw_zip: str) -> str:
    """Extract canonical 5-digit ZIP prefix when digits are present."""
    digits = "".join(_DIGITS_RE.findall(str(raw_zip or "")))
    if len(digits) >= 5:
        return digits[:5]
    return collapse_upper(raw_zip)


def format_postal_code(raw_zip: str) -> str:
    """Format 5-digit or ZIP+4 postal code cleanly."""
    digits = "".join(_DIGITS_RE.findall(str(raw_zip or "")))
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return collapse_text(raw_zip)


def normalize_suite(raw_suite: str) -> str:
    """Strip whitespace and treat publisher missing sentinels ('NA', 'N/A') as empty."""
    cleaned = collapse_text(raw_suite)
    if cleaned.upper() in _SUITE_SENTINELS:
        return ""
    return cleaned


def normalize_address_key(
    room_or_suite: str,
    street: str,
    city: str,
    state: str,
    postal_code: str,
) -> tuple[str, str, str, str, str]:
    """Build the canonical normalized (suite, street, city, state, zip5) tuple."""
    return (
        collapse_upper(normalize_suite(room_or_suite)),
        collapse_upper(street),
        collapse_upper(city),
        collapse_upper(state),
        normalize_zip5(postal_code),
    )


def raw_address_text_key(
    room_or_suite: str,
    street: str,
    city: str,
    state: str,
    postal_code: str,
) -> tuple[str, str, str, str, str]:
    """Build the raw uppercase whitespace-normalized address text key for parity accounting."""
    return (
        collapse_upper(room_or_suite),
        collapse_upper(street),
        collapse_upper(city),
        collapse_upper(state),
        collapse_upper(postal_code),
    )


def format_phone(area_code: str, phone_number: str) -> str:
    """Format PNDS AreaCode and PhoneNumber into canonical US 10-digit phone text."""
    combined_digits = "".join(_DIGITS_RE.findall(f"{area_code or ''}{phone_number or ''}"))
    if len(combined_digits) == 10 and len(set(combined_digits)) > 1:
        return f"({combined_digits[:3]}) {combined_digits[3:6]}-{combined_digits[6:10]}"
    raw_phone_digits = "".join(_DIGITS_RE.findall(str(phone_number or "")))
    if len(raw_phone_digits) == 10 and len(set(raw_phone_digits)) > 1:
        return f"({raw_phone_digits[:3]}) {raw_phone_digits[3:6]}-{raw_phone_digits[6:10]}"
    return ""


validate_selector_table(EMITTED_SELECTORS, RETAINED_UNEMITTED_PLANS)
