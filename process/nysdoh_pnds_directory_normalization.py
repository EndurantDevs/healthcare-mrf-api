# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stream-normalize filtered NYSDOH PNDS provider and ancillary rows into Plan-Net M5 resources."""

from __future__ import annotations

import csv
import hashlib
import math
import os
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.nysdoh_pnds_directory_contract import (
    ANCILLARY_SERVICE_COLUMNS,
    EMITTED_SELECTORS,
    PROVIDER_LANGUAGE_COLUMNS,
    RESOURCE_TYPES,
    RETAINED_UNEMITTED_PLANS,
    SOURCE_ID,
    NysdohPndsDirectoryError,
    PndsEdition,
    PndsNetworkSelector,
    PndsRetainedPlan,
    collapse_text,
    format_phone,
    format_postal_code,
    normalize_address_key,
    normalize_pndsid,
    normalize_suite,
    parse_csv_quarter_year,
    raw_address_text_key,
    require,
    required_ancillary_columns,
    required_provider_columns,
    resolve_ancillary_street_column,
)
from process.provider_directory_projection_fhir_values import NPI_MAX, NPI_MIN, is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/organization-type"
_PLANNET_ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_SELECTOR_KEY_SYSTEM = "urn:nysdoh:pnds:selector-key"
_PNDSID_SYSTEM = "urn:nysdoh:pnds:pndsid"
_PLAN_NAME_SYSTEM = "urn:nysdoh:pnds:plan-name"
_INDICATOR_SYSTEM = "urn:nysdoh:pnds:indicator"
_PAYER_GROUP_SYSTEM = "urn:nysdoh:pnds:payer-group"
_SITE_NPI_SYSTEM = "urn:nysdoh:pnds:site-npi"
_PFI_SYSTEM = "urn:nysdoh:pnds:pfi"
_LICENSE_SYSTEM = "urn:nysdoh:pnds:license"
_SPECIALTY_SYSTEM = "urn:nysdoh:pnds:specialty"
_DESIGNATED_SERVICE_SYSTEM = "urn:nysdoh:pnds:designated-service"
_SERVICE_SYSTEM = "urn:nysdoh:pnds:service"
_CODE_SENTINELS = frozenset({"", "0", "00", "000", "999", "NA", "N/A", "NONE", "NULL"})
_GENDER_BY_CODE = {"1": "male", "2": "female"}


def location_id_for_address(address_key: tuple[str, str, str, str, str]) -> str:
    """Return the deterministic FHIR Location ID from normalized address components."""
    digest = hashlib.sha256(canonical_json(list(address_key)).encode("utf-8")).hexdigest()[:44]
    return f"nysdoh-pnds-site-{digest}"


def role_id_for_pair(practitioner_id: str, loc_id: str) -> str:
    """Return the deterministic FHIR PractitionerRole ID for one (practitioner, location) pair."""
    digest = hashlib.sha256(canonical_json([practitioner_id, loc_id]).encode("utf-8")).hexdigest()[:44]
    return f"nysdoh-pnds-role-{digest}"


def affiliation_id_for_pair(organization_id: str, loc_id: str) -> str:
    """Return the deterministic FHIR OrganizationAffiliation ID for one (organization, location) pair."""
    digest = hashlib.sha256(canonical_json([organization_id, loc_id]).encode("utf-8")).hexdigest()[:44]
    return f"nysdoh-pnds-aff-{digest}"


def classify_invalid_npi(raw_npi: str) -> str:
    """Categorize a rejected NPI value without exposing provider data."""
    cleaned = raw_npi.strip()
    if not cleaned:
        return "empty"
    if len(cleaned) != 10 or not cleaned.isascii() or not cleaned.isdigit():
        return "format"
    if len(set(cleaned)) == 1:
        return "placeholder_repeated"
    if not NPI_MIN <= int(cleaned) <= NPI_MAX:
        return "out_of_range"
    return "luhn_checksum"


def _parse_coordinate_pair(raw_lat: str, raw_lon: str) -> tuple[float, float] | None:
    lat_text, lon_text = raw_lat.strip(), raw_lon.strip()
    if not lat_text or not lon_text:
        return None
    try:
        latitude, longitude = float(lat_text), float(lon_text)
    except ValueError:
        return None
    if not (math.isfinite(latitude) and math.isfinite(longitude)):
        return None
    if not (-90.0 <= latitude <= 90.0 and -180.0 <= longitude <= 180.0) or (latitude == 0.0 and longitude == 0.0):
        return None
    return round(latitude, 6), round(longitude, 6)


def _parse_bool_flag(raw_flag: str) -> bool | None:
    cleaned = raw_flag.strip()
    return True if cleaned == "1" else (False if cleaned == "0" else None)


def _clean_code(raw_code: str) -> str:
    cleaned = collapse_text(raw_code)
    return "" if cleaned.upper() in _CODE_SENTINELS else cleaned


def _prefer_text(current: str, incoming: str) -> str:
    if not incoming:
        return current
    return incoming if (not current or len(incoming) > len(current)) else current


@dataclass(frozen=True, slots=True)
class _LocationInput:
    site_name: str
    room_or_suite: str
    street: str
    city: str
    state: str
    postal_code: str
    area_code: str
    phone_number: str
    raw_lat: str
    raw_lon: str
    wheelchair: bool | None
    site_npi: str


@dataclass(frozen=True, slots=True)
class _ProviderColumns:
    num_columns: int
    pndsid: int
    plan: int
    quarter: int
    npi: int
    sitenpi: int
    first: int
    last: int
    gender: int
    site: int
    room: int
    street: int
    city: int
    state: int
    postal: int
    lat: int
    lon: int
    area: int
    phone: int
    wheelchair: int
    telehealth: int
    spec1: int
    spec2: int
    lang_cols: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class _AncillaryColumns:
    num_columns: int
    pndsid: int
    plan: int
    quarter: int
    npi: int
    site: int
    room: int
    street: int
    city: int
    state: int
    postal: int
    lat: int
    lon: int
    area: int
    phone: int
    pfi: int
    license_no: int
    designated: int
    service_cols: tuple[int, ...]


def _provider_columns(
    raw_headers: list[str], selectors: tuple[PndsNetworkSelector, ...]
) -> tuple[_ProviderColumns, dict[str, int]]:
    stripped_headers = [header.strip() for header in raw_headers]
    index_by_name = {name: pos for pos, name in enumerate(stripped_headers)}
    require(len(index_by_name) == len(stripped_headers), "nysdoh_pnds_provider_duplicate_header")
    require(not (required_provider_columns(selectors) - set(index_by_name)), "nysdoh_pnds_provider_header_missing")
    cols = _ProviderColumns(
        num_columns=len(raw_headers),
        pndsid=index_by_name["PNDSID"],
        plan=index_by_name["PlanName"],
        quarter=index_by_name["QuarterYear"],
        npi=index_by_name["NationalProviderID"],
        sitenpi=index_by_name["SiteNPI"],
        first=index_by_name["FirstName"],
        last=index_by_name["LastName"],
        gender=index_by_name["ProviderGender"],
        site=index_by_name["SiteName"],
        room=index_by_name["RoomOrSuite"],
        street=index_by_name["StreetAddress"],
        city=index_by_name["City"],
        state=index_by_name["State"],
        postal=index_by_name["ZipCode"],
        lat=index_by_name["Latitude"],
        lon=index_by_name["Longitude"],
        area=index_by_name["AreaCode"],
        phone=index_by_name["PhoneNumber"],
        wheelchair=index_by_name["WheelChairAccessibility"],
        telehealth=index_by_name["TelehealthIndicator"],
        spec1=index_by_name["PrimarySpecialty"],
        spec2=index_by_name["SecondarySpecialty"],
        lang_cols=tuple(index_by_name[name] for name in PROVIDER_LANGUAGE_COLUMNS),
    )
    return cols, index_by_name


def _ancillary_columns(
    raw_headers: list[str], selectors: tuple[PndsNetworkSelector, ...]
) -> tuple[_AncillaryColumns, dict[str, int]]:
    stripped_headers = [header.strip() for header in raw_headers]
    index_by_name = {name: pos for pos, name in enumerate(stripped_headers)}
    require(len(index_by_name) == len(stripped_headers), "nysdoh_pnds_ancillary_duplicate_header")
    street_col_name = resolve_ancillary_street_column(stripped_headers)
    require(not (required_ancillary_columns(selectors) - set(index_by_name)), "nysdoh_pnds_ancillary_header_missing")
    cols = _AncillaryColumns(
        num_columns=len(raw_headers),
        pndsid=index_by_name["ProviderNetworkDataSystemID"],
        plan=index_by_name["PlanName"],
        quarter=index_by_name["QuarterYear"],
        npi=index_by_name["NPI"],
        site=index_by_name["SiteName"],
        room=index_by_name["RoomNo"],
        street=index_by_name[street_col_name],
        city=index_by_name["City"],
        state=index_by_name["State"],
        postal=index_by_name["Zip"],
        lat=index_by_name["Latitude"],
        lon=index_by_name["Longitude"],
        area=index_by_name["AreaCode"],
        phone=index_by_name["PhoneNumber"],
        pfi=index_by_name["PFI"],
        license_no=index_by_name["LicenseNumber"],
        designated=index_by_name["DesignatedService"],
        service_cols=tuple(index_by_name[name] for name in ANCILLARY_SERVICE_COLUMNS if name in index_by_name),
    )
    return cols, index_by_name


class _LocationState:
    __slots__ = ("address_lines", "city", "coords", "name", "phone", "postal_code", "site_npis", "state", "wheelchair")

    def __init__(self, spec: _LocationInput, *, clean_name: str, clean_phone: str, coords: tuple[float, float] | None):
        clean_street = collapse_text(spec.street)
        clean_suite = normalize_suite(spec.room_or_suite)
        self.name = clean_name
        self.address_lines = tuple(part for part in (clean_street, clean_suite) if part)
        self.city = collapse_text(spec.city)
        self.state = collapse_text(spec.state).upper()
        self.postal_code = format_postal_code(spec.postal_code)
        self.phone = clean_phone
        self.coords = coords
        self.wheelchair = spec.wheelchair
        self.site_npis: set[str] = set()


class _PractitionerState:
    __slots__ = ("family", "gender", "given", "languages")

    def __init__(self, *, family: str, given: str, gender: str):
        self.family = family
        self.given = given
        self.gender = gender
        self.languages: set[str] = set()


class _FacilityOrgState:
    __slots__ = ("licenses", "name", "pfis")

    def __init__(self, *, name: str):
        self.name = name
        self.pfis: set[str] = set()
        self.licenses: set[str] = set()


class _RoleState:
    __slots__ = ("selector_mask", "specialties", "telehealth")

    def __init__(self):
        self.selector_mask = 0
        self.specialties: set[str] = set()
        self.telehealth: bool | None = None


class _AffiliationState:
    __slots__ = ("designated_services", "selector_mask", "services")

    def __init__(self):
        self.selector_mask = 0
        self.designated_services: set[str] = set()
        self.services: set[str] = set()


@dataclass(frozen=True)
class PndsNormalizationSummary:
    """Compact deterministic counts and per-selector receipts for one PNDS normalization."""

    counts_by_family: dict[str, int]
    provider_rows_read: int
    provider_rows_matched_plan: int
    provider_rows_emitted: int
    provider_rows_zero_indicator: int
    provider_rows_invalid_npi: int
    provider_rows_reclassified_org: int
    ancillary_rows_read: int
    ancillary_rows_matched_plan: int
    ancillary_rows_emitted: int
    ancillary_rows_zero_indicator: int
    ancillary_rows_invalid_npi: int
    dropped_npi_reasons: dict[str, int]
    quarters_seen: tuple[str, ...]
    selector_counts: dict[str, dict[str, int]]
    retained_unemitted_counts: dict[str, dict[str, int]]
    plan_parity_counts: dict[str, dict[str, int]]


def _provenance_extensions(edition: PndsEdition, loc_id: str, selector_keys: list[str]) -> list[dict[str, object]]:
    return [
        {"url": "urn:nysdoh:pnds:source-id", "valueString": SOURCE_ID},
        {"url": "urn:nysdoh:pnds:location-id", "valueString": loc_id},
        {"url": "urn:nysdoh:pnds:edition-quarter", "valueString": edition.quarter_year},
        {"url": _SELECTOR_KEY_SYSTEM, "valueString": ",".join(selector_keys)},
    ]


def _network_organization_resource(selector: PndsNetworkSelector) -> dict[str, object]:
    return {
        "resourceType": "Organization",
        "id": selector.org_id,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "identifier": [
            {"system": _SELECTOR_KEY_SYSTEM, "value": selector.key},
            {"system": _PNDSID_SYSTEM, "value": selector.pndsid},
            {"system": _PLAN_NAME_SYSTEM, "value": selector.plan_name},
            {"system": _INDICATOR_SYSTEM, "value": selector.provider_indicator},
            {"system": _PAYER_GROUP_SYSTEM, "value": selector.payer_group},
        ],
        "name": selector.display_name,
    }


def _facility_organization_resource(npi: str, state_entry: _FacilityOrgState) -> dict[str, object]:
    identifiers = [{"system": _NPI_SYSTEM, "value": npi}]
    identifiers.extend({"system": _PFI_SYSTEM, "value": pfi} for pfi in sorted(state_entry.pfis))
    identifiers.extend({"system": _LICENSE_SYSTEM, "value": lic} for lic in sorted(state_entry.licenses))
    return {
        "resourceType": "Organization",
        "id": f"nysdoh-pnds-org-npi-{npi}",
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "active": True,
        "type": [{"coding": [{"system": _PLANNET_ORG_TYPE_SYSTEM, "code": "prov"}]}],
        "identifier": identifiers,
        "name": state_entry.name or f"Facility {npi}",
    }


def _location_resource(loc_id: str, state_entry: _LocationState) -> dict[str, object]:
    address_map: dict[str, object] = {}
    if state_entry.address_lines:
        address_map["line"] = list(state_entry.address_lines)
    if state_entry.city:
        address_map["city"] = state_entry.city
    if state_entry.state:
        address_map["state"] = state_entry.state
    if state_entry.postal_code:
        address_map["postalCode"] = state_entry.postal_code
    location_map: dict[str, object] = {
        "resourceType": "Location",
        "id": loc_id,
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "status": "active",
        "address": address_map,
    }
    if state_entry.name:
        location_map["name"] = state_entry.name
    if state_entry.site_npis:
        location_map["identifier"] = [
            {"system": _SITE_NPI_SYSTEM, "value": code} for code in sorted(state_entry.site_npis)
        ]
    if state_entry.phone:
        location_map["telecom"] = [{"system": "phone", "value": state_entry.phone}]
    if state_entry.coords is not None:
        location_map["position"] = {"latitude": state_entry.coords[0], "longitude": state_entry.coords[1]}
    if type(state_entry.wheelchair) is bool:
        location_map["extension"] = [
            {"url": "urn:nysdoh:pnds:wheelchair-accessible", "valueBoolean": state_entry.wheelchair}
        ]
    return location_map


def _practitioner_resource(npi: str, state_entry: _PractitionerState) -> dict[str, object]:
    full_text = " ".join(part for part in (state_entry.given, state_entry.family) if part)
    name_map: dict[str, object] = {}
    if full_text:
        name_map["text"] = full_text
    if state_entry.family:
        name_map["family"] = state_entry.family
    if state_entry.given:
        name_map["given"] = [state_entry.given]
    person_map: dict[str, object] = {
        "resourceType": "Practitioner",
        "id": f"nysdoh-pnds-npi-{npi}",
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "active": True,
        "identifier": [{"system": _NPI_SYSTEM, "value": npi}],
        "name": [name_map] if name_map else [{"text": npi}],
    }
    if state_entry.gender:
        person_map["gender"] = state_entry.gender
    if state_entry.languages:
        person_map["communication"] = [{"text": code} for code in sorted(state_entry.languages)]
    return person_map


def _role_resource(
    role_id: str,
    npi: str,
    loc_id: str,
    state_entry: _RoleState,
    selectors: tuple[PndsNetworkSelector, ...],
    edition: PndsEdition,
) -> dict[str, object]:
    active_selectors = [selector for idx, selector in enumerate(selectors) if state_entry.selector_mask & (1 << idx)]
    org_ids = sorted(selector.org_id for selector in active_selectors)
    selector_keys = sorted(selector.key for selector in active_selectors)
    extensions: list[dict[str, object]] = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": f"Organization/{org_id}"}}
        for org_id in org_ids
    ]
    extensions.extend(_provenance_extensions(edition, loc_id, selector_keys))
    if type(state_entry.telehealth) is bool:
        extensions.append({"url": "urn:nysdoh:pnds:telehealth", "valueBoolean": state_entry.telehealth})
    role_map: dict[str, object] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "active": True,
        "period": {"start": edition.period_start, "end": edition.period_end},
        "practitioner": {"reference": f"Practitioner/nysdoh-pnds-npi-{npi}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": extensions,
    }
    if state_entry.specialties:
        role_map["specialty"] = [
            {"coding": [{"system": _SPECIALTY_SYSTEM, "code": code}], "text": code}
            for code in sorted(state_entry.specialties)
        ]
    return role_map


def _affiliation_resource(
    aff_id: str,
    npi: str,
    loc_id: str,
    state_entry: _AffiliationState,
    selectors: tuple[PndsNetworkSelector, ...],
    edition: PndsEdition,
) -> dict[str, object]:
    active_selectors = [selector for idx, selector in enumerate(selectors) if state_entry.selector_mask & (1 << idx)]
    org_ids = sorted(selector.org_id for selector in active_selectors)
    selector_keys = sorted(selector.key for selector in active_selectors)
    affiliation_map: dict[str, object] = {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "active": True,
        "period": {"start": edition.period_start, "end": edition.period_end},
        "participatingOrganization": {"reference": f"Organization/nysdoh-pnds-org-npi-{npi}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "network": [{"reference": f"Organization/{org_id}"} for org_id in org_ids],
        "extension": _provenance_extensions(edition, loc_id, selector_keys),
    }
    concepts: list[dict[str, object]] = [
        {"coding": [{"system": _DESIGNATED_SERVICE_SYSTEM, "code": code}], "text": code}
        for code in sorted(state_entry.designated_services)
    ]
    concepts.extend(
        {"coding": [{"system": _SERVICE_SYSTEM, "code": code}], "text": code} for code in sorted(state_entry.services)
    )
    if concepts:
        affiliation_map["specialty"] = concepts
    return affiliation_map


def _write_ndjson_stream(normalized_dir: Path, family: str, resource_iter: Iterable[dict[str, object]]) -> dict | None:
    _directory(normalized_dir)
    fd, temp_path = tempfile.mkstemp(prefix=f".nysdoh-{family}-", dir=normalized_dir)
    digest, count, byte_count = hashlib.sha256(), 0, 0
    previous_id: str | None = None
    try:
        with os.fdopen(fd, "wb") as output:
            for resource_map in resource_iter:
                resource_id = resource_map["id"]
                if type(resource_id) is not str or (previous_id is not None and resource_id <= previous_id):
                    raise NysdohPndsDirectoryError("nysdoh_pnds_normalized_order_invalid")
                previous_id = resource_id
                encoded_line = canonical_json(resource_map).encode("utf-8") + b"\n"
                output.write(encoded_line)
                digest.update(encoded_line)
                count += 1
                byte_count += len(encoded_line)
            output.flush()
            os.fsync(output.fileno())
            os.fchmod(output.fileno(), 0o640)
        if count == 0:
            Path(temp_path).unlink(missing_ok=True)
            return None
        return _link_immutable_ndjson(normalized_dir, temp_path, family, digest.hexdigest(), count, byte_count)
    finally:
        Path(temp_path).unlink(missing_ok=True)


def _link_immutable_ndjson(
    normalized_dir: Path,
    temp_path: str,
    family: str,
    hex_digest: str,
    count: int,
    byte_count: int,
) -> dict[str, object]:
    filename = f"{family}-{hex_digest}.ndjson"
    final_path = normalized_dir / filename
    try:
        os.link(temp_path, final_path)
    except FileExistsError:
        existing_hash = hashlib.sha256()
        with final_path.open("rb") as existing_stream:
            while chunk := existing_stream.read(1024 * 1024):
                existing_hash.update(chunk)
        require(existing_hash.hexdigest() == hex_digest, "nysdoh_pnds_retained_evidence_changed")
    parent_fd = os.open(normalized_dir, os.O_RDONLY)
    try:
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)
    return {"filename": filename, "sha256": hex_digest, "count": count, "byte_count": byte_count}


class PndsAccumulator:
    """Memory-bounded accumulator for one quarterly NYSDOH PNDS streaming run."""

    def __init__(
        self,
        edition: PndsEdition,
        *,
        selectors: tuple[PndsNetworkSelector, ...] = EMITTED_SELECTORS,
        retained_plans: tuple[PndsRetainedPlan, ...] = RETAINED_UNEMITTED_PLANS,
        organization_npis: frozenset[str] = frozenset(),
        track_parity_sets: bool = False,
    ):
        """Initialize selector indexes, entity tables, and deterministic row counters."""
        self.edition = edition
        self.selectors = selectors
        self.retained_plans = retained_plans
        self.organization_npis = organization_npis
        self.track_parity_sets = track_parity_sets
        self._provider_selectors_by_plan: dict[tuple[str, str], list[tuple[int, str]]] = {}
        self._ancillary_selectors_by_plan: dict[tuple[str, str], list[tuple[int, str]]] = {}
        for index, selector in enumerate(selectors):
            plan_key = (selector.pndsid, selector.plan_name)
            self._provider_selectors_by_plan.setdefault(plan_key, []).append((index, selector.provider_indicator))
            if selector.ancillary_indicator is not None:
                self._ancillary_selectors_by_plan.setdefault(plan_key, []).append((index, selector.ancillary_indicator))
        self._retained_by_plan = {(plan.pndsid, plan.plan_name): plan for plan in retained_plans}
        self._init_state_tables()

    def _init_state_tables(self) -> None:
        self.locations_by_id: dict[str, _LocationState] = {}
        self.practitioners_by_npi: dict[str, _PractitionerState] = {}
        self.facilities_by_npi: dict[str, _FacilityOrgState] = {}
        self.roles_by_key: dict[tuple[str, str], _RoleState] = {}
        self.affiliations_by_key: dict[tuple[str, str], _AffiliationState] = {}
        self.active_selector_mask = 0
        self.provider_rows_read = self.provider_rows_matched_plan = self.provider_rows_emitted = 0
        self.provider_rows_zero_indicator = self.provider_rows_invalid_npi = self.provider_rows_reclassified_org = 0
        self.ancillary_rows_read = self.ancillary_rows_matched_plan = self.ancillary_rows_emitted = 0
        self.ancillary_rows_zero_indicator = self.ancillary_rows_invalid_npi = 0
        self.dropped_npi_reasons: Counter[str] = Counter()
        self.quarters_seen: set[str] = set()
        self._npi_valid_by_code: dict[str, bool] = {}
        self._selector_row_counts = [
            {
                "provider_rows": 0,
                "provider_valid_npi_rows": 0,
                "provider_invalid_npi_rows": 0,
                "ancillary_rows": 0,
                "ancillary_valid_npi_rows": 0,
                "ancillary_invalid_npi_rows": 0,
            }
            for _ in self.selectors
        ]
        self._retained_counts = {
            plan.key: {"rows": 0, "valid_npi_rows": 0, "invalid_npi_rows": 0} for plan in self.retained_plans
        }
        self._parity_trackers: dict[str, dict[str, Any]] = {}

    def _is_npi_valid_cached(self, raw_npi: str) -> bool:
        cached = self._npi_valid_by_code.get(raw_npi)
        if cached is not None:
            return cached
        is_ok = is_valid_npi(raw_npi)
        if len(self._npi_valid_by_code) < 500_000:
            self._npi_valid_by_code[raw_npi] = is_ok
        return is_ok

    def _record_parity(
        self, pndsid: str, raw_npi: str, is_npi_valid: bool, raw_addr: tuple[str, str, str, str, str]
    ) -> None:
        if not self.track_parity_sets:
            return
        tracker = self._parity_trackers.setdefault(
            pndsid,
            {
                "rows": 0,
                "nonzero_10d_npis": set(),
                "valid_npis": set(),
                "invalid_npi_rows": 0,
                "addrs_all": set(),
                "addrs_valid": set(),
                "valid_pairs": set(),
            },
        )
        tracker["rows"] = int(tracker["rows"]) + 1
        tracker["addrs_all"].add(raw_addr)
        if len(raw_npi) == 10 and raw_npi.isascii() and raw_npi.isdigit() and raw_npi != "0000000000":
            tracker["nonzero_10d_npis"].add(raw_npi)
        if is_npi_valid:
            tracker["valid_npis"].add(raw_npi)
            tracker["addrs_valid"].add(raw_addr)
            tracker["valid_pairs"].add((raw_npi, raw_addr))
        else:
            tracker["invalid_npi_rows"] = int(tracker["invalid_npi_rows"]) + 1

    def _upsert_location(self, spec: _LocationInput) -> str:
        address_key = normalize_address_key(spec.room_or_suite, spec.street, spec.city, spec.state, spec.postal_code)
        loc_id = location_id_for_address(address_key)
        clean_name = collapse_text(spec.site_name)
        clean_phone = format_phone(spec.area_code, spec.phone_number)
        coords = _parse_coordinate_pair(spec.raw_lat, spec.raw_lon)
        existing = self.locations_by_id.get(loc_id)
        if existing is None:
            existing = _LocationState(spec, clean_name=clean_name, clean_phone=clean_phone, coords=coords)
            self.locations_by_id[loc_id] = existing
        else:
            existing.name = _prefer_text(existing.name, clean_name)
            existing.phone = _prefer_text(existing.phone, clean_phone)
            if existing.coords is None and coords is not None:
                existing.coords = coords
            if existing.wheelchair is None and spec.wheelchair is not None:
                existing.wheelchair = spec.wheelchair
        cleaned_site_npi = spec.site_npi.strip()
        if cleaned_site_npi and self._is_npi_valid_cached(cleaned_site_npi):
            existing.site_npis.add(cleaned_site_npi)
        return loc_id

    def _validate_kept_quarter(self, raw_quarter: str) -> None:
        _, _, parsed_quarter = parse_csv_quarter_year(raw_quarter)
        self.quarters_seen.add(parsed_quarter)
        require(parsed_quarter == self.edition.quarter_year, "nysdoh_pnds_quarter_mismatch")
        require(len(self.quarters_seen) == 1, "nysdoh_pnds_mixed_quarters")

    def _match_indicator_mask(
        self,
        fields: list[str],
        plan_selectors: tuple[tuple[int, int, int], ...],
        *,
        is_npi_ok: bool,
        kind: str,
    ) -> int:
        matched_mask = 0
        rows_key = f"{kind}_rows"
        status_key = f"{kind}_valid_npi_rows" if is_npi_ok else f"{kind}_invalid_npi_rows"
        for sel_idx, sel_bit, ind_col in plan_selectors:
            flag = fields[ind_col]
            if flag == "1" or flag.strip() == "1":
                matched_mask |= sel_bit
                counters = self._selector_row_counts[sel_idx]
                counters[rows_key] += 1
                counters[status_key] += 1
        return matched_mask

    def _record_retained_provider(
        self, retained_plan: PndsRetainedPlan, pndsid: str, fields: list[str], cols: _ProviderColumns
    ) -> None:
        raw_npi = fields[cols.npi].strip()
        is_npi_ok = self._is_npi_valid_cached(raw_npi)
        bucket = self._retained_counts[retained_plan.key]
        bucket["rows"] += 1
        bucket["valid_npi_rows" if is_npi_ok else "invalid_npi_rows"] += 1
        if self.track_parity_sets:
            raw_addr = raw_address_text_key(
                fields[cols.room], fields[cols.street], fields[cols.city], fields[cols.state], fields[cols.postal]
            )
            self._record_parity(pndsid, raw_npi, is_npi_ok, raw_addr)

    def _record_emitted_provider(
        self, raw_npi: str, matched_mask: int, fields: list[str], cols: _ProviderColumns
    ) -> None:
        self.provider_rows_emitted += 1
        self.active_selector_mask |= matched_mask
        loc_id = self._upsert_location(
            _LocationInput(
                site_name=fields[cols.site],
                room_or_suite=fields[cols.room],
                street=fields[cols.street],
                city=fields[cols.city],
                state=fields[cols.state],
                postal_code=fields[cols.postal],
                area_code=fields[cols.area],
                phone_number=fields[cols.phone],
                raw_lat=fields[cols.lat],
                raw_lon=fields[cols.lon],
                wheelchair=_parse_bool_flag(fields[cols.wheelchair]),
                site_npi=fields[cols.sitenpi],
            )
        )
        if raw_npi in self.organization_npis:
            self.provider_rows_reclassified_org += 1
            org_name = collapse_text(fields[cols.site]) or collapse_text(f"{fields[cols.first]} {fields[cols.last]}")
            org_entry = self.facilities_by_npi.get(raw_npi)
            if org_entry is None:
                self.facilities_by_npi[raw_npi] = _FacilityOrgState(name=org_name)
            else:
                org_entry.name = _prefer_text(org_entry.name, org_name)
            aff_entry = self.affiliations_by_key.setdefault((raw_npi, loc_id), _AffiliationState())
            aff_entry.selector_mask |= matched_mask
            return
        self._upsert_practitioner_and_role(raw_npi, loc_id, matched_mask, fields, cols)

    def _upsert_practitioner_and_role(
        self,
        raw_npi: str,
        loc_id: str,
        matched_mask: int,
        fields: list[str],
        cols: _ProviderColumns,
    ) -> None:
        family, given = collapse_text(fields[cols.last]), collapse_text(fields[cols.first])
        gender = _GENDER_BY_CODE.get(fields[cols.gender].strip(), "")
        prac_entry = self.practitioners_by_npi.get(raw_npi)
        if prac_entry is None:
            prac_entry = _PractitionerState(family=family, given=given, gender=gender)
            self.practitioners_by_npi[raw_npi] = prac_entry
        else:
            prac_entry.family = _prefer_text(prac_entry.family, family)
            prac_entry.given = _prefer_text(prac_entry.given, given)
            if not prac_entry.gender and gender:
                prac_entry.gender = gender
        for lang_col in cols.lang_cols:
            if lang_code := _clean_code(fields[lang_col]):
                prac_entry.languages.add(lang_code)
        role_entry = self.roles_by_key.setdefault((raw_npi, loc_id), _RoleState())
        role_entry.selector_mask |= matched_mask
        for spec_col in (cols.spec1, cols.spec2):
            if spec_code := _clean_code(fields[spec_col]):
                role_entry.specialties.add(spec_code)
        telehealth = _parse_bool_flag(fields[cols.telehealth])
        if role_entry.telehealth is None and telehealth is not None:
            role_entry.telehealth = telehealth

    def ingest_provider_stream(
        self,
        text_stream,
        *,
        extract_writer=None,
        on_progress: Callable[[int], None] | None = None,
        progress_every: int = 500_000,
    ) -> list[str]:
        """Stream OpenDataProviders CSV rows, keeping exact selector triples and counting retained plans."""
        reader = csv.reader(text_stream)
        raw_headers = next(reader, None)
        if not raw_headers:
            raise NysdohPndsDirectoryError("nysdoh_pnds_provider_header_missing")
        cols, index_by_name = _provider_columns(raw_headers, self.selectors)
        if extract_writer is not None:
            extract_writer.writerow(raw_headers)
        selectors_by_plan = {
            key: tuple((sel_idx, 1 << sel_idx, index_by_name[ind_name]) for sel_idx, ind_name in entries)
            for key, entries in self._provider_selectors_by_plan.items()
        }
        for fields in reader:
            self.provider_rows_read += 1
            require(len(fields) == cols.num_columns, "nysdoh_pnds_provider_field_count_invalid")
            if on_progress is not None and self.provider_rows_read % progress_every == 0:
                on_progress(self.provider_rows_read)
            pndsid = normalize_pndsid(fields[cols.pndsid])
            plan_key = (pndsid, fields[cols.plan])
            if retained_plan := self._retained_by_plan.get(plan_key):
                self._validate_kept_quarter(fields[cols.quarter])
                if extract_writer is not None:
                    extract_writer.writerow(fields)
                self._record_retained_provider(retained_plan, pndsid, fields, cols)
                continue
            plan_selectors = selectors_by_plan.get(plan_key)
            if plan_selectors is None:
                continue
            self._validate_kept_quarter(fields[cols.quarter])
            self.provider_rows_matched_plan += 1
            if extract_writer is not None:
                extract_writer.writerow(fields)
            self._consume_matched_provider(pndsid, fields, cols, plan_selectors)
        return raw_headers

    def _consume_matched_provider(
        self,
        pndsid: str,
        fields: list[str],
        cols: _ProviderColumns,
        plan_selectors: tuple[tuple[int, int, int], ...],
    ) -> None:
        raw_npi = fields[cols.npi].strip()
        is_npi_ok = self._is_npi_valid_cached(raw_npi)
        if self.track_parity_sets:
            raw_addr = raw_address_text_key(
                fields[cols.room], fields[cols.street], fields[cols.city], fields[cols.state], fields[cols.postal]
            )
            self._record_parity(pndsid, raw_npi, is_npi_ok, raw_addr)
        matched_mask = self._match_indicator_mask(fields, plan_selectors, is_npi_ok=is_npi_ok, kind="provider")
        if matched_mask == 0:
            self.provider_rows_zero_indicator += 1
        elif not is_npi_ok:
            self.provider_rows_invalid_npi += 1
            self.dropped_npi_reasons[f"provider_{classify_invalid_npi(raw_npi)}"] += 1
        else:
            self._record_emitted_provider(raw_npi, matched_mask, fields, cols)

    def _record_emitted_ancillary(
        self, raw_npi: str, matched_mask: int, fields: list[str], cols: _AncillaryColumns
    ) -> None:
        self.ancillary_rows_emitted += 1
        self.active_selector_mask |= matched_mask
        loc_id = self._upsert_location(
            _LocationInput(
                site_name=fields[cols.site],
                room_or_suite=fields[cols.room],
                street=fields[cols.street],
                city=fields[cols.city],
                state=fields[cols.state],
                postal_code=fields[cols.postal],
                area_code=fields[cols.area],
                phone_number=fields[cols.phone],
                raw_lat=fields[cols.lat],
                raw_lon=fields[cols.lon],
                wheelchair=None,
                site_npi="",
            )
        )
        clean_site = collapse_text(fields[cols.site])
        org_entry = self.facilities_by_npi.get(raw_npi)
        if org_entry is None:
            org_entry = _FacilityOrgState(name=clean_site)
            self.facilities_by_npi[raw_npi] = org_entry
        else:
            org_entry.name = _prefer_text(org_entry.name, clean_site)
        if pfi_code := _clean_code(fields[cols.pfi]):
            org_entry.pfis.add(pfi_code)
        if license_code := _clean_code(fields[cols.license_no]):
            org_entry.licenses.add(license_code)
        aff_entry = self.affiliations_by_key.setdefault((raw_npi, loc_id), _AffiliationState())
        aff_entry.selector_mask |= matched_mask
        if designated := _clean_code(fields[cols.designated]):
            aff_entry.designated_services.add(designated)
        for svc_col in cols.service_cols:
            if svc_code := _clean_code(fields[svc_col]):
                aff_entry.services.add(svc_code)

    def ingest_ancillary_stream(
        self,
        text_stream,
        *,
        extract_writer=None,
        on_progress: Callable[[int], None] | None = None,
        progress_every: int = 200_000,
    ) -> list[str]:
        """Stream OpenDataAncillary CSV rows into institutional Organizations and OrganizationAffiliations."""
        reader = csv.reader(text_stream)
        raw_headers = next(reader, None)
        if not raw_headers:
            raise NysdohPndsDirectoryError("nysdoh_pnds_ancillary_header_missing")
        cols, index_by_name = _ancillary_columns(raw_headers, self.selectors)
        if extract_writer is not None:
            extract_writer.writerow(raw_headers)
        selectors_by_plan = {
            key: tuple((sel_idx, 1 << sel_idx, index_by_name[ind_name]) for sel_idx, ind_name in entries)
            for key, entries in self._ancillary_selectors_by_plan.items()
        }
        for fields in reader:
            self.ancillary_rows_read += 1
            require(len(fields) == cols.num_columns, "nysdoh_pnds_ancillary_field_count_invalid")
            if on_progress is not None and self.ancillary_rows_read % progress_every == 0:
                on_progress(self.ancillary_rows_read)
            plan_selectors = selectors_by_plan.get((normalize_pndsid(fields[cols.pndsid]), fields[cols.plan]))
            if plan_selectors is None:
                continue
            self._validate_kept_quarter(fields[cols.quarter])
            self.ancillary_rows_matched_plan += 1
            if extract_writer is not None:
                extract_writer.writerow(fields)
            raw_npi = fields[cols.npi].strip()
            is_npi_ok = self._is_npi_valid_cached(raw_npi)
            matched_mask = self._match_indicator_mask(fields, plan_selectors, is_npi_ok=is_npi_ok, kind="ancillary")
            if matched_mask == 0:
                self.ancillary_rows_zero_indicator += 1
            elif not is_npi_ok:
                self.ancillary_rows_invalid_npi += 1
                self.dropped_npi_reasons[f"ancillary_{classify_invalid_npi(raw_npi)}"] += 1
            else:
                self._record_emitted_ancillary(raw_npi, matched_mask, fields, cols)
        return raw_headers

    def _active_selectors(self) -> list[PndsNetworkSelector]:
        return [selector for index, selector in enumerate(self.selectors) if self.active_selector_mask & (1 << index)]

    def _iter_locations(self) -> Iterable[dict[str, object]]:
        for loc_id in sorted(self.locations_by_id):
            yield _location_resource(loc_id, self.locations_by_id[loc_id])

    def _iter_organizations(self) -> Iterable[dict[str, object]]:
        entries = [(selector.org_id, _network_organization_resource(selector)) for selector in self._active_selectors()]
        for npi in sorted(self.facilities_by_npi):
            org_map = _facility_organization_resource(npi, self.facilities_by_npi[npi])
            entries.append((str(org_map["id"]), org_map))
        entries.sort(key=lambda pair: pair[0])
        for _, org_map in entries:
            yield org_map

    def _iter_practitioners(self) -> Iterable[dict[str, object]]:
        for npi in sorted(self.practitioners_by_npi):
            yield _practitioner_resource(npi, self.practitioners_by_npi[npi])

    def _iter_roles(self) -> Iterable[dict[str, object]]:
        keyed = sorted(
            ((role_id_for_pair(f"nysdoh-pnds-npi-{npi}", loc_id), npi, loc_id) for npi, loc_id in self.roles_by_key),
            key=lambda entry: entry[0],
        )
        for role_id, npi, loc_id in keyed:
            yield _role_resource(role_id, npi, loc_id, self.roles_by_key[(npi, loc_id)], self.selectors, self.edition)

    def _iter_affiliations(self) -> Iterable[dict[str, object]]:
        keyed = sorted(
            (
                (affiliation_id_for_pair(f"nysdoh-pnds-org-npi-{npi}", loc_id), npi, loc_id)
                for npi, loc_id in self.affiliations_by_key
            ),
            key=lambda entry: entry[0],
        )
        for aff_id, npi, loc_id in keyed:
            yield _affiliation_resource(
                aff_id, npi, loc_id, self.affiliations_by_key[(npi, loc_id)], self.selectors, self.edition
            )

    def _selector_membership_counts(self) -> dict[str, dict[str, int]]:
        role_pairs, aff_pairs = [0] * len(self.selectors), [0] * len(self.selectors)
        role_npis: list[set[str]] = [set() for _ in self.selectors]
        aff_npis: list[set[str]] = [set() for _ in self.selectors]
        bits = tuple((index, 1 << index) for index in range(len(self.selectors)))
        for (npi, _loc_id), role_entry in self.roles_by_key.items():
            mask = role_entry.selector_mask
            for index, bit in bits:
                if mask & bit:
                    role_pairs[index] += 1
                    role_npis[index].add(npi)
        for (npi, _loc_id), aff_entry in self.affiliations_by_key.items():
            mask = aff_entry.selector_mask
            for index, bit in bits:
                if mask & bit:
                    aff_pairs[index] += 1
                    aff_npis[index].add(npi)
        return {
            selector.key: {
                **self._selector_row_counts[index],
                "distinct_practitioner_npis": len(role_npis[index]),
                "practitioner_roles": role_pairs[index],
                "distinct_facility_npis": len(aff_npis[index]),
                "organization_affiliations": aff_pairs[index],
            }
            for index, selector in enumerate(self.selectors)
        }

    def build_summary(self) -> PndsNormalizationSummary:
        """Assemble deterministic accounting without modifying accumulated resources."""
        counts_by_family = {
            "Location": len(self.locations_by_id),
            "Organization": len(self._active_selectors()) + len(self.facilities_by_npi),
            "OrganizationAffiliation": len(self.affiliations_by_key),
            "Practitioner": len(self.practitioners_by_npi),
            "PractitionerRole": len(self.roles_by_key),
        }
        parity_by_pndsid = {
            pndsid: {
                "rows": int(tracker["rows"]),
                "reported_distinct_npis": len(tracker["nonzero_10d_npis"]),
                "checksum_valid_distinct_npis": len(tracker["valid_npis"]),
                "invalid_npi_rows": int(tracker["invalid_npi_rows"]),
                "distinct_address_texts_all_rows": len(tracker["addrs_all"]),
                "distinct_address_texts_with_checksum_valid_npi": len(tracker["addrs_valid"]),
                "distinct_valid_npi_address_pairs": len(tracker["valid_pairs"]),
            }
            for pndsid, tracker in sorted(self._parity_trackers.items())
        }
        return PndsNormalizationSummary(
            counts_by_family=counts_by_family,
            provider_rows_read=self.provider_rows_read,
            provider_rows_matched_plan=self.provider_rows_matched_plan,
            provider_rows_emitted=self.provider_rows_emitted,
            provider_rows_zero_indicator=self.provider_rows_zero_indicator,
            provider_rows_invalid_npi=self.provider_rows_invalid_npi,
            provider_rows_reclassified_org=self.provider_rows_reclassified_org,
            ancillary_rows_read=self.ancillary_rows_read,
            ancillary_rows_matched_plan=self.ancillary_rows_matched_plan,
            ancillary_rows_emitted=self.ancillary_rows_emitted,
            ancillary_rows_zero_indicator=self.ancillary_rows_zero_indicator,
            ancillary_rows_invalid_npi=self.ancillary_rows_invalid_npi,
            dropped_npi_reasons=dict(sorted(self.dropped_npi_reasons.items())),
            quarters_seen=tuple(sorted(self.quarters_seen)),
            selector_counts=self._selector_membership_counts(),
            retained_unemitted_counts={key: dict(val) for key, val in sorted(self._retained_counts.items())},
            plan_parity_counts=parity_by_pndsid,
        )

    def write_normalized_outputs(self, normalized_dir: Path) -> tuple[dict[str, dict], PndsNormalizationSummary]:
        """Stream each sorted M5 family to an immutable SHA-256-addressed NDJSON file."""
        summary = self.build_summary()
        generators_by_family = {
            "Location": self._iter_locations(),
            "Organization": self._iter_organizations(),
            "OrganizationAffiliation": self._iter_affiliations(),
            "Practitioner": self._iter_practitioners(),
            "PractitionerRole": self._iter_roles(),
        }
        outputs_by_family: dict[str, dict] = {}
        for family in sorted(RESOURCE_TYPES):
            descriptor = _write_ndjson_stream(normalized_dir, family, generators_by_family[family])
            if descriptor is not None:
                require(descriptor["count"] == summary.counts_by_family[family], "nysdoh_pnds_count_mismatch")
                outputs_by_family[family] = descriptor
            else:
                require(summary.counts_by_family[family] == 0, "nysdoh_pnds_count_mismatch")
        return outputs_by_family, summary
