# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, multi-network query contracts, and validators for First Health."""

from __future__ import annotations

import re
from dataclasses import dataclass

from process.cofinity_directory_contract import (
    BROWSER_USER_AGENT,
    GET_DETAIL_PATH,
    GET_STATE_PATH,
    LOCATION_TYPE_ALL,
    MAX_RESPONSE_BYTES,
    PAGE_SIZE,
    SAVE_REFINE_PATH,
    SAVE_SEARCH_PATH,
    SAVE_SORTING_PATH,
    SEARCH_RESULT_PATH,
    SELECT_NETWORK_PATH,
    CofinityDirectoryError,
    CofinityLocationDetail,
    CofinityProviderDetail,
    CofinitySearchCard,
    CofinitySearchPage,
    CofinitySessionExpired,
    expected_page_card_count,
    normalize_text,
    split_comma_list,
)
from process.cofinity_directory_contract import (
    extract_forgery_value as _extract_cofinity_forgery_value,
)
from process.cofinity_directory_contract import (
    parse_composite_key as _parse_cofinity_composite_key,
)
from process.cofinity_directory_contract import (
    parse_detail_html as _parse_cofinity_detail_html,
)
from process.cofinity_directory_contract import (
    parse_search_result_html as _parse_cofinity_search_result_html,
)
from process.cofinity_directory_contract import (
    validate_states_response as _validate_cofinity_states_response,
)

ORG_NAME = "First Health"
PREFIX = "first_health_directory"
URN = "first-health"
COVERAGE_MODE = "first_party_first_health_all_networks_state_pages"
SOURCE_ID = "first-health-directory"
ENTRY_ID = "first-health-provider-directory"
ADAPTER_ID = "first-health-directory-locator-v1"
TRANSPORT = "first_health_directory_locator"
ENDPOINT_ORIGIN = "https://providerlocator.firsthealth.com"
ENDPOINT_SCOPE = "https://providerlocator.firsthealth.com/LocateProvider"

PAYER_ORG_ID = "first-health-payer"
PAYER_ORG_NAME = "First Health"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

PAGE_CHUNK_SIZE = 250
OFF_PLAN_RADIUS_MILES = 5
OFF_PLAN_MAX_PAGES_PER_ZIP = 1
MAX_SNAPSHOT_DRIFT_BPS = 50
MAX_CROSS_PAGE_TIE_BPS = 1000
MAX_UNAVAILABLE_DETAIL_BPS = 100
UNAVAILABLE_DETAIL_SHA256_PREFIX = "upstream_detail_error_json:"
INITIAL_PROXY_CONCURRENCY = 50
SEARCH_PAGE_CONCURRENCY = 50
MAX_PROXY_CONCURRENCY = 100
MAX_REQUESTS_PER_SECOND = 150.0
PROXY_RATE_PER_SLOT = 2.0
PROXY_403_COOLDOWN_SECONDS = 120.0
PROXY_429_COOLDOWN_SECONDS = 60.0
MAX_ORIGIN_REQUESTS = 3_500_000

_ZIP5_RE = re.compile(r"^\d{5}$")
_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")

__all__ = (
    "ADAPTER_ID",
    "BROWSER_USER_AGENT",
    "COVERAGE_MODE",
    "DEFAULT_OFF_PLAN_PROBES",
    "ENDPOINT_ORIGIN",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "GET_DETAIL_PATH",
    "GET_STATE_PATH",
    "INITIAL_PROXY_CONCURRENCY",
    "LOCATION_TYPE_ALL",
    "MAX_CROSS_PAGE_TIE_BPS",
    "MAX_ORIGIN_REQUESTS",
    "MAX_PROXY_CONCURRENCY",
    "MAX_REQUESTS_PER_SECOND",
    "MAX_RESPONSE_BYTES",
    "MAX_SNAPSHOT_DRIFT_BPS",
    "MAX_UNAVAILABLE_DETAIL_BPS",
    "NETWORK_SPECS",
    "NETWORK_SPECS_BY_SLUG",
    "OFF_PLAN_MAX_PAGES_PER_ZIP",
    "OFF_PLAN_RADIUS_MILES",
    "ORG_NAME",
    "PAGE_CHUNK_SIZE",
    "PAGE_SIZE",
    "PAYER_ORG_ID",
    "PAYER_ORG_NAME",
    "PREFIX",
    "PROXY_403_COOLDOWN_SECONDS",
    "PROXY_429_COOLDOWN_SECONDS",
    "PROXY_RATE_PER_SLOT",
    "RESOURCE_TYPES",
    "SAVE_REFINE_PATH",
    "SAVE_SEARCH_PATH",
    "SAVE_SORTING_PATH",
    "SEARCH_PAGE_CONCURRENCY",
    "SEARCH_RESULT_PATH",
    "SELECT_NETWORK_PATH",
    "SOURCE_ID",
    "TRANSPORT",
    "UNAVAILABLE_DETAIL_SHA256_PREFIX",
    "URN",
    "CofinityLocationDetail",
    "CofinityProviderDetail",
    "CofinitySearchCard",
    "CofinitySearchPage",
    "FirstHealthDetailControlPending",
    "FirstHealthDetailErrorJson",
    "FirstHealthDetailUnavailable",
    "FirstHealthDirectoryError",
    "FirstHealthNetworkSpec",
    "FirstHealthOffPlanProbe",
    "FirstHealthSearchSlice",
    "FirstHealthSessionExpired",
    "build_base_network_search",
    "build_paging_body",
    "build_slice_search_body",
    "build_zip_probe_search_body",
    "expected_page_card_count",
    "extract_forgery_value",
    "make_slice_key",
    "network_spec_for_slug",
    "normalize_text",
    "parse_composite_key",
    "parse_detail_html",
    "parse_search_result_html",
    "require",
    "split_comma_list",
    "validate_states_response",
)


class FirstHealthDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


class FirstHealthSessionExpired(FirstHealthDirectoryError):
    """Signal that the upstream ASP.NET session expired and must be re-initialized."""


class FirstHealthDetailErrorJson(FirstHealthSessionExpired):
    """Signal that GetDetailedProviderInfo returned an upstream JSON error envelope."""

    def __init__(self, code, *, response_sha256=""):
        super().__init__(code)
        self.response_sha256 = response_sha256


class FirstHealthDetailControlPending(FirstHealthSessionExpired):
    """Signal that a detail error JSON arrived during cold start before any healthy control existed."""


class FirstHealthDetailUnavailable(FirstHealthDirectoryError):
    """Signal that GetDetailedProviderInfo failed deterministically while a control record succeeded."""

    def __init__(self, code, *, response_sha256=""):
        super().__init__(code)
        self.response_sha256 = response_sha256


@dataclass(frozen=True)
class FirstHealthNetworkSpec:
    """Published network selector on First Health SelectNetworkType."""

    slug: str
    network_id: str
    network_name: str
    client_specific_code: str
    network_org_id: str
    display_name: str
    aliases: tuple[str, ...]
    code_identifier: str


@dataclass(frozen=True)
class FirstHealthSearchSlice:
    """One deterministic (network, state) partition specification."""

    slice_key: str
    network_slug: str
    state_code: str


@dataclass(frozen=True)
class FirstHealthOffPlanProbe:
    """One radius probe verifying captured completeness for a specific network and ZIP."""

    network_slug: str
    state_code: str
    zip_code: str


NETWORK_SPECS = (
    FirstHealthNetworkSpec(
        slug="first-health",
        network_id="3",
        network_name="First Health",
        client_specific_code="",
        network_org_id="first-health-network-ppo",
        display_name="First Health PPO",
        aliases=("First Health", "First Health Network", "First Health PPO"),
        code_identifier="FIRST_HEALTH",
    ),
    FirstHealthNetworkSpec(
        slug="first-choice-midwest",
        network_id="3",
        network_name="First Choice of the Midwest",
        client_specific_code="FCOM",
        network_org_id="first-choice-midwest-network-ppo",
        display_name="First Choice of the Midwest PPO",
        aliases=("First Choice of the Midwest", "First Choice of the Midwest Network", "FCOM"),
        code_identifier="FCOM",
    ),
    FirstHealthNetworkSpec(
        slug="cofinity",
        network_id="3",
        network_name="Cofinity",
        client_specific_code="COFI",
        network_org_id="cofinity-network-ppo",
        display_name="Cofinity PPO",
        aliases=("Cofinity", "Cofinity Network", "COFI"),
        code_identifier="COFI",
    ),
)

NETWORK_SPECS_BY_SLUG = {spec.slug: spec for spec in NETWORK_SPECS}

DEFAULT_OFF_PLAN_PROBES = (
    FirstHealthOffPlanProbe("first-health", "TX", "75201"),
    FirstHealthOffPlanProbe("first-health", "CA", "90012"),
    FirstHealthOffPlanProbe("first-health", "FL", "33131"),
    FirstHealthOffPlanProbe("first-health", "PA", "19103"),
    FirstHealthOffPlanProbe("first-health", "NY", "10001"),
    FirstHealthOffPlanProbe("first-health", "IL", "60602"),
    FirstHealthOffPlanProbe("first-health", "NC", "28202"),
    FirstHealthOffPlanProbe("first-health", "OH", "43215"),
    FirstHealthOffPlanProbe("first-health", "CO", "80202"),
    FirstHealthOffPlanProbe("first-health", "WY", "82001"),
    FirstHealthOffPlanProbe("first-choice-midwest", "CO", "80202"),
    FirstHealthOffPlanProbe("first-choice-midwest", "WY", "82001"),
    FirstHealthOffPlanProbe("first-choice-midwest", "UT", "84101"),
    FirstHealthOffPlanProbe("cofinity", "MI", "48201"),
    FirstHealthOffPlanProbe("cofinity", "MI", "49503"),
    FirstHealthOffPlanProbe("cofinity", "MI", "48104"),
)


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise FirstHealthDirectoryError(code)


def network_spec_for_slug(network_slug):
    """Resolve a canonical First Health network definition or fail closed."""
    spec = NETWORK_SPECS_BY_SLUG.get(network_slug)
    require(spec is not None, "first_health_network_slug_invalid")
    return spec


def make_slice_key(network_slug, state_code):
    """Return a canonical deterministic key for a (network, state) partition."""
    network_spec_for_slug(network_slug)
    clean_state = (state_code or "").strip().upper()
    require(_STATE_CODE_RE.fullmatch(clean_state) is not None, "first_health_state_code_invalid")
    return f"{network_slug}|{clean_state}"


def build_base_network_search(network_spec):
    """Return the minimal network selection body for session initialization."""
    return {
        "search": {
            "NetworkType": {"NetworkId": network_spec.network_id, "NetworkName": network_spec.network_name},
            "ClientSpecificCode": network_spec.client_specific_code,
        }
    }


def build_slice_search_body(search_slice):
    """Build the SaveSearchRequestToSession JSON body for one whole-state search slice."""
    spec = network_spec_for_slug(search_slice.network_slug)
    return {
        "search": {
            "NetworkType": {"NetworkId": spec.network_id, "NetworkName": spec.network_name},
            "ClientSpecificCode": spec.client_specific_code,
            "ProviderType": {
                "ProviderTypeID": "0",
                "ProviderTypeName": "All",
                "ProviderTypeNameSpanish": "Todos",
            },
            "State": search_slice.state_code,
            "LocationType": LOCATION_TYPE_ALL,
        }
    }


def build_zip_probe_search_body(network_spec, zip_code, radius_miles=OFF_PLAN_RADIUS_MILES):
    """Build the SaveSearchRequestToSession JSON body for an off-plan ZCTA check."""
    require(_ZIP5_RE.fullmatch(zip_code or "") is not None, "first_health_zip_probe_invalid")
    return {
        "search": {
            "NetworkType": {"NetworkId": network_spec.network_id, "NetworkName": network_spec.network_name},
            "ClientSpecificCode": network_spec.client_specific_code,
            "ProviderType": {
                "ProviderTypeID": "0",
                "ProviderTypeName": "All",
                "ProviderTypeNameSpanish": "Todos",
            },
            "Zipcode": zip_code,
            "Radius": str(int(radius_miles)),
            "LocationType": LOCATION_TYPE_ALL,
        }
    }


def build_paging_body(page_index, total_records, page_count, *, sort_field="LastName"):
    """Build the SaveSortingPagingInfoToSession JSON body for a target page index."""
    return {
        "sortingPagingInfo": {
            "SortField": sort_field,
            "SortDirection": "Asc",
            "PageSize": str(PAGE_SIZE),
            "PageCount": str(int(page_count)),
            "CurrentPageIndex": str(int(page_index)),
            "TotalRecords": str(int(total_records)),
        }
    }


def _translate_contract_error(error):
    code = str(error).replace("cofinity_", "first_health_")
    if code == "first_health_detail_error_json":
        return FirstHealthDetailErrorJson(code)
    if isinstance(error, CofinitySessionExpired):
        return FirstHealthSessionExpired(code)
    return FirstHealthDirectoryError(code)


def extract_forgery_value(html_text):
    """Extract the anti-forgery verification header value from locator HTML."""
    try:
        return _extract_cofinity_forgery_value(html_text)
    except CofinityDirectoryError as error:
        raise _translate_contract_error(error) from error


def validate_states_response(raw_entries):
    """Validate and return sorted 2-letter US jurisdiction codes from GetState."""
    try:
        return _validate_cofinity_states_response(raw_entries)
    except CofinityDirectoryError as error:
        raise _translate_contract_error(error) from error


def parse_composite_key(composite_key):
    """Validate and split a First Health ProviderNumber_LocationId_TIN key."""
    try:
        return _parse_cofinity_composite_key(composite_key)
    except CofinityDirectoryError as error:
        raise _translate_contract_error(error) from error


def parse_search_result_html(html_text, *, expected_state):
    """Parse one LocateProviderSearchResult HTML page with fail-closed validation."""
    try:
        page = _parse_cofinity_search_result_html(html_text, expected_state=expected_state)
    except CofinityDirectoryError as error:
        raise _translate_contract_error(error) from error
    if page.total_records > 0:
        require(page.page_size == PAGE_SIZE, "first_health_page_size_mismatch")
    return page


def parse_detail_html(detail_html, *, expected_provider_id):
    """Parse one GetDetailedProviderInfo HTML fragment and validate provider identity."""
    try:
        return _parse_cofinity_detail_html(detail_html, expected_provider_id=expected_provider_id)
    except CofinityDirectoryError as error:
        raise _translate_contract_error(error) from error
