# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure FHIR pagination URL resolution, trust validation, and continuation helpers."""

from __future__ import annotations

import ipaddress
import socket
import urllib.parse
import urllib.request
from typing import Any

import aiohttp
import aiohttp.abc

from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_molina as molina
from process.importers.provider_directory.compat import monolith_override
from process.provider_directory_fetch_types import PaginationResumeState
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_census_cursor import (
    CurrentVersionCensusContinuation,
    resolved_current_version_census_next_url,
)

__all__ = (
    "BULK_EXPORT_DEFAULT_LEASE_SECONDS",
    "BULK_EXPORT_MAX_LEASE_SECONDS",
    "BULK_EXPORT_MIN_LEASE_SECONDS",
    "DEFAULT_RESOURCES",
    "IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE",
    "IDAHO_MEDICAID_PAGINATION_HOST",
    "IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE",
    "IDAHO_MEDICAID_RESOURCE_PROFILES",
    "NEBRASKA_DHHS_PAGINATION_HOST",
    "NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE",
    "SYNTHETIC_POSITION_PAGE_GUARD_KEY",
    "SYNTHETIC_POSITION_PAGE_GUARD_VERSION",
    "_PublicBulkResolver",
    "_bulk_checkpoint_lease_seconds",
    "_current_version_census_page_count",
    "_is_idaho_medicaid_query_valid",
    "_resolved_current_version_census_continuation",
    "_resolved_current_version_census_page_url",
    "_resolved_idaho_medicaid_next_url",
    "_resolved_molina_next_url",
    "_synthetic_position_page_guard_completeness",
    "_synthetic_position_page_guard_error",
    "_synthetic_position_resume_guard",
    "_url_https_port",
    "_validated_offset_pagination_parts",
)

BULK_EXPORT_DEFAULT_LEASE_SECONDS = 900
BULK_EXPORT_MAX_LEASE_SECONDS = 3600
BULK_EXPORT_MIN_LEASE_SECONDS = 60
DEFAULT_RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Endpoint",
)
IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE = "https://api-idmedicaid.safhir.io/v1/api/provider-directory"
IDAHO_MEDICAID_PAGINATION_HOST = "api-ida-prd.safhir.io"
IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE = "https://api-ida-prd.safhir.io/v1/api/provider-directory"
IDAHO_MEDICAID_RESOURCE_PROFILES = {
    resource_type: frozenset(
        f"http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/{profile_name}"
        for profile_name in profile_names
    )
    for resource_type, profile_names in {
        "Endpoint": ("plannet-Endpoint",),
        "HealthcareService": ("plannet-HealthcareService",),
        "InsurancePlan": ("plannet-InsurancePlan",),
        "Location": ("plannet-Location",),
        "Organization": ("plannet-Network", "plannet-Organization"),
        "OrganizationAffiliation": ("plannet-OrganizationAffiliation",),
        "Practitioner": ("plannet-Practitioner",),
        "PractitionerRole": ("plannet-PractitionerRole",),
    }.items()
}
NEBRASKA_DHHS_PAGINATION_HOST = "dhhs-uat-api.ne.gov"
NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE = "https://dhhs-api.ne.gov/dhhs/trading-partner/api/cmsi/provider/1.0.0"
SYNTHETIC_POSITION_PAGE_GUARD_KEY = "synthetic_position_page_guard"
SYNTHETIC_POSITION_PAGE_GUARD_VERSION = "synthetic-position-page-v1"


def _synthetic_position_resume_guard(
    resume_state: PaginationResumeState | None,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if resume_state is None:
        return (), ()
    guard_key = monolith_override("SYNTHETIC_POSITION_PAGE_GUARD_KEY", SYNTHETIC_POSITION_PAGE_GUARD_KEY)
    guard_version = monolith_override(
        "SYNTHETIC_POSITION_PAGE_GUARD_VERSION",
        SYNTHETIC_POSITION_PAGE_GUARD_VERSION,
    )
    guard = resume_state.completeness.get(guard_key)
    if not isinstance(guard, dict) or guard.get("strategy_version") != guard_version:
        return (), ()
    resource_identities = guard.get("resource_identities")
    recent_page_fingerprints = guard.get("recent_page_fingerprints")
    if not isinstance(resource_identities, list) or not all(
        isinstance(resource_identity, str) for resource_identity in resource_identities
    ):
        return (), ()
    if not isinstance(recent_page_fingerprints, list) or not all(
        isinstance(page_fingerprint, str) and page_fingerprint for page_fingerprint in recent_page_fingerprints
    ):
        return (), ()
    return tuple(resource_identities), tuple(recent_page_fingerprints)


def _synthetic_position_page_guard_error(
    page_identity: tuple[tuple[str, ...], str] | None,
    previous_resource_identities: tuple[str, ...],
    recent_page_fingerprints: tuple[str, ...],
) -> str | None:
    if page_identity is None:
        return None
    resource_identities, page_fingerprint = page_identity
    identity_set = set(resource_identities)
    if len(identity_set) != len(resource_identities):
        return "pagination_page_repeated"
    if page_fingerprint in recent_page_fingerprints:
        return "pagination_page_repeated"
    if identity_set.intersection(previous_resource_identities):
        return "pagination_page_repeated"
    return None


def _synthetic_position_page_guard_completeness(
    page_identity: tuple[tuple[str, ...], str] | None,
    recent_page_fingerprints: tuple[str, ...],
    *,
    cached_total: int | None = None,
) -> dict[str, Any] | None:
    if page_identity is None:
        return None
    resource_identities, page_fingerprint = page_identity
    bcbs_module = monolith_override("bcbs_minnesota", bcbs_minnesota)
    guard_key = monolith_override("SYNTHETIC_POSITION_PAGE_GUARD_KEY", SYNTHETIC_POSITION_PAGE_GUARD_KEY)
    guard_version = monolith_override(
        "SYNTHETIC_POSITION_PAGE_GUARD_VERSION",
        SYNTHETIC_POSITION_PAGE_GUARD_VERSION,
    )
    completeness = {bcbs_module.CACHE_TOTAL_KEY: cached_total} if cached_total is not None else {}
    return {
        **completeness,
        guard_key: {
            "strategy_version": guard_version,
            "resource_identities": list(resource_identities),
            "page_fingerprint": page_fingerprint,
            "recent_page_fingerprints": list(recent_page_fingerprints),
        },
    }


def _is_idaho_medicaid_query_valid(
    parsed_next: urllib.parse.SplitResult,
    resource_type: str,
) -> bool:
    """Validate Idaho's opaque cursor and optional bounded query context."""

    query_items = urllib.parse.parse_qsl(
        parsed_next.query,
        keep_blank_values=True,
    )
    allowed_names = {"ct", "_count", "_profile"}
    if any(query_name.lower() not in allowed_names for query_name, _value in query_items):
        return False
    cursor_values = [query_value for query_name, query_value in query_items if query_name.lower() == "ct"]
    count_values = [query_value for query_name, query_value in query_items if query_name.lower() == "_count"]
    profile_values = [query_value for query_name, query_value in query_items if query_name.lower() == "_profile"]
    if len(cursor_values) != 1 or not cursor_values[0]:
        return False
    if count_values and (len(count_values) != 1 or not count_values[0].isdigit() or int(count_values[0]) <= 0):
        return False
    expected_profiles = monolith_override(
        "IDAHO_MEDICAID_RESOURCE_PROFILES",
        IDAHO_MEDICAID_RESOURCE_PROFILES,
    ).get(resource_type)
    return not profile_values or (
        len(profile_values) == 1 and frozenset(profile_values[0].split(",")) == expected_profiles
    )


def _url_https_port(parsed_url: urllib.parse.SplitResult) -> int:
    """Return the effective HTTPS port, or zero for an invalid port."""

    try:
        return parsed_url.port or 443
    except ValueError:
        return 0


def _resolved_idaho_medicaid_next_url(
    current_url: str,
    next_url: str,
) -> str:
    """Accept Idaho Medicaid's exact alternate-host continuation URLs."""

    idaho_base = monolith_override("IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE", IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE)
    idaho_legacy_base = monolith_override(
        "IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE",
        IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE,
    )
    idaho_host = monolith_override("IDAHO_MEDICAID_PAGINATION_HOST", IDAHO_MEDICAID_PAGINATION_HOST)
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    port_fn = monolith_override("_url_https_port", _url_https_port)
    query_valid_fn = monolith_override("_is_idaho_medicaid_query_valid", _is_idaho_medicaid_query_valid)
    parsed_base = urllib.parse.urlsplit(idaho_base)
    parsed_current = urllib.parse.urlsplit(current_url)
    parsed_next = urllib.parse.urlsplit(next_url)
    base_path = parsed_base.path.rstrip("/")
    current_path = parsed_current.path.rstrip("/")
    resource_type = current_path[len(base_path) :].strip("/")
    allowed_current_hosts = {
        (parsed_base.hostname or "").lower(),
        (urllib.parse.urlsplit(idaho_legacy_base).hostname or "").lower(),
        idaho_host,
    }
    is_allowlisted = (
        parsed_current.scheme.lower() == "https"
        and (parsed_current.hostname or "").lower() in allowed_current_hosts
        and port_fn(parsed_current) == 443
        and parsed_current.username is None
        and parsed_current.password is None
        and current_path == f"{base_path}/{resource_type}"
        and resource_type in default_resources
        and parsed_next.scheme.lower() == "https"
        and (parsed_next.hostname or "").lower() == idaho_host
        and port_fn(parsed_next) == 443
        and parsed_next.username is None
        and parsed_next.password is None
        and not parsed_next.fragment
        and parsed_next.path.rstrip("/") == current_path
        and query_valid_fn(parsed_next, resource_type)
    )
    if not is_allowlisted:
        raise ValueError("untrusted_idaho_medicaid_pagination_link")
    return next_url


def _current_version_census_page_count(request_url: str) -> int:
    """Return the one positive page count from a reviewed traversal URL."""

    page_count_values = [
        query_value
        for query_name, query_value in urllib.parse.parse_qsl(
            urllib.parse.urlsplit(request_url).query,
            keep_blank_values=True,
        )
        if query_name.lower() == "_count"
    ]
    if len(page_count_values) != 1 or not page_count_values[0].isdigit() or int(page_count_values[0]) <= 0:
        raise ValueError("provider_directory_current_version_census_page_count_invalid")
    return int(page_count_values[0])


def _resolved_current_version_census_continuation(
    source_record: dict[str, Any],
    current_url: str,
    next_link: str,
    resource_type: str | None,
    page_entry_count: int | None,
    pre_total: int | None,
) -> CurrentVersionCensusContinuation | None:
    """Resolve one bound continuation and retain its neutral hop identity."""

    census_contract_fn = monolith_override("current_version_census_contract", current_version_census_contract)
    census_contract = census_contract_fn(source_record)
    if census_contract is None:
        return None
    if resource_type is None or page_entry_count is None or pre_total is None:
        raise ValueError("provider_directory_current_version_census_page_state_required")
    page_count_fn = monolith_override("_current_version_census_page_count", _current_version_census_page_count)
    next_url_fn = monolith_override(
        "resolved_current_version_census_next_url",
        resolved_current_version_census_next_url,
    )
    page_count = page_count_fn(current_url)
    return next_url_fn(
        census_contract,
        resource_type,
        current_url,
        next_link,
        page_entry_count=page_entry_count,
        expected_page_count=page_count,
        pre_total=pre_total,
    )


def _resolved_current_version_census_page_url(
    source_record: dict[str, Any],
    current_url: str,
    next_link: str,
    resource_type: str | None,
    page_entry_count: int | None,
    pre_total: int | None,
) -> str | None:
    """Resolve one reviewed continuation or report no bound contract."""

    continuation_fn = monolith_override(
        "_resolved_current_version_census_continuation",
        _resolved_current_version_census_continuation,
    )
    continuation = continuation_fn(
        source_record,
        current_url,
        next_link,
        resource_type,
        page_entry_count,
        pre_total,
    )
    return continuation.url if continuation is not None else None


def _validated_offset_pagination_parts(
    api_base: str,
    current_url: str,
    next_url: str,
) -> tuple[urllib.parse.SplitResult, urllib.parse.SplitResult, str]:
    canonical_base = urllib.parse.urlsplit(api_base)
    parsed_current = urllib.parse.urlsplit(current_url)
    parsed_next = urllib.parse.urlsplit(next_url)
    allowed_hosts = {canonical_base.netloc.lower()}
    nebraska_base = monolith_override(
        "NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE",
        NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
    )
    if api_base == nebraska_base:
        allowed_hosts.add(monolith_override("NEBRASKA_DHHS_PAGINATION_HOST", NEBRASKA_DHHS_PAGINATION_HOST))
    current_resource_prefix = f"{canonical_base.path.rstrip('/')}/"
    resource_type = (
        parsed_current.path[len(current_resource_prefix) :]
        if parsed_current.path.startswith(current_resource_prefix)
        else ""
    )
    next_query_items = urllib.parse.parse_qsl(
        parsed_next.query,
        keep_blank_values=True,
    )
    next_offsets = [offset_value for key, offset_value in next_query_items if key in {"_getpagesoffset", "_offset"}]
    allowed_paths = {canonical_base.path, parsed_current.path}
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    is_allowlisted = (
        parsed_next.scheme.lower() == canonical_base.scheme
        and parsed_next.netloc.lower() in allowed_hosts
        and parsed_next.path in allowed_paths
        and not parsed_next.fragment
        and resource_type in default_resources
        and len(next_offsets) == 1
        and next_offsets[0].isdigit()
    )
    if not is_allowlisted:
        raise ValueError("untrusted_offset_pagination_link")
    return canonical_base, parsed_current, next_offsets[0]


def _resolved_molina_next_url(current_url: str, next_url: str) -> str:
    """Retain the shared facade for existing continuation callers."""
    molina_module = monolith_override("molina", molina)
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    return molina_module.resolved_next_url(current_url, next_url, default_resources)


class _PublicBulkResolver(aiohttp.abc.AbstractResolver):
    """Resolve Bulk Data hosts once and reject every non-public address."""

    def __init__(self) -> None:
        self._resolver = monolith_override("aiohttp", aiohttp).DefaultResolver()

    async def resolve(
        self,
        host: str,
        port: int = 0,
        family: socket.AddressFamily = socket.AF_INET,
    ) -> list[aiohttp.abc.ResolveResult]:
        """Return resolver answers only when every address is globally routable."""
        resolved_hosts = await self._resolver.resolve(host, port, family)
        for resolved_host in resolved_hosts:
            try:
                address = ipaddress.ip_address(str(resolved_host.get("host") or ""))
            except ValueError as exc:
                raise OSError("bulk_export_non_public_dns_address") from exc
            if not address.is_global:
                raise OSError("bulk_export_non_public_dns_address")
        return resolved_hosts

    async def close(self) -> None:
        """Close the delegated aiohttp resolver."""
        await self._resolver.close()


def _bulk_checkpoint_lease_seconds() -> int:
    min_lease = monolith_override("BULK_EXPORT_MIN_LEASE_SECONDS", BULK_EXPORT_MIN_LEASE_SECONDS)
    default_lease = monolith_override("BULK_EXPORT_DEFAULT_LEASE_SECONDS", BULK_EXPORT_DEFAULT_LEASE_SECONDS)
    max_lease = monolith_override("BULK_EXPORT_MAX_LEASE_SECONDS", BULK_EXPORT_MAX_LEASE_SECONDS)
    return max(min_lease, min(default_lease, max_lease))
