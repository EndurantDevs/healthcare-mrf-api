# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""FHIR URL sanitization, Meta projection, and candidate endpoint URL normalization."""

from __future__ import annotations

import re
import urllib.parse
from typing import Any

from process import provider_directory_humana as humana
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.normalization.primitives import (
    _append_unique,
    _canonical_base,
    _clean_text,
    _profile_text,
    _source_metadata,
)
from process.importers.provider_directory.reverse_lookup.models import FHIRAcquisitionContext
from process.provider_directory_fhir_census_binding import current_version_census_contract

__all__ = (
    "FHIR_SENSITIVE_PATH_KEYS",
    "FHIR_URL_IDENTITY_INPUT_MAX_LENGTH",
    "FHIR_URL_IDENTITY_MAX_LENGTH",
    "_candidate_base_urls",
    "_candidate_metadata_urls",
    "_fhir_acquisition_fields",
    "_has_exact_url_host",
    "_is_placeholder_url",
    "_parent_base_url",
    "_rebased_derived_endpoint_fields",
    "_resource_or_metadata_parent_base",
    "_sanitized_fhir_meta",
    "_sanitized_fhir_meta_codings",
    "_sanitized_fhir_url_identity",
    "_sanitized_fhir_url_path",
)

FHIR_URL_IDENTITY_MAX_LENGTH = 2048
FHIR_URL_IDENTITY_INPUT_MAX_LENGTH = 65536
FHIR_SENSITIVE_PATH_KEYS = frozenset(
    {
        "access-token",
        "access_token",
        "api-key",
        "api_key",
        "apikey",
        "authorization",
        "client-secret",
        "client_secret",
        "credential",
        "key",
        "password",
        "secret",
        "subscription-key",
        "subscription_key",
        "token",
    }
)


def _sanitized_fhir_url_path(path: str) -> str:
    """Remove matrix parameters and named credential path segments."""

    sensitive_keys = monolith_override("FHIR_SENSITIVE_PATH_KEYS", FHIR_SENSITIVE_PATH_KEYS)
    sanitized_segments: list[str] = []
    should_skip_credential_value = False
    for raw_segment in path.split("/"):
        segment = raw_segment.split(";", 1)[0]
        if should_skip_credential_value:
            should_skip_credential_value = False
            continue
        decoded = urllib.parse.unquote(segment).strip().lower()
        key, separator, _value = decoded.partition("=")
        if key in sensitive_keys:
            should_skip_credential_value = not separator
            continue
        sanitized_segments.append(segment)
    return "/".join(sanitized_segments)


def _sanitized_fhir_url_identity(url: str | None) -> str | None:
    """Return a persistence-safe URL identity without credentials or query values."""

    text = monolith_override("_clean_text", _clean_text)(url)
    max_input = monolith_override("FHIR_URL_IDENTITY_INPUT_MAX_LENGTH", FHIR_URL_IDENTITY_INPUT_MAX_LENGTH)
    max_length = monolith_override("FHIR_URL_IDENTITY_MAX_LENGTH", FHIR_URL_IDENTITY_MAX_LENGTH)
    if not text or len(text) > max_input:
        return None
    try:
        parsed = urllib.parse.urlsplit(text)
        port = parsed.port
    except ValueError:
        return None
    sanitized_path = monolith_override("_sanitized_fhir_url_path", _sanitized_fhir_url_path)(parsed.path)
    profile_text = monolith_override("_profile_text", _profile_text)
    if parsed.scheme and not parsed.hostname:
        sanitized = urllib.parse.urlunsplit((parsed.scheme.lower(), "", sanitized_path, "", ""))
        return profile_text(sanitized, max_length=max_length)
    if not parsed.scheme or not parsed.hostname:
        return profile_text(sanitized_path, max_length=max_length)
    hostname = parsed.hostname.lower()
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    netloc = f"{hostname}:{port}" if port is not None else hostname
    sanitized = urllib.parse.urlunsplit((parsed.scheme.lower(), netloc, sanitized_path, "", ""))
    return profile_text(sanitized, max_length=max_length)


def _sanitized_fhir_meta_codings(value: Any) -> list[dict[str, Any]]:
    """Keep a bounded, replay-safe projection of FHIR Meta codings."""

    coding_values = [value] if isinstance(value, dict) else value
    if not isinstance(coding_values, list):
        return []
    codings: list[dict[str, Any]] = []
    for coding in coding_values[:32]:
        if not isinstance(coding, dict):
            continue
        coding_by_field = {
            "system": _sanitized_fhir_url_identity(coding.get("system")),
            "version": _profile_text(coding.get("version"), max_length=256),
            "code": _profile_text(coding.get("code"), max_length=256),
            "display": _profile_text(coding.get("display")),
            "userSelected": (coding.get("userSelected") if isinstance(coding.get("userSelected"), bool) else None),
        }
        cleaned_coding_by_field = {
            key: field_value for key, field_value in coding_by_field.items() if field_value is not None
        }
        if cleaned_coding_by_field:
            codings.append(cleaned_coding_by_field)
    return codings


def _sanitized_fhir_meta(value: Any) -> dict[str, Any] | None:
    """Return the reviewed subset of FHIR Meta without replayable URLs."""

    if not isinstance(value, dict):
        return None
    profile_values = value.get("profile")
    if isinstance(profile_values, str):
        profile_values = [profile_values]
    profiles = []
    if isinstance(profile_values, list):
        for profile in profile_values[:32]:
            sanitized = _sanitized_fhir_url_identity(profile)
            if sanitized:
                profiles.append(sanitized)
    meta_by_field = {
        "versionId": _profile_text(value.get("versionId"), max_length=256),
        "lastUpdated": _profile_text(value.get("lastUpdated"), max_length=64),
        "source": _sanitized_fhir_url_identity(value.get("source")),
        "profile": profiles or None,
        "security": _sanitized_fhir_meta_codings(value.get("security")) or None,
        "tag": _sanitized_fhir_meta_codings(value.get("tag")) or None,
    }
    cleaned_meta_by_field = {key: field_value for key, field_value in meta_by_field.items() if field_value is not None}
    return cleaned_meta_by_field or None


def _fhir_acquisition_fields(
    resource: dict[str, Any],
    acquisition: FHIRAcquisitionContext | None,
) -> dict[str, Any]:
    sanitize_url = monolith_override("_sanitized_fhir_url_identity", _sanitized_fhir_url_identity)
    return {
        "fhir_meta": monolith_override("_sanitized_fhir_meta", _sanitized_fhir_meta)(resource.get("meta")),
        "fhir_self_url": sanitize_url(acquisition.self_url if acquisition else None),
        "fhir_fetch_url": sanitize_url(acquisition.fetch_url if acquisition else None),
        "fhir_fetch_mode": acquisition.fetch_mode if acquisition else None,
    }


def _parent_base_url(api_base: str) -> str | None:
    parsed = urllib.parse.urlsplit(api_base)
    if not parsed.scheme or not parsed.netloc:
        return None
    path = parsed.path.rstrip("/")
    if not path or path == "/":
        return None
    parent = path.rsplit("/", 1)[0] or ""
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parent.rstrip("/"), "", ""))


def _resource_or_metadata_parent_base(api_base: str | None) -> str | None:
    canonical = _canonical_base(api_base)
    if not canonical:
        return None
    parsed = urllib.parse.urlsplit(canonical)
    if not parsed.scheme or not parsed.netloc:
        return None
    segments = [segment for segment in parsed.path.strip("/").split("/") if segment]
    last_segment = segments[-1].lower() if segments else ""
    if (
        last_segment == "metadata"
        or last_segment in monolith_attr("FHIR_RESOURCE_PATH_SEGMENTS")
        or last_segment in monolith_attr("FHIR_RESOURCE_TEMPLATE_PATH_SEGMENTS")
    ):
        return _parent_base_url(canonical)
    return None


def _rebased_derived_endpoint_fields(
    row: dict[str, Any],
    endpoint_overrides: dict[str, Any],
    previous_api_base: str,
    normalized_api_base: str,
) -> dict[str, Any]:
    rebased_fields_by_name = dict(endpoint_overrides)
    normalized_fields_by_name = monolith_attr("_source_override_endpoint_fields")(normalized_api_base)
    previous_base = _canonical_base(previous_api_base)
    for endpoint_field, normalized_endpoint in normalized_fields_by_name.items():
        current_endpoint = (
            rebased_fields_by_name.get(endpoint_field)
            if endpoint_field in rebased_fields_by_name
            else row.get(endpoint_field)
        )
        canonical_endpoint = _canonical_base(current_endpoint)
        is_derived_from_previous = bool(
            previous_base
            and canonical_endpoint
            and (canonical_endpoint == previous_base or canonical_endpoint.startswith(previous_base.rstrip("/") + "/"))
        )
        if not canonical_endpoint or is_derived_from_previous:
            rebased_fields_by_name[endpoint_field] = normalized_endpoint
    return rebased_fields_by_name


def _candidate_base_urls(source_record: dict[str, Any]) -> list[str]:
    candidates: list[str] = []
    resource_segments = monolith_attr("FHIR_RESOURCE_PATH_SEGMENTS")
    template_segments = monolith_attr("FHIR_RESOURCE_TEMPLATE_PATH_SEGMENTS")
    trailing_segments = monolith_attr("FHIR_BASE_TRAILING_PATH_SEGMENTS")

    def add(raw_url: str | None) -> None:
        """Add one normalized candidate base URL without duplicates."""
        api_base = _canonical_base(raw_url)
        if not api_base:
            return
        parsed = urllib.parse.urlsplit(api_base)
        if not parsed.scheme or not parsed.netloc:
            return
        _append_unique(candidates, api_base)
        segments = [segment for segment in parsed.path.strip("/").split("/") if segment]
        last_segment = segments[-1].lower() if segments else ""
        if last_segment == "metadata":
            _append_unique(candidates, _parent_base_url(api_base))
            return
        if last_segment in resource_segments or last_segment in template_segments or last_segment in trailing_segments:
            _append_unique(candidates, _parent_base_url(api_base))

    add(source_record.get("api_base"))
    for field_name in (
        "endpoint_insurance_plan",
        "endpoint_practitioner",
        "endpoint_practitioner_role",
        "endpoint_organization",
        "endpoint_organization_affiliation",
        "endpoint_location",
        "endpoint_healthcare_service",
        "endpoint_network",
        "endpoint_endpoint",
    ):
        add(source_record.get(field_name))
    return candidates


def _candidate_metadata_urls(
    source_record: dict[str, Any],
) -> list[tuple[str, str]]:
    canonical_base = monolith_override("_canonical_base", _canonical_base)
    humana_mod = monolith_override("humana", humana)
    if canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == humana_mod.API_BASE:
        return [(humana_mod.API_BASE, monolith_attr("HUMANA_PROVIDER_DIRECTORY_METADATA_URL"))]
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    if census_contract is not None:
        api_base = canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        if api_base is None:
            return []
        return [(api_base, f"{api_base}/metadata?_format=json"), (api_base, f"{api_base}/metadata")]
    metadata_url_pairs: list[tuple[str, str]] = []
    seen_metadata_urls: set[str] = set()
    metadata = monolith_override("_source_metadata", _source_metadata)(source_record)
    clean_text = monolith_override("_clean_text", _clean_text)
    base_from_metadata = monolith_attr("_provider_directory_base_from_metadata_url")
    for explicit_url in (metadata.get("provider_directory_confirmed_metadata_url"), metadata.get("metadata_url")):
        metadata_url = clean_text(explicit_url)
        if not metadata_url or metadata_url in seen_metadata_urls:
            continue
        metadata_base = base_from_metadata(metadata_url)
        api_base = canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        candidate_base = canonical_base(metadata_base or api_base)
        if not candidate_base:
            continue
        metadata_url_pairs.append((candidate_base, metadata_url))
        seen_metadata_urls.add(metadata_url)
    for api_base in monolith_override("_candidate_base_urls", _candidate_base_urls)(source_record):
        for candidate_url in (f"{api_base}/metadata?_format=json", f"{api_base}/metadata"):
            if candidate_url in seen_metadata_urls:
                continue
            metadata_url_pairs.append((api_base, candidate_url))
            seen_metadata_urls.add(candidate_url)
    return metadata_url_pairs


def _is_placeholder_url(value: str | None) -> bool:
    text = (value or "").strip()
    if not text or text.upper() in {"N/A", "NA", "NONE", "NULL", "UNCONFIRMED", "TBD"}:
        return True
    lowered = text.lower()
    return (
        "may need query parameter" in lowered
        or "http 400" in lowered
        or "http 404" in lowered
        or "not a direct endpoint" in lowered
        or "unreachable" in lowered
    )


def _has_exact_url_host(
    raw_text: str,
    expected_host: str,
    *,
    required_path_prefix: str = "",
) -> bool:
    """Return True when raw_text contains a URL or host token matching expected_host."""
    for raw_token in re.split(r"[\s(),;<>\"']+", raw_text):
        token = raw_token.rstrip(".,;:")
        if not token:
            continue
        candidate = token if "://" in token else f"https://{token}"
        try:
            parsed = urllib.parse.urlsplit(candidate)
        except ValueError:
            continue
        if (parsed.hostname or "").lower() != expected_host:
            continue
        if required_path_prefix and not parsed.path.lower().startswith(required_path_prefix):
            continue
        return True
    return False
