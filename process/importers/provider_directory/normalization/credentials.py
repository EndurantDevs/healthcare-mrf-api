# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Credential specification loading, secret resolution, OAuth2, and request option helpers."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.normalization.primitives import (
    _append_unique,
    _bool_from_seed,
    _canonical_base,
    _clean_text,
    _mapping,
    _source_metadata,
)
from process.importers.provider_directory.normalization.urls import _candidate_base_urls

__all__ = (
    "_api_key_header",
    "_credential_api_base_candidates",
    "_credential_request_options_for_source",
    "_credential_spec_for_source",
    "_fetch_oauth2_client_token_sync",
    "_has_source_declared_credentialed_access",
    "_is_credential_allowed_for_url",
    "_is_url_within_api_base",
    "_load_credentials_config",
    "_merge_credential_spec",
    "_normalize_credential_key",
    "_oauth2_cache_key",
    "_oauth2_spec",
    "_oauth2_token_request",
    "_resolve_secret_text",
    "_source_hosts",
    "_uses_source_known_onboarding_gateway",
)


def _load_credentials_config() -> dict[str, Any]:
    clean_text = monolith_override("_clean_text", _clean_text)
    config_by_name: dict[str, Any] = {}
    path = clean_text(monolith_attr("_PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE").get()) or clean_text(
        os.getenv(monolith_attr("PROVIDER_DIRECTORY_CREDENTIALS_FILE_ENV"))
    )
    if path:
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
            if isinstance(payload, dict):
                config_by_name.update(payload)
        except OSError, UnicodeDecodeError, json.JSONDecodeError:
            payload = None
    raw = clean_text(os.getenv(monolith_attr("PROVIDER_DIRECTORY_CREDENTIALS_JSON_ENV")))
    if raw:
        try:
            payload = json.loads(raw)
            if isinstance(payload, dict):
                config_by_name.update(payload)
        except json.JSONDecodeError:
            payload = None
    return config_by_name


def _normalize_credential_key(value: Any) -> str:
    return str(value or "").strip().lower()


def _resolve_secret_text(value: Any) -> str | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    text = clean_text(value)
    if not text:
        return None
    secret_prefix = monolith_attr("SECRET_ENV_PREFIX")
    if text.startswith(secret_prefix):
        return clean_text(os.getenv(text[len(secret_prefix) :]))
    return text


def _merge_credential_spec(base: dict[str, Any], overlay: dict[str, Any], *, matched_by: str) -> dict[str, Any]:
    mapping = monolith_override("_mapping", _mapping)
    merged_by_name = dict(base)
    headers_by_name = {**mapping(base.get("headers")), **mapping(overlay.get("headers"))}
    query_by_name = {
        **mapping(base.get("query")),
        **mapping(base.get("query_params")),
        **mapping(overlay.get("query")),
        **mapping(overlay.get("query_params")),
    }
    if headers_by_name:
        merged_by_name["headers"] = headers_by_name
    if query_by_name:
        merged_by_name["query_params"] = query_by_name
    for key in ("bearer_token", "api_key", "oauth2", "oauth", "enabled"):
        if key in overlay:
            merged_by_name[key] = overlay[key]
    matched_rules = list(merged_by_name.get("_matched_by") or [])
    matched_rules.append(matched_by)
    merged_by_name["_matched_by"] = matched_rules
    return merged_by_name


def _source_hosts(source: dict[str, Any]) -> set[str]:
    hosts: set[str] = set()
    for api_base in monolith_override("_candidate_base_urls", _candidate_base_urls)(source):
        parsed = urllib.parse.urlsplit(api_base)
        if parsed.netloc:
            hosts.add(parsed.netloc.lower())
    return hosts


def _credential_api_base_candidates(
    canonical_api_base: str | None,
    metadata: dict[str, Any],
    normalized_api_bases: dict[str, Any],
) -> list[str]:
    append_unique = monolith_override("_append_unique", _append_unique)
    canonical_base = monolith_override("_canonical_base", _canonical_base)
    aetna_base = monolith_attr("AETNA_PROVIDER_DIRECTORY_BASE")
    aetna_data_base = monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE")
    aetna_bases = monolith_attr("AETNA_PROVIDER_DIRECTORY_BASES")
    candidate_api_bases: list[str] = []
    has_exact_aetna_base_rule = canonical_api_base in aetna_bases and canonical_api_base in normalized_api_bases
    append_unique(candidate_api_bases, canonical_api_base)
    if has_exact_aetna_base_rule:
        return candidate_api_bases
    for equivalent_base in metadata.get("provider_directory_equivalent_api_bases") or []:
        append_unique(candidate_api_bases, canonical_base(equivalent_base))
    if canonical_api_base == aetna_data_base:
        append_unique(candidate_api_bases, aetna_base)
    elif canonical_api_base == aetna_base:
        append_unique(candidate_api_bases, aetna_data_base)
    return candidate_api_bases


def _merge_credential_api_base_specs(
    credential_spec_by_field: dict[str, Any],
    config: dict[str, Any],
    canonical_api_base: str | None,
    metadata: dict[str, Any],
) -> dict[str, Any]:
    mapping = monolith_override("_mapping", _mapping)
    canonical_base = monolith_override("_canonical_base", _canonical_base)
    merge_spec = monolith_override("_merge_credential_spec", _merge_credential_spec)
    candidates_fn = monolith_override("_credential_api_base_candidates", _credential_api_base_candidates)
    api_bases = mapping(config.get("api_bases") or config.get("apiBases"))
    api_base_key_lookup = {canonical_base(str(key)) or str(key).rstrip("/"): key for key in api_bases}
    for candidate_api_base in candidates_fn(canonical_api_base, metadata, api_base_key_lookup):
        if candidate_api_base and candidate_api_base in api_base_key_lookup:
            key = api_base_key_lookup[candidate_api_base]
            credential_spec_by_field = merge_spec(
                credential_spec_by_field,
                mapping(api_bases.get(key)),
                matched_by=f"api_bases:{candidate_api_base}",
            )
    return credential_spec_by_field


def _credential_spec_for_source(source_record: dict[str, Any]) -> dict[str, Any]:
    frozen = monolith_override("source_proxy", source_proxy).frozen_credentials(source_record)
    if frozen is not None:
        return frozen
    config = monolith_override("_load_credentials_config", _load_credentials_config)()
    if not config:
        return {}
    mapping = monolith_override("_mapping", _mapping)
    merge_spec = monolith_override("_merge_credential_spec", _merge_credential_spec)
    normalize_key = monolith_override("_normalize_credential_key", _normalize_credential_key)
    credential_spec_by_field: dict[str, Any] = {}
    defaults = mapping(config.get("defaults") or config.get("default"))
    if defaults:
        credential_spec_by_field = merge_spec(credential_spec_by_field, defaults, matched_by="defaults")

    source_id = monolith_override("_clean_text", _clean_text)(source_record.get("source_id"))
    canonical_api_base = monolith_override("_canonical_base", _canonical_base)(
        source_record.get("api_base") or source_record.get("canonical_api_base")
    )
    host = urllib.parse.urlsplit(canonical_api_base or "").netloc.lower()
    org_name = normalize_key(source_record.get("org_name"))
    metadata = monolith_override("_source_metadata", _source_metadata)(source_record)

    hosts = mapping(config.get("hosts"))
    host_lookup = {str(key).lower(): key for key in hosts}
    if host and host in host_lookup:
        key = host_lookup[host]
        credential_spec_by_field = merge_spec(
            credential_spec_by_field, mapping(hosts.get(key)), matched_by=f"hosts:{host}"
        )

    credential_spec_by_field = _merge_credential_api_base_specs(
        credential_spec_by_field, config, canonical_api_base, metadata
    )

    org_names = mapping(config.get("org_names") or config.get("orgNames"))
    org_key_lookup = {normalize_key(key): key for key in org_names}
    if org_name and org_name in org_key_lookup:
        key = org_key_lookup[org_name]
        credential_spec_by_field = merge_spec(
            credential_spec_by_field, mapping(org_names.get(key)), matched_by=f"org_names:{org_name}"
        )

    source_records = mapping(config.get("sources"))
    if source_id and source_id in source_records:
        credential_spec_by_field = merge_spec(
            credential_spec_by_field, mapping(source_records.get(source_id)), matched_by=f"sources:{source_id}"
        )
    if credential_spec_by_field.get("enabled") is False:
        return {}
    return credential_spec_by_field


def _is_url_within_api_base(url: str, api_base: str) -> bool:
    parsed_url = urllib.parse.urlsplit(url)
    parsed_base = urllib.parse.urlsplit(api_base)
    try:
        url_port = parsed_url.port or (443 if parsed_url.scheme.lower() == "https" else 80)
        base_port = parsed_base.port or (443 if parsed_base.scheme.lower() == "https" else 80)
    except ValueError:
        return False
    if (
        parsed_url.scheme.lower() != parsed_base.scheme.lower()
        or (parsed_url.hostname or "").lower() != (parsed_base.hostname or "").lower()
        or url_port != base_port
        or parsed_url.username is not None
        or parsed_url.password is not None
    ):
        return False
    base_path = parsed_base.path.rstrip("/")
    request_path = parsed_url.path.rstrip("/")
    return request_path == base_path or request_path.startswith(f"{base_path}/")


def _is_credential_allowed_for_url(source: dict[str, Any], url: str) -> bool:
    monolith = monolith_module()
    selection_mod = monolith_override("source_selection", source_selection)
    if selection_mod.is_credentialed_rest_source(monolith, source):
        return selection_mod.credentialed_rest_request_allowed(monolith, source, url)
    parsed = urllib.parse.urlsplit(url)
    if not parsed.netloc:
        return True
    canonical_api_base = monolith_override("_canonical_base", _canonical_base)(
        source.get("canonical_api_base") or source.get("api_base")
    )
    if canonical_api_base is not None and canonical_api_base in monolith_attr("AETNA_PROVIDER_DIRECTORY_BASES"):
        return monolith_override("_is_url_within_api_base", _is_url_within_api_base)(url, canonical_api_base)
    return parsed.netloc.lower() in monolith_override("_source_hosts", _source_hosts)(source)


def _api_key_header(spec: dict[str, Any]) -> tuple[str, str] | None:
    resolve_secret = monolith_override("_resolve_secret_text", _resolve_secret_text)
    api_key = spec.get("api_key")
    if isinstance(api_key, dict):
        value = resolve_secret(api_key.get("value") or api_key.get("key"))
        header = resolve_secret(api_key.get("header") or api_key.get("name")) or "X-API-Key"
    else:
        value = resolve_secret(api_key)
        header = "X-API-Key"
    if not value:
        return None
    return header, value


def _oauth2_spec(spec: dict[str, Any]) -> dict[str, Any]:
    raw = spec.get("oauth2") if "oauth2" in spec else spec.get("oauth")
    if isinstance(raw, dict):
        nested = monolith_override("_mapping", _mapping)(raw.get("client_credentials") or raw.get("clientCredentials"))
        return {**raw, **nested}
    return {}


def _oauth2_cache_key(oauth2: dict[str, Any]) -> str:
    resolve_secret = monolith_override("_resolve_secret_text", _resolve_secret_text)
    parts = [
        resolve_secret(oauth2.get("token_url") or oauth2.get("tokenUrl")) or "",
        resolve_secret(oauth2.get("client_id") or oauth2.get("clientId")) or "",
        resolve_secret(oauth2.get("scope")) or "",
        resolve_secret(oauth2.get("audience")) or "",
    ]
    return monolith_override("hashlib", hashlib).sha256("|".join(parts).encode("utf-8")).hexdigest()


def _oauth2_token_request(
    oauth2: Mapping[str, Any],
) -> urllib.request.Request | None:
    """Build one client-credentials token request from resolved secrets."""
    resolve_secret = monolith_override("_resolve_secret_text", _resolve_secret_text)
    token_url = resolve_secret(oauth2.get("token_url") or oauth2.get("tokenUrl"))
    client_id = resolve_secret(oauth2.get("client_id") or oauth2.get("clientId"))
    client_secret = resolve_secret(oauth2.get("client_secret") or oauth2.get("clientSecret"))
    if not token_url or not client_id or not client_secret:
        return None
    form_by_name: dict[str, str] = {"grant_type": "client_credentials"}
    for field_name in ("scope", "audience", "resource"):
        resolved = resolve_secret(oauth2.get(field_name))
        if resolved:
            form_by_name[field_name] = resolved
    extra_params = monolith_override("_mapping", _mapping)(oauth2.get("extra_params") or oauth2.get("extraParams"))
    for key, token_value in extra_params.items():
        resolved = resolve_secret(token_value)
        if resolved:
            form_by_name[str(key)] = resolved

    auth_mode = (
        monolith_override("_clean_text", _clean_text)(
            oauth2.get("auth") or oauth2.get("client_auth") or oauth2.get("clientAuth")
        )
        or "basic"
    ).lower()
    headers_by_name = {
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": monolith_attr("USER_AGENT"),
    }
    if auth_mode in {"body", "post", "client_secret_post"}:
        form_by_name["client_id"] = client_id
        form_by_name["client_secret"] = client_secret
    else:
        token = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode("ascii")
        headers_by_name["Authorization"] = f"Basic {token}"

    return urllib.request.Request(
        token_url,
        data=urllib.parse.urlencode(form_by_name).encode("utf-8"),
        headers=headers_by_name,
        method="POST",
    )


def _fetch_oauth2_client_token_sync(
    oauth2: dict[str, Any],
    *,
    timeout: int = 15,
) -> str | None:
    """Fetch oauth2 client credentials token sync for provider-directory ingestion."""
    request = monolith_override("_oauth2_token_request", _oauth2_token_request)(oauth2)
    if request is None:
        return None
    cache_key = monolith_override("_oauth2_cache_key", _oauth2_cache_key)(oauth2)
    token_cache = monolith_attr("_OAUTH_TOKEN_CACHE")
    cached = token_cache.get(cache_key)
    now = monolith_override("time", time).time()
    if cached and cached[1] > now:
        return cached[0]
    try:
        selection_mod = monolith_override("source_selection", source_selection)
        with selection_mod.open_token_request(monolith_module(), request, timeout=timeout) as response:
            payload_by_field = monolith_attr("_decode_json_body")(response.read(1024 * 1024))
    except Exception as exc:
        monolith_logger().debug("OAuth2 token request failed: %s", exc)
        return None
    if not payload_by_field:
        return None
    access_token = monolith_override("_clean_text", _clean_text)(payload_by_field.get("access_token"))
    if not access_token:
        return None
    try:
        expires_in = int(payload_by_field.get("expires_in") or 3600)
    except TypeError, ValueError:
        expires_in = 3600
    token_cache[cache_key] = (
        access_token,
        now + max(0, expires_in - monolith_attr("OAUTH_TOKEN_EXPIRY_SKEW_SECONDS")),
    )
    return access_token


def _credential_request_options_for_source(
    source_record: dict[str, Any], url: str, *, spec: dict[str, Any] | None = None
) -> dict[str, Any]:
    monolith = monolith_module()
    selection_mod = monolith_override("source_selection", source_selection)
    selection_mod.require_qualification_url(monolith, url)
    spec = (
        monolith_override("_credential_spec_for_source", _credential_spec_for_source)(source_record)
        if spec is None
        else spec
    )
    if not spec or not monolith_override("_is_credential_allowed_for_url", _is_credential_allowed_for_url)(
        source_record, url
    ):
        return {"headers": {}, "query_params": {}, "descriptor": None}
    selection_mod.require_credentialed_rest_spec(monolith, source_record, spec)
    resolve_secret = monolith_override("_resolve_secret_text", _resolve_secret_text)
    mapping = monolith_override("_mapping", _mapping)
    oauth2_spec = monolith_override("_oauth2_spec", _oauth2_spec)(spec)
    headers_by_name: dict[str, str] = {}
    bearer = resolve_secret(spec.get("bearer_token"))
    if bearer:
        headers_by_name["Authorization"] = f"Bearer {bearer}"
    elif oauth2_spec:
        oauth_token = monolith_override("_fetch_oauth2_client_token_sync", _fetch_oauth2_client_token_sync)(oauth2_spec)
        if oauth_token:
            headers_by_name["Authorization"] = f"Bearer {oauth_token}"
    api_key_header = monolith_override("_api_key_header", _api_key_header)(spec)
    if api_key_header:
        headers_by_name[api_key_header[0]] = api_key_header[1]
    for key, credential_value in mapping(spec.get("headers")).items():
        resolved = resolve_secret(credential_value)
        if resolved:
            headers_by_name[str(key)] = resolved
    query_params_by_name: dict[str, str] = {}
    for key, credential_value in mapping(spec.get("query_params")).items():
        resolved = resolve_secret(credential_value)
        if resolved:
            query_params_by_name[str(key)] = resolved
    descriptor_by_field = None
    if headers_by_name or query_params_by_name:
        descriptor_by_field = {
            "matched_by": list(spec.get("_matched_by") or []),
            "header_names": sorted(headers_by_name),
            "query_param_names": sorted(query_params_by_name),
        }
    return {"headers": headers_by_name, "query_params": query_params_by_name, "descriptor": descriptor_by_field}


def _has_source_declared_credentialed_access(source: dict[str, Any]) -> bool:
    bool_from_seed = monolith_override("_bool_from_seed", _bool_from_seed)
    if bool_from_seed(source.get("requires_registration")) or bool_from_seed(source.get("requires_api_key")):
        return True
    clean_text = monolith_override("_clean_text", _clean_text)
    metadata = monolith_override("_source_metadata", _source_metadata)(source)
    note = clean_text(metadata.get("note"))
    if note and monolith_attr("CMS_NON_PUBLIC_PROVIDER_DIRECTORY_RE").search(note):
        return True
    auth_type = (clean_text(source.get("auth_type")) or "").lower()
    if not auth_type or auth_type in {"n/a", "na", "none", "open", "public"}:
        return False
    return any(marker in auth_type for marker in ("oauth", "api key", "bearer", "token", "client credential"))


def _uses_source_known_onboarding_gateway(source: dict[str, Any]) -> bool:
    canonical_base = monolith_override("_canonical_base", _canonical_base)(
        source.get("canonical_api_base") or source.get("api_base")
    )
    return urllib.parse.urlsplit(canonical_base or "").netloc.lower() in monolith_attr("FHIR_ONBOARDING_GATEWAY_HOSTS")
