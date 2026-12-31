# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk export client sessions, worker guards, capability encryption, and URL/selection policies."""

from __future__ import annotations

import base64
import contextlib
import datetime
import hashlib
import hmac
import inspect
import ipaddress
import json
import os
import urllib.parse
from collections.abc import AsyncGenerator
from typing import Any

import aiohttp
from cryptography.fernet import Fernet

from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_source_proxy as source_proxy
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import BulkExportCheckpointIdentity, _PublicBulkResolver
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_generic_source_policy import is_source_storage_required
from process.provider_directory_source_checkpoint_control import BulkCheckpointProbes as _BulkCheckpointProbes
from process.provider_directory_source_checkpoint_control import (
    assert_bulk_checkpoint_guard_owner,
    bulk_checkpoint_worker_guard,
)

__all__ = (
    "_BulkCheckpointProbes",
    "_assert_bulk_checkpoint_guard_owner",
    "_assert_bulk_output_pool_capacity",
    "_bulk_capability_refresh_attempt_limit",
    "_bulk_checkpoint_decryption_secrets",
    "_bulk_checkpoint_fernet",
    "_bulk_checkpoint_previous_secrets",
    "_bulk_checkpoint_primary_secret",
    "_bulk_checkpoint_worker_guard",
    "_bulk_client_session",
    "_bulk_export_output_request_options",
    "_bulk_export_source_request_options",
    "_bulk_export_start_url",
    "_bulk_guard_autocommit_connection",
    "_bulk_output_allowed_hosts",
    "_bulk_output_concurrency",
    "_bulk_output_expiration",
    "_bulk_output_pool_capacity",
    "_decrypt_bulk_capability",
    "_encrypt_bulk_capability",
    "_is_allowed_bulk_output_url",
    "_is_bulk_domain_hostname",
    "_is_bulk_export_enabled",
    "_is_bulk_range_resume_enabled",
    "_is_durable_bulk_checkpoint_context",
    "_is_safe_bulk_https_url",
    "_is_same_bulk_url_origin",
    "_is_source_bulk_export_effective",
    "_is_source_bulk_export_eligible",
    "_is_source_bulk_export_requested",
    "_resolved_bulk_export_status_url",
    "_source_bulk_export_selection",
)


def _bulk_client_session() -> aiohttp.ClientSession:
    connector = monolith_override("aiohttp", aiohttp).TCPConnector(
        resolver=monolith_override("_PublicBulkResolver", _PublicBulkResolver)(),
        ttl_dns_cache=300,
    )
    return monolith_override("aiohttp", aiohttp).ClientSession(connector=connector)


def _bulk_capability_refresh_attempt_limit() -> int:
    return max(
        1,
        min(
            monolith_attr("BULK_EXPORT_DEFAULT_CAPABILITY_REFRESH_ATTEMPTS"),
            monolith_attr("BULK_EXPORT_MAX_CAPABILITY_REFRESH_ATTEMPTS"),
        ),
    )


async def _bulk_guard_autocommit_connection(guard_connection: Any) -> Any:
    autocommit_connection = guard_connection.execution_options(isolation_level="AUTOCOMMIT")
    if monolith_override("inspect", inspect).isawaitable(autocommit_connection):
        return await autocommit_connection
    return autocommit_connection


async def _assert_bulk_checkpoint_guard_owner(
    autocommit_connection: Any,
    identity: BulkExportCheckpointIdentity,
) -> None:
    """Fail before a write when the guard connection or owner is lost."""
    await monolith_override("assert_bulk_checkpoint_guard_owner", assert_bulk_checkpoint_guard_owner)(
        monolith_module(), autocommit_connection, identity
    )


@contextlib.asynccontextmanager
async def _bulk_checkpoint_worker_guard(
    identity: BulkExportCheckpointIdentity,
) -> AsyncGenerator[_BulkCheckpointProbes]:
    """Fence one checkpoint worker with a session advisory lock."""
    async with monolith_override("bulk_checkpoint_worker_guard", bulk_checkpoint_worker_guard)(
        monolith_module(), identity
    ) as probes:
        yield probes


def _bulk_checkpoint_primary_secret() -> str:
    master_secret = monolith_attr("_clean_text")(
        monolith_override("os", os).getenv("HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_KEY")
        or monolith_override("os", os).getenv("HLTHPRT_CONTROL_API_TOKEN")
    )
    if not master_secret:
        raise RuntimeError("bulk_export_checkpoint_encryption_key_missing")
    return master_secret


def _bulk_checkpoint_previous_secrets() -> tuple[str, ...]:
    raw_keyring = monolith_attr("_clean_text")(
        monolith_override("os", os).getenv("HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_PREVIOUS_KEYS")
    )
    if not raw_keyring:
        return ()
    if raw_keyring.startswith("["):
        try:
            decoded_keyring = monolith_override("json", json).loads(raw_keyring)
        except monolith_override("json", json).JSONDecodeError as exc:
            raise RuntimeError("bulk_export_checkpoint_keyring_invalid") from exc
        if not isinstance(decoded_keyring, list):
            raise RuntimeError("bulk_export_checkpoint_keyring_invalid")
        secret_candidates = decoded_keyring
    else:
        secret_candidates = raw_keyring.split(",")
    return tuple(
        secret for secret_candidate in secret_candidates if (secret := monolith_attr("_clean_text")(secret_candidate))
    )


def _bulk_checkpoint_decryption_secrets() -> tuple[str, ...]:
    primary_secret = monolith_attr("_clean_text")(
        monolith_override("os", os).getenv("HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_KEY")
        or monolith_override("os", os).getenv("HLTHPRT_CONTROL_API_TOKEN")
    )
    secret_candidates = (
        primary_secret,
        *monolith_override("_bulk_checkpoint_previous_secrets", _bulk_checkpoint_previous_secrets)(),
        monolith_attr("_clean_text")(monolith_override("os", os).getenv("HLTHPRT_CONTROL_API_TOKEN")),
    )
    decryption_secrets = tuple(dict.fromkeys(secret for secret in secret_candidates if secret is not None))
    if not decryption_secrets:
        raise RuntimeError("bulk_export_checkpoint_encryption_key_missing")
    return decryption_secrets


def _bulk_checkpoint_fernet(master_secret: str | None = None) -> Fernet:
    encryption_secret = (
        master_secret or monolith_override("_bulk_checkpoint_primary_secret", _bulk_checkpoint_primary_secret)()
    )
    derived_key = (
        monolith_override("hmac", hmac)
        .new(
            encryption_secret.encode("utf-8"),
            b"healthporta:provider-directory:bulk-checkpoint:v1",
            monolith_override("hashlib", hashlib).sha256,
        )
        .digest()
    )
    return monolith_override("Fernet", Fernet)(monolith_override("base64", base64).urlsafe_b64encode(derived_key))


def _encrypt_bulk_capability(value: str) -> str:
    encrypted_value = monolith_override("_bulk_checkpoint_fernet", _bulk_checkpoint_fernet)().encrypt(
        value.encode("utf-8")
    )
    return monolith_attr("BULK_EXPORT_CAPABILITY_CIPHER_PREFIX") + encrypted_value.decode("ascii")


def _decrypt_bulk_capability(value: Any) -> str:
    from process.provider_directory_checkpoint_crypto import decrypt_bulk_capability

    return decrypt_bulk_capability(monolith_module(), value)


def _bulk_export_start_url(source: dict[str, Any], resource_type: str) -> str | None:
    api_base = monolith_attr("_canonical_base")(source.get("api_base"))
    if not api_base:
        return None
    query_params_by_name = {"_type": resource_type}
    metadata = monolith_attr("_source_metadata")(source)
    should_omit_output_format = (
        api_base == monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE")
        or metadata.get("provider_directory_bulk_export_omit_output_format") is True
    )
    if not should_omit_output_format:
        query_params_by_name["_outputFormat"] = "application/fhir+ndjson"
    query = monolith_override("urllib", urllib).parse.urlencode(query_params_by_name)
    return f"{api_base}/$export?{query}"


def _is_bulk_export_enabled(value: Any) -> bool:
    return monolith_attr("_is_bool_or_default")(value, monolith_attr("DEFAULT_BULK_EXPORT_ENABLED"))


def _is_source_bulk_export_requested(
    source: dict[str, Any],
    requested: bool,
) -> bool:
    return bool(
        requested
        or monolith_attr("_source_metadata")(source).get("provider_directory_bulk_export_auto_enabled") is True
    )


def _is_source_bulk_export_eligible(source: dict[str, Any]) -> bool:
    metadata = monolith_attr("_source_metadata")(source)
    configured_eligibility = metadata.get(monolith_attr("PROVIDER_DIRECTORY_BULK_EXPORT_ELIGIBLE_METADATA_KEY"))
    if configured_eligibility is not None:
        return configured_eligibility is True
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    return api_base in monolith_attr("PROVIDER_DIRECTORY_BULK_EXPORT_ELIGIBLE_API_BASES")


def _source_bulk_export_selection(
    source: dict[str, Any],
    requested: bool,
    *,
    per_resource_limit: int,
    checkpoint_context: PaginationCheckpointContext | None = None,
) -> str:
    if not monolith_override("_is_source_bulk_export_requested", _is_source_bulk_export_requested)(source, requested):
        return monolith_attr("BULK_EXPORT_SELECTION_NOT_REQUESTED")
    if not monolith_override("_is_source_bulk_export_eligible", _is_source_bulk_export_eligible)(source):
        return monolith_attr("BULK_EXPORT_SELECTION_SOURCE_INELIGIBLE")
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if (
        api_base == monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE")
        and per_resource_limit <= 0
        and not monolith_override("_is_durable_bulk_checkpoint_context", _is_durable_bulk_checkpoint_context)(
            checkpoint_context
        )
    ):
        return monolith_attr("BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED")
    return monolith_attr("BULK_EXPORT_SELECTION_EFFECTIVE")


def _is_source_bulk_export_effective(
    source: dict[str, Any],
    requested: bool,
    *,
    per_resource_limit: int,
    checkpoint_context: PaginationCheckpointContext | None = None,
) -> bool:
    """Allow Bulk only for eligible sources with required durable state."""
    return monolith_override("_source_bulk_export_selection", _source_bulk_export_selection)(
        source,
        requested,
        per_resource_limit=per_resource_limit,
        checkpoint_context=checkpoint_context,
    ) == monolith_attr("BULK_EXPORT_SELECTION_EFFECTIVE")


def _is_durable_bulk_checkpoint_context(
    checkpoint_context: PaginationCheckpointContext | None,
) -> bool:
    return bool(
        checkpoint_context
        and checkpoint_context.canonical_api_base
        and checkpoint_context.source_scope_hash
        and checkpoint_context.owner_run_id
        and checkpoint_context.acquisition_root_run_id
        and checkpoint_context.endpoint_id
        and checkpoint_context.dataset_id
    )


def _is_bulk_domain_hostname(hostname: str | None) -> bool:
    normalized_hostname = (hostname or "").rstrip(".").lower()
    if not normalized_hostname:
        return False
    try:
        monolith_override("ipaddress", ipaddress).ip_address(normalized_hostname)
    except ValueError:
        return True
    return False


def _is_safe_bulk_https_url(url: str) -> bool:
    if not url or any(character.isspace() for character in url):
        return False
    parsed_url = monolith_override("urllib", urllib).parse.urlsplit(url)
    try:
        parsed_url.port
    except ValueError:
        return False
    return bool(
        parsed_url.scheme.lower() == "https"
        and monolith_override("_is_bulk_domain_hostname", _is_bulk_domain_hostname)(parsed_url.hostname)
        and parsed_url.netloc
        and parsed_url.username is None
        and parsed_url.password is None
        and not parsed_url.fragment
    )


def _is_same_bulk_url_origin(first_url: str, second_url: str) -> bool:
    if not monolith_override("_is_safe_bulk_https_url", _is_safe_bulk_https_url)(first_url) or not monolith_override(
        "_is_safe_bulk_https_url", _is_safe_bulk_https_url
    )(second_url):
        return False
    first = monolith_override("urllib", urllib).parse.urlsplit(first_url)
    second = monolith_override("urllib", urllib).parse.urlsplit(second_url)
    return (first.hostname or "").lower() == (second.hostname or "").lower() and (first.port or 443) == (
        second.port or 443
    )


def _resolved_bulk_export_status_url(
    source: dict[str, Any],
    start_url: str,
    status_location: str | None,
) -> str:
    raw_status_location = monolith_attr("_clean_text")(status_location)
    if not raw_status_location:
        raise ValueError("bulk_export_missing_status_url")
    status_url = monolith_override("urllib", urllib).parse.urljoin(start_url, raw_status_location)
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if (
        not api_base
        or not monolith_override("_is_safe_bulk_https_url", _is_safe_bulk_https_url)(status_url)
        or not monolith_override("_is_same_bulk_url_origin", _is_same_bulk_url_origin)(status_url, api_base)
    ):
        raise ValueError("bulk_export_untrusted_status_url")
    return status_url


def _bulk_export_source_request_options(
    source: dict[str, Any],
    url: str,
) -> dict[str, Any]:
    monolith_override("source_proxy", source_proxy).require_direct_transport(monolith_module(), source)
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if (
        not api_base
        or not monolith_override("_is_safe_bulk_https_url", _is_safe_bulk_https_url)(url)
        or not monolith_override("_is_same_bulk_url_origin", _is_same_bulk_url_origin)(url, api_base)
    ):
        raise ValueError("bulk_export_untrusted_source_url")
    return monolith_attr("_credential_request_options_for_source")(source, url)


def _bulk_output_allowed_hosts(source: dict[str, Any]) -> set[str]:
    configured_hosts = monolith_attr("_source_metadata")(source).get("provider_directory_bulk_export_output_hosts")
    if not isinstance(configured_hosts, list):
        return set()
    return {
        normalized_host
        for configured_host in configured_hosts
        if (normalized_host := (monolith_attr("_clean_text")(configured_host) or "").rstrip(".").lower())
        and "/" not in normalized_host
        and ":" not in normalized_host
        and "*" not in normalized_host
        and monolith_override("_is_bulk_domain_hostname", _is_bulk_domain_hostname)(normalized_host)
    }


def _is_bulk_range_resume_enabled(source: dict[str, Any]) -> bool:
    """Return whether a source opts into immutable byte-range resume."""
    return monolith_attr("_source_metadata")(source).get("provider_directory_bulk_export_range_resume") is True


def _bulk_output_concurrency(source: dict[str, Any]) -> int:
    return monolith_override("bulk_parallel", bulk_parallel).output_concurrency(monolith_module(), source)


def _bulk_output_pool_capacity() -> int:
    return max(1, monolith_attr("_env_int")("HLTHPRT_DB_POOL_MAX_SIZE", 5))


def _assert_bulk_output_pool_capacity(output_concurrency: int) -> None:
    if output_concurrency <= 1 or monolith_override("is_source_storage_required", is_source_storage_required)():
        return
    if monolith_override("_bulk_output_pool_capacity", _bulk_output_pool_capacity)() < output_concurrency + 1:
        raise ValueError("bulk_export_output_concurrency_pool_insufficient")


def _is_allowed_bulk_output_url(source: dict[str, Any], output_url: str) -> bool:
    if not monolith_override("_is_safe_bulk_https_url", _is_safe_bulk_https_url)(output_url):
        return False
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if api_base and monolith_override("_is_same_bulk_url_origin", _is_same_bulk_url_origin)(output_url, api_base):
        return True
    parsed_output = monolith_override("urllib", urllib).parse.urlsplit(output_url)
    output_host = (parsed_output.hostname or "").rstrip(".").lower()
    return bool(
        output_host
        and (parsed_output.port or 443) == 443
        and output_host in monolith_override("_bulk_output_allowed_hosts", _bulk_output_allowed_hosts)(source)
    )


def _bulk_export_output_request_options(
    source: dict[str, Any],
    output_url: str,
    *,
    requires_access_token: bool | None,
) -> dict[str, Any]:
    monolith_override("source_proxy", source_proxy).require_direct_transport(monolith_module(), source)
    if not monolith_override("_is_allowed_bulk_output_url", _is_allowed_bulk_output_url)(source, output_url):
        raise ValueError("bulk_export_untrusted_output_url")
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    is_payer_url = bool(api_base and monolith_attr("_is_url_within_api_base")(output_url, api_base))
    if not is_payer_url:
        if requires_access_token is True:
            raise ValueError("bulk_export_external_output_requires_access_token")
        return {"headers": {}, "query_params": {}, "descriptor": None}
    if requires_access_token is False:
        return {"headers": {}, "query_params": {}, "descriptor": None}
    return monolith_attr("_credential_request_options_for_source")(source, output_url)


def _bulk_output_expiration(url: str) -> datetime.datetime | None:
    query_by_name = {
        key.lower(): value
        for key, value in monolith_override("urllib", urllib).parse.parse_qsl(
            monolith_override("urllib", urllib).parse.urlsplit(url).query,
            keep_blank_values=True,
        )
    }
    signed_at = monolith_attr("_clean_text")(query_by_name.get("x-goog-date"))
    signed_seconds = monolith_attr("_clean_text")(query_by_name.get("x-goog-expires"))
    if signed_at and signed_seconds:
        try:
            signed_time = (
                monolith_override("datetime", datetime)
                .datetime.strptime(
                    signed_at,
                    "%Y%m%dT%H%M%SZ",
                )
                .replace(tzinfo=monolith_override("datetime", datetime).UTC)
            )
            return signed_time + monolith_override("datetime", datetime).timedelta(seconds=int(signed_seconds))
        except (ValueError, OverflowError) as exc:
            raise ValueError("bulk_export_output_expiration_invalid") from exc
    expires_epoch = monolith_attr("_clean_text")(query_by_name.get("expires"))
    if not expires_epoch:
        return None
    try:
        return monolith_override("datetime", datetime).datetime.fromtimestamp(
            int(expires_epoch),
            monolith_override("datetime", datetime).UTC,
        )
    except (ValueError, OverflowError, OSError) as exc:
        raise ValueError("bulk_export_output_expiration_invalid") from exc
