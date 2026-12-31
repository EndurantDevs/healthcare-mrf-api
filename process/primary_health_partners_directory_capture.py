# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct-HTTPS WordPress REST capture, retained replay, and M5 normalization for Primary Health Partners."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import ssl
import tempfile
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp

from process.health_system_directory_capture import _resolver_input
from process.health_system_directory_normalization import normalize
from process.medical_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.primary_health_partners_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    IS_FIRST_PARTY_OPERATOR,
    MAX_COLLECTION_PAGES,
    NETWORK_ALIASES,
    NETWORK_NAME,
    NETWORK_ORG_ID,
    ORG_NAME,
    OWNER_ID,
    PAGES_COLLECTION_URL,
    PREFIX,
    REQUIRES_PROXY,
    RESOURCE_TYPES,
    SOURCE_ID,
    TEAM_COLLECTION_URL,
    TRANSPORT,
    URN,
    USER_AGENT,
    WP_FIELDS,
    WP_PER_PAGE,
    extract_directory_profiles,
    require,
    validated_url,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _atomic, _directory

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "IS_FIRST_PARTY_OPERATOR",
    "ORG_NAME",
    "OWNER_ID",
    "PREFIX",
    "REQUIRES_PROXY",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "PrimaryHealthPartnersCapture",
    "candidate_write_scope",
    "capture_primary_health_partners_directory",
    "configured_root",
]

_MAX_PAGE_BYTES = 16 * 1024 * 1024
_TRANSIENT_STATUSES = frozenset({408, 425, 500, 502, 503, 504})
_MIN_USED_PERCENT = 90
_CAPTURE_FORMAT_VERSION = 1


@dataclass(frozen=True)
class PrimaryHealthPartnersCapture:
    """Normalized Plan-Net M5 resources and completeness proof for one capture."""

    resources: tuple[dict[str, Any], ...]
    proof: dict[str, Any]

    def iter_resources(self):
        """Stream normalized resources in deterministic family and identifier order."""
        return iter(self.resources)


def configured_root() -> Path:
    """Return the dedicated Primary Health Partners directory inside the artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured) and Path(configured).is_absolute(), "artifact_root_required")
    root = Path(configured).resolve()
    require(
        root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return _directory(root / SOURCE_ID)


def _digest(document: Any) -> str:
    return hashlib.sha256(canonical_json(document).encode("utf-8")).hexdigest()


def _read_retained_evidence(path: Path) -> dict[str, Any]:
    envelope = strict_json(path.read_bytes())
    require(
        isinstance(envelope, dict)
        and envelope.get("version") == _CAPTURE_FORMAT_VERSION
        and envelope.get("source_id") == SOURCE_ID
        and isinstance(envelope.get("evidence"), dict)
        and envelope.get("sha256") == _digest(envelope["evidence"]),
        "retained_evidence_invalid",
    )
    return envelope["evidence"]


def _write_retained_evidence(path: Path, evidence_by_name: dict[str, Any]) -> str:
    digest = _digest(evidence_by_name)
    envelope = {
        "version": _CAPTURE_FORMAT_VERSION,
        "source_id": SOURCE_ID,
        "captured_at": datetime.now(UTC).isoformat(),
        "sha256": digest,
        "evidence": evidence_by_name,
    }
    _atomic(path, canonical_json(envelope).encode("utf-8"), immutable=True)
    return digest


async def _read_json_response(response) -> tuple[list[dict[str, Any]], int, int]:
    require(response.content_type == "application/json", "json_response_required")
    body = bytearray()
    async for chunk in response.content.iter_chunked(64 * 1024):
        body.extend(chunk)
        require(len(body) <= _MAX_PAGE_BYTES, "page_too_large")
    decoded = strict_json(bytes(body))
    require(isinstance(decoded, list), "wp_collection_invalid")
    total_pages = int(response.headers.get("X-WP-TotalPages", "1"))
    total_items = int(response.headers.get("X-WP-Total", str(len(decoded))))
    require(1 <= total_pages <= MAX_COLLECTION_PAGES, f"wp_total_pages_invalid:{total_pages}")
    return decoded, total_pages, total_items


async def _send_wp_page_request(session, url: str) -> tuple[list[dict[str, Any]], int, int] | float:
    """Issue one WordPress REST GET and return decoded data or a retry delay in seconds."""
    async with session.get(url, allow_redirects=False) as response:
        if response.status == 200:
            return await _read_json_response(response)
        require(response.status not in {401, 403}, "publisher_access_denied")
        if response.status == 429:
            return retry_delay(response.headers.get("Retry-After"))
        require(response.status in _TRANSIENT_STATUSES, f"http_{response.status}")
        return 0.0


async def _fetch_wp_page(
    session, base_url: str, page_number: int, cancel_check
) -> tuple[list[dict[str, Any]], int, int, int]:
    """Fetch one WordPress REST collection page over direct verified HTTPS without redirects."""
    url = validated_url(f"{base_url}?per_page={WP_PER_PAGE}&page={page_number}&_fields={WP_FIELDS}")
    for attempt in range(3):
        await cancel_check()
        delay = 1.0 + attempt
        try:
            outcome = await _send_wp_page_request(session, url)
        except aiohttp.ClientError, TimeoutError:
            require(attempt < 2, "origin_request_failed")
        else:
            if isinstance(outcome, tuple):
                return (*outcome, attempt + 1)
            if outcome > 0:
                delay = outcome
            require(attempt < 2, "origin_request_failed")
        await asyncio.sleep(delay)
    raise AssertionError("unreachable")


async def _fetch_wp_collection(session, base_url: str, cancel_check) -> tuple[list[dict[str, Any]], int]:
    """Fetch every page of one WordPress REST collection and verify X-WP-Total completeness."""
    first_docs, total_pages, expected_total, attempts = await _fetch_wp_page(session, base_url, 1, cancel_check)
    documents = list(first_docs)
    for page_number in range(2, total_pages + 1):
        next_docs, reported_pages, reported_total, page_attempts = await _fetch_wp_page(
            session, base_url, page_number, cancel_check
        )
        attempts += page_attempts
        require(
            reported_pages == total_pages and reported_total == expected_total,
            "wp_collection_changed_during_capture",
        )
        documents.extend(next_docs)
    require(len(documents) == expected_total, f"wp_collection_incomplete:{len(documents)}:{expected_total}")
    return documents, attempts


async def _load_or_fetch_evidence(
    evidence_path: Path, *, require_retained: bool, cancel_check
) -> tuple[dict[str, Any], str, int]:
    if evidence_path.is_file():
        retained = _read_retained_evidence(evidence_path)
        return retained, _digest(retained), 0
    require(not require_retained, "retained_capture_required")
    ssl_context = ssl.create_default_context()
    connector = aiohttp.TCPConnector(ssl=ssl_context, limit=2)
    timeout = aiohttp.ClientTimeout(total=60, connect=20, sock_read=45)
    headers = {"Accept": "application/json", "User-Agent": USER_AGENT}
    async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
        pages_docs, page_requests = await _fetch_wp_collection(session, PAGES_COLLECTION_URL, cancel_check)
        team_docs, team_requests = await _fetch_wp_collection(session, TEAM_COLLECTION_URL, cancel_check)
    evidence_by_name = {"pages": pages_docs, "our_team": team_docs}
    raw_sha256 = _write_retained_evidence(evidence_path, evidence_by_name)
    return evidence_by_name, raw_sha256, page_requests + team_requests


async def _resolve_profile_npis(
    directory, profiles_by_slug: list[tuple[str, Any]], cancel_check
) -> tuple[dict[str, str], dict[str, int]]:
    offices_by_id, entries = _resolver_input(profiles_by_slug)
    if not entries:
        return {}, {}
    address_keys = compute_office_address_keys(offices_by_id)
    reference_index = await load_reference_index_from_db(directory, offices_by_id, entries, address_keys, cancel_check)
    await cancel_check()
    resolutions = resolve_clinicians_from_reference_index(offices_by_id, entries, address_keys, reference_index)
    npis_by_slug: dict[str, set[str]] = {}
    tiers = Counter()
    for _office_id, slug, npi, tier in resolutions:
        tiers[tier] += 1
        if npi:
            npis_by_slug.setdefault(slug, set()).add(npi)
    resolved_by_slug = {slug: min(npis) for slug, npis in npis_by_slug.items() if len(npis) == 1}
    return resolved_by_slug, dict(sorted(tiers.items()))


async def _load_or_resolve_profile_npis(
    resolution_path: Path,
    directory,
    profiles_by_slug: list[tuple[str, Any]],
    cancel_check,
) -> tuple[dict[str, str], dict[str, int]]:
    """Reuse retained NPI resolutions on same-root replay so candidate output stays deterministic."""
    if resolution_path.is_file():
        retained = _read_retained_evidence(resolution_path)
        npi_by_slug = retained.get("npi_by_slug")
        tiers_by_name = retained.get("tiers_by_name")
        require(
            isinstance(npi_by_slug, dict)
            and all(isinstance(slug, str) and isinstance(npi, str) for slug, npi in npi_by_slug.items())
            and isinstance(tiers_by_name, dict)
            and all(isinstance(tier, str) and isinstance(count, int) for tier, count in tiers_by_name.items()),
            "retained_npi_resolution_invalid",
        )
        return npi_by_slug, tiers_by_name
    npi_by_slug, tiers_by_name = await _resolve_profile_npis(directory, profiles_by_slug, cancel_check)
    _write_retained_evidence(resolution_path, {"npi_by_slug": npi_by_slug, "tiers_by_name": tiers_by_name})
    return npi_by_slug, tiers_by_name


def _normalize_resolved_profiles(
    profiles_by_slug: list[tuple[str, Any]],
    npi_by_slug: dict[str, str],
) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
    resolved_profiles = [profile._replace(npi=npi_by_slug.get(slug, profile.npi)) for slug, profile in profiles_by_slug]
    resources, facts_by_name = normalize(_ContractNamespace(), resolved_profiles)
    require(facts_by_name["profiles_used"] * 100 >= len(resolved_profiles) * _MIN_USED_PERCENT, "profiles_incomplete")
    require(facts_by_name["unusable_offices"] == 0, "offices_incomplete")
    ordered_resources = tuple(sorted(resources, key=lambda entry: (entry["resourceType"], entry["id"])))
    return ordered_resources, facts_by_name


async def capture_primary_health_partners_directory(
    directory,
    root_run_id: str,
    *,
    progress,
    cancel_check,
    require_retained: bool = False,
) -> PrimaryHealthPartnersCapture:
    """Acquire, retain, resolve NPIs, and normalize the Primary Health Partners directory."""
    require(bool(re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id or "")), "acquisition_root_invalid")
    root = configured_root()
    lock = PTG2ArtifactStore(root).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire() is not None, "capture_active")
    try:
        run_dir = _directory(root / root_run_id)
        evidence_by_name, raw_sha256, origin_requests = await _load_or_fetch_evidence(
            run_dir / "wp_capture.json", require_retained=require_retained, cancel_check=cancel_check
        )
        profiles_by_slug, parse_summary = extract_directory_profiles(
            evidence_by_name["pages"], evidence_by_name["our_team"]
        )
        npi_by_slug, tiers_by_name = await _load_or_resolve_profile_npis(
            run_dir / "npi_resolution.json", directory, profiles_by_slug, cancel_check
        )
        ordered_resources, facts_by_name = _normalize_resolved_profiles(profiles_by_slug, npi_by_slug)
        proof = {
            "adapter_id": ADAPTER_ID,
            "source_id": SOURCE_ID,
            "coverage_mode": COVERAGE_MODE,
            "normalized_output_only": True,
            "origin_requests": origin_requests,
            "raw_sha256": raw_sha256,
            "capture_sha256": _digest(list(ordered_resources)),
            "profiles_npi_resolved": len(npi_by_slug),
            "npi_resolution_by_tier": tiers_by_name,
            **parse_summary,
            **facts_by_name,
        }
        await progress({f"{PREFIX}_{name}": metric for name, metric in facts_by_name.items()})
        return PrimaryHealthPartnersCapture(ordered_resources, proof)
    finally:
        lock.release()


class _ContractNamespace:
    """Expose the minimal contract attributes expected by health_system_directory_normalization.normalize."""

    URN = URN
    ORG_NAME = ORG_NAME
    RESOURCE_TYPES = RESOURCE_TYPES
    NETWORK_ORG_ID = NETWORK_ORG_ID
    NETWORK_NAME = NETWORK_NAME
    NETWORK_ALIASES = NETWORK_ALIASES
