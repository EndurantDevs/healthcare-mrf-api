# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture, reconcile and retain the bounded CarePlus individual directory."""

from __future__ import annotations

import asyncio
import hashlib
import os
import tempfile
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import aiohttp

from process.careplus_dental_directory_contract import (
    ADAPTER_ID,
    CAPTURE_FORMAT_VERSION,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    INDEX_URL,
    ORG_NAME,
    OWNER_ID,
    PRACTICE_SCOPE,
    PREFIX,
    PRODUCTS,
    PRODUCTS_URL,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    parse_index,
    parse_payer_clinic,
    parse_practice_roster,
    require,
    validate_product_scope,
    validated_url,
)
from process.careplus_dental_directory_contract import IS_FIRST_PARTY_OPERATOR as IS_FIRST_PARTY_OPERATOR
from process.careplus_dental_directory_normalization import (
    normalized_resources,
    npi_coverage_summary,
    resolve_npis,
    roster_evidence,
    validate_roster_alignment,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _atomic, _directory

_MAX_PAGE_BYTES = 2 * 1024 * 1024
_TRANSIENT_STATUSES = {500, 502, 503, 504}


def configured_root():
    """Use persistent per-source artifact storage for replay and diagnostics."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT")
    require(configured and Path(configured).is_absolute(), "artifact_root_required")
    root = Path(configured).resolve()
    require(
        root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()), "artifact_root_invalid"
    )
    return _directory(root / SOURCE_ID)


def _digest(value):
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _read_evidence(path, identity):
    envelope = strict_json(path.read_bytes())
    require(
        isinstance(envelope, dict)
        and envelope.get("identity") == identity
        and "payload" in envelope
        and envelope.get("sha256") == _digest(envelope["payload"]),
        "retained_evidence_invalid",
    )
    return envelope["payload"]


def _write_evidence(path, identity, payload):
    envelope_by_field = {"identity": identity, "payload": payload, "sha256": _digest(payload)}
    _atomic(path, canonical_json(envelope_by_field).encode("utf-8"), immutable=True)


async def _read_html(response):
    require(response.content_type in {"text/html", "application/xhtml+xml"}, "html_response_required")
    body = bytearray()
    async for chunk in response.content.iter_chunked(64 * 1024):
        body.extend(chunk)
        require(len(body) <= _MAX_PAGE_BYTES, "page_too_large")
    return body.decode("utf-8")


async def _fetch_page(session, url, cancel_check):
    """Fetch only allow-listed HTTPS without redirects, cookies or origin credentials."""
    validated_url(url)
    for attempt in range(3):
        await cancel_check()
        delay = 1 + attempt
        try:
            async with session.get(url, allow_redirects=False) as response:
                if response.status == 200:
                    return await _read_html(response)
                require(response.status not in {401, 403}, "publisher_access_denied")
                if response.status == 429:
                    delay = retry_delay(response.headers.get("Retry-After"))
                    require(delay <= 15 and attempt < 2, "publisher_rate_limited")
                else:
                    require(response.status in _TRANSIENT_STATUSES and attempt < 2, "http_failed")
        except (aiohttp.ClientError, TimeoutError) as error:
            if attempt == 2:
                raise ValueError(f"{PREFIX}_http_failed") from error
        await asyncio.sleep(delay)
    raise ValueError(f"{PREFIX}_http_failed")


async def fetch_snapshot(fetch):
    """Capture each payer clinic and its linked practice roster, never a generic practice search."""
    document_digest_by_url = {}
    semaphore = asyncio.Semaphore(3)

    async def read_document(url):
        """Fetch with bounded concurrency and record the digest of each document read."""
        async with semaphore:
            body = await fetch(url)
        document_digest_by_url[url] = hashlib.sha256(body.encode("utf-8")).hexdigest()
        return body

    async def capture_clinic(slug):
        """Read both rosters for this payer-listed clinic and its named practice location."""
        clinic = parse_payer_clinic(await read_document(f"{INDEX_URL}/{slug}"))
        practice_page = await read_document(f"{PRACTICE_SCOPE}/locations/{clinic['practice_slug']}")
        return {**clinic, "practice_roster": parse_practice_roster(practice_page)}

    clinics = parse_index(await read_document(INDEX_URL))
    validate_product_scope(await read_document(PRODUCTS_URL))
    async with asyncio.TaskGroup() as group:
        task_by_slug = {slug: group.create_task(capture_clinic(slug)) for slug in clinics}
    clinic_by_slug = {slug: task.result() for slug, task in task_by_slug.items()}
    require(
        len({clinic["practice_slug"] for clinic in clinic_by_slug.values()}) == len(clinics),
        "practice_clinic_links_duplicate",
    )
    return {
        "captured_at": datetime.now(UTC).isoformat(),
        "documents_by_url": document_digest_by_url,
        "clinics": clinic_by_slug,
    }


async def _download_snapshot(cancel_check):
    timeout = aiohttp.ClientTimeout(total=25, sock_connect=10)
    headers_by_name = {"Accept": "text/html", "User-Agent": "HealthPortaProviderDirectory/1.0"}
    async with aiohttp.ClientSession(
        timeout=timeout, headers=headers_by_name, cookie_jar=aiohttp.DummyCookieJar()
    ) as session:
        return await fetch_snapshot(lambda url: _fetch_page(session, url, cancel_check))


@dataclass(frozen=True)
class CompletedCarePlusCapture:
    """Bounded, validated rows ready for the ordinary prepared source writer."""

    resources: list
    proof: dict

    def iter_resources(self):
        """Read the immutable resource order expected by the candidate writer."""
        return iter(self.resources)


async def _report(progress, payload):
    if progress is not None:
        await progress(payload)


async def _qualify(directory, snapshot, progress, cancel_check):
    clinics = snapshot["clinics"]
    evidence = roster_evidence(clinics)
    await _report(
        progress,
        {
            "phase": "careplus_roster_crosscheck",
            "clinics": evidence["clinics"],
            "clinics_with_roster_conflict": evidence["clinics_with_roster_conflict"],
        },
    )
    await cancel_check()
    npi_by_profile, npi_diagnostics = await resolve_npis(directory, clinics, cancel_check)
    return {"roster": evidence, "identities": npi_diagnostics, "npi_by_profile": npi_by_profile}


def _finish_capture(snapshot, qualification, identity, retained):
    validate_roster_alignment(snapshot["clinics"])
    require(not qualification["identities"]["conflicts"], "npi_conflict")
    coverage_by_scope = npi_coverage_summary(snapshot["clinics"], qualification["npi_by_profile"])
    resources = normalized_resources(snapshot["clinics"], qualification["npi_by_profile"])
    resource_counts = Counter(resource["resourceType"] for resource in resources)
    require(resource_counts.keys() == set(RESOURCE_TYPES), "resource_families_incomplete")
    proof_by_field = {
        "adapter_id": ADAPTER_ID,
        "capture_format_version": CAPTURE_FORMAT_VERSION,
        "source_id": SOURCE_ID,
        "capture_id": identity,
        "coverage_mode": COVERAGE_MODE,
        "individual_products": list(PRODUCTS),
        "resource_counts": dict(resource_counts),
        "normalized_output_only": True,
        "retained_raw_reused": retained,
        "captured_at": snapshot["captured_at"],
        "source_documents": len(snapshot["documents_by_url"]),
        "raw_sha256": _digest(snapshot),
        "capture_sha256": _digest(resources),
        "roster": qualification["roster"],
        "npi_resolution_by_tier": qualification["identities"]["by_tier"],
        "clinician_profiles": coverage_by_scope["clinician_profiles"],
        "clinician_clinic_roles": coverage_by_scope["clinician_clinic_roles"],
        "unmatched_clinician_profiles": sorted(qualification["identities"]["unmatched"]),
    }
    return CompletedCarePlusCapture(resources, proof_by_field)


async def capture_careplus_dental_directory(
    directory, root_run_id, *, progress, cancel_check, require_retained, artifact_root=None
):
    """Hold one source lock and replay immutable evidence for retries of the same acquisition."""
    root = configured_root() if artifact_root is None else Path(artifact_root)
    require(isinstance(root_run_id, str) and 0 < len(root_run_id) <= 256, "capture_identity_invalid")
    identity = _digest([SOURCE_ID, ADAPTER_ID, CAPTURE_FORMAT_VERSION, root_run_id])
    raw = root / identity / "rosters.json"
    audit = raw.with_name("qualification.json")
    lock = PTG2ArtifactStore(root).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire(blocking=False), "capture_active")
    try:
        is_retained = raw.is_file()
        if is_retained:
            snapshot = _read_evidence(raw, identity)
        else:
            require(not require_retained, "retained_capture_required")
            snapshot = await _download_snapshot(cancel_check)
            _write_evidence(raw, identity, snapshot)
        qualification_identity = _digest([identity, _digest(snapshot)])
        if audit.is_file():
            qualification = _read_evidence(audit, qualification_identity)
        else:
            qualification = await _qualify(directory, snapshot, progress, cancel_check)
            _write_evidence(audit, qualification_identity, qualification)
        await _report(
            progress,
            {
                "phase": "careplus_qualification_evaluated",
                "clinics_with_roster_conflict": qualification["roster"]["clinics_with_roster_conflict"],
                "shared_clinician_clinic_pairs": qualification["roster"]["shared_clinician_clinic_pairs"],
                "npi_conflicts": len(qualification["identities"]["conflicts"]),
                "unmatched_clinician_profiles": len(qualification["identities"]["unmatched"]),
            },
        )
        await cancel_check()
        return _finish_capture(snapshot, qualification, identity, is_retained)
    finally:
        lock.release()
