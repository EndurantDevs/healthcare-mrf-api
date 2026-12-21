# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Acquire and retain Illinois Socrata physician roster rows and optional IDFPR profile tabs."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import aiohttp

from process.illinois_profile_roster import PHYSICIAN_DESCRIPTION, SOURCE_KEY, parse_roster
from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile_acquisition import encoded_json, write_new_json

logger = logging.getLogger(__name__)

ROSTER_URL = "https://data.illinois.gov/resource/pzzh-kp68.csv"
PROFILE_START_URL = "https://idfprapps.illinois.gov/applications/professionprofile/default.aspx"
PROFILE_DETAIL_URL = "https://idfprapps.illinois.gov/Applications/ProfessionProfile/ProfileDetails.aspx"
REQUEST_INTERVAL_SECONDS = 0.1
TAB_FETCH_MAX_ATTEMPTS = 3
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429})


class _TransientTabFetchError(RuntimeError):
    """Signal a retryable HTTP failure during IDFPR profile tab acquisition."""


def _is_transient_http_status(status: int) -> bool:
    return status in _TRANSIENT_HTTP_STATUSES or status >= 500


MAX_ROSTER_BYTES = 128 * 1024 * 1024
MAX_HTML_BYTES = 1_000_000
_HIDDEN_INPUT_RE = re.compile(r'<input[^>]+name="([^"]+)"[^>]*value="([^"]*)"')
_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; HealthPortaPublicProfileImporter/1.0)"}


def roster_query_url(*, active_only: bool = True) -> str:
    """Build the official Socrata query URL for Illinois individual physicians."""
    where_parts = [
        "license_type='MEDICAL BOARD'",
        f"description='{PHYSICIAN_DESCRIPTION}'",
        "business='N'",
    ]
    if active_only:
        where_parts.append("license_status='ACTIVE'")
    query = urlencode({"$where": " AND ".join(where_parts), "$limit": "200000"})
    return f"{ROSTER_URL}?{query}"


async def acquire_roster(
    directory: Path,
    *,
    run_id: str,
    artifact_id: str,
    active_only: bool = True,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Download, retain, and parse the Socrata Illinois physician licensing roster."""
    _reject_symlinks(directory)
    url = roster_query_url(active_only=active_only)
    timeout = aiohttp.ClientTimeout(total=180, connect=30, sock_read=60)
    async with aiohttp.ClientSession(timeout=timeout, headers=_HEADERS) as session:
        async with session.get(url) as response:
            if response.status != 200:
                raise RuntimeError(f"illinois_roster_http_failure:{response.status}")
            raw_bytes = await response.read()
    if not raw_bytes or len(raw_bytes) > MAX_ROSTER_BYTES:
        raise RuntimeError("illinois_roster_size_invalid")
    downloaded_at = datetime.now(timezone.utc).isoformat()
    content_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    roster_csv_path = directory / "roster.csv"
    _reject_symlinks(roster_csv_path)
    roster_csv_path.write_bytes(raw_bytes)
    reader = csv.DictReader(io.StringIO(raw_bytes.decode("utf-8-sig")))
    roster_rows = [dict(csv_row) for csv_row in reader]
    evidence_by_field = {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": url,
        "downloaded_at": downloaded_at,
        "content_sha256": content_sha256,
    }
    parsed = parse_roster(roster_rows, evidence=evidence_by_field)
    write_new_json(directory / "roster_meta.json", {"evidence": evidence_by_field, "input_row_count": len(roster_rows)})
    return parsed, evidence_by_field


def _hidden_fields(html: str) -> dict[str, str]:
    return {name: value for name, value in _HIDDEN_INPUT_RE.findall(html) if name.startswith("__")}


def _result_select_args(search_html: str) -> list[str]:
    return re.findall(
        r"__doPostBack\('ctl00\$ctl00\$MainContent\$MainContentContainer\$gvwProfiles','(Select\$[0-9]+)'\)",
        search_html,
    )


async def _fetch_secondary_tabs(
    session: aiohttp.ClientSession,
    detail_url: str,
    tab1_html: str,
) -> dict[str, tuple[str, str]]:
    captured_by_tab: dict[str, tuple[str, str]] = {"tab1": (tab1_html, datetime.now(timezone.utc).isoformat())}
    current_html = tab1_html
    current_url = detail_url
    for tab_key, tab_arg in (("tab3", "3"), ("tab4", "4")):
        tab_form = _hidden_fields(current_html)
        tab_form["__EVENTTARGET"] = "ctl00$ctl00$MainContent$MainContentContainer$ProfileMenu"
        tab_form["__EVENTARGUMENT"] = tab_arg
        async with session.post(current_url, data=tab_form, allow_redirects=True) as tab_resp:
            if tab_resp.status != 200:
                if _is_transient_http_status(tab_resp.status):
                    raise _TransientTabFetchError(f"illinois_profile_tab_{tab_key}_http_{tab_resp.status}")
                continue
            current_url = str(tab_resp.url)
            current_html = await tab_resp.text(errors="replace")
            captured_by_tab[tab_key] = (current_html, datetime.now(timezone.utc).isoformat())
    return captured_by_tab


async def _fetch_provider_tabs_once(
    session: aiohttp.ClientSession,
    *,
    first_name: str,
    last_name: str,
    city: str,
    target_display_name: str,
    target_issue_date_mdy: str,
) -> dict[str, tuple[str, str]] | None:
    cookie_jar = getattr(session, "cookie_jar", None)
    if cookie_jar is not None:
        cookie_jar.clear()
    async with session.get(PROFILE_START_URL, allow_redirects=True) as start_resp:
        if start_resp.status != 200:
            if _is_transient_http_status(start_resp.status):
                raise _TransientTabFetchError(f"illinois_profile_start_http_{start_resp.status}")
            return None
        search_url, start_html = str(start_resp.url), await start_resp.text(errors="replace")
    form = _hidden_fields(start_html)
    form["ctl00$ctl00$MainContent$MainContentContainer$LastName"] = last_name
    form["ctl00$ctl00$MainContent$MainContentContainer$FirstName"] = first_name
    if city:
        form["ctl00$ctl00$MainContent$MainContentContainer$City"] = city
    form["ctl00$ctl00$MainContent$MainContentContainer$Search"] = "Search"
    async with session.post(search_url, data=form, allow_redirects=True) as res_resp:
        if res_resp.status != 200:
            if _is_transient_http_status(res_resp.status):
                raise _TransientTabFetchError(f"illinois_profile_search_http_{res_resp.status}")
            return None
        results_url, results_html = str(res_resp.url), await res_resp.text(errors="replace")
    select_args = _result_select_args(results_html)
    if not select_args or len(select_args) > 5:
        return None
    target_name_fold = " ".join(target_display_name.split()).casefold()
    for select_arg in select_args:
        select_form = _hidden_fields(results_html)
        select_form["__EVENTTARGET"] = "ctl00$ctl00$MainContent$MainContentContainer$gvwProfiles"
        select_form["__EVENTARGUMENT"] = select_arg
        async with session.post(results_url, data=select_form, allow_redirects=True) as tab1_resp:
            if tab1_resp.status != 200:
                if _is_transient_http_status(tab1_resp.status):
                    raise _TransientTabFetchError(f"illinois_profile_select_http_{tab1_resp.status}")
                continue
            detail_url, tab1_html = str(tab1_resp.url), await tab1_resp.text(errors="replace")
        if target_issue_date_mdy not in tab1_html or target_name_fold not in " ".join(tab1_html.split()).casefold():
            continue
        return await _fetch_secondary_tabs(session, detail_url, tab1_html)
    return None


async def _fetch_provider_tabs_with_retry(
    session: aiohttp.ClientSession,
    *,
    first_name: str,
    last_name: str,
    city: str,
    target_display_name: str,
    target_issue_date_mdy: str,
) -> dict[str, tuple[str, str]] | None:
    for attempt in range(1, TAB_FETCH_MAX_ATTEMPTS + 1):
        try:
            return await _fetch_provider_tabs_once(
                session,
                first_name=first_name,
                last_name=last_name,
                city=city,
                target_display_name=target_display_name,
                target_issue_date_mdy=target_issue_date_mdy,
            )
        except (aiohttp.ClientError, TimeoutError, _TransientTabFetchError) as exc:
            if attempt >= TAB_FETCH_MAX_ATTEMPTS:
                logger.warning(
                    "Illinois profile tab fetch failed after %d attempts: %s",
                    attempt,
                    type(exc).__name__,
                )
                return None
            await asyncio.sleep(0.5 * attempt)
    return None


async def acquire_provider_tabs(
    session: aiohttp.ClientSession,
    destination: Path,
    *,
    license_number: str,
    raw_roster_row: dict[str, Any],
    display_name: str,
    run_id: str,
    artifact_id: str,
    row_number: int,
) -> dict[str, tuple[str, dict[str, Any]]]:
    """Acquire and retain Tab 1, Tab 3, and Tab 4 HTML for one active Illinois physician."""
    first_name = str(raw_roster_row.get("first_name") or "").strip()
    last_name = str(raw_roster_row.get("last_name") or "").strip()
    city = str(raw_roster_row.get("city") or "").strip()
    issue_date_mdy = str(raw_roster_row.get("original_issue_date") or "").strip()
    captured = await _fetch_provider_tabs_with_retry(
        session,
        first_name=first_name,
        last_name=last_name,
        city=city,
        target_display_name=display_name,
        target_issue_date_mdy=issue_date_mdy,
    )
    if not captured and (city or len(first_name.split()) > 1):
        first_token = first_name.split()[0] if first_name else ""
        captured = await _fetch_provider_tabs_with_retry(
            session,
            first_name=first_token,
            last_name=last_name,
            city="",
            target_display_name=display_name,
            target_issue_date_mdy=issue_date_mdy,
        )
    await asyncio.sleep(REQUEST_INTERVAL_SECONDS)
    if not captured:
        return {}
    destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    result_by_tab: dict[str, tuple[str, dict[str, Any]]] = {}
    for tab_key, (html, downloaded_at) in captured.items():
        if len(html.encode("utf-8")) > MAX_HTML_BYTES:
            continue
        sha = hashlib.sha256(html.encode("utf-8")).hexdigest()
        evidence_by_field = {
            "run_id": run_id,
            "artifact_id": artifact_id,
            "source_url": PROFILE_DETAIL_URL,
            "downloaded_at": downloaded_at,
            "content_sha256": sha,
            "row_number": row_number,
        }
        write_new_json(
            destination / f"{tab_key}.json",
            {"license_number": license_number, "evidence": evidence_by_field, "html": html},
        )
        result_by_tab[tab_key] = (html, evidence_by_field)
    return result_by_tab


def load_retained_tabs(directory: Path) -> dict[str, tuple[str, dict[str, Any]]]:
    """Load previously retained tab captures from a resume run directory."""
    result_by_tab: dict[str, tuple[str, dict[str, Any]]] = {}
    if not directory.is_dir():
        return result_by_tab
    for tab_key in ("tab1", "tab3", "tab4"):
        tab_path = directory / f"{tab_key}.json"
        if not tab_path.is_file():
            continue
        payload = json.loads(tab_path.read_bytes())
        html = payload.get("html")
        evidence = payload.get("evidence")
        if (
            isinstance(html, str)
            and isinstance(evidence, dict)
            and evidence.get("content_sha256") == hashlib.sha256(html.encode("utf-8")).hexdigest()
        ):
            result_by_tab[tab_key] = (html, evidence)
    return result_by_tab


def artifact_payload(
    *,
    run_id: str,
    source_manifest: dict[str, Any],
    roster_evidence: dict[str, Any],
    metrics: dict[str, Any],
) -> dict[str, Any]:
    """Build the ProviderProfileArtifact row for one Illinois IDFPR import run."""
    bundle_by_field = {
        "schema_version": source_manifest.get("schema_version") or "il-idfpr-profile/v1",
        "run_id": run_id,
        "source_manifest": source_manifest,
        "roster_evidence": roster_evidence,
        "acquisition": metrics,
    }
    encoded = encoded_json(bundle_by_field)
    return {
        "artifact_id": hashlib.sha256(encoded_json([run_id, SOURCE_KEY])).hexdigest(),
        "run_id": run_id,
        "source_key": SOURCE_KEY,
        "file_name": "manifest.json",
        "source_url": roster_evidence["source_url"],
        "category": "profile",
        "content_sha256": hashlib.sha256(encoded).hexdigest(),
        "content_bytes": len(encoded),
        "header": None,
        "downloaded_at": datetime.now(timezone.utc).replace(tzinfo=None),
        "metadata_json": bundle_by_field,
    }
