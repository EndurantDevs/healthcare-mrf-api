# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""AllCare Health public Plan-Net FHIR Provider Directory helpers."""

from __future__ import annotations

import copy
import json
import urllib.parse
from datetime import datetime
from typing import Any

ENTRY_ID = "allcare"
SOURCE_ID = "pdfhir_436dec0c91cc6607ce2d7e5d"
API_BASE = "https://interop-cco.api.allcarehealth.com"
DOC_URL = "https://devportal.allcarehealth.com/developer/docs/provider-directory-api"

# Endpoint search requires an organization parameter, so the collection is not enumerable.
RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
)
PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 60

EDGE_FETCH_FAILED_ERROR = "allcare_page_edge_fetch_failed"
# Only pairs are seen upstream; three or more copies across a page edge would lose values, so they fail closed.
EDGE_REPEAT_RUN_ERROR = "allcare_page_edge_repeat_run_unsupported"


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical AllCare Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _json_key(element: Any) -> str:
    return json.dumps(element, sort_keys=True, separators=(",", ":"))


def _meta_without_last_updated(meta: Any) -> Any:
    return {key: value for key, value in meta.items() if key != "lastUpdated"} if isinstance(meta, dict) else meta


def _last_updated_instant(meta: Any) -> datetime | None:
    """Parse meta.lastUpdated; None unless it is a timezone-aware instant, so offsets compare chronologically."""
    try:
        instant = datetime.fromisoformat(meta["lastUpdated"])
    except KeyError, TypeError, ValueError:
        return None
    return instant if instant.tzinfo is not None else None


def merge_resources(first: dict[str, Any], second: dict[str, Any]) -> dict[str, Any] | None:
    """Union the list fields of two same-id resources; None when any other field or non-lastUpdated meta disagrees."""
    merged = copy.deepcopy(first)
    for field_name in set(first) | set(second):
        first_value, second_value = first.get(field_name), second.get(field_name)
        if field_name == "meta":
            if _json_key(_meta_without_last_updated(first_value)) != _json_key(
                _meta_without_last_updated(second_value)
            ):
                return None
            continue
        if _json_key(first_value) == _json_key(second_value):
            continue
        first_list = [] if first_value is None else first_value
        second_list = [] if second_value is None else second_value
        if not isinstance(first_list, list) or not isinstance(second_list, list):
            return None
        seen_keys = {_json_key(element) for element in first_list}
        merged[field_name] = list(first_list) + [
            copy.deepcopy(element) for element in second_list if _json_key(element) not in seen_keys
        ]
    first_instant, second_instant = _last_updated_instant(first.get("meta")), _last_updated_instant(second.get("meta"))
    if second_instant is not None and (first_instant is None or second_instant > first_instant):
        merged["meta"] = copy.deepcopy(second.get("meta"))
    return merged


def merge_duplicate_entries(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fold entries that repeat an id into the first one; leave unmergeable repeats for the conflict check."""
    merged_entries: list[dict[str, Any]] = []
    index_by_id: dict[str, int] = {}
    for entry in entries:
        resource_id = entry["resource"].get("id")
        position = index_by_id.get(resource_id)
        merged = (
            merge_resources(merged_entries[position]["resource"], entry["resource"]) if position is not None else None
        )
        if merged is None:
            index_by_id.setdefault(resource_id, len(merged_entries))
            merged_entries.append(entry)
            continue
        merged_entries[position] = {**merged_entries[position], "resource": merged}
    return merged_entries


def _query_int(page_url: str, name: str, default: int) -> int:
    values = urllib.parse.parse_qs(urllib.parse.urlsplit(page_url).query).get(name) or []
    return int(values[0]) if values and values[0].isdigit() else default


async def _edge_resource(directory: Any, source_record: dict[str, Any], page_url: str, offset: int) -> dict[str, Any]:
    """Read the single collection row at one offset next to a page edge."""
    url = directory._url_with_replaced_query_item(page_url, "_offset", str(offset))
    url = directory._url_with_replaced_query_item(url, "_count", "1")
    status_code, payload, error, _elapsed = await directory._fetch_source_json(
        source_record, url, timeout=REQUEST_TIMEOUT_SECONDS
    )
    edge_entries = directory._bundle_entries(payload) if status_code == 200 and not error else []
    if len(edge_entries) != 1:
        raise RuntimeError(EDGE_FETCH_FAILED_ERROR)
    return edge_entries[0]["resource"]


async def page_entries(directory, source_record, response_payload, page_url):
    """Merge same-id repeats, including a pair split by an offset page edge.

    The upstream lists a repeated id on adjacent rows. The page holding the first row of a split pair merges the
    next page's first row into it, and the next page drops that row. A longer run across an edge fails the page.
    """
    raw_entries = directory._bundle_entries(response_payload)
    if not raw_entries:
        return raw_entries
    entries = merge_duplicate_entries(raw_entries)
    offset = _query_int(page_url, "_offset", 0)
    raw_ids = [entry["resource"].get("id") for entry in raw_entries]
    carried_id = None
    if offset > 0 and (await _edge_resource(directory, source_record, page_url, offset - 1)).get("id") == raw_ids[0]:
        if raw_ids.count(raw_ids[0]) > 1:
            raise RuntimeError(EDGE_REPEAT_RUN_ERROR)
        carried_id = raw_ids[0]
        entries = [entry for entry in entries if entry["resource"].get("id") != carried_id]
    if directory._next_link(response_payload):
        next_resource = await _edge_resource(directory, source_record, page_url, offset + len(raw_entries))
        if next_resource.get("id") == raw_ids[-1]:
            if raw_ids[-1] == carried_id:
                raise RuntimeError(EDGE_REPEAT_RUN_ERROR)
            entries = merge_duplicate_entries([*entries, {"resource": next_resource}])
    return entries
