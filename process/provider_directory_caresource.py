# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CareSource public FHIR Provider Directory normalization."""

from __future__ import annotations

import urllib.parse
from typing import Any

from process import provider_directory_priority_health as priority_health

SOURCE_ID = "pdfhir_b627b38e07cae99151baa4b7"
# CareSource refuses count requests (403) but still serves every page.
COUNT_REFUSED = "http_403"


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Count newpatients.fromNetwork as network membership: the publisher names role networks nowhere else."""
    if source_id != SOURCE_ID or resource.get("resourceType") != "PractitionerRole":
        return resource, resource_url
    # shortcut: only relative Organization references are promoted, extend when the publisher sends absolute ones.
    return priority_health.promote_new_patient_networks(resource), resource_url


def census_url(start_url: str) -> str:
    """Return the count request for a collection: the start URL without paging controls, with _summary=count."""
    parsed = urllib.parse.urlsplit(start_url)
    removed_names = {
        "_count",
        "_page",
        "_searchid",
        "_summary",
        "_total",
    }
    query_items = [
        (name, value)
        for name, value in urllib.parse.parse_qsl(
            parsed.query,
            keep_blank_values=True,
        )
        if name.lower() not in removed_names
    ]
    query_items.append(("_summary", "count"))
    return urllib.parse.urlunsplit(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            urllib.parse.urlencode(query_items, doseq=True),
            parsed.fragment,
        )
    )


def is_count_refused(proof_by_field: dict[str, Any]) -> bool:
    """A proof without a count rests only on the last page and on unique resource ids."""
    return proof_by_field.get("count_refused") == COUNT_REFUSED and "pre_count" not in proof_by_field


def proof_failure(proof_by_field: dict[str, Any]) -> str | None:
    """Return why a finished scan is not complete, or None; a count-refused proof needs only unique ids."""
    rows_processed = proof_by_field["processed_rows"]
    unique_candidate_rows = proof_by_field["unique_candidate_rows"]
    if is_count_refused(proof_by_field):
        return None if rows_processed == unique_candidate_rows else "duplicate_resource_ids"
    pre_count = proof_by_field["pre_count"]
    post_count = proof_by_field["post_count"]
    if post_count != pre_count:
        return "census_drift"
    if rows_processed < pre_count:
        return "cursor_loss"
    if rows_processed != unique_candidate_rows:
        return "duplicate_resource_ids"
    if rows_processed != pre_count:
        return "processed_count_mismatch"
    # The equality checks above also prove the candidate count.
    # No independent candidate-count branch remains reachable here.
    return None
