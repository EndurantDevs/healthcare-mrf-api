# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Small value projections shared by Provider Directory catalog outcomes."""

from __future__ import annotations

from typing import Any

from api import provider_directory_source_outcomes as outcomes
from process.import_status_events import isoformat_utc


def canonical_identity_text(value: Any, *, limit: int) -> str | None:
    """Return an already-canonical bounded identity or explicit null."""

    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or text != value or len(text) > limit:
        return None
    return text


def catalog_source_id_groups(
    catalog_items: list[dict[str, Any]],
) -> set[tuple[str, ...]]:
    """Return exact nonempty source groups from public catalog entries."""

    return {
        source_ids
        for catalog_entry in catalog_items
        if (source_ids := outcomes._normalized_text_tuple(catalog_entry.get("source_ids"))) is not None
    }


def current_outcome_summary(
    dataset: outcomes._CurrentPublishedDataset,
) -> dict[str, Any]:
    """Expose the published incumbent plus its authoritative lineage identity."""

    summary_by_field = {
        **outcomes._outcome_summary(dataset),
        "endpoint_id": dataset.endpoint_id,
        "acquisition_root_run_id": dataset.acquisition_root_run_id,
        "dataset_hash": dataset.dataset_hash,
    }
    if dataset.last_probed_at is not None:
        if dataset.published_at is not None:
            summary_by_field["last_updated_at"] = isoformat_utc(dataset.published_at)
            latest_check = max(dataset.published_at, dataset.last_probed_at)
        else:
            latest_check = dataset.last_probed_at
        summary_by_field["last_update_check_at"] = isoformat_utc(latest_check)
    return summary_by_field
