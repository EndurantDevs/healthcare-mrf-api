# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Configuration parsing and mutable ingestion state for Florida MQA profile runs."""

from __future__ import annotations

import hashlib
import os
import uuid
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from .compat import florida_override
from .constants import (
    DEFAULT_FAILED_RUN_RETENTION_DAYS,
    DEFAULT_MAX_QUARANTINED_ROW_RATIO,
    DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE,
    DEFAULT_MIN_FIRST_PUBLISH_PROVIDERS,
    DEFAULT_MIN_PUBLISH_RATIO,
    FL_MQA_SOURCE_KEY,
    PROFILE_SCHEMA_VERSION,
    SOURCE_RECORD_IDENTITY_VERSION,
)
from .guards import _partial_publish_reasons
from .parsing import _utcnow
from .retention import _artifact_root
from .source_catalog import FLORIDA_SOURCES, _ordered_source_keys

_REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class FloridaImportConfig:
    """Validated runtime options and thresholds for one Florida MQA import attempt."""

    email: str = field(repr=False)
    password: str = field(repr=False)
    selected_keys: tuple[str, ...]
    partial_publish_reasons: list[str]
    is_publish_enabled: bool
    max_providers: int | None
    only_matched: bool
    publish_partial: bool
    allow_volume_drop: bool
    min_first_publish_providers: int
    min_publish_ratio: float
    failed_retention_days: int
    max_quarantined_rows: int
    max_quarantined_ratio: float
    run_id: str
    control_run_id: str | None
    started_at: datetime
    root: Path
    run_root: Path
    should_manage_db: bool
    control_context: dict[str, Any] | None = field(repr=False)


@dataclass
class FloridaImportState:
    """Mutable per-run accumulation buffers and counters during source ingestion."""

    run_row_by_key: dict[str, Any]
    artifacts_by_key: dict[str, dict[str, Any]] = field(default_factory=dict)
    license_index: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    master_identities_by_key: dict[tuple[str, str], tuple[int | None, str, str]] = field(default_factory=dict)
    discovered_profession_details: dict[str, set[tuple[str, str]]] = field(default_factory=lambda: defaultdict(set))
    source_records: list[dict[str, Any]] = field(default_factory=list)
    facts: list[dict[str, Any]] = field(default_factory=list)
    source_record_count: int = 0
    fact_count: int = 0
    matched_record_count: int = 0
    non_projectable_record_count: int = 0
    selected_count: int = 0
    source_metrics_by_key: dict[str, dict[str, Any]] = field(default_factory=dict)

    def record_ingested_row(
        self,
        source_key: str,
        fact_delta: int,
        is_deterministic: bool,
        is_non_projectable: bool,
    ) -> None:
        """Increment physical run and per-source counters for one retained row."""
        self.source_record_count += 1
        self.fact_count += fact_delta
        self.matched_record_count += is_deterministic
        source_metric_by_key = self.source_metrics_by_key[source_key]
        if is_non_projectable:
            self.non_projectable_record_count += 1
            source_metric_by_key["non_projectable_records"] += 1
        source_metric_by_key["facts"] += fact_delta
        source_metric_by_key["matched"] += is_deterministic

    def physical_metrics_snapshot(self) -> dict[str, Any]:
        """Return the current physical-input metrics dictionary for run persistence."""
        return {
            "artifacts": len(self.artifacts_by_key),
            "counter_semantics": "physical_input",
            "source_records": self.source_record_count,
            "facts": self.fact_count,
            "matched_records": self.matched_record_count,
            "non_projectable_records": self.non_projectable_record_count,
            "physical_source_records": self.source_record_count,
            "physical_facts": self.fact_count,
            "physical_matched_records": self.matched_record_count,
            "physical_non_projectable_records": self.non_projectable_record_count,
            "source_metrics": self.source_metrics_by_key,
        }


def _read_numeric_thresholds() -> tuple[int, float, int, int, float]:
    min_first_publish_providers = int(
        os.getenv(
            "HLTHPRT_FL_MQA_MIN_FIRST_PUBLISH_PROVIDERS",
            str(florida_override("DEFAULT_MIN_FIRST_PUBLISH_PROVIDERS", DEFAULT_MIN_FIRST_PUBLISH_PROVIDERS)),
        )
    )
    min_publish_ratio = float(
        os.getenv(
            "HLTHPRT_FL_MQA_MIN_PUBLISH_RATIO",
            str(florida_override("DEFAULT_MIN_PUBLISH_RATIO", DEFAULT_MIN_PUBLISH_RATIO)),
        )
    )
    failed_retention_days = int(
        os.getenv(
            "HLTHPRT_FL_MQA_FAILED_RUN_RETENTION_DAYS",
            str(florida_override("DEFAULT_FAILED_RUN_RETENTION_DAYS", DEFAULT_FAILED_RUN_RETENTION_DAYS)),
        )
    )
    max_quarantined_rows = int(
        os.getenv(
            "HLTHPRT_FL_MQA_MAX_QUARANTINED_ROWS_PER_SOURCE",
            str(florida_override("DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE", DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE)),
        )
    )
    max_quarantined_ratio = float(
        os.getenv(
            "HLTHPRT_FL_MQA_MAX_QUARANTINED_ROW_RATIO",
            str(florida_override("DEFAULT_MAX_QUARANTINED_ROW_RATIO", DEFAULT_MAX_QUARANTINED_ROW_RATIO)),
        )
    )
    if min_first_publish_providers < 1:
        raise ValueError("HLTHPRT_FL_MQA_MIN_FIRST_PUBLISH_PROVIDERS must be at least 1")
    if not 0 < min_publish_ratio <= 1:
        raise ValueError("HLTHPRT_FL_MQA_MIN_PUBLISH_RATIO must be in (0, 1]")
    if failed_retention_days < 0:
        raise ValueError("HLTHPRT_FL_MQA_FAILED_RUN_RETENTION_DAYS must be non-negative")
    if max_quarantined_rows < 0:
        raise ValueError("HLTHPRT_FL_MQA_MAX_QUARANTINED_ROWS_PER_SOURCE must be non-negative")
    if not 0 <= max_quarantined_ratio <= 1:
        raise ValueError("HLTHPRT_FL_MQA_MAX_QUARANTINED_ROW_RATIO must be in [0, 1]")
    return (
        min_first_publish_providers,
        min_publish_ratio,
        failed_retention_days,
        max_quarantined_rows,
        max_quarantined_ratio,
    )


def _parse_import_config(
    *,
    source_keys: Iterable[str],
    max_providers: int | None,
    only_matched: bool,
    publish_partial: bool,
    allow_volume_drop: bool,
    artifact_root: Path | None,
    control_run_id: str | None,
    execution_options: Mapping[str, Any],
) -> FloridaImportConfig:
    if set(execution_options) - {"manage_db", "control_context"}:
        raise TypeError("unsupported Florida execution option")
    dotenv_loader = florida_override("load_dotenv", load_dotenv)
    dotenv_loader(_REPO_ROOT / ".env")
    email = (os.getenv("HLTHPRT_FL_MQA_USERNAME") or "").strip()
    password = os.getenv("HLTHPRT_FL_MQA_PASSWORD", "")
    if not email or not password:
        raise RuntimeError("HLTHPRT_FL_MQA_USERNAME and HLTHPRT_FL_MQA_PASSWORD are required")
    selected_keys = florida_override("_ordered_source_keys", _ordered_source_keys)(source_keys)
    sources_by_key = florida_override("FLORIDA_SOURCES", FLORIDA_SOURCES)
    unknown = sorted(set(selected_keys) - sources_by_key.keys())
    if unknown:
        raise ValueError(f"unknown Florida MQA sources: {', '.join(unknown)}")
    partial_reasons = florida_override("_partial_publish_reasons", _partial_publish_reasons)(
        selected_keys, max_providers
    )
    thresholds = _read_numeric_thresholds()
    run_id = (
        hashlib.sha256(f"florida-mqa-control:{control_run_id}".encode()).hexdigest()
        if control_run_id
        else uuid.uuid4().hex
    )
    root = artifact_root or florida_override("_artifact_root", _artifact_root)()
    return FloridaImportConfig(
        email=email,
        password=password,
        selected_keys=selected_keys,
        partial_publish_reasons=partial_reasons,
        is_publish_enabled=not partial_reasons or publish_partial,
        max_providers=max_providers,
        only_matched=only_matched,
        publish_partial=publish_partial,
        allow_volume_drop=allow_volume_drop,
        min_first_publish_providers=thresholds[0],
        min_publish_ratio=thresholds[1],
        failed_retention_days=thresholds[2],
        max_quarantined_rows=thresholds[3],
        max_quarantined_ratio=thresholds[4],
        run_id=run_id,
        control_run_id=control_run_id,
        started_at=florida_override("_utcnow", _utcnow)(),
        root=root,
        run_root=root / run_id,
        should_manage_db=bool(execution_options.get("manage_db", True)),
        control_context=execution_options.get("control_context"),
    )


def _build_initial_run_row(config: FloridaImportConfig, startup_retention: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "run_id": config.run_id,
        "source_key": FL_MQA_SOURCE_KEY,
        "jurisdiction": "FL",
        "schema_version": PROFILE_SCHEMA_VERSION,
        "status": "running",
        "source_manifest": {
            "sources": list(config.selected_keys),
            "source_record_identity_version": SOURCE_RECORD_IDENTITY_VERSION,
            "control_run_id": config.control_run_id,
            "publish_partial": config.publish_partial,
            "allow_volume_drop": config.allow_volume_drop,
            "partial_publish_reasons": config.partial_publish_reasons,
            "publication_guard": {
                "min_first_publish_providers": config.min_first_publish_providers,
                "min_publish_ratio": config.min_publish_ratio,
            },
            "retention": {
                "published_audit_generations": ["live", "old"],
                "failed_run_days": config.failed_retention_days,
                "startup_maintenance_status": startup_retention.get("status"),
            },
        },
        "metrics": {},
        "error": None,
        "started_at": config.started_at,
        "finished_at": None,
    }
