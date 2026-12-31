# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Mutable run state shared across entity-address materialization pipeline phases."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class ReplacementStagePlan:
    """Outputs produced by composing a partial Provider Directory replacement heap."""

    replacement_stage_table: str
    use_logged_replacement: bool


@dataclass
class PipelineRunState:
    """State accumulated across the ordered phases of ``process_entity_address_unified_data``."""

    ctx: dict[str, Any]
    task: dict[str, Any]
    context: dict[str, Any]
    run_id: str
    test_mode: bool
    should_reuse_stage: bool
    should_reuse_raw_stage: bool
    should_keep_raw_stage: bool
    refresh_mode: str
    is_partial_provider_directory_refresh: bool
    partial_source_refresh: bool
    provider_directory_partial_scope: str | None
    provider_directory_source_ids: list[str]
    provider_directory_run_id: str | None
    provider_directory_dataset_id: str | None
    provider_directory_source_batch_size: int
    provider_directory_scope_sources: list[str] = field(default_factory=list)
    should_aggregate_source_record_ids: bool = True
    serving_only_refresh: bool = False
    import_date: str = ""
    db_schema: str = ""
    stage_cls: Any = None
    stage_table: str = ""
    available_relation_map: dict[str, bool] = field(default_factory=dict)
    alias_base_address_version: str = ""
    test_limit_per_source: int | None = None
    is_bounded_run: bool = False
    has_compatibility_data: bool = False
    directory: Any = None
    editions: tuple[Any, ...] = ()
    provider_directory_source_batches: list[list[str]] = field(default_factory=list)
    is_address_canon_available: bool = True
    source_selects: list[str] = field(default_factory=list)
    affected_group_table: str | None = None
    support_stage_class_map: dict[Any, Any] = field(default_factory=dict)
    should_build_network_bridge: bool = True
    should_use_chunked_load: bool = True
    raw_table: str | None = None
    include_inline_source_evidence: bool = False
    support_counts_by_kind: dict[str, int] = field(default_factory=dict)
