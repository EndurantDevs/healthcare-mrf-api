# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Decomposed provider-quality ingestion, materialization, and finalization modules."""

from __future__ import annotations

from process.provider_quality_parts.materialization.compat import facade_logger as facade_logger
from process.provider_quality_parts.materialization.compat import provider_quality_facade as provider_quality_facade
from process.provider_quality_parts.materialization.finalize_pipeline import (
    provider_quality_finalize as provider_quality_finalize,
)
from process.provider_quality_parts.materialization.legacy_sql import (
    _materialize_quality_rows as _materialize_quality_rows,
)
from process.provider_quality_parts.materialization.legacy_sql import (
    _materialize_quality_rows_cohort as _materialize_quality_rows_cohort,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _materialize_quality_rows_sharded as _materialize_quality_rows_sharded,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    provider_quality_process_chunk as provider_quality_process_chunk,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    provider_quality_start as provider_quality_start,
)

__all__ = [
    "_materialize_quality_rows",
    "_materialize_quality_rows_cohort",
    "_materialize_quality_rows_sharded",
    "facade_logger",
    "provider_quality_facade",
    "provider_quality_finalize",
    "provider_quality_process_chunk",
    "provider_quality_start",
]
