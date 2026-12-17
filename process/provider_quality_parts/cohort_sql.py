# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Facade exporting provider-quality v3.0 SQL builders."""

from __future__ import annotations

from process.provider_quality_parts.cohort_sql_features import (
    _cohort_sql_deduplicate_qpp,
    _cohort_sql_phase_1_build_features,
    _cohort_sql_phase_2_lsh_shard,
    _cohort_sql_phase_3_procedure_bucket,
    _valid_qpp_quality_sql,
)
from process.provider_quality_parts.cohort_sql_scoring import (
    _cohort_sql_phase_5_measure_shard,
    _cohort_sql_phase_6_domain_shard,
    _cohort_sql_phase_7_score_shard,
    _cohort_sql_shard_delete,
)
from process.provider_quality_parts.cohort_sql_targets import (
    _cohort_sql_phase_4_peer_targets,
    _precompute_peer_estimates_sql,
)

__all__ = [
    "_cohort_sql_deduplicate_qpp",
    "_cohort_sql_phase_1_build_features",
    "_cohort_sql_phase_2_lsh_shard",
    "_cohort_sql_phase_3_procedure_bucket",
    "_cohort_sql_phase_4_peer_targets",
    "_cohort_sql_phase_5_measure_shard",
    "_cohort_sql_phase_6_domain_shard",
    "_cohort_sql_phase_7_score_shard",
    "_cohort_sql_shard_delete",
    "_precompute_peer_estimates_sql",
    "_valid_qpp_quality_sql",
]
