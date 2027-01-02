# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pharmacy report SQL builders, normalization helpers, and context loaders."""

from __future__ import annotations

from api.reports.chain_sql import (
    CHAIN_NAME_TEMPLATE,
    CHAIN_RULES,
    build_chain_summary_sql,
    canonical_chain,
    chain_case_sql,
    extract_name_like_filters,
    is_match_all_name_filters,
    name_like_clauses,
    pharmacy_chain_summary_methodology,
    query_chain_summary,
)
from api.reports.market_sql import (
    MARKET_FLOAT_METRICS,
    MARKET_INTEGER_METRICS,
    MarketSqlSpec,
    build_market_sql,
    hydrate_top_chains,
    normalize_market_summary,
    normalize_market_summary_metrics,
    pharmacy_market_methodology,
    scope_sql,
    score_components,
    sort_expression,
)
from api.reports.pharmacy_context import fetch_pharmacy_context, pharmacy_context_params
from api.reports.state_stats import (
    US_STATE_CODES,
    US_STATE_DIMENSION,
    US_STATE_NORMALIZATION,
    build_pharmacy_state_stats_payload,
    build_pharmacy_state_stats_sql,
    canonicalize_pharmacy_state_stats_rows,
    normalize_us_state_code,
    pharmacy_state_stats_methodology,
    query_pharmacy_state_stats,
)

__all__ = (
    "CHAIN_NAME_TEMPLATE",
    "CHAIN_RULES",
    "MARKET_FLOAT_METRICS",
    "MARKET_INTEGER_METRICS",
    "MarketSqlSpec",
    "US_STATE_CODES",
    "US_STATE_DIMENSION",
    "US_STATE_NORMALIZATION",
    "build_chain_summary_sql",
    "build_market_sql",
    "build_pharmacy_state_stats_payload",
    "build_pharmacy_state_stats_sql",
    "canonical_chain",
    "canonicalize_pharmacy_state_stats_rows",
    "chain_case_sql",
    "extract_name_like_filters",
    "fetch_pharmacy_context",
    "hydrate_top_chains",
    "is_match_all_name_filters",
    "name_like_clauses",
    "normalize_market_summary",
    "normalize_market_summary_metrics",
    "normalize_us_state_code",
    "pharmacy_chain_summary_methodology",
    "pharmacy_context_params",
    "pharmacy_market_methodology",
    "pharmacy_state_stats_methodology",
    "query_chain_summary",
    "query_pharmacy_state_stats",
    "scope_sql",
    "score_components",
    "sort_expression",
)
