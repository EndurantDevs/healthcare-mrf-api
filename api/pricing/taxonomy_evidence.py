# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Crosswalk code resolution, prescription code preferences, and procedure taxonomy evidence."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sqlalchemy import and_, func, or_, select, text

from api.code_systems import INTERNAL_RX_CODE_SYSTEM, default_request_code_system
from api.endpoint.pricing_procedure_taxonomy_sql import (
    _published_procedure_taxonomy_query,
    build_live_procedure_taxonomy_evidence_sql,
    build_quality_procedure_taxonomy_evidence_sql,
    select_signal_evidence_rows,
)
from api.network_read_execution import qualified_relation_sql
from api.pricing.parsing import (
    INT_PATTERN,
    INTERNAL_CODE_SYSTEM,
    as_float,
    as_int,
    is_boolean_arg_enabled,
    normalize_code,
    normalize_code_system,
    row_to_dict,
)
from api.pricing.quality_profiles import QUALITY_FEATURE_TABLE_NAME
from api.provider_detail_sql import build_external_rx_crosswalk_query
from api.provider_specialty_filters import (
    ORTHOPAEDIC_SURGERY_TAXONOMY_CODES,
    PRIMARY_CARE_TAXONOMY_CODES,
)
from api.ptg2_code_filters import INFERRED_PROVIDER_TAXONOMY_RULES
from api.reference_family_reads import _query_catalog_neighbors, claims_dictionary_tables
from db.models import (
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PricingProvider,
    PricingProviderProcedure,
)
from db.procedure_taxonomy_signal_sql import (
    TAXONOMY_SERVING_VIEW,
    procedure_taxonomy_publication_schema,
)

PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME = "procedure_taxonomy_signal"
RX_EXTERNAL_CODE_PRIORITY = ("NDC", "RXNORM")
MAX_CODE_EXPANSION_HOPS = 4
PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS = 20
PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES = 100
PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE = 0.35
PROCEDURE_TAXONOMY_HIGH_NPI_SHARE = 0.60
PROCEDURE_TAXONOMY_HARD_FILTER_REQUIRES_ALLOW = True
PROCEDURE_TAXONOMY_OFFICE_EM_CODES = frozenset(str(code) for code in range(99201, 99216))
PROCEDURE_TAXONOMY_KNOWN_YOUNG_SKEW_CODES = frozenset({"29888"})
PROCEDURE_TAXONOMY_PRIMARY_CARE_INTENT_TERMS = frozenset(
    {
        "annual",
        "checkup",
        "cold",
        "cough",
        "family",
        "flu",
        "pcp",
        "physical",
        "primary",
        "primary care",
        "routine",
        "sinus",
        "strep",
        "uti",
        "wellness",
    }
)
PROCEDURE_TAXONOMY_ORTHOPAEDIC_INTENT_TERMS = frozenset(
    {
        "acl",
        "knee",
        "ligament",
        "orthopedic",
        "orthopaedic",
        "ortho",
        "sports",
    }
)


@dataclass(frozen=True)
class TaxonomyEvidenceDeps:
    """Injected schema, database, cache, and availability hooks for taxonomy evidence."""

    schema: str
    db: Any
    is_table_available: Callable[[Any, str], Awaitable[bool]]
    cache_get: Callable[[tuple[int, tuple[int, ...], int]], list[dict[str, Any]] | None]
    cache_set: Callable[[tuple[int, tuple[int, ...], int], list[dict[str, Any]]], list[dict[str, Any]]]
    load_quality_taxonomy_evidence: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None
    signal_table_name: str = PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME
    feature_table_name: str = QUALITY_FEATURE_TABLE_NAME


async def query_crosswalk_edges(
    session: Any,
    pairs: set[tuple[str, str]],
) -> list[dict[str, Any]]:
    """Fetch bidirectional code-crosswalk rows touching any (system, code) pair."""

    code_crosswalk_table = claims_dictionary_tables(session)[1]
    if not pairs:
        return []
    clauses = []
    for system, code in pairs:
        clauses.append(
            and_(
                func.upper(code_crosswalk_table.c.from_system) == system,
                func.upper(code_crosswalk_table.c.from_code) == code,
            )
        )
        clauses.append(
            and_(
                func.upper(code_crosswalk_table.c.to_system) == system,
                func.upper(code_crosswalk_table.c.to_code) == code,
            )
        )
    result = await session.execute(select(code_crosswalk_table).where(or_(*clauses)))
    return [row_to_dict(row) for row in result]


async def expand_code_crosswalk(
    session: Any,
    initial_code_pair: tuple[str, str],
    hops: int,
    *,
    query_edges_fn: Callable[[Any, set[tuple[str, str]]], Awaitable[list[dict[str, Any]]]] = query_crosswalk_edges,
) -> tuple[set[tuple[str, str]], list[dict[str, Any]]]:
    """Breadth-first expand a procedure code across crosswalk edges up to hops depth."""

    visited_code_pairs = {initial_code_pair}
    frontier_code_pairs = {initial_code_pair}
    crosswalk_matches: list[dict[str, Any]] = []
    seen_edges: set[tuple[str, str, str, str]] = set()
    for _ in range(hops):
        edges = await query_edges_fn(session, frontier_code_pairs)
        if not edges:
            break
        next_frontier_code_pairs: set[tuple[str, str]] = set()
        for edge in edges:
            from_pair = (
                str(edge.get("from_system", "")).upper(),
                str(edge.get("from_code", "")).upper(),
            )
            to_pair = (
                str(edge.get("to_system", "")).upper(),
                str(edge.get("to_code", "")).upper(),
            )
            edge_key = (*from_pair, *to_pair)
            if edge_key not in seen_edges:
                seen_edges.add(edge_key)
                crosswalk_matches.append(
                    {
                        "from_system": from_pair[0],
                        "from_code": from_pair[1],
                        "to_system": to_pair[0],
                        "to_code": to_pair[1],
                        "match_type": edge.get("match_type"),
                        "confidence": edge.get("confidence"),
                        "source": edge.get("source"),
                    }
                )
            for code_pair in (from_pair, to_pair):
                if code_pair not in visited_code_pairs:
                    visited_code_pairs.add(code_pair)
                    next_frontier_code_pairs.add(code_pair)
        frontier_code_pairs = next_frontier_code_pairs
        if not frontier_code_pairs:
            break
    return visited_code_pairs, crosswalk_matches


async def resolve_code_context(
    session: Any,
    code_system_raw: Any,
    code_raw: Any,
    expand_codes: bool = False,
    *,
    expand_crosswalk_fn: Callable[
        [Any, tuple[str, str], int], Awaitable[tuple[set[tuple[str, str]], list[dict[str, Any]]]]
    ] = expand_code_crosswalk,
    query_neighbors_fn: Callable[[Any, set[tuple[str, str]]], Awaitable[set[tuple[str, str]]]] = (
        _query_catalog_neighbors
    ),
) -> dict[str, Any]:
    """Resolve an input procedure code through crosswalk and optional catalog expansion rules."""

    code_system = normalize_code_system(code_system_raw)
    code = normalize_code(code_raw, "code")

    if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code) and not expand_codes:
        internal_code = int(code)
        return {
            "input_code": {"code_system": code_system, "code": code},
            "resolved_codes": [{"code_system": code_system, "code": code}],
            "internal_codes": [internal_code],
            "matched_via": [],
            "expanded": False,
        }

    hops = MAX_CODE_EXPANSION_HOPS if expand_codes else 1
    visited_code_pairs, crosswalk_matches = await expand_crosswalk_fn(
        session,
        (code_system, code),
        hops,
    )

    if expand_codes:
        named_pairs = await query_neighbors_fn(session, visited_code_pairs)
        visited_code_pairs.update(named_pairs)

    internal_codes = sorted(
        {
            int(pair[1])
            for pair in visited_code_pairs
            if pair[0] == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(pair[1])
        }
    )
    resolved_codes = [
        {"code_system": pair[0], "code": pair[1]}
        for pair in sorted(visited_code_pairs, key=lambda item: (item[0], item[1]))
    ]
    return {
        "input_code": {"code_system": code_system, "code": code},
        "resolved_codes": resolved_codes,
        "internal_codes": internal_codes,
        "matched_via": crosswalk_matches,
        "expanded": bool(expand_codes),
    }


async def resolve_internal_codes_for_request(
    session: Any,
    code_value: Any,
    args: Any,
    default_system: str = INTERNAL_CODE_SYSTEM,
    *,
    code_context_resolver: Callable[..., Awaitable[dict[str, Any]]] = resolve_code_context,
) -> tuple[list[int], dict[str, Any]]:
    """Resolve request query code parameters into required internal numeric procedure IDs."""

    code_system = normalize_code_system(
        args.get("code_system") or default_request_code_system(code_value, default_system)
    )
    should_expand_codes = is_boolean_arg_enabled(args.get("expand_codes"), "expand_codes", default=False)
    code_context_by_field = await code_context_resolver(
        session, code_system, code_value, expand_codes=should_expand_codes
    )
    internal_codes = code_context_by_field["internal_codes"]
    if not internal_codes:
        raise sanic.exceptions.NotFound("No mapped internal procedure code found")
    return internal_codes, code_context_by_field


def normalized_intent_text(value: Any) -> str:
    """Collapse whitespace and lowercase a free-text clinical intent string."""

    return re.sub(r"\s+", " ", str(value or "").strip().lower())


def has_any_intent_term(intent: str, terms: frozenset[str]) -> bool:
    """Return True when normalized clinical intent contains any keyword term."""

    if not intent:
        return False
    normalized = f" {intent} "
    return any(f" {term} " in normalized or term in intent for term in terms)


def taxonomy_codes_for_intent(clinical_intent: Any) -> tuple[tuple[str, ...], str | None]:
    """Map clinical intent phrases to curated primary-care or orthopaedic taxonomy sets."""

    intent = normalized_intent_text(clinical_intent)
    if not intent:
        return (), None
    if has_any_intent_term(intent, PROCEDURE_TAXONOMY_PRIMARY_CARE_INTENT_TERMS):
        return PRIMARY_CARE_TAXONOMY_CODES, "primary_care_intent"
    if has_any_intent_term(intent, PROCEDURE_TAXONOMY_ORTHOPAEDIC_INTENT_TERMS):
        return ORTHOPAEDIC_SURGERY_TAXONOMY_CODES, "orthopaedic_intent"
    return (), None


def taxonomy_rule_for_reported_code(code: Any) -> dict[str, Any] | None:
    """Return the curated taxonomy range rule matching a numeric CPT/HCPCS code, if any."""

    normalized = str(code or "").strip().upper()
    if not normalized.isdigit():
        return None
    code_value = int(normalized)
    for rule in INFERRED_PROVIDER_TAXONOMY_RULES:
        if rule.is_match(code_value):
            return {
                "taxonomy_codes": list(rule.taxonomy_codes),
                "display_terms": list(rule.display_terms),
                "source": "curated_code_range",
            }
    return None


def dedupe_taxonomy_codes(*groups: list[str] | tuple[str, ...]) -> list[str]:
    """Deduplicate uppercase taxonomy codes across groups while preserving order."""

    codes: list[str] = []
    seen_codes: set[str] = set()
    for group in groups:
        for value in group:
            code = str(value or "").strip().upper()
            if not code or code in seen_codes:
                continue
            seen_codes.add(code)
            codes.append(code)
    return codes


def taxonomy_evidence_item(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize a raw taxonomy evidence query row into its public API item shape."""

    distinct_npis = as_int(row.get("distinct_npis")) or 0
    total_services = as_float(row.get("total_services")) or 0.0
    total_beneficiaries = as_float(row.get("total_beneficiaries")) or 0.0
    raw_provider_types = row.get("provider_types") or []
    if isinstance(raw_provider_types, str):
        raw_provider_types = [raw_provider_types]
    provider_types = [str(value).strip() for value in raw_provider_types if str(value or "").strip()]
    return {
        "taxonomy_code": str(row.get("taxonomy_code") or "").strip().upper() or None,
        "classification": str(row.get("classification") or "").strip() or None,
        "specialization": str(row.get("specialization") or "").strip() or None,
        "display_name": str(row.get("display_name") or "").strip() or None,
        "distinct_npis": distinct_npis,
        "total_services": total_services,
        "total_beneficiaries": total_beneficiaries,
        "provider_types": provider_types[:12],
    }


def procedure_taxonomy_cache_key(
    year: int,
    internal_codes: list[int],
    limit: int,
) -> tuple[int, tuple[int, ...], int]:
    """Return the canonical LRU cache key for procedure taxonomy evidence."""

    return year, tuple(sorted(int(code) for code in internal_codes)), limit


def has_representative_taxonomy_evidence(evidence_items: list[dict[str, Any]]) -> bool:
    """Return True when taxonomy evidence meets minimum NPI and beneficiary gates."""

    if not evidence_items:
        return False
    distinct_npis = sum(item.get("distinct_npis") or 0 for item in evidence_items)
    total_beneficiaries = sum(as_float(item.get("total_beneficiaries")) or 0.0 for item in evidence_items)
    return (
        distinct_npis >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS
        and total_beneficiaries >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES
    )


def procedure_taxonomy_evidence_summary(
    evidence_items: list[dict[str, Any]],
    *,
    is_known_young_skew: bool,
) -> dict[str, Any]:
    """Compute share metrics, representativeness, and confidence over taxonomy evidence rows."""

    evidence_totals_by_metric = {
        "distinct_npis": sum(evidence_item.get("distinct_npis") or 0 for evidence_item in evidence_items),
        "total_services": sum(as_float(evidence_item.get("total_services")) or 0.0 for evidence_item in evidence_items),
        "total_beneficiaries": sum(
            as_float(evidence_item.get("total_beneficiaries")) or 0.0 for evidence_item in evidence_items
        ),
    }
    total_npis = max(float(evidence_totals_by_metric["distinct_npis"]), 1.0)
    total_services = max(float(evidence_totals_by_metric["total_services"]), 1.0)
    for evidence_item in evidence_items:
        evidence_item["distinct_npi_share"] = round(
            float(evidence_item.get("distinct_npis") or 0) / total_npis,
            6,
        )
        evidence_item["service_share"] = round(
            float(evidence_item.get("total_services") or 0.0) / total_services,
            6,
        )

    top_evidence_item = evidence_items[0] if evidence_items else None
    top_npi_share = as_float(top_evidence_item.get("distinct_npi_share")) if top_evidence_item else 0.0
    is_representative = (
        evidence_totals_by_metric["distinct_npis"] >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS
        and evidence_totals_by_metric["total_beneficiaries"] >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES
        and not is_known_young_skew
    )
    if top_npi_share is not None and top_npi_share >= PROCEDURE_TAXONOMY_HIGH_NPI_SHARE and is_representative:
        confidence = "high"
    elif top_npi_share is not None and top_npi_share >= PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE and is_representative:
        confidence = "medium"
    elif evidence_items:
        confidence = "low"
    else:
        confidence = "none"
    return {
        "totals": evidence_totals_by_metric,
        "top_item": top_evidence_item,
        "confidence": confidence,
        "is_representative": is_representative,
    }


def procedure_taxonomy_recommended_mode(
    *,
    recommended_codes: list[str],
    needs_intent: bool,
    safe_for_hard_filter: bool,
    allow_hard_filter: bool,
) -> tuple[str, str]:
    """Select the resolution status and recommended filtering mode for taxonomy codes."""

    is_hard_filter_allowed = allow_hard_filter or not PROCEDURE_TAXONOMY_HARD_FILTER_REQUIRES_ALLOW
    if needs_intent:
        return "ambiguous", "ambiguous"
    if not recommended_codes:
        return "insufficient_evidence", "validate_only"
    if safe_for_hard_filter and is_hard_filter_allowed:
        return "resolved", "hard_filter"
    return "resolved", "soft_boost"


def procedure_taxonomy_filter_payloads(
    recommended_codes: list[str],
    recommended_mode: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Build either a hard provider filter or soft provider boost parameter dict."""

    if not recommended_codes:
        return None, None
    taxonomy_filter_parameter_map = {
        "taxonomy_codes": recommended_codes,
        "include_subspecialties": False,
        "primary_only": False,
    }
    if recommended_mode == "hard_filter":
        return taxonomy_filter_parameter_map, None
    return None, taxonomy_filter_parameter_map


def procedure_taxonomy_conflicts(
    intent_codes: tuple[str, ...],
    curated_codes: tuple[str, ...],
    recommended_codes: list[str],
    top_evidence_item: dict[str, Any] | None,
) -> tuple[bool, list[str]]:
    """Detect conflicts between clinical intent, curated rules, and utilization evidence."""

    conflict_reasons: list[str] = []
    if intent_codes and curated_codes and set(intent_codes).isdisjoint(set(curated_codes)):
        conflict_reasons.append("intent_conflicts_with_curated_code_range")
    if recommended_codes and top_evidence_item and top_evidence_item.get("taxonomy_code") not in recommended_codes:
        top_share = as_float(top_evidence_item.get("distinct_npi_share")) or 0.0
        if top_share >= PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE:
            conflict_reasons.append("utilization_top_taxonomy_conflicts_with_selected_taxonomy")
    return bool(conflict_reasons), conflict_reasons


def procedure_taxonomy_selection(
    intent_codes: tuple[str, ...],
    intent_source: str | None,
    curated_codes: tuple[str, ...],
    curated_rule: dict[str, Any] | None,
    evidence_summary_by_field: dict[str, Any],
    *,
    is_em_ambiguous: bool,
    allow_hard_filter: bool,
) -> dict[str, Any]:
    """Combine intent, curated rules, and empirical evidence into a taxonomy recommendation."""

    top_evidence_item = evidence_summary_by_field["top_item"]
    recommended_codes = dedupe_taxonomy_codes(intent_codes, curated_codes)
    taxonomy_source = intent_source or (curated_rule or {}).get("source")
    if not recommended_codes and top_evidence_item and top_evidence_item.get("taxonomy_code"):
        recommended_codes = [str(top_evidence_item["taxonomy_code"])]
        taxonomy_source = "medicare_provider_taxonomy_evidence"

    needs_intent = bool(is_em_ambiguous)
    needs_review, conflict_reasons = procedure_taxonomy_conflicts(
        intent_codes,
        curated_codes,
        recommended_codes,
        top_evidence_item,
    )

    is_safe_for_hard_filter = (
        bool(recommended_codes)
        and not needs_intent
        and not needs_review
        and evidence_summary_by_field["confidence"] == "high"
        and evidence_summary_by_field["is_representative"]
    )
    status, recommended_mode = procedure_taxonomy_recommended_mode(
        recommended_codes=recommended_codes,
        needs_intent=needs_intent,
        safe_for_hard_filter=is_safe_for_hard_filter,
        allow_hard_filter=allow_hard_filter,
    )
    filter_payload_by_field, boost_payload_by_field = procedure_taxonomy_filter_payloads(
        recommended_codes,
        recommended_mode,
    )
    return {
        "status": status,
        "recommended_mode": recommended_mode,
        "confidence": evidence_summary_by_field["confidence"],
        "needs_intent": needs_intent,
        "needs_review": needs_review,
        "safe_for_hard_filter": is_safe_for_hard_filter,
        "taxonomy_codes": recommended_codes,
        "taxonomy_source": taxonomy_source,
        "provider_filter": filter_payload_by_field,
        "provider_boost": boost_payload_by_field,
        "conflict_reasons": conflict_reasons,
    }


def classify_procedure_taxonomy_resolution(
    *,
    reported_code: str,
    clinical_intent: Any,
    evidence_items: list[dict[str, Any]],
    allow_hard_filter: bool,
) -> dict[str, Any]:
    """Classify taxonomy evidence and return filters and review flags."""

    normalized_code = str(reported_code or "").strip().upper()
    intent_codes, intent_source = taxonomy_codes_for_intent(clinical_intent)
    curated_rule = taxonomy_rule_for_reported_code(normalized_code)
    curated_codes = tuple(curated_rule.get("taxonomy_codes") or ()) if curated_rule else ()
    is_em_ambiguous = normalized_code in PROCEDURE_TAXONOMY_OFFICE_EM_CODES and not intent_source
    is_known_young_skew = normalized_code in PROCEDURE_TAXONOMY_KNOWN_YOUNG_SKEW_CODES
    evidence_summary_by_field = procedure_taxonomy_evidence_summary(
        evidence_items,
        is_known_young_skew=is_known_young_skew,
    )
    selection_by_field = procedure_taxonomy_selection(
        intent_codes,
        intent_source,
        curated_codes,
        curated_rule,
        evidence_summary_by_field,
        is_em_ambiguous=is_em_ambiguous,
        allow_hard_filter=allow_hard_filter,
    )
    bias_notes = [
        "cms_physician_other_practitioners_is_medicare_fee_for_service_only",
        "cells_suppressed_by_cms_are_absent_from_the_aggregate",
    ]
    if is_known_young_skew:
        bias_notes.append("procedure_is_known_to_skew_younger_than_medicare_ffs")
    if not evidence_summary_by_field["is_representative"]:
        bias_notes.append("representativeness_gate_failed")
    evidence_totals_by_metric = evidence_summary_by_field["totals"]

    return {
        **selection_by_field,
        "representativeness": {
            "passed": evidence_summary_by_field["is_representative"],
            "distinct_npis": evidence_totals_by_metric["distinct_npis"],
            "total_services": evidence_totals_by_metric["total_services"],
            "total_beneficiaries": evidence_totals_by_metric["total_beneficiaries"],
            "min_distinct_npis": PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS,
            "min_total_beneficiaries": PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES,
            "known_young_skew": is_known_young_skew,
        },
        "bias_notes": bias_notes,
        "curated_rule": curated_rule,
        "intent_source": intent_source,
    }


def pricing_relation_sql(schema: str, table_name: str, *, has_guarded_read: bool) -> str:
    """Return a guarded or schema-qualified table reference for pricing SQL."""

    return qualified_relation_sql(schema, table_name) if has_guarded_read else f"{schema}.{table_name}"


async def load_signal_taxonomy_evidence(
    session: Any,
    relation: str,
    *,
    year: int,
    internal_code: int,
    limit: int,
) -> list[dict[str, Any]]:
    """Query precomputed taxonomy signal rows for a single internal procedure code."""

    query_sql, query_params = _published_procedure_taxonomy_query(relation, internal_code, year, limit)
    return select_signal_evidence_rows(
        await session.execute(text(query_sql), query_params),
        row_to_dict=row_to_dict,
        item_builder=taxonomy_evidence_item,
        is_representative=has_representative_taxonomy_evidence,
    )


async def load_published_taxonomy_evidence(
    session: Any,
    publication_schema: str,
    *,
    year: int,
    internal_code: int,
    limit: int,
) -> list[dict[str, Any]]:
    """Read both ranked evidence groups from one published snapshot."""

    relation = qualified_relation_sql(publication_schema, TAXONOMY_SERVING_VIEW)
    return await load_signal_taxonomy_evidence(session, relation, year=year, internal_code=internal_code, limit=limit)


async def load_quality_taxonomy_evidence(
    session: Any,
    *,
    year: int,
    internal_codes: list[int],
    limit: int,
    schema: str,
    feature_table_name: str = QUALITY_FEATURE_TABLE_NAME,
) -> list[dict[str, Any]]:
    """Load procedure taxonomy evidence from precomputed provider quality features."""

    query_params_by_name = {
        "year": year,
        "internal_codes": list(internal_codes),
        "limit": limit,
    }
    relation_names_by_slot = {
        "procedure_relation": PricingProviderProcedure.__tablename__,
        "provider_relation": PricingProvider.__tablename__,
        "feature_relation": feature_table_name,
    }
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    relations_by_slot = {
        slot: pricing_relation_sql(schema, name, has_guarded_read=has_guarded_read)
        for slot, name in relation_names_by_slot.items()
    }
    query_sql = build_quality_procedure_taxonomy_evidence_sql(
        nucc_relation=f"{schema}.{NUCCTaxonomy.__tablename__}",
        **relations_by_slot,
    )
    query_result = await session.execute(text(query_sql), query_params_by_name)
    return [taxonomy_evidence_item(row_to_dict(query_row)) for query_row in query_result]


async def _load_live_taxonomy_evidence(
    session: Any,
    *,
    year: int,
    internal_codes: list[int],
    limit: int,
    has_guarded_read: bool,
    has_quality_feature: bool,
    deps: TaxonomyEvidenceDeps,
) -> list[dict[str, Any]]:
    schema = deps.schema
    query_sql = build_live_procedure_taxonomy_evidence_sql(
        procedure_relation=pricing_relation_sql(
            schema, PricingProviderProcedure.__tablename__, has_guarded_read=has_guarded_read
        ),
        provider_relation=pricing_relation_sql(
            schema, PricingProvider.__tablename__, has_guarded_read=has_guarded_read
        ),
        feature_relation=pricing_relation_sql(
            schema, deps.feature_table_name, has_guarded_read=has_guarded_read and has_quality_feature
        ),
        npi_taxonomy_relation=f"{schema}.{NPIDataTaxonomy.__tablename__}",
        nucc_relation=f"{schema}.{NUCCTaxonomy.__tablename__}",
        has_quality_feature=has_quality_feature,
    )
    query_result = await session.execute(
        text(query_sql), {"year": year, "internal_codes": list(internal_codes), "limit": limit}
    )
    return [taxonomy_evidence_item(row_to_dict(evidence_row)) for evidence_row in query_result]


async def _load_precomputed_taxonomy_evidence(
    session: Any,
    *,
    year: int,
    internal_codes: list[int],
    limit: int,
    publication_schema: str | None,
    has_guarded_read: bool,
    deps: TaxonomyEvidenceDeps,
) -> tuple[list[dict[str, Any]] | None, bool]:
    if (
        publication_schema is None
        and len(internal_codes) == 1
        and await deps.is_table_available(session, deps.signal_table_name)
    ):
        signal_rel = pricing_relation_sql(deps.schema, deps.signal_table_name, has_guarded_read=has_guarded_read)
        signal_items = await load_signal_taxonomy_evidence(
            session, signal_rel, year=year, internal_code=internal_codes[0], limit=limit
        )
        if signal_items:
            return signal_items, False
    has_quality_feature = await deps.is_table_available(session, deps.feature_table_name)
    if has_quality_feature:
        if deps.load_quality_taxonomy_evidence is not None:
            quality_items = await deps.load_quality_taxonomy_evidence(
                session, year=year, internal_codes=internal_codes, limit=limit
            )
        else:
            quality_items = await load_quality_taxonomy_evidence(
                session,
                year=year,
                internal_codes=internal_codes,
                limit=limit,
                schema=deps.schema,
                feature_table_name=deps.feature_table_name,
            )
        if has_representative_taxonomy_evidence(quality_items):
            return quality_items, True
    return None, has_quality_feature


async def load_procedure_taxonomy_evidence(
    session: Any,
    *,
    year: int,
    internal_codes: list[int],
    limit: int,
    deps: TaxonomyEvidenceDeps,
) -> list[dict[str, Any]]:
    """Load provider taxonomy evidence for procedure codes, using cached and fallback sources."""

    if not internal_codes:
        return []
    publication_schema = procedure_taxonomy_publication_schema()
    if publication_schema is not None and len(internal_codes) == 1:
        async with deps.db.reader_session() as evidence_reader:
            published = await load_published_taxonomy_evidence(
                evidence_reader, publication_schema, year=year, internal_code=internal_codes[0], limit=limit
            )
        if published:
            return published

    cache_key = procedure_taxonomy_cache_key(year, internal_codes, limit)
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    cached_evidence_items = None if has_guarded_read else deps.cache_get(cache_key)
    if cached_evidence_items is not None:
        return cached_evidence_items

    precomputed_items, has_quality_feature = await _load_precomputed_taxonomy_evidence(
        session,
        year=year,
        internal_codes=internal_codes,
        limit=limit,
        publication_schema=publication_schema,
        has_guarded_read=has_guarded_read,
        deps=deps,
    )
    if precomputed_items is not None:
        return precomputed_items if has_guarded_read else deps.cache_set(cache_key, precomputed_items)

    evidence_items = await _load_live_taxonomy_evidence(
        session,
        year=year,
        internal_codes=internal_codes,
        limit=limit,
        has_guarded_read=has_guarded_read,
        has_quality_feature=has_quality_feature,
        deps=deps,
    )
    return evidence_items if has_guarded_read else deps.cache_set(cache_key, evidence_items)


def resolved_rx_crosswalk_matches(
    crosswalk_rows: list[dict[str, Any]],
    *,
    expand_codes: bool,
) -> tuple[list[str], list[dict[str, Any]]]:
    """Extract resolved internal prescription codes and match metadata from crosswalk rows."""

    resolved_codes: list[str] = []
    crosswalk_matches: list[dict[str, Any]] = []
    for crosswalk_row in crosswalk_rows:
        from_system = str(crosswalk_row.get("from_system") or "").upper()
        to_system = str(crosswalk_row.get("to_system") or "").upper()
        from_code = str(crosswalk_row.get("from_code") or "").upper()
        to_code = str(crosswalk_row.get("to_code") or "").upper()
        resolved_code = None
        if to_system == INTERNAL_RX_CODE_SYSTEM:
            resolved_code = to_code
        elif expand_codes and from_system == INTERNAL_RX_CODE_SYSTEM:
            resolved_code = from_code
        if resolved_code is None:
            continue
        resolved_codes.append(resolved_code)
        crosswalk_matches.append(
            {
                "from_system": from_system,
                "from_code": from_code,
                "to_system": to_system,
                "to_code": to_code,
                "match_type": crosswalk_row.get("match_type"),
                "confidence": crosswalk_row.get("confidence"),
                "source": crosswalk_row.get("source"),
            }
        )
    return resolved_codes, crosswalk_matches


async def resolve_internal_rx_codes_for_request(
    session: Any,
    rx_code_value: Any,
    args: Any,
    default_system: str = INTERNAL_RX_CODE_SYSTEM,
) -> tuple[list[str], dict[str, Any]]:
    """Resolve an input prescription code to internal codes and crosswalk match metadata."""

    code_crosswalk_table = claims_dictionary_tables(session)[1]
    code_system = normalize_code_system(args.get("rx_code_system") or args.get("code_system") or default_system)
    code = normalize_code(rx_code_value, "rx_code")
    should_expand_codes = is_boolean_arg_enabled(args.get("expand_codes"), "expand_codes", default=False)

    if code_system == INTERNAL_RX_CODE_SYSTEM:
        return [code], {
            "input_code": {"code_system": code_system, "code": code},
            "resolved_codes": [{"code_system": INTERNAL_RX_CODE_SYSTEM, "code": code}],
            "matched_via": [],
            "expanded": bool(should_expand_codes),
        }

    clauses = [
        and_(
            func.upper(code_crosswalk_table.c.from_system) == code_system,
            func.upper(code_crosswalk_table.c.from_code) == code,
            func.upper(code_crosswalk_table.c.to_system) == INTERNAL_RX_CODE_SYSTEM,
        )
    ]
    if should_expand_codes:
        clauses.append(
            and_(
                func.upper(code_crosswalk_table.c.to_system) == code_system,
                func.upper(code_crosswalk_table.c.to_code) == code,
                func.upper(code_crosswalk_table.c.from_system) == INTERNAL_RX_CODE_SYSTEM,
            )
        )

    crosswalk_result = await session.execute(select(code_crosswalk_table).where(or_(*clauses)))
    crosswalk_rows = [row_to_dict(crosswalk_row) for crosswalk_row in crosswalk_result]
    resolved_codes, crosswalk_matches = resolved_rx_crosswalk_matches(
        crosswalk_rows,
        expand_codes=should_expand_codes,
    )

    unique_codes = sorted({code_item for code_item in resolved_codes if code_item})
    if not unique_codes:
        raise sanic.exceptions.NotFound("No mapped internal prescription code found")

    return unique_codes, {
        "input_code": {"code_system": code_system, "code": code},
        "resolved_codes": [
            {"code_system": INTERNAL_RX_CODE_SYSTEM, "code": resolved_code} for resolved_code in unique_codes
        ],
        "matched_via": crosswalk_matches,
        "expanded": bool(should_expand_codes),
    }


async def resolve_external_rx_codes_for_internal(
    session: Any,
    internal_codes: list[str],
) -> dict[str, dict[str, list[str]]]:
    """Resolve internal prescription codes through the request's pinned dictionary."""

    code_crosswalk_table = claims_dictionary_tables(session)[1]
    normalized_codes = sorted({str(code or "").strip().upper() for code in internal_codes if str(code or "").strip()})
    if not normalized_codes:
        return {}

    external_systems = tuple(RX_EXTERNAL_CODE_PRIORITY)
    query = build_external_rx_crosswalk_query(
        code_crosswalk_table, INTERNAL_RX_CODE_SYSTEM, normalized_codes, external_systems
    )
    crosswalk_result = await session.execute(query)
    crosswalk_rows = [row_to_dict(crosswalk_row) for crosswalk_row in crosswalk_result]

    external_codes_by_internal: dict[str, dict[str, list[str]]] = {}
    for crosswalk_row in crosswalk_rows:
        from_system = str(crosswalk_row.get("from_system") or "").strip().upper()
        from_code = str(crosswalk_row.get("from_code") or "").strip().upper()
        to_system = str(crosswalk_row.get("to_system") or "").strip().upper()
        to_code = str(crosswalk_row.get("to_code") or "").strip().upper()

        internal_code: str | None = None
        external_system: str | None = None
        external_code: str | None = None

        if from_system == INTERNAL_RX_CODE_SYSTEM and to_system in external_systems:
            internal_code = from_code
            external_system = to_system
            external_code = to_code
        elif to_system == INTERNAL_RX_CODE_SYSTEM and from_system in external_systems:
            internal_code = to_code
            external_system = from_system
            external_code = from_code

        if not internal_code or not external_system or not external_code:
            continue

        external_codes_by_system = external_codes_by_internal.setdefault(
            internal_code,
            {system: [] for system in external_systems},
        )
        if external_code not in external_codes_by_system[external_system]:
            external_codes_by_system[external_system].append(external_code)
    return external_codes_by_internal


def select_preferred_external_rx_code(
    fallback_system: Any,
    fallback_code: Any,
    *,
    ndc_codes: list[str] | None = None,
    rxnorm_codes: list[str] | None = None,
) -> tuple[str | None, str | None]:
    """Select the preferred external prescription code system/code (NDC, then RxNorm, then fallback)."""

    for code in ndc_codes or []:
        value = str(code or "").strip().upper()
        if value:
            return "NDC", value
    for code in rxnorm_codes or []:
        value = str(code or "").strip().upper()
        if value:
            return "RXNORM", value

    fallback_system_text = str(fallback_system or "").strip().upper() or None
    fallback_code_text = str(fallback_code or "").strip().upper() or None
    return fallback_system_text, fallback_code_text


def apply_prescription_code_preferences(
    items: list[dict[str, Any]],
    external_codes_by_internal: dict[str, dict[str, list[str]]] | None = None,
) -> None:
    """Annotate prescription items in place with preferred NDC/RxNorm code fields."""

    resolved_by_internal = external_codes_by_internal or {}
    for item in items:
        internal_code = str(item.get("rx_code") or item.get("prescription_code") or "").strip().upper()
        mapped_by_system = resolved_by_internal.get(internal_code, {})
        ndc_codes = mapped_by_system.get("NDC") if isinstance(mapped_by_system, dict) else None
        rxnorm_codes = mapped_by_system.get("RXNORM") if isinstance(mapped_by_system, dict) else None

        if ndc_codes:
            item["ndc_code"] = ndc_codes[0]
        if rxnorm_codes:
            item["rxnorm_id"] = rxnorm_codes[0]

        preferred_system, preferred_code = select_preferred_external_rx_code(
            item.get("prescription_code_system"),
            item.get("prescription_code"),
            ndc_codes=ndc_codes,
            rxnorm_codes=rxnorm_codes,
        )
        item["preferred_prescription_code_system"] = preferred_system
        item["preferred_prescription_code"] = preferred_code
