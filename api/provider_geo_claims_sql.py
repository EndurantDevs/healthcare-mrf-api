# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Claims-code filter clauses, projected rewrites, and candidate-NPI scope CTEs for geo search."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

# Skip primary-row GIN array union once the pricing table itself exceeds this many candidate NPIs.
_CLAIMS_ARRAY_UNION_CAP = 5_000
DEFAULT_CLAIMS_CAPABILITIES = {
    "npi_procedures_array_available": True,
    "npi_medications_array_available": True,
    "pricing_provider_procedure_available": False,
    "pricing_provider_prescription_available": False,
}


@dataclass(frozen=True, slots=True)
class ClaimsCodeTerm:
    """One procedure or medication filter clause paired with its provider_geo_search rewrite."""

    kind: str
    parameter_name: str
    table_relation: str
    has_array: bool
    has_table: bool
    exact_clause: str
    projected_clause: str


@dataclass(frozen=True, slots=True)
class ClaimsGeoScope:
    """Claims-code scope driving candidate-NPI prefiltering on provider_geo_search."""

    address_table_sql: str
    filter_year: int | None
    terms: tuple[ClaimsCodeTerm, ...]

    @property
    def has_array_fallback(self) -> bool:
        """Return True when any term can match stored address arrays outside filter_year."""
        return any(term.has_array for term in self.terms)


def _procedure_filter_clause(
    relation: str,
    parameter_name: str,
    *,
    filter_year: int | None,
    has_array: bool,
    has_table: bool,
) -> str:
    array_clause = f"a.procedures_array @> ARRAY[:{parameter_name}]::INTEGER[]"
    year_clause = " AND pp.year = :filter_year" if filter_year is not None else ""
    exists_clause = (
        f"EXISTS (SELECT 1 FROM {relation} AS pp "
        f"WHERE pp.npi = a.npi AND pp.procedure_code = :{parameter_name}{year_clause})"
    )
    if has_array:
        return f"({array_clause} OR {exists_clause})" if has_table else array_clause
    return exists_clause if has_table else "1=0"


def _medication_filter_clause(
    relation: str,
    parameter_name: str,
    *,
    filter_year: int | None,
    has_array: bool,
    has_table: bool,
) -> str:
    array_clause = f"a.medications_array @> ARRAY[:{parameter_name}]::INTEGER[]"
    year_clause = "AND pr.year = :filter_year " if filter_year is not None else ""
    exists_clause = (
        f"EXISTS (SELECT 1 FROM {relation} AS pr WHERE pr.npi = a.npi "
        f"AND pr.rx_code_system = 'HP_RX_CODE' {year_clause}"
        f"AND CASE WHEN pr.rx_code ~ '^-?[0-9]+$' THEN pr.rx_code::INTEGER END = :{parameter_name})"
    )
    if has_array:
        return f"({array_clause} OR {exists_clause})" if has_table else array_clause
    return exists_clause if has_table else "1=0"


def _claims_pricing_relations(is_verified_reader: bool) -> tuple[str, str]:
    from api.network_read_execution import qualified_relation_sql

    if not is_verified_reader:
        return "mrf.pricing_provider_procedure", "mrf.pricing_provider_prescription"
    return (
        qualified_relation_sql("mrf", "pricing_provider_procedure"),
        qualified_relation_sql("mrf", "pricing_provider_prescription"),
    )


def nearby_claims_code_filters(
    *,
    procedure_codes: Sequence[int],
    medication_codes: Sequence[int],
    filter_year: int | None,
    capabilities_by_name: Mapping[str, Any],
    is_verified_reader: bool,
) -> tuple[list[str], dict[str, int]]:
    """Build procedure and medication filter clauses and parameter bindings for nearby search."""
    clauses: list[str] = []
    parameters_by_name: dict[str, int] = {}
    if filter_year is not None and (procedure_codes or medication_codes):
        parameters_by_name["filter_year"] = int(filter_year)
    pp_relation, pr_relation = _claims_pricing_relations(is_verified_reader)
    for index, code in enumerate(procedure_codes):
        parameter_name = f"procedure_code_{index}"
        parameters_by_name[parameter_name] = int(code)
        clauses.append(
            _procedure_filter_clause(
                pp_relation,
                parameter_name,
                filter_year=filter_year,
                has_array=bool(capabilities_by_name.get("npi_procedures_array_available", True)),
                has_table=bool(capabilities_by_name.get("pricing_provider_procedure_available", False)),
            )
        )
    for index, code in enumerate(medication_codes):
        parameter_name = f"medication_code_{index}"
        parameters_by_name[parameter_name] = int(code)
        clauses.append(
            _medication_filter_clause(
                pr_relation,
                parameter_name,
                filter_year=filter_year,
                has_array=bool(capabilities_by_name.get("npi_medications_array_available", True)),
                has_table=bool(capabilities_by_name.get("pricing_provider_prescription_available", False)),
            )
        )
    return clauses, parameters_by_name


def _projected_procedure_clause(
    relation: str,
    address_table_sql: str,
    parameter_name: str,
    *,
    filter_year: int | None,
    has_array: bool,
) -> str:
    year_clause = " AND pp.year = :filter_year" if filter_year is not None else ""
    table_arm = (
        f"SELECT 1 FROM {relation} AS pp WHERE pp.npi = a.npi AND pp.procedure_code = :{parameter_name}{year_clause}"
    )
    if not has_array:
        return f"EXISTS ({table_arm})"
    array_arm = (
        f"SELECT 1 FROM {address_table_sql} AS claims_address "
        f"WHERE claims_address.location_key = a.location_key "
        f"AND claims_address.procedures_array @> ARRAY[:{parameter_name}]::INTEGER[]"
    )
    return f"EXISTS ({table_arm} UNION ALL {array_arm})"


def _projected_medication_clause(
    relation: str,
    address_table_sql: str,
    parameter_name: str,
    *,
    filter_year: int | None,
    has_array: bool,
) -> str:
    year_clause = "AND pr.year = :filter_year " if filter_year is not None else ""
    table_arm = (
        f"SELECT 1 FROM {relation} AS pr WHERE pr.npi = a.npi "
        f"AND pr.rx_code_system = 'HP_RX_CODE' {year_clause}"
        f"AND CASE WHEN pr.rx_code ~ '^-?[0-9]+$' THEN pr.rx_code::INTEGER END = :{parameter_name}"
    )
    if not has_array:
        return f"EXISTS ({table_arm})"
    array_arm = (
        f"SELECT 1 FROM {address_table_sql} AS claims_address "
        f"WHERE claims_address.location_key = a.location_key "
        f"AND claims_address.medications_array @> ARRAY[:{parameter_name}]::INTEGER[]"
    )
    return f"EXISTS ({table_arm} UNION ALL {array_arm})"


def _build_code_terms(
    kind: str,
    codes: Sequence[int],
    relation: str,
    address_table_sql: str,
    *,
    filter_year: int | None,
    has_array: bool,
) -> list[ClaimsCodeTerm]:
    prefix = "procedure_code" if kind == "procedure" else "medication_code"
    exact_fn = _procedure_filter_clause if kind == "procedure" else _medication_filter_clause
    projected_fn = _projected_procedure_clause if kind == "procedure" else _projected_medication_clause
    return [
        ClaimsCodeTerm(
            kind=kind,
            parameter_name=f"{prefix}_{index}",
            table_relation=relation,
            has_array=has_array,
            has_table=True,
            exact_clause=exact_fn(
                relation,
                f"{prefix}_{index}",
                filter_year=filter_year,
                has_array=has_array,
                has_table=True,
            ),
            projected_clause=projected_fn(
                relation,
                address_table_sql,
                f"{prefix}_{index}",
                filter_year=filter_year,
                has_array=has_array,
            ),
        )
        for index, _code in enumerate(codes)
    ]


def build_nearby_claims_geo_scope(
    *,
    procedure_codes: Sequence[int],
    medication_codes: Sequence[int],
    filter_year: int | None,
    capabilities_by_name: Mapping[str, Any],
    is_verified_reader: bool,
    address_table_sql: str,
    is_unified_geo: bool,
) -> ClaimsGeoScope | None:
    """Return a projected claims scope when unified addresses and backing pricing tables are available."""
    if not is_unified_geo or (not procedure_codes and not medication_codes):
        return None
    has_proc_table = bool(capabilities_by_name.get("pricing_provider_procedure_available", False))
    has_med_table = bool(capabilities_by_name.get("pricing_provider_prescription_available", False))
    if (procedure_codes and not has_proc_table) or (medication_codes and not has_med_table):
        return None

    pp_relation, pr_relation = _claims_pricing_relations(is_verified_reader)
    terms = _build_code_terms(
        "procedure",
        procedure_codes,
        pp_relation,
        address_table_sql,
        filter_year=filter_year,
        has_array=bool(capabilities_by_name.get("npi_procedures_array_available", True)),
    ) + _build_code_terms(
        "medication",
        medication_codes,
        pr_relation,
        address_table_sql,
        filter_year=filter_year,
        has_array=bool(capabilities_by_name.get("npi_medications_array_available", True)),
    )
    return ClaimsGeoScope(address_table_sql=address_table_sql, filter_year=filter_year, terms=tuple(terms))


async def resolve_claims_capabilities(request_session: Any, *, has_codes: bool, resolve_fn: Any) -> dict[str, bool]:
    """Resolve claims filter capabilities when codes are requested, or return the default map."""
    if not has_codes:
        return dict(DEFAULT_CLAIMS_CAPABILITIES)
    if request_session is not None:
        return await resolve_fn(session=request_session)
    return await resolve_fn()


def resolve_nearby_claims_filters(
    *,
    procedure_codes: Sequence[int],
    medication_codes: Sequence[int],
    filter_year: int | None,
    capabilities_by_name: Mapping[str, Any],
    is_verified_reader: bool,
    address_table_sql: str,
    is_unified_geo: bool,
) -> tuple[list[str], dict[str, int], ClaimsGeoScope | None]:
    """Build claims filter clauses, parameter bindings, and optional projected claims scope."""
    clauses, parameters_by_name = nearby_claims_code_filters(
        procedure_codes=procedure_codes,
        medication_codes=medication_codes,
        filter_year=filter_year,
        capabilities_by_name=capabilities_by_name,
        is_verified_reader=is_verified_reader,
    )
    claims_scope = build_nearby_claims_geo_scope(
        procedure_codes=procedure_codes,
        medication_codes=medication_codes,
        filter_year=filter_year,
        capabilities_by_name=capabilities_by_name,
        is_verified_reader=is_verified_reader,
        address_table_sql=address_table_sql,
        is_unified_geo=is_unified_geo,
    )
    return clauses, parameters_by_name, claims_scope


def attach_claims_scope_to_nearby(
    nearby_query: Any,
    provider_search: Any,
    claims_scope: ClaimsGeoScope | None,
) -> Any:
    """Attach claims_scope and activate provider_geo_search when claims arrays alone blocked projection."""
    if claims_scope is None:
        return nearby_query
    if nearby_query.search_provider_facts:
        return replace(nearby_query, claims_scope=claims_scope)
    if nearby_query.search_table_sql is not None or provider_search is None:
        return nearby_query
    from api.provider_geo_search import nearby_search_fields

    rewritten_extra = rewrite_projected_claims_clause(nearby_query.extra_clause, claims_scope)
    search_fields = nearby_search_fields(None, provider_search, rewritten_extra, nearby_query.ilike_clause)
    if not search_fields.get("search_provider_facts"):
        return nearby_query
    return replace(nearby_query, claims_scope=claims_scope, **search_fields)


def rewrite_projected_claims_clause(clause: str, claims_scope: ClaimsGeoScope | None) -> str:
    """Rewrite exact claims array predicates to location_key EXISTS predicates for provider_geo_search."""
    if claims_scope is None or not clause:
        return clause
    rewritten = clause
    for term in claims_scope.terms:
        if term.exact_clause != term.projected_clause and term.exact_clause in rewritten:
            rewritten = rewritten.replace(term.exact_clause, term.projected_clause, 1)
    return rewritten


def _remove_top_level_and_clause(clause: str, fragment: str) -> tuple[str, bool]:
    exact_prefix = "\n          AND " + fragment
    if exact_prefix in clause:
        return clause.replace(exact_prefix, "", 1), True
    pattern = re.compile(r"\n[ \t]*AND[ \t]+" + re.escape(fragment))
    updated, count = pattern.subn("", clause, count=1)
    return updated, count == 1


def strip_claims_clauses(extra_clause: str, claims_scope: ClaimsGeoScope | None) -> tuple[str, bool]:
    """Remove every active claims predicate from extra_clause once covered by claims_members."""
    if claims_scope is None or not extra_clause:
        return extra_clause, False
    remaining = extra_clause
    for term in claims_scope.terms:
        updated, was_removed = _remove_top_level_and_clause(remaining, term.projected_clause)
        if not was_removed:
            updated, was_removed = _remove_top_level_and_clause(remaining, term.exact_clause)
        if not was_removed:
            return extra_clause, False
        remaining = updated
    return remaining, True


def _claims_term_ctes(claims_scope: ClaimsGeoScope, index: int, term: ClaimsCodeTerm) -> list[str]:
    """Emit candidate-NPI CTE(s) for one procedure or medication term."""
    table_cte = f"_claims_table_{index}"
    term_cte = f"_claims_term_{index}"
    if term.kind == "procedure":
        table_where = f"pp.procedure_code = :{term.parameter_name}"
        year_filter = " AND pp.year = :filter_year" if claims_scope.filter_year is not None else ""
        in_yr_expr = "BOOL_OR(pp.year = :filter_year)" if claims_scope.filter_year is not None else "TRUE"
        array_col = "procedures_array"
        alias = "pp"
    else:
        # Cast parameter as integer first so asyncpg binds it as integer across all occurrences in the statement.
        table_where = (
            f"pr.rx_code_system = 'HP_RX_CODE' AND pr.rx_code = CAST(CAST(:{term.parameter_name} AS integer) AS text)"
        )
        year_filter = " AND pr.year = :filter_year" if claims_scope.filter_year is not None else ""
        in_yr_expr = "BOOL_OR(pr.year = :filter_year)" if claims_scope.filter_year is not None else "TRUE"
        array_col = "medications_array"
        alias = "pr"
    if not term.has_array:
        return [
            f"{term_cte} AS MATERIALIZED (\n"
            f"    SELECT DISTINCT {alias}.npi, TRUE AS in_yr\n"
            f"      FROM {term.table_relation} AS {alias}\n"
            f"     WHERE {table_where}{year_filter}\n"
            f"       AND {alias}.npi IS NOT NULL\n"
            ")"
        ]
    return [
        f"{table_cte} AS MATERIALIZED (\n"
        f"    SELECT {alias}.npi, {in_yr_expr} AS in_yr\n"
        f"      FROM {term.table_relation} AS {alias}\n"
        f"     WHERE {table_where}\n"
        f"       AND {alias}.npi IS NOT NULL\n"
        f"     GROUP BY {alias}.npi\n"
        ")",
        f"{term_cte} AS MATERIALIZED (\n"
        f"    SELECT npi, in_yr FROM {table_cte}\n"
        "    UNION ALL\n"
        "    SELECT DISTINCT ea.npi, FALSE AS in_yr\n"
        f"      FROM {claims_scope.address_table_sql} AS ea\n"
        f"     WHERE NOT EXISTS (SELECT 1 FROM {table_cte} OFFSET {_CLAIMS_ARRAY_UNION_CAP} LIMIT 1)\n"
        "       AND ea.type = 'primary'\n"
        f"       AND ea.{array_col} @> ARRAY[:{term.parameter_name}]::INTEGER[]\n"
        "       AND ea.npi IS NOT NULL\n"
        f"       AND NOT EXISTS (SELECT 1 FROM {table_cte} AS _ct_seen WHERE _ct_seen.npi = ea.npi)\n"
        ")",
    ]


def build_claims_scope_cte(
    claims_scope: ClaimsGeoScope,
    *,
    plan_member_sql: str | None,
    ilike_clause: str,
    can_materialize_name: bool,
) -> tuple[str, str, str]:
    """Build materialized claims_members CTEs and optional deferred row-level array verification."""
    cte_blocks: list[str] = []
    for index, term in enumerate(claims_scope.terms):
        cte_blocks.extend(_claims_term_ctes(claims_scope, index, term))
    from_parts = ["_claims_term_0 AS _ct0"]
    for index in range(1, len(claims_scope.terms)):
        from_parts.append(f"JOIN _claims_term_{index} AS _ct{index} ON _ct{index}.npi = _ct0.npi")
    if plan_member_sql:
        from_parts.append(
            f"JOIN (SELECT DISTINCT npi FROM ({plan_member_sql}) AS _plan_scope WHERE npi IS NOT NULL) "
            "AS _cp ON _cp.npi = _ct0.npi"
        )
    where_line = ""
    if can_materialize_name and ilike_clause:
        from_parts.append("JOIN mrf.npi AS d ON d.npi = _ct0.npi")
        where_line = f"\n     WHERE TRUE{ilike_clause}"
    in_yr_expr = " AND ".join(f"_ct{index}.in_yr" for index in range(len(claims_scope.terms)))
    joined_from = "\n      ".join(from_parts)
    cte_blocks.append(
        "claims_members AS MATERIALIZED (\n"
        f"    SELECT _ct0.npi, ({in_yr_expr}) AS _claims_in_filter_year\n"
        f"      FROM {joined_from}{where_line}\n"
        ")"
    )
    deferred_claims = ""
    if claims_scope.has_array_fallback:
        checks = " AND ".join(term.projected_clause for term in claims_scope.terms)
        deferred_claims = f"\n          AND (a._claims_in_filter_year OR ({checks}))"
    return ",\n".join(cte_blocks), "claims_members", deferred_claims


__all__ = (
    "ClaimsCodeTerm",
    "ClaimsGeoScope",
    "DEFAULT_CLAIMS_CAPABILITIES",
    "_medication_filter_clause",
    "_procedure_filter_clause",
    "attach_claims_scope_to_nearby",
    "build_claims_scope_cte",
    "build_nearby_claims_geo_scope",
    "nearby_claims_code_filters",
    "resolve_claims_capabilities",
    "resolve_nearby_claims_filters",
    "rewrite_projected_claims_clause",
    "strip_claims_clauses",
)
