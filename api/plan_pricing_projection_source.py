# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Sealed rate-code and provider inputs for plan-pricing projections."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping

from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api import ptg2_geo_projection as geo_projection
from api.address_source_filter import address_source_filter_sql, parse_min_address_sources
from api.network_address_scope import (
    current_network_address_scope,
    scoped_address_parameters,
    scoped_address_relation_sql,
)
from api.npi_address_score_helpers import _non_overlapping_facility_ownership_sql
from api.plan_pricing_projection_contract import (
    SCHEMA,
    ZIP5,
    ProjectionCandidateInputs,
    projection_code_identity,
    row_mapping,
    table,
)
from api.ptg2_candidate_audit import PTG2CandidateAuditAccess
from api.ptg2_tables import read_serving_tables, snapshot_serving_tables

PROVIDER_BATCH_SIZE = 5_000
MAX_PROVIDER_ROWS_PER_BATCH = 100_000


@dataclass(frozen=True)
class BindingProjection:
    binding: dict[str, Any]
    serving_tables: Any
    code_rows_by_identity: dict[tuple[str, str], list[dict[str, Any]]]
    raw_code_row_count: int


def _group_code_rows(code_result: Any, serving: Any) -> dict[tuple[str, str], list[dict[str, Any]]]:
    code_rows_by_identity: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for raw_code_row in code_result:
        code_by_field = serving._canonical_code_metadata_row(raw_code_row)
        code_identity = projection_code_identity(
            code_by_field.get("reported_code_system"),
            code_by_field.get("reported_code"),
        )
        if code_identity is not None:
            code_rows_by_identity[code_identity].append(code_by_field)
    return dict(code_rows_by_identity)


async def binding_source(
    session: Any,
    binding: Mapping[str, Any],
    *,
    candidate_audit_access: PTG2CandidateAuditAccess | None = None,
) -> tuple[Any, tuple[Any, ...]]:
    """Validate logical authority and identify its sealed physical read."""

    from api import ptg2_serving as serving

    snapshot_id = str(binding["snapshot_id"])
    options_by_name = {}
    if candidate_audit_access is not None:
        if type(candidate_audit_access) is not PTG2CandidateAuditAccess or not candidate_audit_access.is_match(
            snapshot_id=snapshot_id,
            source_key=binding.get("source_key"),
            plan_id=binding["plan_id"],
            plan_market_type=binding.get("market_type") or binding.get("plan_market_type"),
        ):
            raise ValueError("pricing projection candidate binding authority differs")
        options_by_name["candidate_audit_access"] = candidate_audit_access
    serving_tables = await snapshot_serving_tables(session, snapshot_id, **options_by_name)
    serving._require_strict_shared_v3(serving_tables)
    source_key = str(binding.get("source_key") or "").strip().lower()
    if (
        serving_tables.snapshot_id != snapshot_id
        or not source_key
        or source_key != str(serving_tables.source_key or "").strip().lower()
    ):
        raise ValueError("pricing projection binding source scope is invalid")
    plan_id = str(binding["plan_id"]).strip()
    market_type = serving._normalized_plan_market_type(binding.get("market_type") or binding.get("plan_market_type"))
    effective_market_type = await _binding_market_type(session, serving, snapshot_id, plan_id, market_type)
    if effective_market_type is None:
        raise ValueError("pricing projection binding plan scope is unavailable")
    read_identity = (
        serving_tables.storage_generation,
        serving._required_shared_snapshot_key(serving_tables),
        serving_tables.coverage_scope_id,
        plan_id,
        effective_market_type,
    )
    return serving_tables, _physical_read_identity(serving_tables, read_identity)


async def _binding_market_type(session, serving, snapshot_id, plan_id, market_type):
    """Keep the original plan predicate and guard its effective market before use."""
    plan_scope = serving._shared_plan_scope_table()
    scope_result = await session.execute(
        text(f"""
            SELECT plan_market_type
              FROM {plan_scope}
             WHERE snapshot_id = :snapshot_id
               AND plan_id = :plan_id
               AND (:market_type = '' OR plan_market_type = :market_type)
             ORDER BY plan_market_type
             LIMIT 1
        """),
        {"snapshot_id": snapshot_id, "plan_id": plan_id, "market_type": market_type},
    )
    return scope_result.scalar_one_or_none()


def _physical_read_identity(serving_tables, legacy_identity):
    """Source layout keys are only unique within their authenticated physical family."""
    physical = getattr(serving_tables, "physical_binding", None)
    if physical is None:
        return legacy_identity
    return (
        *legacy_identity,
        physical.dataset_id,
        physical.schema_name,
        physical.payload_snapshot_id,
        physical.relations,
    )


async def binding_projection(
    session: Any,
    binding: dict[str, Any],
    *,
    maximum_code_rows: int | None = None,
    serving_tables: Any = None,
    candidate_audit_access: PTG2CandidateAuditAccess | None = None,
) -> BindingProjection:
    """Read the sealed code scope for one release binding."""

    from api import ptg2_serving as serving

    if serving_tables is None:
        serving_tables, _read_identity = await binding_source(
            session, binding, candidate_audit_access=candidate_audit_access
        )
    elif getattr(serving_tables, "physical_binding", None) is not None:
        serving_tables = await read_serving_tables(
            session,
            str(binding["snapshot_id"]),
            serving_tables=serving_tables,
            candidate_audit_access=candidate_audit_access,
        )
    code_statement, parameters_by_name = _binding_code_query(
        serving,
        serving_tables,
        binding,
        maximum_code_rows,
    )
    code_result = await session.execute(code_statement, parameters_by_name)
    raw_code_rows = list(code_result)
    if maximum_code_rows is not None and len(raw_code_rows) > maximum_code_rows:
        raise ValueError("pricing projection code-row bound exceeded")
    return BindingProjection(
        binding,
        serving_tables,
        _group_code_rows(raw_code_rows, serving),
        len(raw_code_rows),
    )


def _binding_code_query(
    serving: Any,
    serving_tables: Any,
    binding: Mapping[str, Any],
    maximum_code_rows: int | None,
) -> tuple[Any, dict[str, Any]]:
    """Build the plan-scoped sealed-code query and its bound parameters."""

    scope_join_sql, filters, parameters_by_name, plan_order = serving._shared_v3_code_scope_sql(
        serving_tables,
        requested_plan=str(binding["plan_id"]),
        plan_market_type=str(binding.get("market_type") or binding.get("plan_market_type") or ""),
    )
    filters.append("code_metadata.snapshot_key = :shared_snapshot_key")
    parameters_by_name["shared_snapshot_key"] = serving._required_shared_snapshot_key(serving_tables)
    limit_sql = ""
    if maximum_code_rows is not None:
        if maximum_code_rows <= 0:
            raise ValueError("pricing projection code-row bound is invalid")
        parameters_by_name["projection_code_row_limit"] = maximum_code_rows + 1
        limit_sql = "LIMIT :projection_code_row_limit"
    physical = getattr(serving_tables, "physical_binding", None)
    if getattr(serving_tables, "uses_code_dict", False):
        code_relation = serving._shared_v3_code_table(serving_tables)
    else:
        code_relation = serving._shared_v3_code_table() if physical is None else physical.relation("ptg2_v3_code")
    return (
        text(
            f"""
            SELECT code_metadata.code_key,
                   logical_scope.plan_id,
                   logical_scope.plan_market_type,
                   code_metadata.reported_code_system,
                   code_metadata.reported_code,
                   code_metadata.negotiation_arrangement,
                   code_metadata.billing_code_type_version,
                   code_metadata.source_name,
                   code_metadata.source_description,
                   code_metadata.rate_count
             FROM {code_relation} code_metadata
              {scope_join_sql}
             WHERE {" AND ".join(filters)}
             ORDER BY {plan_order}, code_metadata.code_key
             {limit_sql}
            """
        ),
        parameters_by_name,
    )


_OWNERSHIP_PROBE_COLUMNS = ("npi", "address_key", "entity_type", "type")


def _pricing_address_relations(
    candidate_inputs: Any = None,
    *,
    use_scoped: bool = False,
    schema_name: str | None = None,
) -> tuple[str, str, str, Any]:
    """Return (address_relation, own_relation, probe_relation, active_scope) for pricing address queries."""
    if candidate_inputs is not None:
        rel = candidate_inputs.relation("entity_address_unified")
        return rel, rel, rel, None
    active_schema = schema_name or contract.SCHEMA
    if not use_scoped:
        rel = table("entity_address_unified")
        return rel, rel, rel, None
    scope = current_network_address_scope()
    unscoped_ref = f"{active_schema}.entity_address_unified"
    address_relation = scoped_address_relation_sql(unscoped_ref, location_lookup=True)
    if scope is None:
        return address_relation, address_relation, address_relation, None
    own_cols = _OWNERSHIP_PROBE_COLUMNS if scope.legacy_checksums is None else None
    own_relation = scoped_address_relation_sql(unscoped_ref, location_lookup=True, columns=own_cols)
    compact = scope.manifest.compact_layout
    if compact is not None:
        probe_relation = f'"{compact.base.schema_name}"."{compact.base.table_name}"'
    else:
        probe_relation = f'"{scope.manifest.schema_name}".entity_address_unified'
    return address_relation, own_relation, probe_relation, scope


async def scoped_ownership_guard_clause(
    session: Any,
    *,
    alias: str = "addr",
    candidate_inputs: Any = None,
    use_scoped: bool = False,
    schema_name: str | None = None,
) -> str:
    """Return an AND-prefixed facility-ownership guard bound to the exact physical or pinned address relation."""
    _addr_rel, own_relation, probe_relation, scope = _pricing_address_relations(
        candidate_inputs, use_scoped=use_scoped, schema_name=schema_name
    )
    pinned_cols = getattr(scope.manifest, "address_columns", None) if scope is not None else None
    if pinned_cols:
        col_set = set(pinned_cols)
    elif not hasattr(session, "scalar"):
        return f"AND {_non_overlapping_facility_ownership_sql(alias, own_relation)}"
    else:
        cols = await session.scalar(
            text(
                "SELECT array_agg(attname::text) FROM pg_catalog.pg_attribute "
                "WHERE attrelid = to_regclass(:table_ref) AND attnum > 0 AND NOT attisdropped"
            ),
            {"table_ref": probe_relation},
        )
        col_set = set(cols) if isinstance(cols, (list, tuple, set, frozenset)) else set()
    if "entity_type" not in col_set:
        return ""
    guard = _non_overlapping_facility_ownership_sql(alias, own_relation, has_inferred_npi=("inferred_npi" in col_set))
    return f"AND {guard}"


_PROJECTED_STATE_SQL = (
    "CASE WHEN UPPER(BTRIM(COALESCE(addr.state_name, ''))) ~ '^[A-Z]{2}$' THEN UPPER(BTRIM(addr.state_name)) "
    "WHEN UPPER(BTRIM(COALESCE(addr.state_code, ''))) ~ '^[A-Z]{2}$' THEN UPPER(BTRIM(addr.state_code)) END"
)


def _assured_addresses_sql(
    serving: Any,
    *,
    candidate_inputs=None,
    min_address_sources=0,
    filter_state_score=False,
    ownership_clause: str | None = None,
) -> str:
    """Build the assured-addresses CTE with facility-ownership, state-score, and source filters."""
    min_address_sources = parse_min_address_sources({"min_address_sources": min_address_sources})
    # Score the actual row, since the same address key can belong to several providers or offices.
    # Retain other states for cross-state ZIP deduplication, as in the published copy.
    score_sql = (
        f"AND ({_PROJECTED_STATE_SQL} IS DISTINCT FROM :address_state "
        "OR COALESCE(addr.confidence_score, 0) >= :min_address_score)"
        if filter_state_score
        else ""
    )
    use_scoped = candidate_inputs is None and bool(
        min_address_sources or (filter_state_score and current_network_address_scope() is not None)
    )
    address_relation, own_relation, _probe_rel, _scope = _pricing_address_relations(
        candidate_inputs, use_scoped=use_scoped
    )
    evidence_level_sql = (
        geo_projection.evidence_level_from_source_id_sql("addr.geo_evidence_source_id")
        if candidate_inputs is not None
        else serving._ptg2_geo_evidence_level_sql("addr")
    )
    effective_ownership_sql = (
        f"AND {_non_overlapping_facility_ownership_sql('addr', own_relation)}"
        if ownership_clause is None
        else ownership_clause
    )
    source_filter_sql = f"AND {address_source_filter_sql('addr', min_address_sources)}" if min_address_sources else ""
    return f"""
        WITH source_npis AS MATERIALIZED (
            SELECT UNNEST(CAST(:npis AS bigint[])) AS npi
        ), assured_addresses AS MATERIALIZED (
            SELECT addr.*, COALESCE(addr.zip5, LEFT(COALESCE(addr.postal_code, ''), 5)) AS projected_zip5,
                   {_PROJECTED_STATE_SQL} AS projected_state, {evidence_level_sql} AS geo_evidence_level
              FROM {address_relation} addr
              JOIN source_npis ON source_npis.npi = addr.npi
             WHERE addr.type IN ('practice', 'primary', 'secondary', 'site')
               AND ({evidence_level_sql}) IS NOT NULL
               {effective_ownership_sql}
               {score_sql}
               {source_filter_sql}
               AND COALESCE(addr.zip5, LEFT(COALESCE(addr.postal_code, ''), 5)) ~ '^[0-9]{{5}}$'
        )
    """


def _ranked_addresses_sql(serving: Any) -> str:
    display_rank_sql = serving.address_display_rank_sql("addr")
    type_rank_sql = """CASE addr.type
        WHEN 'practice' THEN 0
        WHEN 'primary' THEN 1
        WHEN 'secondary' THEN 2
        WHEN 'site' THEN 3
        ELSE 4
    END"""
    return f"""
        , zip_ranked_addresses AS MATERIALIZED (
            SELECT addr.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY addr.npi, addr.projected_zip5
                       ORDER BY {display_rank_sql},
                                {type_rank_sql},
                                addr.checksum,
                                addr.location_key
                   ) AS zip_address_rank
              FROM assured_addresses addr
        ), ranked_addresses AS MATERIALIZED (
            SELECT addr.*,
                   CASE WHEN addr.projected_state IS NOT NULL THEN
                       ROW_NUMBER() OVER (
                           PARTITION BY addr.npi, addr.projected_state
                           ORDER BY {display_rank_sql},
                                    {type_rank_sql},
                                    addr.checksum,
                                    addr.location_key
                       )
                   END AS state_address_rank
              FROM zip_ranked_addresses addr
             WHERE addr.zip_address_rank = 1
        )
    """


def _address_payload_sql() -> str:
    return """jsonb_build_object(
        'npi', source_npis.npi,
        'type', addr.type,
        'checksum', addr.checksum,
        'first_line', addr.first_line,
        'second_line', addr.second_line,
        'city', addr.city_name,
        'state', addr.projected_state,
        'postal_code', COALESCE(
            NULLIF(BTRIM(addr.postal_code), ''), addr.projected_zip5
        ),
        'country_code', addr.country_code,
        'telephone_number', addr.telephone_number,
        'fax_number', addr.fax_number,
        'phone_number', addr.phone_number,
        'phone_extension', addr.phone_extension,
        'fax_number_digits', addr.fax_number_digits,
        'fax_extension', addr.fax_extension,
        'address_key', addr.address_key::text,
        'address_site_key', addr.premise_key::text,
        'premise_key', addr.premise_key::text,
        'location_key', addr.location_key,
        'address_precision', addr.address_precision,
        'county_fips', addr.county_fips,
        'address_sources', addr.address_sources,
        'source_record_ids', addr.source_record_ids,
        'source_count', addr.source_count,
        'multi_source_confirmed', addr.multi_source_confirmed,
        'source_mask', addr.source_mask,
        'address_source_mask', addr.address_source_mask,
        'location_confidence_id', addr.location_confidence_id,
        'lat', addr.lat,
        'long', addr.long
    )::text"""


def provider_taxonomy_summary_lateral_sql(
    npi_sql: str,
    alias: str = "tax",
    *,
    schema: str = SCHEMA,
    candidate_inputs=None,
) -> str:
    """Render the existing ordered taxonomy summary against exact selected inputs."""
    taxonomy_relation = f"{schema}.npi_taxonomy"
    vocabulary_relation = f"{schema}.nucc_taxonomy"
    if candidate_inputs is not None:
        if type(candidate_inputs) is not ProjectionCandidateInputs:
            raise ValueError("pricing projection candidate inputs are invalid")
        taxonomy_relation = candidate_inputs.relation("npi_taxonomy")
        vocabulary_relation = candidate_inputs.relation("nucc_taxonomy")
    taxonomy_order_sql = "(UPPER(COALESCE(nt.healthcare_provider_primary_taxonomy_switch, '')) = 'Y') DESC, nt.checksum"
    return f"""
        LEFT JOIN LATERAL (
            SELECT
                array_agg(nt.healthcare_provider_taxonomy_code ORDER BY {taxonomy_order_sql}) AS taxonomy_codes,
                array_agg(COALESCE(nucc.display_name, nucc.classification) ORDER BY {taxonomy_order_sql}) AS specialties,
                array_remove(array_agg(NULLIF(nucc.classification, '') ORDER BY {taxonomy_order_sql}), NULL) AS classifications,
                array_remove(array_agg(NULLIF(nucc.specialization, '') ORDER BY {taxonomy_order_sql}), NULL) AS specializations,
                (array_agg(COALESCE(nucc.display_name, nucc.classification) ORDER BY {taxonomy_order_sql}))[1] AS primary_specialty,
                (array_remove(array_agg(NULLIF(nucc.specialization, '') ORDER BY {taxonomy_order_sql}), NULL))[1] AS primary_specialization
            FROM {taxonomy_relation} nt
            LEFT JOIN {vocabulary_relation} nucc
              ON nucc.code = nt.healthcare_provider_taxonomy_code
            WHERE nt.npi = {npi_sql}
        ) {alias} ON TRUE
    """


def _provider_selection_sql(serving: Any, *, candidate_inputs=None) -> str:
    options_by_name = {} if candidate_inputs is None else {"candidate_inputs": candidate_inputs}
    taxonomy_sql = serving._provider_taxonomy_summary_lateral_sql(
        "source_npis.npi",
        **options_by_name,
    )
    npi_relation = table("npi") if candidate_inputs is None else candidate_inputs.relation("npi")
    address_payload_sql = _address_payload_sql()
    return f"""
        SELECT source_npis.npi,
               {serving._ptg2_provider_name_sql("n")} AS provider_name,
               n.entity_type_code,
               n.provider_credential_text AS credential,
               n.provider_sex_code,
               COALESCE(tax.taxonomy_codes, ARRAY[]::varchar[]) AS taxonomy_codes,
               COALESCE(tax.specialties, ARRAY[]::varchar[]) AS specialties,
               COALESCE(tax.classifications, ARRAY[]::varchar[]) AS classifications,
               COALESCE(tax.specializations, ARRAY[]::varchar[]) AS specializations,
               tax.primary_specialty,
               tax.primary_specialization,
               addr.city_name AS city,
               addr.projected_state AS state,
               addr.projected_zip5 AS zip5,
               CONCAT('entity_address_unified:', addr.location_key)
                   AS location_hash,
               'entity_address_unified'::varchar AS location_source,
               'entity_address_unified'::varchar AS location_confidence_code,
               addr.state_address_rank,
               addr.geo_evidence_level AS _geo_evidence_level,
               {serving._geo_evidence_source_id_sql("addr.geo_evidence_level")}
                   AS _geo_evidence_source_id,
               {address_payload_sql} AS address_payload
         FROM source_npis
          LEFT JOIN {npi_relation} n ON n.npi = source_npis.npi
          JOIN ranked_addresses addr
            ON addr.npi = source_npis.npi
           AND addr.zip_address_rank = 1
         {taxonomy_sql}
         ORDER BY source_npis.npi, addr.projected_state, addr.projected_zip5
         LIMIT :provider_row_limit
    """


def _provider_rows_sql(
    *,
    candidate_inputs=None,
    min_address_sources=0,
    filter_state_score=False,
    ownership_clause: str | None = None,
) -> str:
    from api import ptg2_serving as serving

    return "".join(
        (
            _assured_addresses_sql(
                serving,
                candidate_inputs=candidate_inputs,
                min_address_sources=min_address_sources,
                filter_state_score=filter_state_score,
                ownership_clause=ownership_clause,
            ),
            _ranked_addresses_sql(serving),
            _provider_selection_sql(serving, candidate_inputs=candidate_inputs),
        )
    )


def _append_provider_rows(
    provider_rows_by_npi: dict[int, list[dict[str, Any]]],
    provider_result: Any,
) -> list[dict[str, Any]]:
    appended_rows: list[dict[str, Any]] = []
    for raw_provider_row in provider_result:
        provider_by_field = row_mapping(raw_provider_row)
        npi = int(provider_by_field["npi"])
        zip5 = str(provider_by_field.get("zip5") or "")[:5]
        if not ZIP5.fullmatch(zip5):
            continue
        provider_by_field["zip5"] = zip5
        provider_by_field["state"] = str(provider_by_field.get("state") or "").strip().upper() or None
        state_address_rank = provider_by_field.get("state_address_rank")
        provider_by_field["state_address_rank"] = int(state_address_rank) if state_address_rank is not None else None
        provider_rows_by_npi[npi].append(provider_by_field)
        appended_rows.append(provider_by_field)
    return appended_rows


_WITNESS_PROVENANCE_OPTIONS = {
    "include_response_evidence": True,
    "use_stored_only": False,
    "strict_stored_identity": True,
    "backfill_admitted_source_record_ids": True,
}


async def _hydrate_state_address_provenance(
    session: Any,
    provider_rows: list[dict[str, Any]],
    *,
    candidate_inputs=None,
) -> None:
    from api import ptg2_serving as serving

    witness_rows = [
        provider_by_field for provider_by_field in provider_rows if provider_by_field.get("state_address_rank") == 1
    ]
    if not witness_rows:
        return
    expected_count = len(witness_rows)
    status = await serving._hydrate_address_provenance(
        session,
        witness_rows,
        **_WITNESS_PROVENANCE_OPTIONS,
        **({} if candidate_inputs is None else {"candidate_inputs": candidate_inputs}),
    )
    if status != "available" or len(witness_rows) != expected_count:
        raise ValueError("pricing projection provider-state provenance is incomplete")


async def _hydrate_page_state_provenance(session: Any, provider_rows: list[dict[str, Any]], state: str) -> None:
    """Prove a read-time page's in-state witnesses; one without admitted lineage is dropped, as if unassured."""
    from api import ptg2_serving as serving

    witness_rows = [row for row in provider_rows if row.get("state") == state and row.get("state_address_rank") == 1]
    if not witness_rows:
        return
    # Hydration drops every witness when the evidence table is missing, which must not read as empty pages.
    if not await serving._is_relation_available(session, f"{serving.PTG2_SCHEMA}.entity_address_evidence"):
        raise ValueError("pricing projection provider-state provenance is unavailable")
    requested_rows = list(witness_rows)
    if await serving._hydrate_address_provenance(session, witness_rows, **_WITNESS_PROVENANCE_OPTIONS) != "available":
        raise ValueError("pricing projection provider-state provenance is unavailable")
    proven_row_ids = {id(row) for row in witness_rows}
    for row in requested_rows:
        if id(row) not in proven_row_ids:
            row["state_address_rank"] = None


async def projection_provider_rows_for_npis(
    session: Any,
    npis: Iterable[int],
    *,
    candidate_inputs=None,
    min_address_sources=0,
    min_address_score=0,
    address_state=None,
) -> dict[int, tuple[dict[str, Any], ...]]:
    """Rank one assured office per NPI and ZIP, applying the requested state page's floor before ranking."""

    normalized_npis = sorted({int(npi) for npi in npis if int(npi) > 0})
    provider_rows_by_npi: dict[int, list[dict[str, Any]]] = defaultdict(list)
    use_scoped = candidate_inputs is None and bool(
        min_address_sources or (address_state is not None and current_network_address_scope() is not None)
    )
    ownership_clause = await scoped_ownership_guard_clause(
        session, alias="addr", candidate_inputs=candidate_inputs, use_scoped=use_scoped
    )
    provider_statement = text(
        _provider_rows_sql(
            candidate_inputs=candidate_inputs,
            min_address_sources=min_address_sources,
            filter_state_score=address_state is not None,
            ownership_clause=ownership_clause,
        )
    )
    for start in range(0, len(normalized_npis), PROVIDER_BATCH_SIZE):
        npi_batch = normalized_npis[start : start + PROVIDER_BATCH_SIZE]
        provider_result = await session.execute(
            provider_statement,
            {
                "npis": npi_batch,
                **(
                    {}
                    if address_state is None
                    else {"min_address_score": min_address_score, "address_state": address_state}
                ),
                "provider_row_limit": MAX_PROVIDER_ROWS_PER_BATCH + 1,
                **(
                    scoped_address_parameters(
                        {"min_address_sources": min_address_sources} if min_address_sources else {}
                    )
                    if use_scoped
                    else {}
                ),
            },
        )
        provider_rows = list(provider_result)
        if len(provider_rows) > MAX_PROVIDER_ROWS_PER_BATCH:
            raise ValueError("pricing projection provider-row bound exceeded")
        appended_rows = _append_provider_rows(provider_rows_by_npi, provider_rows)
        if address_state is not None:
            await _hydrate_page_state_provenance(session, appended_rows, address_state)
            continue
        await _hydrate_state_address_provenance(
            session, appended_rows, **({} if candidate_inputs is None else {"candidate_inputs": candidate_inputs})
        )
    return {npi: tuple(provider_rows) for npi, provider_rows in provider_rows_by_npi.items()}


def numeric_rates(
    prices: Iterable[Mapping[str, Any]],
) -> tuple[Decimal, ...]:
    """Retain finite non-negative negotiated rates as exact decimals."""

    numeric_rates_list: list[Decimal] = []
    for price_by_field in prices:
        raw_rate = price_by_field.get("negotiated_rate")
        try:
            rate = Decimal(str(raw_rate).strip())
        except InvalidOperation, TypeError, ValueError:
            continue
        if rate.is_finite() and rate >= 0:
            numeric_rates_list.append(rate)
    return tuple(numeric_rates_list)


def eligible_projection_providers(
    providers: Iterable[dict[str, Any]],
    code_identity: tuple[str, str],
) -> list[dict[str, Any]]:
    """Apply the serving reader's inferred-taxonomy rule before projection."""

    from api import ptg2_serving as serving

    code_system, code = code_identity
    rule = serving._inferred_provider_taxonomy_rule({"code_system": code_system, "code": code})
    provider_rows_list = list(providers)
    if rule is None:
        return provider_rows_list
    eligible_taxonomy_codes = frozenset(rule.taxonomy_codes)
    return [
        provider_by_field
        for provider_by_field in provider_rows_list
        if provider_by_field.get("entity_type_code") == 1
        and eligible_taxonomy_codes.intersection(
            str(taxonomy_code or "").strip().upper() for taxonomy_code in provider_by_field.get("taxonomy_codes") or ()
        )
    ]
