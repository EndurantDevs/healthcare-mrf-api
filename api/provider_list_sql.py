# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-list SQL helpers isolated from transport and compiler modules."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from typing import Any

from sqlalchemy import BigInteger, bindparam, column, func, literal_column, select, table, text
from sqlalchemy.dialects.postgresql import ARRAY

from api.address_score_filter import address_score_filter_sql
from api.address_source_filter import address_source_filter_sql
from api.custom_import_provider_sql import ProviderImportQuery, merge_native_params
from api.network_address_scope import (
    current_network_address_scope,
    is_scoped_address_relation,
    scoped_address_parameters,
    scoped_address_relation_sql,
)
from api.npi_address_score_helpers import _non_overlapping_facility_ownership_sql
from api.provider_directory_dataset_sql import named_source_data_sql
from api.provider_profile_snapshot import provider_read_savepoint
from api.provider_search_sql import ProviderPageSource
from api.telehealth_filter import split_telehealth_exclude_clause, telehealth_modality_sql
from db.connection import ConnectionProxy
from db.models import EntityAddressUnified, NPIAddress
from process.custom_import.read_core import _local_statement_timeout
from process.provider_directory_address_overlay_collapse import (
    OVERLAY_MEMBER_COLUMN,
    member_array_sql,
    member_resource_id_sql,
)

_LOGGER = logging.getLogger(__name__)
_NPI_COUNT_READ_SCOPE: ContextVar[tuple[Any, float] | None] = ContextVar("npi_count_read_scope", default=None)

_CUSTOM_IMPORT_PROVIDER_RELATION = "custom_import_provider_relation"
_NATIVE_PROVIDER_RELATION = "native_eligible_npis"
GEO_SERVICE_LOCATION_TYPES = ("primary", "secondary", "practice", "site")
MIN_PROVIDER_LIST_PHONE_CANDIDATES = 100
MAX_PROVIDER_LIST_PHONE_CANDIDATES = 500


def _current_provider_directory_phone_ctes_sql(
    schema: str = "mrf",
    *,
    has_member_record_ids: bool = True,
    exclude_telehealth_only: bool = False,
) -> str:
    member_column_sql = f",\n           overlay.{OVERLAY_MEMBER_COLUMN}" if has_member_record_ids else ""
    telehealth_clause = (
        "\n       AND NOT COALESCE(overlay.is_telehealth_only, false)" if exclude_telehealth_only else ""
    )
    return f"""
current_provider_directory_runs AS MATERIALIZED (
    SELECT source.source_id, dataset.dataset_id,
           COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)::varchar
               AS run_id
      FROM {schema}.provider_directory_source AS source
      JOIN {schema}.provider_directory_endpoint_dataset AS dataset
        ON dataset.endpoint_id = source.endpoint_id
     WHERE dataset.is_current IS TRUE
       AND dataset.status = 'published'
       AND dataset.published_at IS NOT NULL
       AND dataset.superseded_at IS NULL
), matching_provider_directory_phone_rows AS MATERIALIZED (
    SELECT overlay.npi, overlay.address_key, overlay.source_id,
           overlay.last_seen_run_id, overlay.source_record_id,
           overlay.resource_type, overlay.resource_id{member_column_sql}
      FROM {schema}.provider_directory_address_overlay AS overlay
     WHERE overlay.phone_number = :phone_digits
       AND overlay.phone_number IS NOT NULL
       AND overlay.phone_number <> ''
       AND overlay.npi IS NOT NULL
       AND overlay.address_key IS NOT NULL{telehealth_clause}
)
"""


def _provider_directory_phone_overlay_arm_sql(
    schema: str = "mrf",
    *,
    has_member_record_ids: bool = True,
    overlay_exists_sql: str = "",
) -> str:
    if has_member_record_ids:
        record_id_expr = "member.source_record_id::varchar"
        member_unnest_sql = (
            f"\n      CROSS JOIN LATERAL unnest({member_array_sql('overlay')}) AS member(source_record_id)"
        )
        resource_id_expr = member_resource_id_sql("overlay", "member.source_record_id")
    else:
        record_id_expr = "overlay.source_record_id::varchar"
        member_unnest_sql = ""
        resource_id_expr = "overlay.resource_id"
    return f"""    SELECT DISTINCT
           overlay.npi::bigint AS provider_npi,
           overlay.address_key,
           true AS provider_directory_matched,
           overlay.source_id::varchar,
           {record_id_expr} AS source_record_id,
           NULL::integer AS source_count
      FROM matching_provider_directory_phone_rows AS overlay
      JOIN current_provider_directory_runs AS current_run
        ON current_run.source_id = overlay.source_id
       AND current_run.run_id = overlay.last_seen_run_id{member_unnest_sql}
      JOIN LATERAL (
          SELECT 1
            FROM {schema}.provider_directory_dataset_resource AS dataset_resource
           WHERE dataset_resource.dataset_id = current_run.dataset_id
             AND dataset_resource.resource_type = overlay.resource_type
             AND dataset_resource.resource_id = {resource_id_expr}
           LIMIT 1
      ) AS membership ON true{overlay_exists_sql}"""


_CURRENT_PROVIDER_DIRECTORY_PHONE_CTES = _current_provider_directory_phone_ctes_sql()

_PHONE_CANDIDATE_ROWS_CTE = f"""
phone_candidate_rows AS MATERIALIZED (
    SELECT DISTINCT
           COALESCE(phone_address.npi, phone_address.inferred_npi)::bigint AS provider_npi,
           phone_address.address_key,
           false AS provider_directory_matched,
           NULL::varchar AS source_id,
           NULL::varchar AS source_record_id,
           phone_address.source_count::integer AS source_count
      FROM {{address_table_sql}} AS phone_address
     WHERE phone_address.type IN ({{service_types}})
       AND phone_address.address_key IS NOT NULL
       AND COALESCE(phone_address.npi, phone_address.inferred_npi) IS NOT NULL
       AND {{direct_phone}}
    UNION ALL
{_provider_directory_phone_overlay_arm_sql()}
)
"""

_RANKED_PHONE_CANDIDATE_CTES = """
phone_candidates_unranked AS MATERIALIZED (
    SELECT candidate.provider_npi, candidate.address_key,
           BOOL_OR(candidate.provider_directory_matched) AS provider_directory_matched,
           MAX(candidate.source_count) AS source_count
      FROM phone_candidate_rows AS candidate{candidate_filter_clause}
  GROUP BY candidate.provider_npi, candidate.address_key
), phone_candidate_best_addresses AS MATERIALIZED (
    SELECT DISTINCT ON (candidate.provider_npi)
           candidate.provider_npi, candidate.address_key,
           candidate.provider_directory_matched, candidate.source_count
      FROM phone_candidates_unranked AS candidate
  ORDER BY candidate.provider_npi,
           candidate.provider_directory_matched DESC,
           candidate.source_count DESC NULLS LAST,
           candidate.address_key
), phone_candidates AS MATERIALIZED (
    SELECT candidate.provider_npi, candidate.address_key,
           candidate.provider_directory_matched
      FROM phone_candidate_best_addresses AS candidate
  ORDER BY candidate.provider_directory_matched DESC,
           candidate.source_count DESC NULLS LAST,
           candidate.provider_npi,
           candidate.address_key
     {candidate_limit_clause}
), phone_provider_directory_evidence AS MATERIALIZED (
    SELECT evidence.provider_npi,
           ARRAY_AGG(evidence.source_record_id ORDER BY evidence.source_id)
               AS source_record_ids
      FROM (
            SELECT candidate.provider_npi, candidate.source_id,
                   MIN(candidate.source_record_id) AS source_record_id
              FROM phone_candidate_rows AS candidate
              JOIN phone_candidates AS selected_candidate
                ON selected_candidate.provider_npi = candidate.provider_npi
             WHERE candidate.provider_directory_matched
               AND candidate.source_id IS NOT NULL
               AND candidate.source_record_id IS NOT NULL
          GROUP BY candidate.provider_npi, candidate.source_id
      ) AS evidence
  GROUP BY evidence.provider_npi
)
"""


def _is_unified_address_table(address_table_sql: str) -> bool:
    return address_table_sql.endswith(f".{EntityAddressUnified.__tablename__}") or is_scoped_address_relation(
        address_table_sql
    )


def _address_zip5_filter(
    alias: str,
    address_table_sql: str,
    *,
    any_array: bool = False,
) -> str:
    # Match the plain (zip5, npi) serving index while preserving postal_code fallback for NULL zip5 rows.
    operator = "ANY (:zip_codes)" if any_array else ":zip_code"
    if _is_unified_address_table(address_table_sql):
        return (
            f"(COALESCE({alias}.zip5, LEFT(COALESCE({alias}.postal_code, ''), 5)) = {operator} "
            f"AND ({alias}.zip5 = {operator} OR {alias}.zip5 IS NULL))"
        )
    return f"LEFT({alias}.postal_code, 5) = {operator}"


def _address_phone_digits_filter(alias: str, address_table_sql: str) -> str:
    raw_digits = f"regexp_replace(COALESCE({alias}.telephone_number, ''), '[^0-9]', '', 'g')"
    if _is_unified_address_table(address_table_sql):
        return f"COALESCE(NULLIF({alias}.phone_number, ''), {raw_digits}) = :phone_digits"
    return f"{raw_digits} = :phone_digits"


def _provider_list_phone_candidate_limit(
    page_limit: int,
    page_offset: int = 0,
    *,
    count_query: bool = False,
) -> int:
    """Bound phone candidates while retaining enough rows for paging/filtering."""

    if count_query:
        return MAX_PROVIDER_LIST_PHONE_CANDIDATES
    requested_window = max(int(page_offset), 0) + max(int(page_limit), 1)
    return min(
        max(requested_window * 8, MIN_PROVIDER_LIST_PHONE_CANDIDATES),
        MAX_PROVIDER_LIST_PHONE_CANDIDATES,
    )


def _phone_address_qualifier_sql(
    alias: str,
    min_address_sources: int,
    min_address_score: int,
    is_score_explicit: bool,
    *,
    address_table_sql: str | None = None,
    has_entity_type: bool = True,
    has_inferred_npi: bool = True,
    modality: tuple[bool, bool] = (False, False),
) -> str:
    """Return combined source-count, modality, address-score, and facility-ownership predicates for phone lookups."""
    include_telehealth, has_telehealth_only = modality
    parts = [address_source_filter_sql(alias, min_address_sources)] if min_address_sources else []
    physical_parts: list[str] = []
    if min_address_score:
        physical_parts.append(
            address_score_filter_sql(
                alias, min_address_score, explicit=is_score_explicit, allow_null=not is_score_explicit
            )
        )
    if address_table_sql and _is_unified_address_table(address_table_sql) and has_entity_type:
        physical_parts.append(
            _non_overlapping_facility_ownership_sql(alias, address_table_sql, has_inferred_npi=has_inferred_npi)
        )
    physical_sql = " AND ".join(physical_parts) if physical_parts else "TRUE"
    modality_sql = telehealth_modality_sql(
        alias,
        include_telehealth=include_telehealth,
        physical_score_sql=physical_sql,
        has_telehealth_column=has_telehealth_only,
    )
    if modality_sql != "TRUE":
        parts.append(modality_sql)
    return " AND ".join(parts)


def _split_unified_phone_candidate_rows_sql(
    address_table_sql: str,
    service_types: str,
    qualifier_sql: str,
    overlay_exists_sql: str,
    *,
    schema: str = "mrf",
    has_member_record_ids: bool = True,
    has_inferred_npi: bool = True,
) -> str:
    """Use separate phone_number and telephone_number digit indexes via disjoint UNION ALL arms."""
    qualifier_clause = f"\n       AND {qualifier_sql}" if qualifier_sql else ""
    npi_expr = "COALESCE(phone_address.npi, phone_address.inferred_npi)" if has_inferred_npi else "phone_address.npi"
    overlay_arm_sql = _provider_directory_phone_overlay_arm_sql(
        schema,
        has_member_record_ids=has_member_record_ids,
        overlay_exists_sql=overlay_exists_sql,
    )
    return f"""
phone_candidate_rows AS MATERIALIZED (
    SELECT DISTINCT
           {npi_expr}::bigint AS provider_npi,
           phone_address.address_key,
           false AS provider_directory_matched,
           NULL::varchar AS source_id,
           NULL::varchar AS source_record_id,
           phone_address.source_count::integer AS source_count
      FROM {address_table_sql} AS phone_address
     WHERE phone_address.type IN ({service_types})
       AND phone_address.address_key IS NOT NULL
       AND {npi_expr} IS NOT NULL
       AND phone_address.phone_number = :phone_digits{qualifier_clause}
    UNION ALL
    SELECT DISTINCT
           {npi_expr}::bigint AS provider_npi,
           phone_address.address_key,
           false AS provider_directory_matched,
           NULL::varchar AS source_id,
           NULL::varchar AS source_record_id,
           phone_address.source_count::integer AS source_count
      FROM (
          SELECT * FROM {address_table_sql} AS phone_digits_row
           WHERE phone_digits_row.type IN ({service_types})
             AND phone_digits_row.telephone_number IS NOT NULL
             AND phone_digits_row.telephone_number <> ''
             AND regexp_replace(COALESCE(phone_digits_row.telephone_number, ''), '[^0-9]', '', 'g') = :phone_digits
          OFFSET 0
      ) AS phone_address
     WHERE phone_address.address_key IS NOT NULL
       AND {npi_expr} IS NOT NULL
       AND (phone_address.phone_number IS NULL OR phone_address.phone_number = ''){qualifier_clause}
    UNION ALL
{overlay_arm_sql}
)
"""


@dataclass(frozen=True)
class _PhoneCandidatesOptions:
    """Configuration for building unified phone-candidate CTEs."""

    is_bounded: bool = True
    editions: Any = ()
    min_address_sources: int = 0
    min_address_score: int = 0
    min_address_score_explicit: bool = False
    has_member_record_ids: bool = True
    schema: str = "mrf"
    has_entity_type: bool = True
    has_inferred_npi: bool = True
    include_telehealth: bool = False
    has_telehealth_only: bool = False
    has_overlay_telehealth_only: bool = False


def _phone_overlay_eligibility_clauses(
    address_table_sql: str,
    service_types: str,
    qual_npi_expr: str,
    qualifying_sql: str,
    *,
    has_threshold: bool,
) -> tuple[str, str]:
    """Return overlay arm and unranked-candidate eligibility SQL preserving raw zero-threshold overlay evidence."""
    qualifying_and = f" AND {qualifying_sql}" if qualifying_sql else ""
    if has_threshold:
        return (
            f" WHERE EXISTS (SELECT 1 FROM {address_table_sql} qualifying_address "
            f"WHERE qualifying_address.type IN ({service_types}) "
            f"AND {qual_npi_expr} = overlay.npi "
            f"AND qualifying_address.address_key = overlay.address_key{qualifying_and})",
            "",
        )
    return (
        "",
        f"\n     WHERE (NOT candidate.provider_directory_matched "
        f"OR EXISTS (SELECT 1 FROM {address_table_sql} qualifying_address "
        f"WHERE qualifying_address.type IN ({service_types}) "
        f"AND {qual_npi_expr} = candidate.provider_npi "
        f"AND qualifying_address.address_key = candidate.address_key{qualifying_and}))",
    )


def _build_address_phone_candidates_cte(
    address_table_sql: str,
    options: _PhoneCandidatesOptions,
) -> str | None:
    """Return indexed phone candidates, including current directory evidence."""
    if not _is_unified_address_table(address_table_sql) or is_scoped_address_relation(address_table_sql):
        return None
    qualifier_args = (options.min_address_sources, options.min_address_score, options.min_address_score_explicit)
    qualifier_options_map = {
        "address_table_sql": address_table_sql,
        "has_entity_type": options.has_entity_type,
        "has_inferred_npi": options.has_inferred_npi,
        "modality": (options.include_telehealth, options.has_telehealth_only),
    }
    direct_qualifier = _phone_address_qualifier_sql("phone_address", *qualifier_args, **qualifier_options_map)
    service_types = ", ".join(f"'{location_type}'" for location_type in GEO_SERVICE_LOCATION_TYPES)
    qualifying_sql = _phone_address_qualifier_sql("qualifying_address", *qualifier_args, **qualifier_options_map)
    qual_npi_expr = (
        "COALESCE(qualifying_address.npi, qualifying_address.inferred_npi)"
        if options.has_inferred_npi
        else "qualifying_address.npi"
    )
    overlay_exists_sql, candidate_filter_clause = _phone_overlay_eligibility_clauses(
        address_table_sql,
        service_types,
        qual_npi_expr,
        qualifying_sql,
        has_threshold=bool(
            options.min_address_sources
            or options.min_address_score
            or (options.has_telehealth_only and not options.include_telehealth)
        ),
    )
    phone_candidate_rows_cte = _split_unified_phone_candidate_rows_sql(
        address_table_sql,
        service_types,
        direct_qualifier,
        overlay_exists_sql,
        schema=options.schema,
        has_member_record_ids=options.has_member_record_ids,
        has_inferred_npi=options.has_inferred_npi,
    )
    directory_ctes = _current_provider_directory_phone_ctes_sql(
        options.schema,
        has_member_record_ids=options.has_member_record_ids,
        exclude_telehealth_only=not options.include_telehealth and options.has_overlay_telehealth_only,
    ).strip()
    ranked_ctes = _RANKED_PHONE_CANDIDATE_CTES.format(
        candidate_filter_clause=candidate_filter_clause,
        candidate_limit_clause="LIMIT :candidate_limit" if options.is_bounded else "",
    ).strip()
    return named_source_data_sql(
        ",\n".join((directory_ctes, phone_candidate_rows_cte.strip(), ranked_ctes)),
        options.schema,
        options.editions,
    )


def _address_phone_candidates_cte(
    address_table_sql: str,
    *,
    is_bounded: bool = True,
    editions=(),
    min_address_sources: int = 0,
    min_address_score: int = 0,
    min_address_score_explicit: bool = False,
    has_member_record_ids: bool = True,
    schema: str = "mrf",
) -> str | None:
    """Return indexed phone candidates, including current directory evidence."""
    return _build_address_phone_candidates_cte(
        address_table_sql,
        _PhoneCandidatesOptions(
            is_bounded=is_bounded,
            editions=editions,
            min_address_sources=min_address_sources,
            min_address_score=min_address_score,
            min_address_score_explicit=min_address_score_explicit,
            has_member_record_ids=has_member_record_ids,
            schema=schema,
        ),
    )


def resolve_phone_candidates_filter(
    address_table_sql: str,
    options_by_name: dict[str, Any],
    *,
    is_bounded: bool = True,
) -> tuple[str | None, str, str | None]:
    """Return phone CTE, join clause, or fallback filter for provider list queries."""
    phone_candidates_cte = _build_address_phone_candidates_cte(
        address_table_sql,
        _PhoneCandidatesOptions(is_bounded=is_bounded, **options_by_name),
    )
    if phone_candidates_cte:
        has_inferred = bool(options_by_name.get("has_inferred_npi", True))
        has_entity_type = bool(options_by_name.get("has_entity_type", True))
        return (
            phone_candidates_cte,
            _address_phone_candidates_join(
                "c",
                None if has_inferred else "c.npi",
                address_table_sql=address_table_sql,
                has_entity_type=has_entity_type and not options_by_name.get("min_address_score"),
                has_inferred_npi=has_inferred,
            ),
            None,
        )
    fallback_filter = _address_phone_digits_filter("c", address_table_sql)
    if (
        _is_unified_address_table(address_table_sql)
        and bool(options_by_name.get("has_entity_type", True))
        and not options_by_name.get("min_address_score")
    ):
        ownership = _non_overlapping_facility_ownership_sql(
            "c",
            address_table_sql,
            has_inferred_npi=bool(options_by_name.get("has_inferred_npi", True)),
        )
        fallback_filter = f"({fallback_filter}) AND ({ownership})"
    return None, "", fallback_filter


def _address_phone_candidates_lateral_from(
    address_table_sql: str,
    alias: str,
    min_address_sources: int = 0,
    min_address_score: int = 0,
    min_address_score_explicit: bool = False,
    *,
    has_entity_type: bool = True,
    has_inferred_npi: bool = True,
    has_telehealth_only: bool = False,
) -> str:
    exact_phone = _address_phone_digits_filter("candidate_address", address_table_sql)
    service_location = _provider_list_address_type_clause(
        "candidate_address",
        address_table_sql,
        include_service_locations=True,
    )
    qualifier_sql = _phone_address_qualifier_sql(
        "candidate_address",
        min_address_sources,
        min_address_score,
        min_address_score_explicit,
        address_table_sql=address_table_sql,
        has_entity_type=has_entity_type,
        has_inferred_npi=has_inferred_npi,
        modality=(False, has_telehealth_only),
    )
    source_filter = f" AND {qualifier_sql}" if qualifier_sql else ""
    cand_npi_expr = (
        "COALESCE(candidate_address.npi, candidate_address.inferred_npi)"
        if has_inferred_npi
        else "candidate_address.npi"
    )
    return f"""
          FROM phone_candidates AS phone_match
     LEFT JOIN phone_provider_directory_evidence AS phone_evidence
            ON phone_evidence.provider_npi = phone_match.provider_npi
         CROSS JOIN LATERAL (
               SELECT candidate_address.*
                 FROM {address_table_sql} AS candidate_address
                WHERE candidate_address.address_key = phone_match.address_key
                  AND {cand_npi_expr} = phone_match.provider_npi
                  AND {service_location}{source_filter}
             ORDER BY ({exact_phone}) DESC,
                      candidate_address.source_count DESC NULLS LAST,
                      candidate_address.location_key
                LIMIT 1 OFFSET 0
         ) AS {alias}
    """


def _address_phone_candidates_join(
    alias: str,
    provider_npi_sql: str | None = None,
    *,
    address_table_sql: str | None = None,
    has_entity_type: bool = False,
    has_inferred_npi: bool = True,
) -> str:
    provider_npi = provider_npi_sql or f"COALESCE({alias}.npi, {alias}.inferred_npi)"
    ownership = (
        f"\n           AND {_non_overlapping_facility_ownership_sql(alias, address_table_sql, has_inferred_npi=has_inferred_npi)}"
        if address_table_sql and _is_unified_address_table(address_table_sql) and has_entity_type
        else ""
    )
    return f"""
          JOIN phone_candidates AS phone_match
            ON phone_match.provider_npi = {provider_npi}
           AND phone_match.address_key = {alias}.address_key{ownership}
    """


def _provider_list_address_type_clause(
    alias: str,
    address_table_sql: str,
    *,
    include_service_locations: bool,
) -> str:
    if include_service_locations and _is_unified_address_table(address_table_sql):
        type_list = ", ".join(f"'{value}'" for value in GEO_SERVICE_LOCATION_TYPES)
        return f"{alias}.type IN ({type_list})"
    return f"{alias}.type = 'primary'"


def _append_available_filter(
    address_clauses: list[str],
    array_clause: str,
    exists_clause: str,
    *,
    is_array_available: bool,
    is_table_available: bool,
) -> None:
    if is_array_available and is_table_available:
        address_clauses.append(f"({array_clause} OR {exists_clause})")
    elif is_array_available:
        address_clauses.append(array_clause)
    elif is_table_available:
        address_clauses.append(exists_clause)
    else:
        address_clauses.append("1=0")


def _append_array_filters(
    address_clauses: list[str],
    filters_by_name: dict[str, Any],
    provider_npi_sql: str,
) -> dict[str, int]:
    """Append supported procedure and medication predicates and parameters."""
    parameters_by_name: dict[str, int] = {}
    filter_year = filters_by_name.get("filter_year")
    procedure_internal_codes = filters_by_name.get("procedure_internal_codes") or []
    medication_internal_codes = filters_by_name.get("medication_internal_codes") or []
    procedures_array_available = bool(filters_by_name.get("npi_procedures_array_available", True))
    medications_array_available = bool(filters_by_name.get("npi_medications_array_available", True))
    procedure_table_available = bool(filters_by_name.get("pricing_provider_procedure_available", False))
    medication_table_available = bool(filters_by_name.get("pricing_provider_prescription_available", False))
    if filter_year is not None and (procedure_internal_codes or medication_internal_codes):
        parameters_by_name["filter_year"] = int(filter_year)
    for idx, code in enumerate(procedure_internal_codes):
        parameter_name = f"procedure_code_{idx}"
        parameters_by_name[parameter_name] = int(code)
        array_clause = f"c.procedures_array @> ARRAY[:{parameter_name}]::INTEGER[]"
        claims_pp_relation = "mrf.pricing_provider_procedure"
        exists_clause = (
            "EXISTS ("
            f"SELECT 1 FROM {claims_pp_relation} AS pp "
            f"WHERE pp.npi = {provider_npi_sql} AND pp.procedure_code = :{parameter_name}"
            + (" AND pp.year = :filter_year" if filter_year is not None else "")
            + ")"
        )
        _append_available_filter(
            address_clauses,
            array_clause,
            exists_clause,
            is_array_available=procedures_array_available,
            is_table_available=procedure_table_available,
        )
    for idx, code in enumerate(medication_internal_codes):
        parameter_name = f"medication_code_{idx}"
        parameters_by_name[parameter_name] = int(code)
        array_clause = f"c.medications_array @> ARRAY[:{parameter_name}]::INTEGER[]"
        claims_pr_relation = "mrf.pricing_provider_prescription"
        exists_clause = (
            "EXISTS ("
            f"SELECT 1 FROM {claims_pr_relation} AS pr "
            f"WHERE pr.npi = {provider_npi_sql} "
            "AND pr.rx_code_system = 'HP_RX_CODE' "
            + ("AND pr.year = :filter_year " if filter_year is not None else "")
            + f"AND CASE WHEN pr.rx_code ~ '^-?[0-9]+$' THEN pr.rx_code::INTEGER END = :{parameter_name} "
            ")"
        )
        _append_available_filter(
            address_clauses,
            array_clause,
            exists_clause,
            is_array_available=medications_array_available,
            is_table_available=medication_table_available,
        )
    return parameters_by_name


def _sql_with_prefix_ctes(*ctes: str | None) -> str:
    available_ctes = [cte.strip() for cte in ctes if cte and cte.strip()]
    joined_ctes = ",\n".join(available_ctes)
    return f"WITH {joined_ctes},\n" if available_ctes else "WITH "


def _sql_with_ctes(*ctes: str | None) -> str:
    available_ctes = [cte.strip() for cte in ctes if cte and cte.strip()]
    joined_ctes = ",\n".join(available_ctes)
    return f"WITH {joined_ctes}\n" if available_ctes else ""


_OTHER_ZIP_PAGE_FILTERS = (
    "classification",
    "specialization",
    "section",
    "display_name",
    "codes",
    "min_address_sources",
    "min_address_score",
    "include_telehealth",
    "plan_network",
    "has_insurance",
    "phone_digits",
    "address_key",
    "address_site_key",
    "npi",
)


def _provider_indexed_location_address(scope, address_sql, schema, zip_code, city_state):
    """Select indexed membership only on a qualified compact location search."""
    if (
        scope is not None
        and scope.is_compact_network_selection
        and not getattr(scope, "has_provider_only", False)
        and not getattr(scope, "has_custom_networks", False)
        and scope.manifest.supports_location_lookup
        and (zip_code or city_state)
    ):
        lookup_by_name = {"zip_lookup": True} if zip_code else {"location_lookup": True}
        return True, scoped_address_relation_sql(f"{schema}.{EntityAddressUnified.__tablename__}", **lookup_by_name)
    return False, address_sql


def _provider_city_count_address(scope, address_sql, *, city, state, address_clauses, exclude_telehealth_only=False):
    """Reuse the city page projection for the same complete native count scope."""
    if not city or not state or len(address_clauses) != 3:
        return address_sql
    from api.network_compact_address import compact_city_search_relation

    modality = {"exclude_telehealth_only": True} if exclude_telehealth_only else {}
    return compact_city_search_relation(scope.manifest.compact_layout, scope.network_ids, **modality) or address_sql


_SEARCH_PAGE_CLAUSE = re.compile(
    r"c\.type (?:IN \([^()]*\)|= 'primary')|state_name = :state"
    r"|c\.taxonomy_array && (?:q\.int_codes|ARRAY\[:taxonomy_id\]::integer\[\])"
)
_COUNT_PROJECTION_CLAUSE = re.compile(
    r"c\.type (?:IN \([^()]*\)|= 'primary')|state_name = :state|city_name = :city"
    r"|c\.taxonomy_array && (?:q\.int_codes|ARRAY\[:taxonomy_id\]::integer\[\])"
)
_TAXONOMY_PREFIX_CLAUSE = re.compile(r"c\.type (?:IN \([^()]*\)|= 'primary')|state_name = :state")


_UNSUPPORTED_COUNT_FILTER_KEYS = (
    "first_name",
    "last_name",
    "organization_name",
    "entity_type_code",
    "names_like",
    "parsed_q",
    "plan_release_id",
    "zip_code",
    "phone_digits",
    "plan_network",
    "has_insurance",
    "address_key",
    "address_site_key",
    "npi",
    "provider_sex_code",
    "procedure_internal_codes",
    "medication_internal_codes",
    "include_telehealth",
)


def _single_network_stats_count(layout, network_ids, filters_by_name, *, taxonomy_filter_count):
    """Return an O(1) network_stats SQL statement and bind parameters when the filter shape matches."""
    from api.network_compact_address import compact_network_stats_count_sql

    state = filters_by_name.get("state")
    codes = filters_by_name.get("codes")
    is_single_code = bool(codes and len(codes) == 1 and taxonomy_filter_count == 1)
    is_stats_state = state is None or (len(state) == 2 and state.isascii() and state.isalpha())
    if not is_stats_state or (taxonomy_filter_count > 0 and not is_single_code):
        return None, {}
    stats_sql = compact_network_stats_count_sql(
        layout,
        network_ids,
        state=state,
        taxonomy_code_placeholder=":_stats_taxonomy_code" if is_single_code else None,
        primary_only=bool(filters_by_name.get("primary_only")),
    )
    if stats_sql is None:
        return None, {}
    stats_params_by_name = {"state": state.upper() if state else None, "_stats_network_id": network_ids[0]}
    if is_single_code:
        stats_params_by_name["_stats_taxonomy_code"] = str(codes[0]).upper()
    return stats_sql, stats_params_by_name


def _provider_network_count_plan(
    scope,
    address_sql,
    filters_by_name,
    address_clauses,
    *,
    taxonomy_filter_count,
    has_extra_scope=False,
):
    """Choose an O(1) network_stats count or compact network_geo_search relation for native counts."""
    has_unsupported = has_extra_scope or any(filters_by_name.get(key) for key in _UNSUPPORTED_COUNT_FILTER_KEYS)
    if (
        has_unsupported
        or scope is None
        or not scope.is_compact_network_selection
        or getattr(scope, "has_provider_only", False)
        or getattr(scope, "has_custom_networks", False)
    ):
        return None, address_sql, {}
    core_clauses, exclude_telehealth_only = split_telehealth_exclude_clause(address_clauses)
    if not all(_COUNT_PROJECTION_CLAUSE.fullmatch(clause) for clause in core_clauses):
        return None, address_sql, {}
    from api.network_compact_address import compact_network_count_relation

    layout = scope.manifest.compact_layout
    city, state = filters_by_name.get("city"), filters_by_name.get("state")
    if (
        not exclude_telehealth_only
        and _is_unified_address_table(address_sql)
        and "c.type = 'primary'" not in core_clauses
        and not city
    ):
        stats_sql, stats_params_by_name = _single_network_stats_count(
            layout, scope.network_ids, filters_by_name, taxonomy_filter_count=taxonomy_filter_count
        )
        if stats_sql is not None:
            return stats_sql, address_sql, stats_params_by_name
    modality = {"exclude_telehealth_only": True} if exclude_telehealth_only else {}
    count_relation = compact_network_count_relation(layout, scope.network_ids, **modality)
    if count_relation is not None:
        return None, count_relation, {}
    if taxonomy_filter_count == 0:
        city_addr = _provider_city_count_address(
            scope, address_sql, city=city, state=state, address_clauses=core_clauses, **modality
        )
        return None, city_addr, {}
    return None, address_sql, {}


async def _resolve_network_count_or_address(
    database, request_session, scope, address_sql, count_inputs, *, deadline=None
):
    """Run an O(1) network_stats count when eligible, else return the count address relation."""
    filters_by_name, address_clauses, taxonomy_filter_count, has_extra_scope = count_inputs
    stats_sql, resolved_address_sql, stats_params_by_name = _provider_network_count_plan(
        scope,
        address_sql,
        filters_by_name,
        address_clauses,
        taxonomy_filter_count=taxonomy_filter_count,
        has_extra_scope=has_extra_scope,
    )
    if stats_sql is None:
        return None, resolved_address_sql
    bound_params_by_name = _provider_list_parameters(stats_params_by_name, None, native_npis=None)
    async with _provider_list_connection(database, None, request_session, native_npis=None) as connection:
        count_value = await _provider_list_count(
            connection,
            _provider_list_statement(stats_sql, None),
            bound_params_by_name,
            request_session,
            deadline=deadline,
        )
    return count_value, resolved_address_sql


def _provider_network_search_page(scope, filters, clauses, indexed, taxonomy_page, page_end=None):
    """Plan a page over a small network selection when its filters only need the search projection."""
    layout = scope.manifest.compact_layout
    core_clauses, exclude_telehealth_only = split_telehealth_exclude_clause(clauses)
    geo_ready = not exclude_telehealth_only or getattr(layout, "has_geo_search_telehealth_only", False)
    if layout.network_search is None or filters.get("city") or filters.get("zip_code") or not geo_ready:
        return None
    if not all(_SEARCH_PAGE_CLAUSE.fullmatch(clause) for clause in core_clauses):
        return None
    from api.network_compact_address import compact_network_search_page, compact_taxonomy_npi_page

    taxonomy_join, prior_keys, *rest = taxonomy_page
    raw_placeholders = rest[0] if rest else None
    taxonomy_code_placeholder = (
        raw_placeholders[0]
        if isinstance(raw_placeholders, tuple) and len(raw_placeholders) == 1
        else raw_placeholders
        if isinstance(raw_placeholders, str)
        else None
    )
    keys, search_page, fallback = compact_network_search_page(layout, scope.network_ids, clauses, taxonomy_join)
    # A larger selection keeps the page plan chosen before, with the key relations that plan reads.
    keys = ",\n".join(part for part in (prior_keys, keys) if part)
    use_tax_prefix = (
        taxonomy_code_placeholder is not None
        and page_end is not None
        and page_end <= 64
        and all(_TAXONOMY_PREFIX_CLAUSE.fullmatch(clause) for clause in core_clauses)
    )
    if use_tax_prefix:
        prefix_clauses = tuple(clauses)
        primary_only = bool(filters.get("primary_only"))

        def _wrap_taxonomy_page(page_sql):
            large_page = compact_taxonomy_npi_page(
                layout,
                scope.network_ids,
                prefix_clauses,
                taxonomy_code_placeholder,
                taxonomy_join,
                page_sql,
                primary_only=primary_only,
                gate=fallback,
            )
            return f"({search_page}) UNION ALL ({large_page})"

        return keys, fallback, _wrap_taxonomy_page, f"{indexed} as c {taxonomy_join}"
    return keys, fallback, lambda page_sql: f"({search_page}) UNION ALL ({page_sql})", f"{indexed} as c {taxonomy_join}"


_PLAN_NETWORK_PREFIX_LIMIT = 32768
_PLAN_NETWORK_PREFIX_BLOCKED_FILTERS = (
    "zip_code",
    "city",
    "state",
    "address_key",
    "address_site_key",
    "npi",
    "plan_release_id",
    "procedure_codes_input",
    "medication_codes_input",
)
_ADDRESS_TYPE_PREFIX_CLAUSE = re.compile(r"^c\.type\s+(?:=\s*'primary'|IN\s*\([^)]*\))$")


def _provider_plan_network_prefix_page(
    address_table_sql, filters, clauses, page_end, *, is_plain, has_inferred_npi: bool = True
):
    """Fill a small plan-network NPI page from the coalesced_npi prefix before GIN fallback."""
    if (
        not is_plain
        or not filters.get("plan_network")
        or page_end > 64
        or len(clauses) < 2
        or any(filters.get(key) for key in _PLAN_NETWORK_PREFIX_BLOCKED_FILTERS)
        or not _ADDRESS_TYPE_PREFIX_CLAUSE.fullmatch(clauses[0].strip())
    ):
        return None
    address_type_clause = clauses[0]
    match_predicates = " AND ".join(f"({clause})" for clause in clauses[1:])
    npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"

    def _wrap_plan_network_page(full_page_sql):
        # Every NPI strictly below max_npi had all of its address rows inspected in the prefix.
        return f"""
        WITH prefix_scan AS MATERIALIZED (
            SELECT {npi_expr} AS effective_npi,
                   ({match_predicates}) AS matched
              FROM {address_table_sql} AS c
             WHERE {address_type_clause} AND {npi_expr} IS NOT NULL
             ORDER BY {npi_expr}
             LIMIT {_PLAN_NETWORK_PREFIX_LIMIT}
        ), prefix_bounds AS (
            SELECT MAX(effective_npi) AS max_npi, COUNT(*) < {_PLAN_NETWORK_PREFIX_LIMIT} AS exhausted
              FROM prefix_scan
        ), prefix_page AS MATERIALIZED (
            SELECT DISTINCT ps.effective_npi AS npi
              FROM prefix_scan AS ps, prefix_bounds AS pb
             WHERE ps.matched IS TRUE
               AND (pb.exhausted OR ps.effective_npi < pb.max_npi)
             ORDER BY npi
             LIMIT :limit OFFSET :start
        ), prefix_filled AS (
            SELECT (SELECT COUNT(*) = :limit FROM prefix_page)
                OR (SELECT exhausted FROM prefix_bounds) AS filled
        )
        SELECT npi FROM prefix_page WHERE (SELECT filled FROM prefix_filled)
        UNION ALL
        SELECT npi FROM ({full_page_sql}) AS full_page WHERE NOT (SELECT filled FROM prefix_filled)
        """

    return _wrap_plan_network_page


def _provider_plain_network_page(
    scope,
    filters,
    clauses,
    schema,
    page_end,
    *,
    is_plain,
    taxonomy_page=("", None),
    address_source=None,
):
    """Plan a compact city page, a small-selection page or a bounded NPI page for native provider reads."""
    if not is_plain:
        return None
    has_inferred_npi = True
    if isinstance(address_source, tuple):
        address_source, has_inferred_npi = address_source
    if getattr(scope, "is_combined_provider_only", False):
        from api.network_provider_only_npi import build_combined_list_plain_page

        return build_combined_list_plain_page(
            scope,
            filters,
            clauses,
            schema,
            page_end,
            taxonomy_page=taxonomy_page,
            address_source=address_source,
            has_inferred_npi=has_inferred_npi,
        )
    if getattr(scope, "has_custom_networks", False):
        from api.custom_network_catalog_read import build_custom_mixed_list_plain_page

        return build_custom_mixed_list_plain_page(
            scope,
            filters,
            clauses,
            schema,
            taxonomy_page=taxonomy_page,
            address_source_spec=(address_source, has_inferred_npi),
        )
    if getattr(scope, "has_provider_only", False):
        return None
    if scope is None or not scope.is_compact_network_selection or not scope.manifest.supports_location_lookup:
        if taxonomy_page[0] or address_source is None:
            return None
        table_sql = address_source.split(" as c", 1)[0].strip()
        wrap_plan = _provider_plan_network_prefix_page(
            table_sql, filters, clauses, page_end, is_plain=True, has_inferred_npi=has_inferred_npi
        )
        return (None, None, wrap_plan, address_source) if wrap_plan is not None else None
    indexed = scoped_address_relation_sql(f"{schema}.{EntityAddressUnified.__tablename__}", location_lookup=True)
    compact_page = _provider_compact_page(scope, filters, clauses, indexed, page_end, taxonomy_page[0])
    return compact_page or _provider_network_search_page(scope, filters, clauses, indexed, taxonomy_page, page_end)


def _provider_compact_page(scope, filters, clauses, indexed, page_end, taxonomy_join):
    """Plan a compact city page or a bounded NPI page."""
    from api.network_compact_address import compact_city_page, compact_network_search_page, compact_npi_page

    layout = scope.manifest.compact_layout
    core_clauses, exclude_telehealth_only = split_telehealth_exclude_clause(clauses)
    is_city_page = (
        len(core_clauses) == 3 and filters.get("city") and filters.get("state") and not filters.get("zip_code")
    )
    if not is_city_page and (len(core_clauses) != 1 or page_end > 64):
        return None
    geo_ready = not exclude_telehealth_only or bool(getattr(layout, "has_geo_search_telehealth_only", False))
    if taxonomy_join and not (
        is_city_page and layout.city_search is not None and geo_ready and "CROSS JOIN" not in taxonomy_join
    ):
        return None
    modality = {"exclude_telehealth_only": True} if exclude_telehealth_only else {}
    if is_city_page:
        keys, city_page, fallback = compact_city_page(
            layout, scope.network_ids, core_clauses[0], taxonomy_join, **modality
        )
        return keys, fallback, lambda page_sql: f"({city_page}) UNION ALL ({page_sql})", f"{indexed} as c"
    if layout.network_search is not None and geo_ready and _SEARCH_PAGE_CLAUSE.fullmatch(core_clauses[0]):
        keys, search_page, fallback = compact_network_search_page(layout, scope.network_ids, clauses, "")

        def _wrap_unfiltered_page(page_sql):
            large_page = compact_npi_page(
                layout, scope.network_ids, core_clauses[0], page_sql, gate=fallback, **modality
            )
            return f"({search_page}) UNION ALL ({large_page})"

        return keys, fallback, _wrap_unfiltered_page, f"{indexed} as c"
    return (
        None,
        None,
        partial(compact_npi_page, layout, scope.network_ids, core_clauses[0], **modality),
        f"{indexed} as c",
    )


def _provider_page_access(
    scope, filters, address_source, taxonomy_source, *, npi_sort, ordinary, native_only, bare_location
):
    """Choose NPI ordering and the office source for page discovery."""
    compact = (
        scope is not None
        and scope.is_compact_network_selection
        and not getattr(scope, "has_provider_only", False)
        and not getattr(scope, "has_custom_networks", False)
    )
    network_count = len(scope.network_ids) if compact else 0
    location_lookup = compact and scope.manifest.supports_location_lookup
    is_nationwide_page = network_count in (4, 5)
    zip_code = filters.get("zip_code")
    location = zip_code or filters.get("city") or filters.get("state")
    plain_sort = npi_sort and bool(taxonomy_source)
    # Sort ZIP matches after location lookup instead of scanning the nationwide NPI index.
    indexed_zip_order = (
        npi_sort and native_only and bool(zip_code) and (ordinary or (bare_location and location_lookup))
    )
    computed = (
        indexed_zip_order
        or bool(filters.get("plan_network"))
        or (plain_sort and ((ordinary and zip_code) or (compact and (location or is_nationwide_page))))
    )
    is_bounded_page = network_count == 3 and location_lookup
    if not ((is_nationwide_page or is_bounded_page) and plain_sort and native_only and not location):
        return computed, None, ProviderPageSource(address_source)
    if not filters["primary_only"] or len(filters["codes"] or ()) != 1:
        return computed, None, ProviderPageSource(address_source)
    other_filters = (
        "classification",
        "section",
        "display_name",
        "specialization",
        "plan_network",
        "plan_release_id",
        "provider_sex_code",
        "has_insurance",
        "phone_digits",
        "address_key",
        "address_site_key",
        "npi",
        "min_address_sources",
        "min_address_score",
        "include_telehealth",
        "procedure_codes_input",
        "medication_codes_input",
    )
    if any(filters.get(key) for key in other_filters):
        return computed, None, ProviderPageSource(address_source)
    from api.network_compact_address import compact_selected_offices

    keys, offices = compact_selected_offices(scope.manifest.compact_layout, scope.network_ids)
    bounded_source = (
        scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True) if is_bounded_page else None
    )
    return computed, keys, ProviderPageSource(f"{offices} as c {taxonomy_source}", bounded_source)


def _provider_registry_page_cte(
    projection: str,
    where: str,
    parameters: Mapping[str, object],
    filters: Mapping[str, object],
    address_clauses: Sequence[str],
    *,
    zip_table: str | None,
    has_additional_constraints: bool,
    has_inferred_npi: bool = True,
) -> str:
    """Limit ordinary ZIP organization registry lookups to eligible offices."""
    narrow_zip_search = (
        zip_table is not None
        and bool(filters.get("zip_code"))
        and parameters.get("entity_type_code") == 2
        and not has_additional_constraints
        and not any(filters.get(key) for key in _OTHER_ZIP_PAGE_FILTERS)
    )
    has_single_name_query = parameters.keys() in (
        {"entity_type_code", "name_like_0"},
        {"entity_type_code", "q_l", "q_f", "q_o"},
    )
    if (
        narrow_zip_search
        and has_single_name_query
        and projection == "b.npi"
        and filters.get("city")
        and filters.get("state")
    ):
        zip_npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"
        # A correlated lookup keeps broad names from driving a nationwide office search.
        return f"""
        zip_npis AS MATERIALIZED (
            SELECT DISTINCT {zip_npi_expr} AS npi
              FROM {zip_table} AS c
             WHERE {" and ".join(address_clauses)}
        ), filtered_npi AS MATERIALIZED (
            SELECT admitted.npi
              FROM zip_npis z CROSS JOIN LATERAL (
                  SELECT b.npi FROM mrf.npi AS b
                   WHERE {where} AND b.npi = z.npi OFFSET 0
              ) admitted
        )
        """
    materialization = "NOT MATERIALIZED" if narrow_zip_search and len(parameters) == 1 else "MATERIALIZED"
    return f"""
        filtered_npi AS {materialization} (
            SELECT {projection}
              FROM mrf.npi AS b
             WHERE {where}
        )
"""


def _address_npi_filter(alias: str, address_table_sql: str, *, has_inferred_npi: bool = True) -> str:
    if _is_unified_address_table(address_table_sql) and has_inferred_npi:
        return f"COALESCE({alias}.npi, {alias}.inferred_npi) = :npi_filter"
    return f"{alias}.npi = :npi_filter"


def _address_site_key_filter(alias: str, address_table_sql: str) -> str:
    if _is_unified_address_table(address_table_sql):
        return f"{alias}.premise_key = CAST(:address_site_key AS uuid)"
    return "1=0"


def _primary_address_order_clause(alias: str, address_table_sql: str) -> str:
    common = (
        f"{alias}.npi, "
        f"({alias}.lat IS NULL OR {alias}.long IS NULL), "
        f"(NULLIF(TRIM(COALESCE({alias}.first_line, '')), '') IS NULL), "
    )
    if _is_unified_address_table(address_table_sql):
        return (
            common
            + f"(COALESCE({alias}.address_precision, '') = 'city_zip'), "
            + f"{alias}.source_count DESC NULLS LAST, "
            + f"{alias}.updated_at DESC NULLS LAST, "
            + f"{alias}.location_key"
        )
    return common + f"{alias}.date_added DESC NULLS LAST, {alias}.checksum"


@contextlib.asynccontextmanager
async def _provider_list_connection(
    database: Any,
    import_context: ProviderImportQuery | None,
    request_session: Any,
    *,
    native_npis=None,
):
    """Reuse an explicit request snapshot, keeping unscoped compatibility reads independent."""

    if (
        request_session is None
        and import_context is None
        and native_npis is None
        and current_network_address_scope() is None
    ):
        async with database.acquire() as connection:
            yield connection
        return
    if request_session is None:
        if import_context is not None:
            raise RuntimeError("custom-import provider query requires a request session")
        raise RuntimeError("canonical provider query requires a request session")
    yield ConnectionProxy(database, request_session, None)


async def _npi_count_read(read: Callable[[], Awaitable[Any]]):
    """Share the count deadline across metadata and aggregate reads."""
    scope = _NPI_COUNT_READ_SCOPE.get()
    if scope is None:
        return await read()
    session, deadline = scope
    remaining_ms = math.ceil((deadline - time.monotonic()) * 1000)
    if remaining_ms <= 0:
        raise TimeoutError("provider count deadline expired")
    async with _local_statement_timeout(session, timeout_ms=remaining_ms):
        result = await read()
    if time.monotonic() >= deadline:
        raise TimeoutError("provider count deadline expired")
    return result


async def _bounded_provider_list_count(count, *, session, has_reader: bool, timeout: float):
    """Bound one ordinary count phase and recover its pinned Reader on timeout."""
    timeout = max(0.1, timeout)
    if not has_reader:
        async with asyncio.timeout(timeout):
            return await count()
    deadline = time.monotonic() + timeout
    token = _NPI_COUNT_READ_SCOPE.set((session, deadline))
    try:
        async with provider_read_savepoint(session):
            count_rows = await count(deadline=deadline)
            if time.monotonic() >= deadline:
                raise TimeoutError("provider count deadline expired")
            return count_rows
    finally:
        _NPI_COUNT_READ_SCOPE.reset(token)


def _provider_list_total_statement(
    address_model, *, has_insurance=False, city=None, state=None, has_inferred_npi: bool = True
):
    """Count distinct unified providers or the legacy one-row-per-NPI primary heap."""
    address_table = address_model.__table__
    provider_npi = address_table.c.npi
    if address_model is EntityAddressUnified:
        provider_npi = (
            func.coalesce(address_table.c.npi, address_table.c.inferred_npi)
            if has_inferred_npi
            else address_table.c.npi
        )
        is_serving_type = address_table.c.type.in_(GEO_SERVICE_LOCATION_TYPES)
    else:
        is_serving_type = address_table.c.type == "primary"
    if not has_insurance:
        if address_model is EntityAddressUnified:
            return select(func.count(func.distinct(provider_npi))).where(is_serving_type, provider_npi.is_not(None))
        return select(func.count()).select_from(address_table).where(is_serving_type)
    conditions = [
        is_serving_type,
        provider_npi.is_not(None),
        literal_column("NOT (plans_network_array @@ '0'::query_int)"),
    ]
    if city:
        conditions.append(address_table.c.city_name == city)
    if state:
        conditions.append(address_table.c.state_name == state)
    if city is None and state is None and address_model is NPIAddress:
        return select(func.count()).select_from(address_table).where(*conditions)
    return select(func.count(func.distinct(provider_npi))).where(*conditions)


async def _provider_list_count(connection, query, parameters, session, *, deadline=None):
    """Bound optional Reader aggregates without cancelling their pinned connection."""
    if deadline is None:
        rows = await connection.all(query, **parameters)
    else:
        remaining_ms = math.ceil((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            raise TimeoutError("optional count deadline expired")
        async with _local_statement_timeout(session, timeout_ms=remaining_ms):
            rows = await connection.all(query, **parameters)
        if time.monotonic() >= deadline:
            raise TimeoutError("optional count deadline expired")
    return rows[0][0] if rows else 0


def _provider_import_relation_cte(
    import_context: ProviderImportQuery | None,
) -> str | None:
    if import_context is None:
        return None
    return f"custom_import_provider_relation AS ({import_context.compiled.sql})"


def _provider_native_entity_scope():
    """Refer to the complete native provider CTE, never a candidate page."""

    native_providers = table(_NATIVE_PROVIDER_RELATION, column("npi", BigInteger))
    return select(native_providers.c.npi)


def _provider_import_membership_clause(
    import_context: ProviderImportQuery | None,
    provider_npi_sql: str,
    *,
    native_npis=None,
) -> str | None:
    """Return the imported-membership predicate for exact matching counts."""

    prefilter = _provider_import_match_clause(import_context, provider_npi_sql, native_npis=native_npis)
    predicates = [prefilter] if prefilter is not None else []
    if import_context is not None and import_context.require_match:
        predicates.append(
            "EXISTS (SELECT 1 FROM custom_import_provider_relation AS imported "
            f"WHERE imported.entity_value = ({provider_npi_sql})::text)"
        )
    elif import_context is not None and getattr(import_context, "exclude_match", False):
        predicates.append(
            "NOT EXISTS (SELECT 1 FROM custom_import_provider_relation AS imported "
            f"WHERE imported.entity_value = ({provider_npi_sql})::text)"
        )
    return " AND ".join(predicates) or None


def _provider_import_match_clause(
    import_context: ProviderImportQuery | None,
    provider_npi_sql: str,
    *,
    native_npis=None,
) -> str | None:
    """Prefilter page eligibility; the final text join enforces membership."""

    if native_npis is None and import_context is not None:
        native_npis = import_context.native_npis
    predicates = []
    if native_npis is not None:
        predicates.append(f"({provider_npi_sql}) = ANY(:__native_batch_npis)")
    if import_context is not None and import_context.require_match:
        if native_npis is None:
            # Keep native NPI indexes usable without changing canonical text membership.
            predicates.append(
                f"({provider_npi_sql})::bigint IN ("
                "SELECT CASE WHEN imported.entity_value ~ '^[0-9]{10}$' "
                "THEN imported.entity_value::bigint END "
                "FROM custom_import_provider_relation AS imported)"
            )
    return " AND ".join(predicates) or None


def _provider_import_order_clause(
    import_context: ProviderImportQuery,
    npi_sql: str,
) -> str:
    order_absent_defaults = getattr(import_context.prepared, "order_absent_defaults", ())
    order_terms: list[str] = []
    if not (order_absent_defaults and order_absent_defaults[0] is not None):
        order_terms.append("(imported.entity_value IS NULL) ASC")
    for ordinal, term in enumerate(import_context.prepared.normalized_order_terms):
        if ordinal < len(order_absent_defaults) and order_absent_defaults[ordinal] is False:
            order_terms.append(f"COALESCE(imported.sort_{ordinal}, FALSE) {term.direction.upper()}")
        else:
            order_terms.append(f"imported.sort_{ordinal} {term.direction.upper()} NULLS LAST")
    order_terms.append(f"{npi_sql} ASC")
    return ", ".join(order_terms)


def _provider_import_count_page(eligible_sql, import_context, *, native_order="ORDER BY npi"):
    """Evaluate the exact eligible provider relation once, including empty pages."""

    order = (
        _provider_import_order_clause(import_context, "imported.npi")
        if import_context.prepared.normalized_order_terms
        else native_order.removeprefix("ORDER BY ")
    )
    sorts = "".join(
        f", imported.sort_{ordinal}" for ordinal, _term in enumerate(import_context.prepared.normalized_order_terms)
    )
    if import_context.require_match:
        membership = "WHERE imported.entity_value IS NOT NULL"
    elif getattr(import_context, "exclude_match", False):
        membership = "WHERE imported.entity_value IS NULL"
    else:
        membership = ""
    matching = f"""
        SELECT eligible_npi.*, imported.entity_value{sorts}
          FROM ({eligible_sql}) AS eligible_npi
     LEFT JOIN custom_import_provider_relation AS imported
            ON imported.entity_value = eligible_npi.npi::text
        {membership}
    """
    if import_context.require_match and not sorts and native_order == "ORDER BY npi":
        # Exact text intersection avoids rescanning an underestimated imported set per native NPI.
        matching = f"""
            SELECT membership.entity_value::bigint AS npi FROM (
                SELECT eligible_npi.npi::text AS entity_value FROM ({eligible_sql}) AS eligible_npi
                INTERSECT SELECT imported.entity_value FROM custom_import_provider_relation AS imported
            ) AS membership
        """
    ctes = f"""matching_npis AS MATERIALIZED ({matching}),
        provider_totals AS (SELECT COUNT(*) AS _provider_total FROM matching_npis)"""
    position = f", ROW_NUMBER() OVER (ORDER BY {order}) AS _provider_page_position" if sorts else ""
    page = f"SELECT imported.*{position} FROM matching_npis AS imported ORDER BY {order} LIMIT :limit OFFSET :start"
    return ctes, page


def _provider_list_statement(sql: str, import_context: ProviderImportQuery | None, *, native_npis=None):
    statement = text(sql)
    if import_context is not None:
        statement = statement.bindparams(*import_context.compiled.typed_binds)
        if native_npis is None:
            native_npis = import_context.native_npis
    if native_npis is not None and ":__native_batch_npis" in sql:
        statement = statement.bindparams(bindparam("__native_batch_npis", type_=ARRAY(BigInteger)))
    return statement


def _provider_list_parameters(
    parameters_by_name: Mapping[str, object],
    import_context: ProviderImportQuery | None,
    *,
    native_npis=None,
) -> dict[str, object]:
    merged = (
        dict(parameters_by_name)
        if import_context is None
        else merge_native_params(parameters_by_name, import_context.compiled)
    )
    if native_npis is None and import_context is not None:
        native_npis = import_context.native_npis
    if native_npis is not None:
        if "__native_batch_npis" in merged:
            raise ValueError("native batch SQL parameters collide")
        merged["__native_batch_npis"] = list(native_npis)
    return scoped_address_parameters(merged)


def _extract_name_filters(request, *, args=None) -> list[str]:
    args = (getattr(request, "args", {}) or {}) if args is None else args
    names: list[str] = []
    if hasattr(args, "getlist"):
        names.extend(args.getlist("name_like"))
    elif hasattr(args, "getall"):
        try:
            names.extend(args.getall("name_like"))
        except Exception as exc:
            _LOGGER.debug("failed to read name_like filters with getall: %s", exc)
    else:
        maybe_name = args.get("name_like")
        if maybe_name:
            names.append(maybe_name)
    single_name = args.get("name_like")
    if single_name:
        names.append(single_name)
    normalized_names: list[str] = []
    seen_names = set()
    for name in names:
        if not name:
            continue
        normalized_name = str(name).lower()
        if normalized_name in seen_names:
            continue
        seen_names.add(normalized_name)
        normalized_names.append(normalized_name)
    return normalized_names
