# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider enrollment enrichment summary and detail queries."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

import sanic.exceptions
from sqlalchemy import BigInteger, String, any_, bindparam, func, select, text
from sqlalchemy.dialects import postgresql

from api.npi import npi_endpoint

PROVIDER_ENRICHMENT_SUMMARY_COLUMNS = (
    "npi",
    "latest_reporting_year",
    "status",
    "has_any_enrollment",
    "has_medicare_claims",
    "has_ffs_enrollment",
    "has_hospital_enrollment",
    "has_hha_enrollment",
    "has_hospice_enrollment",
    "has_fqhc_enrollment",
    "has_rhc_enrollment",
    "has_snf_enrollment",
    "primary_state",
    "primary_provider_type_code",
    "total_enrollment_rows",
    "dataset_keys",
    "ffs_enrollment_ids",
    "ffs_pecos_asct_cntl_ids",
    "ffs_secondary_provider_type_codes",
    "ffs_secondary_provider_type_texts",
    "ffs_practice_zip_codes",
    "ffs_practice_cities",
    "ffs_practice_states",
    "ffs_related_npis",
    "ffs_related_npi_count",
    "ffs_reassignment_in_count",
    "ffs_reassignment_out_count",
)

_ENRICHMENT_OVERRIDE_FIELDS = (
    "ffs_enrollment_ids",
    "ffs_pecos_asct_cntl_ids",
    "ffs_secondary_provider_type_codes",
    "ffs_secondary_provider_type_texts",
    "ffs_practice_zip_codes",
    "ffs_practice_cities",
    "ffs_practice_states",
    "ffs_related_npis",
    "ffs_related_npi_count",
    "ffs_reassignment_in_count",
    "ffs_reassignment_out_count",
)

_ENROLLMENT_FLAG_BY_KEY = {
    "ffs_public": "has_ffs_enrollment",
    "hospital": "has_hospital_enrollment",
    "hha": "has_hha_enrollment",
    "hospice": "has_hospice_enrollment",
    "fqhc": "has_fqhc_enrollment",
    "rhc": "has_rhc_enrollment",
    "snf": "has_snf_enrollment",
}


def _unique_non_empty(values: Sequence[Any]) -> list[Any]:
    seen_values: set[Any] = set()
    output_values: list[Any] = []
    for entry in values:
        if entry is None:
            continue
        if isinstance(entry, str):
            entry = entry.strip()
            if not entry:
                continue
        if entry in seen_values:
            continue
        seen_values.add(entry)
        output_values.append(entry)
    return output_values


def _serialize_ffs_reassignment_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "reassigning_enrollment_id": row.get("reassigning_enrollment_id"),
        "receiving_enrollment_id": row.get("receiving_enrollment_id"),
        "counterparty_npi": int(row["counterparty_npi"]) if row.get("counterparty_npi") is not None else None,
        "counterparty_provider_type_code": row.get("counterparty_provider_type_code"),
        "counterparty_provider_type_text": row.get("counterparty_provider_type_text"),
        "reporting_year": row.get("reporting_year"),
    }


def _is_chain_ffs_enrollment_payload(payload: dict[str, Any]) -> bool:
    ep = npi_endpoint()
    multiple_npi_flag = str(payload.get("multiple_npi_flag") or "").strip().upper()
    provider_type_code = str(payload.get("provider_type_code") or "").strip().upper()
    return multiple_npi_flag == "Y" or provider_type_code in ep.CHAIN_PECOS_PROVIDER_TYPE_CODES


def _partition_ffs_enrollment_payloads(
    rows: Sequence[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    ep = npi_endpoint()
    visible_rows: list[dict[str, Any]] = []
    chain_rows: list[dict[str, Any]] = []
    for enrollment_entry in rows:
        if ep._is_chain_ffs_enrollment_payload(enrollment_entry):
            chain_rows.append(enrollment_entry)
        else:
            visible_rows.append(enrollment_entry)
    return visible_rows, chain_rows


def _initialize_ffs_summary_overrides(
    visible_rows_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
) -> tuple[dict[int, dict[str, Any]], dict[str, int], list[str]]:
    ep = npi_endpoint()
    summary_overrides_by_npi: dict[int, dict[str, Any]] = {}
    npi_by_enrollment: dict[str, int] = {}
    all_enrollment_ids: list[str] = []
    for npi_value, enrollment_rows in visible_rows_by_npi.items():
        enrollment_ids = ep._unique_non_empty([enrollment.get("enrollment_id") for enrollment in enrollment_rows])
        pecos_ids = ep._unique_non_empty([enrollment.get("pecos_asct_cntl_id") for enrollment in enrollment_rows])
        summary_overrides_by_npi[npi_value] = {
            "ffs_enrollment_ids": enrollment_ids,
            "ffs_pecos_asct_cntl_ids": pecos_ids,
            "ffs_secondary_provider_type_codes": [],
            "ffs_secondary_provider_type_texts": [],
            "ffs_practice_zip_codes": [],
            "ffs_practice_cities": [],
            "ffs_practice_states": [],
            "ffs_related_npis": [],
            "ffs_related_npi_count": 0,
            "ffs_reassignment_in_count": 0,
            "ffs_reassignment_out_count": 0,
        }
        for enrollment_id in enrollment_ids:
            npi_by_enrollment[enrollment_id] = npi_value
            all_enrollment_ids.append(enrollment_id)
    return (
        summary_overrides_by_npi,
        npi_by_enrollment,
        ep._unique_non_empty(all_enrollment_ids),
    )


async def _apply_ffs_related_npi_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    additional_model = ep.ProviderEnrollmentFFSAdditionalNPI
    if not await ep._is_table_available(additional_model.__tablename__, session=session):
        return
    statement = (
        select(
            additional_model.enrollment_id,
            additional_model.additional_npi,
        )
        .where(ep.any_string_filter(additional_model.enrollment_id, enrollment_ids, "enrollment_ids"))
        .order_by(
            additional_model.enrollment_id.asc(),
            additional_model.additional_npi.asc(),
        )
    )
    query_result = await ep._execute_stmt(statement, session=session)
    related_by_npi: dict[int, list[int]] = defaultdict(list)
    for enrollment_id, additional_npi in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if additional_npi is not None and npi_value is not None:
            related_by_npi[npi_value].append(int(additional_npi))
    for npi_value, related_npis in related_by_npi.items():
        unique_related_npis = ep._unique_non_empty(related_npis)
        summary_overrides_by_npi[npi_value]["ffs_related_npis"] = unique_related_npis
        summary_overrides_by_npi[npi_value]["ffs_related_npi_count"] = len(unique_related_npis)


async def _apply_ffs_address_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    address_model = ep.ProviderEnrollmentFFSAddress
    if not await ep._is_table_available(address_model.__tablename__, session=session):
        return
    statement = (
        select(
            address_model.enrollment_id,
            address_model.zip_code,
            address_model.city,
            address_model.state,
        )
        .where(ep.any_string_filter(address_model.enrollment_id, enrollment_ids, "enrollment_ids"))
        .order_by(
            address_model.enrollment_id.asc(),
            address_model.state.asc().nullslast(),
            address_model.city.asc().nullslast(),
            address_model.zip_code.asc().nullslast(),
        )
    )
    query_result = await ep._execute_stmt(statement, session=session)
    values_by_field: dict[str, dict[int, list[str]]] = {
        "ffs_practice_zip_codes": defaultdict(list),
        "ffs_practice_cities": defaultdict(list),
        "ffs_practice_states": defaultdict(list),
    }
    for enrollment_id, zip_code, city, state in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if npi_value is None:
            continue
        for field_name, field_value in zip(values_by_field, (zip_code, city, state)):
            if field_value:
                values_by_field[field_name][npi_value].append(str(field_value))
    for npi_value, summary in summary_overrides_by_npi.items():
        for field_name, values_by_npi in values_by_field.items():
            summary[field_name] = ep._unique_non_empty(values_by_npi.get(npi_value, []))


async def _apply_ffs_specialty_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    specialty_model = ep.ProviderEnrollmentFFSSecondarySpecialty
    if not await ep._is_table_available(specialty_model.__tablename__, session=session):
        return
    statement = (
        select(
            specialty_model.enrollment_id,
            specialty_model.provider_type_code,
            specialty_model.provider_type_text,
        )
        .where(ep.any_string_filter(specialty_model.enrollment_id, enrollment_ids, "enrollment_ids"))
        .order_by(
            specialty_model.enrollment_id.asc(),
            specialty_model.provider_type_code.asc(),
        )
    )
    query_result = await ep._execute_stmt(statement, session=session)
    codes_by_npi: dict[int, list[str]] = defaultdict(list)
    texts_by_npi: dict[int, list[str]] = defaultdict(list)
    for enrollment_id, provider_type_code, provider_type_text in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if npi_value is None:
            continue
        if provider_type_code:
            codes_by_npi[npi_value].append(str(provider_type_code))
        if provider_type_text:
            texts_by_npi[npi_value].append(str(provider_type_text))
    for npi_value, summary in summary_overrides_by_npi.items():
        summary["ffs_secondary_provider_type_codes"] = ep._unique_non_empty(codes_by_npi.get(npi_value, []))
        summary["ffs_secondary_provider_type_texts"] = ep._unique_non_empty(texts_by_npi.get(npi_value, []))


async def _fetch_ffs_reassignment_counts(
    enrollment_column: Any,
    enrollment_ids: Sequence[str],
    npi_by_enrollment: Mapping[str, int],
    *,
    session: Any = None,
) -> dict[int, int]:
    ep = npi_endpoint()
    statement = (
        select(enrollment_column, func.count().label("row_count"))
        .where(ep.any_string_filter(enrollment_column, enrollment_ids, "enrollment_ids"))
        .group_by(enrollment_column)
    )
    query_result = await ep._execute_stmt(statement, session=session)
    counts_by_npi: dict[int, int] = defaultdict(int)
    for enrollment_id, row_count in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if npi_value is not None:
            counts_by_npi[npi_value] += int(row_count or 0)
    return dict(counts_by_npi)


async def _apply_ffs_reassignment_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    reassignment_model = ep.ProviderEnrollmentFFSReassignment
    if not await ep._is_table_available(reassignment_model.__tablename__, session=session):
        return
    out_counts_by_npi = await ep._fetch_ffs_reassignment_counts(
        reassignment_model.reassigning_enrollment_id,
        enrollment_ids,
        npi_by_enrollment,
        session=session,
    )
    in_counts_by_npi = await ep._fetch_ffs_reassignment_counts(
        reassignment_model.receiving_enrollment_id,
        enrollment_ids,
        npi_by_enrollment,
        session=session,
    )
    for npi_value, summary in summary_overrides_by_npi.items():
        summary["ffs_reassignment_out_count"] = out_counts_by_npi.get(npi_value, 0)
        summary["ffs_reassignment_in_count"] = in_counts_by_npi.get(npi_value, 0)


async def _fetch_ffs_summary_overrides(
    visible_rows_by_npi: dict[int, list[dict[str, Any]]],
    *,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Build per-NPI FFS enrollment summary overrides from detail tables."""
    ep = npi_endpoint()
    (
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
    ) = ep._initialize_ffs_summary_overrides(visible_rows_by_npi)
    if not all_enrollment_ids:
        return summary_overrides_by_npi
    await ep._apply_ffs_related_npi_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    await ep._apply_ffs_address_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    await ep._apply_ffs_specialty_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    await ep._apply_ffs_reassignment_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    return summary_overrides_by_npi


async def _provider_enrichment_rows_for_columns(
    npis: Sequence[int],
    available_columns: set[str],
    *,
    session: Any = None,
) -> list[Any]:
    ep = npi_endpoint()
    summary_table = ep._schema_cache_key(ep.ProviderEnrichmentSummary.__tablename__)
    select_columns = [
        column_name if column_name in available_columns else f"NULL AS {column_name}"
        for column_name in ep.PROVIDER_ENRICHMENT_SUMMARY_COLUMNS
    ]
    query = text(
        f"""
        SELECT
            {", ".join(select_columns)}
          FROM {summary_table}
         WHERE npi = ANY(:npis)
        """
    )
    query_result = await ep._execute_stmt(
        query,
        session=session,
        params={"npis": list(npis)},
    )
    return query_result.all()


async def _fetch_provider_enrichment_summary_rows(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> list[Any]:
    ep = npi_endpoint()
    try:
        return await ep._provider_enrichment_rows_for_columns(
            npis,
            ep._model_table_columns(ep.ProviderEnrichmentSummary),
            session=session,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        available_columns = await ep._table_columns(
            ep.ProviderEnrichmentSummary.__tablename__,
            session=session,
        )
        return await ep._provider_enrichment_rows_for_columns(
            npis,
            available_columns,
            session=session,
        )


def _provider_enrichment_summary_from_row(summary_row: Sequence[Any]) -> dict[str, Any]:
    return {
        "latest_reporting_year": summary_row[1],
        "status": summary_row[2],
        "has_any_enrollment": bool(summary_row[3]),
        "has_medicare_claims": bool(summary_row[4]),
        "has_ffs_enrollment": bool(summary_row[5]),
        "has_hospital_enrollment": bool(summary_row[6]),
        "has_hha_enrollment": bool(summary_row[7]),
        "has_hospice_enrollment": bool(summary_row[8]),
        "has_fqhc_enrollment": bool(summary_row[9]),
        "has_rhc_enrollment": bool(summary_row[10]),
        "has_snf_enrollment": bool(summary_row[11]),
        "primary_state": summary_row[12],
        "primary_provider_type_code": summary_row[13],
        "total_enrollment_rows": summary_row[14],
        "dataset_keys": list(summary_row[15] or []),
        "ffs_enrollment_ids": list(summary_row[16] or []),
        "ffs_pecos_asct_cntl_ids": list(summary_row[17] or []),
        "ffs_secondary_provider_type_codes": list(summary_row[18] or []),
        "ffs_secondary_provider_type_texts": list(summary_row[19] or []),
        "ffs_practice_zip_codes": list(summary_row[20] or []),
        "ffs_practice_cities": list(summary_row[21] or []),
        "ffs_practice_states": list(summary_row[22] or []),
        "ffs_related_npis": [int(related_npi) for related_npi in (summary_row[23] or []) if related_npi is not None],
        "ffs_related_npi_count": int(summary_row[24] or 0),
        "ffs_reassignment_in_count": int(summary_row[25] or 0),
        "ffs_reassignment_out_count": int(summary_row[26] or 0),
        "ffs_chain_hidden": False,
        "ffs_chain_enrollment_count": 0,
        "ffs_chain_enrollment_ids": [],
    }


async def _fetch_provider_enrichment_ffs_rows(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    ep = npi_endpoint()
    ffs_model = ep.ProviderEnrollmentFFS
    statement = (
        select(
            ffs_model.npi,
            ffs_model.enrollment_id,
            ffs_model.pecos_asct_cntl_id,
            ffs_model.provider_type_code,
            ffs_model.provider_type_text,
            ffs_model.multiple_npi_flag,
        )
        .where(ffs_model.npi == any_(bindparam("npis", value=list(npis), type_=postgresql.ARRAY(BigInteger))))
        .order_by(
            ffs_model.npi.asc(),
            ffs_model.reporting_year.desc().nullslast(),
            ffs_model.enrollment_id.asc(),
        )
    )
    query_result = await ep._execute_stmt(statement, session=session)
    rows_by_npi: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for enrollment_row in query_result.all():
        rows_by_npi[int(enrollment_row[0])].append(
            {
                "enrollment_id": enrollment_row[1],
                "pecos_asct_cntl_id": enrollment_row[2],
                "provider_type_code": enrollment_row[3],
                "provider_type_text": enrollment_row[4],
                "multiple_npi_flag": enrollment_row[5],
            }
        )
    return dict(rows_by_npi)


def _visible_ffs_rows_by_npi(
    summary_map: Mapping[int, dict[str, Any]],
    ffs_rows_by_npi: Mapping[int, Sequence[dict[str, Any]]],
    *,
    include_chain: bool,
) -> dict[int, list[dict[str, Any]]]:
    ep = npi_endpoint()
    visible_rows_by_npi: dict[int, list[dict[str, Any]]] = {}
    for npi_value, summary in summary_map.items():
        visible_rows, chain_rows = ep._partition_ffs_enrollment_payloads(ffs_rows_by_npi.get(npi_value, []))
        summary["ffs_chain_hidden"] = bool(chain_rows) and not include_chain
        summary["ffs_chain_enrollment_count"] = len(chain_rows)
        summary["ffs_chain_enrollment_ids"] = ep._unique_non_empty(
            [enrollment.get("enrollment_id") for enrollment in chain_rows]
        )
        if chain_rows and not include_chain:
            visible_rows_by_npi[npi_value] = visible_rows
    return visible_rows_by_npi


def _default_ffs_summary_override(
    visible_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    ep = npi_endpoint()
    return {
        "ffs_enrollment_ids": ep._unique_non_empty([enrollment.get("enrollment_id") for enrollment in visible_rows]),
        "ffs_pecos_asct_cntl_ids": ep._unique_non_empty(
            [enrollment.get("pecos_asct_cntl_id") for enrollment in visible_rows]
        ),
        "ffs_secondary_provider_type_codes": [],
        "ffs_secondary_provider_type_texts": [],
        "ffs_practice_zip_codes": [],
        "ffs_practice_cities": [],
        "ffs_practice_states": [],
        "ffs_related_npis": [],
        "ffs_related_npi_count": 0,
        "ffs_reassignment_in_count": 0,
        "ffs_reassignment_out_count": 0,
    }


def _apply_provider_enrichment_overrides(
    summary_map: Mapping[int, dict[str, Any]],
    visible_rows_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
    summary_overrides_by_npi: Mapping[int, Mapping[str, Any]],
) -> None:
    ep = npi_endpoint()
    for npi_value, visible_rows in visible_rows_by_npi.items():
        summary = summary_map.get(npi_value)
        if summary is None:
            continue
        summary_override = summary_overrides_by_npi.get(npi_value)
        if summary_override is None:
            summary_override = ep._default_ffs_summary_override(visible_rows)
        for field_name in _ENRICHMENT_OVERRIDE_FIELDS:
            summary[field_name] = summary_override[field_name]


async def _fetch_provider_enrichment_summary_map(
    npis: Sequence[int],
    *,
    include_chain: bool = False,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Fetch public provider-enrichment summaries keyed by requested NPI."""
    ep = npi_endpoint()
    unique_npis = sorted({int(npi) for npi in npis if npi is not None})
    if not unique_npis or not await ep._is_table_available(
        ep.ProviderEnrichmentSummary.__tablename__,
        session=session,
    ):
        return {}
    summary_rows = await ep._fetch_provider_enrichment_summary_rows(unique_npis, session=session)
    summary_map = {
        int(summary_row[0]): ep._provider_enrichment_summary_from_row(summary_row) for summary_row in summary_rows
    }
    if not summary_map or not await ep._is_table_available(ep.ProviderEnrollmentFFS.__tablename__, session=session):
        return summary_map
    ffs_npis = [npi for npi, summary in summary_map.items() if summary.get("has_ffs_enrollment")]
    if not ffs_npis:
        return summary_map
    ffs_rows_by_npi = await ep._fetch_provider_enrichment_ffs_rows(ffs_npis, session=session)
    visible_rows_by_npi = ep._visible_ffs_rows_by_npi(summary_map, ffs_rows_by_npi, include_chain=include_chain)
    if not visible_rows_by_npi:
        return summary_map
    summary_overrides_by_npi = await ep._fetch_ffs_summary_overrides(visible_rows_by_npi, session=session)
    ep._apply_provider_enrichment_overrides(summary_map, visible_rows_by_npi, summary_overrides_by_npi)
    return summary_map


def _provider_enrichment_visibility(summary: dict[str, Any] | None, *, include_chain: bool) -> dict[str, Any]:
    summary_map = summary or {}
    chain_ids = list(summary_map.get("ffs_chain_enrollment_ids") or [])
    chain_count = int(summary_map.get("ffs_chain_enrollment_count") or len(chain_ids))
    return {
        "show_mode": "chain" if include_chain else "default",
        "chain_hidden": bool(chain_count) and not include_chain,
        "chain_enrollment_count": chain_count,
        "chain_enrollment_ids": chain_ids,
    }


def _public_provider_enrichment_summary(summary: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(summary, dict):
        return summary
    public_summary_map = dict(summary)
    public_summary_map.pop("ffs_chain_hidden", None)
    public_summary_map.pop("ffs_chain_enrollment_count", None)
    public_summary_map.pop("ffs_chain_enrollment_ids", None)
    return public_summary_map


async def _fetch_provider_enrichment_summary_detail(
    npi: int,
    *,
    include_chain: bool = False,
    session: Any = None,
) -> dict[str, Any]:
    ep = npi_endpoint()
    summary_map = await ep._fetch_provider_enrichment_summary_map([npi], include_chain=include_chain, session=session)
    summary = summary_map.get(int(npi))
    return {
        "summary": ep._public_provider_enrichment_summary(summary),
        "ffs_visibility": ep._provider_enrichment_visibility(summary, include_chain=include_chain),
    }


def _empty_enrichment_detail_map(*, include_chain: bool) -> dict[str, Any]:
    return {
        "summary": None,
        "enrollments": {
            "ffs_public": [],
            "hospital": [],
            "hha": [],
            "hospice": [],
            "fqhc": [],
            "rhc": [],
            "snf": [],
        },
        "ffs_subfiles": {
            "additional_npis": [],
            "practice_locations": [],
            "secondary_specialties": [],
            "reassignments_out": [],
            "reassignments_in": [],
        },
        "ffs_visibility": {
            "show_mode": "chain" if include_chain else "default",
            "chain_hidden": False,
            "chain_enrollment_count": 0,
            "chain_enrollment_ids": [],
        },
    }


async def _populate_enrichment_enrollments(
    enrichment_detail_map: dict[str, Any],
    summary: dict[str, Any] | None,
    npi: int,
    *,
    include_chain: bool,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    table_model_pairs = (
        ("ffs_public", ep.ProviderEnrollmentFFS),
        ("hospital", ep.ProviderEnrollmentHospital),
        ("hha", ep.ProviderEnrollmentHomeHealthAgency),
        ("hospice", ep.ProviderEnrollmentHospice),
        ("fqhc", ep.ProviderEnrollmentFQHC),
        ("rhc", ep.ProviderEnrollmentRHC),
        ("snf", ep.ProviderEnrollmentSNF),
    )
    for key, model in table_model_pairs:
        if summary and not summary.get(_ENROLLMENT_FLAG_BY_KEY[key], False):
            continue
        if not await ep._is_table_available(model.__tablename__, session=session):
            continue
        stmt = (
            select(model)
            .where(model.npi == npi)
            .order_by(model.reporting_year.desc().nullslast(), model.imported_at.desc().nullslast())
            .limit(25)
        )
        enrollment_query_result = await ep._execute_stmt(stmt, session=session)
        enrollment_rows = [entry.to_json_dict() for entry in enrollment_query_result.scalars()]
        if key == "ffs_public":
            visible_rows, chain_rows = ep._partition_ffs_enrollment_payloads(enrollment_rows)
            enrichment_detail_map["ffs_visibility"] = {
                "show_mode": "chain" if include_chain else "default",
                "chain_hidden": bool(chain_rows) and not include_chain,
                "chain_enrollment_count": len(chain_rows),
                "chain_enrollment_ids": ep._unique_non_empty([entry.get("enrollment_id") for entry in chain_rows]),
            }
            enrichment_detail_map["enrollments"][key] = enrollment_rows if include_chain else visible_rows
        else:
            enrichment_detail_map["enrollments"][key] = enrollment_rows


def _ffs_reassignment_detail_sql(
    reassignment_table: str,
    ffs_table: str,
    *,
    is_outgoing: bool,
) -> str:
    filter_col = "reassigning_enrollment_id" if is_outgoing else "receiving_enrollment_id"
    counterparty_col = "receiving_enrollment_id" if is_outgoing else "reassigning_enrollment_id"
    alias = "dst" if is_outgoing else "src"
    return f"""
        WITH matched AS (
            SELECT
                r.reassigning_enrollment_id,
                r.receiving_enrollment_id,
                r.reporting_year
              FROM mrf.{reassignment_table} AS r
             WHERE r.{filter_col} = ANY(:enrollment_ids)
             ORDER BY r.reporting_year DESC NULLS LAST, r.{counterparty_col}
             LIMIT 200
        ),
        needed AS (
            SELECT DISTINCT {counterparty_col} AS enrollment_id
              FROM matched
             WHERE {counterparty_col} IS NOT NULL
        ),
        ffs_latest AS (
            SELECT DISTINCT ON (f.enrollment_id)
                f.enrollment_id,
                f.npi,
                f.provider_type_code,
                f.provider_type_text
              FROM mrf.{ffs_table} AS f
              JOIN needed AS n
                ON n.enrollment_id = f.enrollment_id
             ORDER BY
                f.enrollment_id,
                f.reporting_year DESC NULLS LAST,
                f.imported_at DESC NULLS LAST,
                f.record_hash DESC
        )
        SELECT
            m.reassigning_enrollment_id,
            m.receiving_enrollment_id,
            {alias}.npi AS counterparty_npi,
            {alias}.provider_type_code AS counterparty_provider_type_code,
            {alias}.provider_type_text AS counterparty_provider_type_text,
            m.reporting_year
          FROM matched AS m
          LEFT JOIN ffs_latest AS {alias}
            ON {alias}.enrollment_id = m.{counterparty_col}
         ORDER BY m.reporting_year DESC NULLS LAST, m.{counterparty_col}
    """


async def _fetch_ffs_subfile_list(
    model: Any,
    enrollment_ids_param: Any,
    order_clauses: Sequence[Any],
    *,
    session: Any = None,
) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    stmt = select(model).where(model.enrollment_id == any_(enrollment_ids_param)).order_by(*order_clauses).limit(200)
    query_result = await ep._execute_stmt(stmt, session=session)
    return [entry.to_json_dict() for entry in query_result.scalars()]


async def _populate_ffs_reassignment_subfiles(
    ffs_subfiles: dict[str, list[dict[str, Any]]],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    reassignment_table = ep.ProviderEnrollmentFFSReassignment.__tablename__
    if not await ep._is_table_available(reassignment_table, session=session):
        return
    ffs_table = ep.ProviderEnrollmentFFS.__tablename__
    out_query = _ffs_reassignment_detail_sql(reassignment_table, ffs_table, is_outgoing=True)
    out_result = await ep._execute_stmt(text(out_query), session=session, params={"enrollment_ids": enrollment_ids})
    ffs_subfiles["reassignments_out"] = [
        ep._serialize_ffs_reassignment_row(entry) for entry in out_result.mappings().all()
    ]
    in_query = _ffs_reassignment_detail_sql(reassignment_table, ffs_table, is_outgoing=False)
    in_result = await ep._execute_stmt(text(in_query), session=session, params={"enrollment_ids": enrollment_ids})
    ffs_subfiles["reassignments_in"] = [
        ep._serialize_ffs_reassignment_row(entry) for entry in in_result.mappings().all()
    ]


async def _populate_ffs_subfiles(
    enrichment_detail_map: dict[str, Any],
    *,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    if not await ep._is_table_available(ep.ProviderEnrollmentFFS.__tablename__, session=session):
        return
    ffs_rows = enrichment_detail_map["enrollments"]["ffs_public"]
    enrollment_ids = [str(entry.get("enrollment_id")) for entry in ffs_rows if entry.get("enrollment_id")]
    if not enrollment_ids:
        return
    enrollment_ids_param = bindparam("enrollment_ids", value=enrollment_ids, type_=postgresql.ARRAY(String))
    ffs_subfiles = enrichment_detail_map["ffs_subfiles"]
    additional_model = ep.ProviderEnrollmentFFSAdditionalNPI
    if await ep._is_table_available(additional_model.__tablename__, session=session):
        ffs_subfiles["additional_npis"] = await _fetch_ffs_subfile_list(
            additional_model,
            enrollment_ids_param,
            (additional_model.reporting_year.desc().nullslast(), additional_model.additional_npi.asc()),
            session=session,
        )
    address_model = ep.ProviderEnrollmentFFSAddress
    if await ep._is_table_available(address_model.__tablename__, session=session):
        ffs_subfiles["practice_locations"] = await _fetch_ffs_subfile_list(
            address_model,
            enrollment_ids_param,
            (
                address_model.reporting_year.desc().nullslast(),
                address_model.state.asc().nullslast(),
                address_model.city.asc().nullslast(),
                address_model.zip_code.asc().nullslast(),
            ),
            session=session,
        )
    specialty_model = ep.ProviderEnrollmentFFSSecondarySpecialty
    if await ep._is_table_available(specialty_model.__tablename__, session=session):
        ffs_subfiles["secondary_specialties"] = await _fetch_ffs_subfile_list(
            specialty_model,
            enrollment_ids_param,
            (specialty_model.reporting_year.desc().nullslast(), specialty_model.provider_type_code.asc()),
            session=session,
        )
    await _populate_ffs_reassignment_subfiles(ffs_subfiles, enrollment_ids, session=session)


async def _fetch_provider_enrichment_detail(
    npi: int,
    *,
    include_chain: bool = False,
    session: Any = None,
) -> dict[str, Any]:
    """Fetch enrollment details and visibility metadata for one NPI."""
    ep = npi_endpoint()
    enrichment_detail_map = _empty_enrichment_detail_map(include_chain=include_chain)
    summary_map = await ep._fetch_provider_enrichment_summary_map([npi], include_chain=include_chain, session=session)
    summary = summary_map.get(int(npi))
    enrichment_detail_map["summary"] = ep._public_provider_enrichment_summary(summary)
    enrichment_detail_map["ffs_visibility"] = ep._provider_enrichment_visibility(summary, include_chain=include_chain)
    await _populate_enrichment_enrollments(
        enrichment_detail_map,
        summary,
        npi,
        include_chain=include_chain,
        session=session,
    )
    await _populate_ffs_subfiles(enrichment_detail_map, session=session)
    return enrichment_detail_map
