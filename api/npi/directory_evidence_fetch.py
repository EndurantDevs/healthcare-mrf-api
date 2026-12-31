# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Async fetchers and endpoint attachment for provider-directory FHIR evidence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import sanic.exceptions
from sqlalchemy.sql import text

from api.npi import npi_endpoint
from api.npi.directory_evidence_mapping import _normalized_provider_directory_api_base
from api.npi.directory_role_sql import (
    _PROVIDER_DIRECTORY_ROLE_JIT_DISABLED_ATTR,
    PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE,
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_COLUMNS,
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_REQUIREMENTS,
    PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE,
)
from api.npi_address_score_helpers import PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY
from api.provider_directory_dataset_sql import (
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE,
    PROVIDER_DIRECTORY_EVIDENCE_CAPABILITY_SQL,
)
from db.models import ProviderDirectorySource
from db.provider_directory_readiness import READINESS_INDEXES


async def _provider_directory_evidence_tables(
    session: Any,
    *,
    required_names: Sequence[str],
    optional_names: Sequence[str],
    optional_columns: Sequence[tuple[str, str]] = (),
) -> dict[str, bool] | None:
    """Resolve required tables and optional table-column capabilities in one query."""
    ep = npi_endpoint()
    table_names = list(dict.fromkeys((*required_names, *optional_names)))
    try:
        availability_result = await ep._execute_stmt(
            text(PROVIDER_DIRECTORY_EVIDENCE_CAPABILITY_SQL),
            session=session,
            params={
                "schema": ep._runtime_db_schema(),
                "table_names": table_names,
                "column_table_names": [table_name for table_name, _column_name in optional_columns],
                "column_names": [column_name for _table_name, column_name in optional_columns],
                "readiness_index_names": [index_name for _key, index_name in READINESS_INDEXES],
            },
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        ep.logger.debug("Provider-directory evidence capability probe failed: %s", exc)
        return None
    availability_by_name = {
        str(getattr(table_row, "_mapping", table_row)["table_name"]): bool(
            getattr(table_row, "_mapping", table_row)["is_available"]
        )
        for table_row in availability_result.all()
    }
    if not all(availability_by_name.get(table_name, False) for table_name in required_names):
        return None
    optional_capability_names = [
        *optional_names,
        *(f"{table_name}.{column_name}" for table_name, column_name in optional_columns),
        *(index_name for _key, index_name in READINESS_INDEXES),
    ]
    return {
        capability_name: availability_by_name.get(capability_name, False)
        for capability_name in optional_capability_names
    }


def _has_provider_directory_plan_scalars(capability_flags: Mapping[str, bool]) -> bool:
    """Require both generated plan fields before selecting the scalar path."""
    return all(
        capability_flags.get(
            f"{PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE}.{column_name}",
            False,
        )
        for column_name in PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_COLUMNS
    )


async def _disable_provider_directory_evidence_jit(session: Any) -> None:
    if getattr(session, _PROVIDER_DIRECTORY_ROLE_JIT_DISABLED_ATTR, False):
        return
    await session.execute(text("SET LOCAL jit = off"))
    setattr(session, _PROVIDER_DIRECTORY_ROLE_JIT_DISABLED_ATTR, True)


async def _fetch_provider_directory_role_evidence_map(
    role_key_list: Sequence[tuple[str, str]],
    *,
    session: Any = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Fetch bounded role evidence without scanning immutable resource payloads."""
    ep = npi_endpoint()
    bounded_keys = list(dict.fromkeys(role_key_list))[: ep.MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS]
    if not bounded_keys:
        return {}
    if session is None:
        async with ep.db.session() as evidence_session:
            return await ep._fetch_provider_directory_role_evidence_map(
                bounded_keys,
                session=evidence_session,
            )
    table_flags = await ep._provider_directory_evidence_tables(
        session,
        required_names=(
            *ep.PROVIDER_DIRECTORY_VISIBILITY_TABLES,
            "provider_directory_practitioner_role",
            "provider_directory_insurance_plan",
            "provider_directory_organization",
        ),
        optional_names=(
            "provider_directory_organization_affiliation",
            "provider_directory_network_catalog",
            PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE,
            PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE,
            PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE,
        ),
        optional_columns=PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_REQUIREMENTS,
    )
    if table_flags is None:
        return {}
    schema = ep._runtime_db_schema()
    editions = await ep._named_directory_editions(session, schema, [source_id for source_id, _key in bounded_keys])
    await ep._disable_provider_directory_evidence_jit(session)
    evidence_result = await ep._execute_stmt(
        text(ep._named_role_evidence_sql(schema, table_flags, editions=editions)),
        session=session,
        params={
            "source_ids": [source_id for source_id, _role_id in bounded_keys],
            "role_ids": [role_id for _source_id, role_id in bounded_keys],
        },
    )
    return ep._map_provider_directory_role_evidence(evidence_result.all())


async def _fetch_provider_directory_affiliation_evidence_map(
    affiliation_key_list: Sequence[tuple[str, str]],
    *,
    session: Any = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Fetch bounded affiliation evidence through compact serving relations."""
    ep = npi_endpoint()
    bounded_keys = list(dict.fromkeys(affiliation_key_list))[: ep.MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS]
    if not bounded_keys:
        return {}
    if session is None:
        async with ep.db.session() as evidence_session:
            return await ep._fetch_provider_directory_affiliation_evidence_map(
                bounded_keys,
                session=evidence_session,
            )
    table_flags = await ep._provider_directory_evidence_tables(
        session,
        required_names=(
            *ep.PROVIDER_DIRECTORY_VISIBILITY_TABLES,
            "provider_directory_insurance_plan",
            "provider_directory_organization",
        ),
        optional_names=(
            "provider_directory_network_catalog",
            PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE,
            PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE,
        ),
        optional_columns=PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_REQUIREMENTS,
    )
    if table_flags is None:
        return {}
    schema = ep._runtime_db_schema()
    editions = await ep._named_directory_editions(session, schema, [source_id for source_id, _key in bounded_keys])
    await ep._disable_provider_directory_evidence_jit(session)
    evidence_result = await ep._execute_stmt(
        text(
            ep._provider_directory_affiliation_evidence_sql(
                schema,
                table_flags["provider_directory_network_catalog"],
                table_flags[PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE],
                table_flags[PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE],
                ep._has_provider_directory_plan_scalars(table_flags),
                all(table_flags.get(index_name, False) for _key, index_name in READINESS_INDEXES),
                editions=editions,
            )
        ),
        session=session,
        params={
            "source_ids": [source_id for source_id, _affiliation_id in bounded_keys],
            "affiliation_ids": [affiliation_id for _source_id, affiliation_id in bounded_keys],
        },
    )
    return ep._map_provider_directory_affiliation_evidence(evidence_result.all())


def _map_source_details(rows: Sequence[Any]) -> dict[str, dict[str, Any]]:
    details_by_id: dict[str, dict[str, Any]] = {}
    for source_row in rows:
        mapping = getattr(source_row, "_mapping", source_row)
        source_id = str(mapping["source_id"] or "").strip()
        if not source_id:
            continue
        details_by_id[source_id] = {
            "source": "provider_directory_fhir",
            "source_id": source_id,
            "endpoint_id": mapping["endpoint_id"],
            "canonical_api_base": _normalized_provider_directory_api_base(mapping["canonical_api_base"]),
            "org_name": mapping["org_name"],
            "plan_name": mapping["plan_name"],
        }
    return details_by_id


async def _fetch_provider_directory_source_detail_map(
    source_ids: Sequence[str],
    *,
    session: Any = None,
) -> dict[str, dict[str, Any]]:
    """Fetch requested sources plus aliases that share their endpoint identity."""
    ep = npi_endpoint()
    unique_ids = [
        source_id for source_id in dict.fromkeys(str(raw_id or "").strip() for raw_id in source_ids) if source_id
    ]
    if not unique_ids:
        return {}
    if not await ep._is_table_available(ProviderDirectorySource.__tablename__, session=session):
        return {}
    stmt = ep._provider_directory_source_detail_statement(unique_ids)
    query_result = await ep._execute_stmt(stmt, session=session)
    return ep._map_source_details(query_result.all())


async def _attach_provider_directory_source_details(
    addresses: Sequence[Any],
    *,
    include_role_evidence: bool = False,
    session: Any = None,
) -> None:
    ep = npi_endpoint()
    source_ids = ep._provider_directory_source_ids_from_addresses(addresses)
    if not source_ids:
        return
    detail_by_id = await ep._fetch_provider_directory_source_detail_map(source_ids, session=session)
    if not detail_by_id:
        return
    role_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]] = {}
    affiliation_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]] = {}
    if include_role_evidence:
        await ep._expand_overlay_member_record_ids(addresses, session=session)
        role_key_list = ep._provider_directory_role_keys_from_addresses(addresses)
        role_evidence_map = await ep._fetch_provider_directory_role_evidence_map(
            role_key_list,
            session=session,
        )
        affiliation_key_list = ep._provider_directory_affiliation_keys_from_addresses(addresses)
        affiliation_evidence_map = await ep._fetch_provider_directory_affiliation_evidence_map(
            affiliation_key_list,
            session=session,
        )
    for address in addresses:
        if not isinstance(address, dict):
            continue
        provider_directory_record_ids = ep._provider_directory_record_ids_from_address(address)
        address_source_ids = ep._directory_source_ids(provider_directory_record_ids)
        address_role_keys = ep._directory_role_keys_from_records(provider_directory_record_ids)
        address_affiliation_keys = ep._directory_affiliation_keys_from_records(provider_directory_record_ids)
        endpoint_provenance = ep._provider_directory_endpoint_provenance(
            address_source_ids,
            detail_by_id,
            role_evidence_map,
            address_role_keys,
            affiliation_evidence_map,
            address_affiliation_keys,
        )
        if endpoint_provenance:
            address[PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY] = endpoint_provenance
