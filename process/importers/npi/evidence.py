# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""NPPES public-evidence preflight, readiness checks, and canonical parity checks."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from aiocsv import AsyncDictReader
from aiofile import async_open

from db.models import NPIData
from process.importers.npi.compat import npi_facade
from process.importers.npi.constants import (
    _NPI_IMPORT_LEASE_KEY,
    _NPPES_EVIDENCE_CONFIG_KEY,
    _NPPES_EVIDENCE_RECEIPT_KEY,
    NPIPrerequisiteError,
    _npi_input_relation,
    _npi_staging_model,
    _NpiImportLease,
    _postgres_identifier,
)
from process.nppes_public_evidence_chain_rows import (
    CHAIN_ARCHIVE_COLUMNS,
    build_nppes_chain_storage_rows,
    chain_archive_values,
)
from process.nppes_public_evidence_import import (
    NppesEvidenceRuntimeConfig,
)


def _nppes_evidence_runtime_config(context: dict[str, Any]) -> NppesEvidenceRuntimeConfig:
    """Resolve once per worker and reject configuration drift within a run."""
    resolved = npi_facade().resolve_nppes_evidence_runtime_config()
    remembered = context.get(_NPPES_EVIDENCE_CONFIG_KEY)
    if remembered is not None and remembered != resolved:
        raise NPIPrerequisiteError("NPPES evidence runtime configuration changed")
    context[_NPPES_EVIDENCE_CONFIG_KEY] = resolved
    return resolved


def _nppes_evidence_metrics(receipt: object) -> dict[str, object]:
    """Return value-safe ordered-chain evidence metrics for control status."""
    validated = npi_facade().validate_nppes_public_evidence_chain_receipt(receipt)
    return {
        "mode": "required",
        "status": "admitted",
        "archive_count": len(validated.archives),
        "chain_ref": validated.chain_ref,
        "listing_sha256": validated.listing_sha256,
        "listing_candidate_count": len(validated.listing_candidate_names),
        "source_record_count": validated.source_record_count,
        "projected_record_count": validated.projected_record_count,
        "excluded_record_count": validated.excluded_record_count,
        "chain_contract_sha256": validated.contract_sha256,
        "archives": [
            {
                "source_release_ref": archive.source_release_ref,
                "artifact_sha256": archive.artifact_sha256,
                "manifest_sha256": archive.manifest_sha256,
                "source_record_count": archive.source_record_count,
                "projected_record_count": archive.projected_record_count,
                "excluded_record_count": archive.excluded_record_count,
                "write_state": archive.write_state,
            }
            for archive in validated.archives
        ],
    }


def _required_nppes_evidence_receipt(context: dict[str, Any]) -> Any:
    """Normalize a missing or malformed required-mode receipt at the NPI boundary."""
    try:
        validated = npi_facade().validate_nppes_public_evidence_chain_receipt(context.get(_NPPES_EVIDENCE_RECEIPT_KEY))
    except Exception:
        normalized_error = NPIPrerequisiteError("NPPES public-evidence admission receipt is invalid")
    else:
        return validated
    raise normalized_error


def _open_nppes_source(
    legacy_layout: object | None,
    member_kind: str,
    source_path: str,
) -> Any:
    """Use a sealed descriptor in required mode and the legacy path otherwise."""
    if legacy_layout is not None:
        return npi_facade().open_verified_nppes_legacy_text(legacy_layout, member_kind)
    return async_open(source_path, "r")


async def _collect_nppes_npi_set(
    legacy_layout: object | None,
    member_kind: str,
    source_path: str,
) -> set[int]:
    facade = npi_facade()
    native_scan: Any = getattr(facade._native_csv, "csv_scan_int_column", None)
    if legacy_layout is None and callable(native_scan):
        scanned_npis: Any = await asyncio.to_thread(native_scan, Path(source_path), "NPI")
        return set(scanned_npis)
    found_npis: set[int] = set()
    async with facade._open_nppes_source(legacy_layout, member_kind, source_path) as afp:
        async for source_csv_row in AsyncDictReader(afp, delimiter=","):
            if source_csv_row.get("NPI"):
                found_npis.add(int(source_csv_row["NPI"]))
    return found_npis


async def _assert_nppes_postgres_runtime(context: dict[str, Any]) -> None:
    """Require the durable PostgreSQL 18 settings proved by the scale gate."""
    lease = context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is not _NpiImportLease:
        raise NPIPrerequisiteError("NPI import lease is missing")
    try:
        settings = tuple(
            await lease.connection.fetchrow(
                "SELECT current_setting('server_version_num')::integer, "
                "current_setting('fsync'), current_setting('full_page_writes'), "
                "current_setting('synchronous_commit'), "
                "current_setting('wal_compression')"
            )
        )
    except Exception:
        settings = ()
    if (
        len(settings) != 5
        or type(settings[0]) is not int
        or not 180_000 <= settings[0] < 190_000
        or settings[1:] != ("on", "on", "on", "pglz")
    ):
        raise NPIPrerequisiteError("NPPES PostgreSQL durability configuration is invalid")


async def _assert_nppes_storage_catalog(context: dict[str, Any], schema: str) -> None:
    """Require the complete writer catalog before acquisition or staging."""
    lease = context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is not _NpiImportLease:
        raise NPIPrerequisiteError("NPI import lease is missing")
    fixed_schema = _postgres_identifier(schema)
    facade = npi_facade()
    async with facade.source_policy.source_transaction(facade.db):
        publisher = facade.source_policy.bound_publisher()
        if publisher.policy.schema != fixed_schema:
            raise NPIPrerequisiteError("NPPES source policy schema does not match NPI staging")
        await facade.nppes_catalog.assert_nppes_candidate_catalog(
            publisher.connection,
            fixed_schema,
            publisher.policy,
        )


def _nppes_member_union(schema: str, member_tables: tuple[str, ...]) -> str:
    if not member_tables:
        raise NPIPrerequisiteError("NPPES member relation binding is invalid")
    return " UNION ALL ".join(
        "SELECT npi, entity_type_code, provider_enumeration_date, last_update_date, "
        f"npi_deactivation_date, npi_reactivation_date, {ordinal}::bigint AS archive_ordinal "
        f'FROM "{schema}"."{_postgres_identifier(table)}"'
        for ordinal, table in enumerate(member_tables)
    )


def _nppes_canonical_parity_query(
    schema: str,
    stage_table: str,
    member_tables: tuple[str, ...],
    *,
    output_schema: str | None = None,
) -> str:
    """Compare sealed source families with the independently routed NPI output stage."""
    fixed_schema = _postgres_identifier(schema)
    fixed_output_schema = _postgres_identifier(output_schema or fixed_schema)
    fixed_stage_table = _postgres_identifier(stage_table)
    members = _nppes_member_union(fixed_schema, member_tables)
    return f"""
        WITH family_members AS ({members}), selected_members AS (
            SELECT member.*,
                   row_number() OVER (
                       PARTITION BY member.npi
                       ORDER BY member.archive_ordinal DESC
                   ) AS newest
              FROM family_members AS member
        ), latest_members AS (
            SELECT *
              FROM selected_members
             WHERE newest = 1
        ), comparison AS (
            SELECT member.npi,
                   stage.npi IS NULL AS missing_stage,
                   CASE WHEN stage.npi IS NULL THEN false ELSE
                       ROW(member.npi, member.entity_type_code,
                           member.provider_enumeration_date, member.last_update_date,
                           member.npi_deactivation_date, member.npi_reactivation_date)
                       IS DISTINCT FROM ROW(
                           stage.npi::text,
                           stage.entity_type_code::text,
                           stage.provider_enumeration_date,
                           stage.last_update_date,
                           stage.npi_deactivation_date,
                           stage.npi_reactivation_date
                       )
                   END AS payload_mismatch
              FROM latest_members AS member
              LEFT JOIN "{fixed_output_schema}"."{fixed_stage_table}" AS stage
                ON stage.npi::text = member.npi
        )
        SELECT count(*) FILTER (WHERE missing_stage) AS missing_count,
               count(*) FILTER (WHERE payload_mismatch) AS mismatch_count,
               (SELECT count(*)
                  FROM "{fixed_output_schema}"."{fixed_stage_table}" AS stage
                 WHERE NOT EXISTS (
                    SELECT 1 FROM latest_members AS member
                     WHERE member.npi = stage.npi::text
                 )) AS unexpected_count,
               (SELECT count(*)
                  FROM "{fixed_output_schema}"."{fixed_stage_table}"
                 WHERE employer_identification_number IS NOT NULL
                    OR parent_organization_tin IS NOT NULL) AS private_count
          FROM comparison
    """


def _is_nppes_parity_zero(parity: Any) -> bool:
    return not (
        parity is None
        or type(parity["missing_count"]) is not int
        or type(parity["mismatch_count"]) is not int
        or type(parity["unexpected_count"]) is not int
        or type(parity["private_count"]) is not int
        or any(
            parity[count_name] != 0
            for count_name in (
                "missing_count",
                "mismatch_count",
                "unexpected_count",
                "private_count",
            )
        )
    )


async def _validated_nppes_member_tables(
    connection: Any,
    schema: str,
    fixed_receipt: Any,
) -> tuple[tuple[str, ...], tuple[int, ...]]:
    facade = npi_facade()
    families = await facade.resolve_nppes_chain_families(connection, schema, fixed_receipt.chain_ref)
    _, expected_archives = build_nppes_chain_storage_rows(fixed_receipt)
    stored_archives = await connection.fetch(
        f"SELECT {', '.join(CHAIN_ARCHIVE_COLUMNS)} FROM "
        f'"{schema}".public_evidence_nppes_registry_chain_archive '
        "WHERE chain_ref=$1 ORDER BY archive_ordinal",
        fixed_receipt.chain_ref,
    )
    stored_vectors = tuple(
        tuple(archive_row[column] for column in CHAIN_ARCHIVE_COLUMNS) for archive_row in stored_archives
    )
    expected_vectors = tuple(chain_archive_values(archive_row) for archive_row in expected_archives)
    if type(families) is not tuple or len(families) != len(expected_archives) or stored_vectors != expected_vectors:
        raise NPIPrerequisiteError("NPPES source chain vector does not match admitted evidence")
    member_tables = tuple(_postgres_identifier(family["member"]["name"]) for family in families)
    member_oids = tuple(family["member"]["oid"] for family in families)
    if (
        not member_tables
        or len(set(member_tables)) != len(member_tables)
        or any(type(oid) is not int or oid <= 0 for oid in member_oids)
        or len(set(member_oids)) != len(member_oids)
    ):
        raise NPIPrerequisiteError("NPPES member relation binding is invalid")
    return member_tables, member_oids


async def _assert_nppes_canonical_stage_parity(
    receipt: object,
    import_date: str,
    db_schema: str,
) -> None:
    """Prove the canonical NPI stage matches each latest admitted source row."""
    facade = npi_facade()
    fixed_receipt = facade.validate_nppes_public_evidence_chain_receipt(receipt)
    schema = _postgres_identifier(db_schema)
    stage_table = _postgres_identifier(_npi_staging_model(NPIData, import_date).__tablename__)
    async with facade.source_policy.source_transaction(facade.db, isolation="repeatable read"):
        publisher = facade.source_policy.bound_publisher()
        if publisher.policy.schema != schema:
            raise NPIPrerequisiteError("NPPES source policy schema does not match NPI staging")
        connection = publisher.connection
        member_tables, member_oids = await _validated_nppes_member_tables(connection, schema, fixed_receipt)
        relations = tuple(f'"{schema}"."{table}"' for table in member_tables)
        await connection.execute("LOCK TABLE " + ", ".join(relations) + " IN ACCESS SHARE MODE")
        locked_oids = await connection.fetchval(
            "SELECT array_agg(to_regclass(name)::oid ORDER BY ordinal) "
            "FROM unnest($1::text[]) WITH ORDINALITY expected(name, ordinal)",
            list(relations),
        )
        if locked_oids is None or tuple(locked_oids) != member_oids:
            raise NPIPrerequisiteError("NPPES member relation binding changed")
        query = _nppes_canonical_parity_query(schema, stage_table, member_tables, output_schema=db_schema)
        parity = await connection.fetchrow(query)
    if not _is_nppes_parity_zero(parity):
        raise NPIPrerequisiteError("Canonical NPI staging does not match admitted NPPES evidence")


async def _assert_nucc_ready(schema: str) -> None:
    facade = npi_facade()
    relation = _npi_input_relation("nucc_taxonomy", schema)
    has_table = await facade._npi_has_input_table("nucc_taxonomy", schema)
    if not has_table:
        raise NPIPrerequisiteError(f"NPI import requires {schema}.nucc_taxonomy. Run the NUCC importer before NPI.")
    total_rows = int(await facade.db.scalar(f"SELECT count(*) FROM {relation};") or 0)
    pharmacist_rows = int(
        await facade.db.scalar(
            f"""
            SELECT count(*)
             FROM {relation}
             WHERE lower(classification) = 'pharmacist'
               AND int_code IS NOT NULL;
            """
        )
        or 0
    )
    if total_rows <= 0 or pharmacist_rows <= 0:
        raise NPIPrerequisiteError(
            f"NPI import requires populated {schema}.nucc_taxonomy with pharmacist taxonomy codes. "
            f"Found rows={total_rows}, pharmacist_rows={pharmacist_rows}. Run `python main.py start nucc` "
            "and its worker before NPI."
        )


async def _assert_nppes_canonical_ready(schema: str) -> None:
    facade = npi_facade()
    if not facade.source_enabled("nppes"):
        return
    function_exists = await facade.db.scalar(
        f"SELECT to_regprocedure('{schema}.addr_key_v1(text,text,text,text,text,text)');"
    )
    if not function_exists:
        raise NPIPrerequisiteError(
            f"NPI canonical address mode requires {schema}.addr_key_v1(...). "
            "Run the address-canonical migration before enabling HLTHPRT_ADDRESS_CANON_SOURCES=nppes."
        )
    v9_behavior = await facade.db.scalar(
        f"SELECT ({schema}.addr_key_v1('100 Main St', 'Room 405', 'Austin', 'TX', '78701', 'US') "
        f"IS DISTINCT FROM {schema}.addr_key_v1('100 Main St', '', 'Austin', 'TX', '78701', 'US')) "
        f"AND ({schema}.addr_key_v1('100 Main St', 'PMB 18', 'Austin', 'TX', '78701', 'US') "
        f"IS DISTINCT FROM {schema}.addr_key_v1('100 Main St', '', 'Austin', 'TX', '78701', 'US')) "
        f"AND ({schema}.addr_key_v1('100 Main St', 'Building A, Suite 200', 'Austin', 'TX', '78701', 'US') "
        f"IS DISTINCT FROM {schema}.addr_key_v1('100 Main St', 'Suite 200', 'Austin', 'TX', '78701', 'US'));"
    )
    if not v9_behavior:
        raise NPIPrerequisiteError(
            f"NPI canonical address mode requires V9 {schema}.addr_key_v1(...) behavior before archive resolution."
        )
    archive_table = facade.archive_table_name()
    archive_exists = await facade.db.scalar(f"SELECT to_regclass('{schema}.{archive_table}');")
    if not archive_exists:
        raise NPIPrerequisiteError(
            f"NPI canonical address mode requires {schema}.{archive_table}. "
            "Run address-archive-v2 migration/backfill or set HLTHPRT_ADDRESS_ARCHIVE_TABLE correctly."
        )
    archive_has_key = await facade.db.scalar(
        f"""
        SELECT EXISTS (
            SELECT 1
              FROM information_schema.columns
             WHERE table_schema = '{schema}'
               AND table_name = '{archive_table}'
               AND column_name = 'address_key'
        );
        """
    )
    if not archive_has_key:
        raise NPIPrerequisiteError(f"NPI canonical address mode requires {schema}.{archive_table}.address_key.")


async def _ensure_required_extensions() -> None:
    facade = npi_facade()
    for extension in ("pg_trgm", "intarray", "btree_gin"):
        await facade.db.status(f"CREATE EXTENSION IF NOT EXISTS {extension};")
