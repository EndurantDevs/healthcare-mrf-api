# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Registered source memberships retained independently of effective output."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping

import asyncpg

from process.network_membership_copy import MembershipCopyTarget

SUMMARY_KEY = "registry_source_retention"
SOURCE_TABLE = "network_membership_source"
SUPPRESSED_SOURCE_TABLE = "network_membership_suppressed"
ADDED_MEMBERSHIP_TABLE = "network_membership_added"
FACTORED_MEMBERSHIP_TABLE = "network_office_membership"
FACTORED_SET_DICT_TABLE = "network_set_dict"
MAX_RECEIPT_BYTES = 4096
_COUNTERS = {"source_rows", "add_rows", "remove_rows", "suppressed_source_rows", "effective_rows"}
_FIELDS = _COUNTERS | {"component", "revision", "table_name", "source_generation_sha256"}
_TABLE_BY_REVISION = {1: SOURCE_TABLE, 2: "network_membership", 3: FACTORED_MEMBERSHIP_TABLE}


def retention_tables(receipt) -> tuple[str, ...]:
    """Return the candidate schema's retained source storage tables for one validated receipt."""
    if receipt["revision"] == 1:
        return (SOURCE_TABLE,)
    if receipt["revision"] == 3:
        return (FACTORED_MEMBERSHIP_TABLE, FACTORED_SET_DICT_TABLE, SUPPRESSED_SOURCE_TABLE, ADDED_MEMBERSHIP_TABLE)
    return (SUPPRESSED_SOURCE_TABLE, ADDED_MEMBERSHIP_TABLE)


def retained_source_memberships_sql(schema_name: str, receipt: Mapping) -> str:
    """Render the exact retained source membership multiset SQL expression for revision 1, 2, or 3."""
    from process.network_address_projection import _identifier

    namespace = _identifier(schema_name)
    if receipt["revision"] == 1:
        return f"{namespace}.{SOURCE_TABLE}"
    if receipt["revision"] == 3:
        from process.network_factored_membership import factored_expanded_memberships_sql

        effective = factored_expanded_memberships_sql(schema_name)
        has_added = bool(receipt["add_rows"])
        has_suppressed = bool(receipt["suppressed_source_rows"])
        if not has_added and not has_suppressed:
            return effective
        minus_added = (
            f"(SELECT eff.* FROM {effective} eff WHERE NOT EXISTS ("
            f"SELECT 1 FROM {namespace}.{ADDED_MEMBERSHIP_TABLE} add_row "
            "WHERE (add_row.network_id,add_row.provider_system,add_row.provider_id,add_row.location_id)"
            "=(eff.network_id,eff.provider_system,eff.provider_id,eff.location_id)))"
            if has_added
            else effective
        )
        if not has_suppressed:
            return minus_added
        return f"(SELECT * FROM {minus_added} UNION ALL SELECT * FROM {namespace}.{SUPPRESSED_SOURCE_TABLE})"
    effective = f"{namespace}.network_membership"
    has_added = bool(receipt["add_rows"])
    has_suppressed = bool(receipt["suppressed_source_rows"])
    if not has_added and not has_suppressed:
        return effective
    if not has_added:
        return f"(SELECT * FROM {effective} UNION ALL SELECT * FROM {namespace}.{SUPPRESSED_SOURCE_TABLE})"
    if not has_suppressed:
        return f"(SELECT * FROM {effective} EXCEPT ALL SELECT * FROM {namespace}.{ADDED_MEMBERSHIP_TABLE})"
    return (
        f"((SELECT * FROM {effective} EXCEPT ALL SELECT * FROM {namespace}.{ADDED_MEMBERSHIP_TABLE}) "
        f"UNION ALL SELECT * FROM {namespace}.{SUPPRESSED_SOURCE_TABLE})"
    )


def _retained_relations(namespace: str, revision: int) -> tuple[str, ...]:
    if revision == 1:
        return (f"{namespace}.{SOURCE_TABLE}",)
    if revision == 3:
        return (
            f"{namespace}.{FACTORED_MEMBERSHIP_TABLE}",
            f"{namespace}.{FACTORED_SET_DICT_TABLE}",
            f"{namespace}.{SUPPRESSED_SOURCE_TABLE}",
            f"{namespace}.{ADDED_MEMBERSHIP_TABLE}",
        )
    return (
        f"{namespace}.network_membership",
        f"{namespace}.{SUPPRESSED_SOURCE_TABLE}",
        f"{namespace}.{ADDED_MEMBERSHIP_TABLE}",
    )


async def resolve_retained_source(connection, schema_name: str, receipt: Mapping | None = None):
    """Resolve the retained source SQL expression and underlying physical relations for a candidate schema."""
    from process.network_address_projection import _identifier

    namespace = _identifier(schema_name)
    if receipt is not None:
        return retained_source_memberships_sql(schema_name, receipt), _retained_relations(
            namespace, receipt["revision"]
        )
    legacy_relation = f"{namespace}.{SOURCE_TABLE}"
    factored_mem_relation = f"{namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    factored_set_relation = f"{namespace}.{FACTORED_SET_DICT_TABLE}"
    suppressed_relation = f"{namespace}.{SUPPRESSED_SOURCE_TABLE}"
    added_relation = f"{namespace}.{ADDED_MEMBERSHIP_TABLE}"
    storage_kind = await connection.fetchval(
        "SELECT CASE "
        "WHEN to_regclass($1) IS NOT NULL THEN 'legacy' "
        "WHEN to_regclass($2) IS NOT NULL AND to_regclass($3) IS NOT NULL THEN 'factored' "
        "WHEN to_regclass($4) IS NOT NULL AND to_regclass($5) IS NOT NULL THEN 'delta' "
        "ELSE NULL END",
        legacy_relation,
        factored_mem_relation,
        factored_set_relation,
        suppressed_relation,
        added_relation,
    )
    if storage_kind in (True, "legacy"):
        return legacy_relation, (legacy_relation,)
    if storage_kind not in ("factored", "delta"):
        return None, ()
    delta_flags = await connection.fetchrow(
        f"SELECT EXISTS(SELECT FROM {suppressed_relation}) AS has_suppressed, "
        f"EXISTS(SELECT FROM {added_relation}) AS has_added"
    )
    revision = 3 if storage_kind == "factored" else 2
    receipt_by_field = {
        "revision": revision,
        "suppressed_source_rows": 1 if delta_flags["has_suppressed"] else 0,
        "add_rows": 1 if delta_flags["has_added"] else 0,
    }
    return retained_source_memberships_sql(schema_name, receipt_by_field), _retained_relations(namespace, revision)


class RegistrySourceRetentionError(ValueError):
    """Source registration, native construction or retained accounting differs."""


def _canonical(receipt):
    return json.dumps(receipt, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _unique_object(pairs):
    fields_by_name = {}
    for name, value in pairs:
        if name in fields_by_name:
            raise RegistrySourceRetentionError("registry_source_retention_invalid")
        fields_by_name[name] = value
    return fields_by_name


def validate_registry_source_retention_receipt(receipt) -> dict:
    """Validate the closed provenance receipt; its digest is not a heap checksum."""
    try:
        if type(receipt) is str:
            if len(receipt.encode()) > MAX_RECEIPT_BYTES:
                raise ValueError
            receipt = json.loads(receipt, object_pairs_hook=_unique_object)
        if type(receipt) is not dict or set(receipt) != _FIELDS:
            raise ValueError
        if (
            type(receipt["component"]) is not str
            or receipt["component"] != SUMMARY_KEY
            or type(receipt["revision"]) is not int
            or receipt["revision"] not in _TABLE_BY_REVISION
            or type(receipt["table_name"]) is not str
            or receipt["table_name"] != _TABLE_BY_REVISION[receipt["revision"]]
            or type(receipt["source_generation_sha256"]) is not str
            or re.fullmatch(r"[0-9a-f]{64}", receipt["source_generation_sha256"]) is None
            or any(type(receipt[field]) is not int or not 0 <= receipt[field] < 2**63 for field in _COUNTERS)
            or receipt["suppressed_source_rows"] > receipt["source_rows"]
            or receipt["effective_rows"]
            != receipt["source_rows"] - receipt["suppressed_source_rows"] + receipt["add_rows"]
            or len(_canonical(receipt).encode()) > MAX_RECEIPT_BYTES
        ):
            raise ValueError
        return dict(receipt)
    except ValueError, TypeError, KeyError, UnicodeError, RecursionError:
        raise RegistrySourceRetentionError("registry_source_retention_invalid") from None


def registry_source_retention_sha256(receipt) -> str:
    """Hash only the canonical closed provenance receipt."""
    return hashlib.sha256(_canonical(validate_registry_source_retention_receipt(receipt)).encode()).hexdigest()


def verify_registry_source_retention(candidate: Mapping) -> dict | None:
    """Require paired receipt/hash and exact effective count; legacy has neither."""
    try:
        if not isinstance(candidate, (Mapping, asyncpg.Record)):
            raise ValueError
        generations = candidate["source_generations"]
        report = candidate.get("validation_json")
        report = {} if report is None else report
        generations = json.loads(generations) if type(generations) is str else generations
        report = json.loads(report) if type(report) is str else report
        if type(generations) is not dict or type(report) is not dict:
            raise ValueError
        if SUMMARY_KEY not in generations and SUMMARY_KEY not in report:
            return None
        receipt = validate_registry_source_retention_receipt(report[SUMMARY_KEY])
        if (
            generations[SUMMARY_KEY] != registry_source_retention_sha256(receipt)
            or type(candidate["expected_rows"]) is not int
            or candidate["expected_rows"] != receipt["effective_rows"]
        ):
            raise ValueError
        return receipt
    except ValueError, TypeError, KeyError, UnicodeError, RecursionError:
        raise RegistrySourceRetentionError("registry_source_retention_invalid") from None


def _stage_relation(stage, receipt):
    from process.registry_source_recipe_composition import RegistrySourceRecipeStage

    pattern = (
        r"registry_factored_membership_[0-9a-f]{32}"
        if receipt["revision"] == 3
        else r"registry_source_page_[0-9a-f]{32}"
    )
    if (
        type(stage) is not RegistrySourceRecipeStage
        or type(stage.table_name) is not str
        or re.fullmatch(pattern, stage.table_name) is None
        or type(stage.membership_rows) is not int
        or stage.membership_rows != receipt["source_rows"]
        or stage.generation_sha256 != receipt["source_generation_sha256"]
    ):
        raise RegistrySourceRetentionError("registry_source_retention_stage_invalid")
    if receipt["revision"] == 3:
        from process.network_factored_membership import factored_stage_membership_relation

        return factored_stage_membership_relation(stage)
    return f'pg_temp."{stage.table_name}"'


def registry_source_stage_projection(stage_relation, *, stage=None):
    """Return the closed five-column projection of a caller-validated native page stage."""
    if stage is not None:
        from process.registry_typed_source_stage import is_typed_source_stage, typed_stage_projection

        if is_typed_source_stage(stage):
            return typed_stage_projection(stage)
    return f"""SELECT member.* FROM {stage_relation} page CROSS JOIN LATERAL
      jsonb_to_record(page.input_json::jsonb) AS member(network_id integer,provider_system text,
        provider_id text,location_id uuid,evidence_id text)"""


_stage_projection = registry_source_stage_projection


async def _insert_and_index_source_retention(
    connection,
    candidate,
    source_relation,
    stage_relation,
    receipt,
    *,
    stage,
):
    from process.network_phase_transactions import optional_build_settings_scope
    from process.registry_typed_membership_parity import is_typed_candidate

    has_typed_memberships = is_typed_candidate(candidate)
    projection = _stage_projection(stage_relation, stage=stage)
    if has_typed_memberships:
        from process.registry_typed_office_parity import create_source_pair_index

        async with optional_build_settings_scope(connection):
            inserted = await connection.execute(f"INSERT INTO {source_relation} {projection}")
            if inserted != f"INSERT 0 {receipt['source_rows']}":
                raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
            await create_source_pair_index(connection, source_relation, allow_populated=True)
            await connection.execute(f"ANALYZE {source_relation}")
        return
    inserted = await connection.execute(f"INSERT INTO {source_relation} {projection}")
    if inserted != f"INSERT 0 {receipt['source_rows']}":
        raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")


async def retain_registry_source_memberships(connection, copy_target, stage, *, control_schema=None):
    """Set-insert the verified page stage once; replay preserves duplicate evidence."""
    from process.network_membership_candidate_lifecycle import (
        _control_namespace,
        _locked_candidate,
        _require_open,
        _require_transaction,
    )

    _require_transaction(connection, copy_target)
    async with connection.transaction():
        candidate = await _locked_candidate(connection, copy_target, _control_namespace(control_schema))
        _require_open(candidate)
        receipt = verify_registry_source_retention(candidate)
        if receipt is None:
            raise RegistrySourceRetentionError("registry_source_retention_unregistered")
        stage_relation = _stage_relation(stage, receipt)
        if receipt["revision"] == 3:
            try:
                staged_rows = await connection.fetchval(
                    f"SELECT COALESCE(sum(membership_rows),0)::bigint FROM {stage_relation}"
                )
                if staged_rows != receipt["source_rows"]:
                    raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
                factored_relation = f'"{copy_target.schema_name}".{FACTORED_MEMBERSHIP_TABLE}'
                if await connection.fetchval(f"SELECT EXISTS(SELECT FROM {factored_relation})"):
                    await verify_registry_source_retention_rows(connection, copy_target, candidate, source_stage=stage)
            except asyncpg.PostgresError as error:
                raise RegistrySourceRetentionError("registry_source_retention_source_invalid") from error
            return receipt
        if receipt["revision"] == 2:
            try:
                if await connection.fetchval(f"SELECT count(*) FROM {stage_relation}") != receipt["source_rows"]:
                    raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
                effective_relation = f'"{copy_target.schema_name}".network_membership'
                if await connection.fetchval(f"SELECT EXISTS(SELECT FROM {effective_relation})"):
                    await verify_registry_source_retention_rows(connection, copy_target, candidate, source_stage=stage)
            except asyncpg.PostgresError as error:
                raise RegistrySourceRetentionError("registry_source_retention_source_invalid") from error
            return receipt
        source_relation = f'"{copy_target.schema_name}".{SOURCE_TABLE}'
        try:
            await connection.execute(f"LOCK TABLE {source_relation} IN ACCESS EXCLUSIVE MODE")
            if await connection.fetchval(f"SELECT EXISTS(SELECT FROM {source_relation})"):
                if await connection.fetchval(f"SELECT count(*) FROM {stage_relation}") != receipt["source_rows"]:
                    raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
                await verify_registry_source_retention_rows(connection, copy_target, candidate, source_stage=stage)
            else:
                await _insert_and_index_source_retention(
                    connection,
                    candidate,
                    source_relation,
                    stage_relation,
                    receipt,
                    stage=stage,
                )
        except asyncpg.PostgresError as error:
            raise RegistrySourceRetentionError("registry_source_retention_source_invalid") from error
        return receipt


async def _verify_delta_retention_rows(connection, copy_target, candidate, receipt, *, source_stage=None):
    namespace = f'"{copy_target.schema_name}"'
    effective_relation = f"{namespace}.network_membership"
    suppressed_relation = f"{namespace}.{SUPPRESSED_SOURCE_TABLE}"
    added_relation = f"{namespace}.{ADDED_MEMBERSHIP_TABLE}"
    await connection.execute(
        f"LOCK TABLE {effective_relation},{suppressed_relation},{added_relation} IN ACCESS SHARE MODE"
    )
    if candidate["state"] == "open" and not await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {effective_relation})"
    ):
        stage_relation = _stage_relation(source_stage, receipt)
        if await connection.fetchval(f"SELECT count(*) FROM {stage_relation}") != receipt["source_rows"]:
            raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
        if receipt["effective_rows"] == 0:
            counts = await connection.fetchrow(
                f"SELECT (SELECT count(*) FROM {suppressed_relation}) AS suppressed,"
                f"(SELECT count(*) FROM {added_relation}) AS added"
            )
            if (counts["suppressed"], counts["added"]) not in ((0, 0), (receipt["suppressed_source_rows"], 0)):
                raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
        return
    counts = await connection.fetchrow(
        f"SELECT (SELECT count(*) FROM {effective_relation}) AS effective,"
        f"(SELECT count(*) FROM {suppressed_relation}) AS suppressed,"
        f"(SELECT count(*) FROM {added_relation}) AS added"
    )
    if (counts["effective"], counts["suppressed"], counts["added"]) != (
        receipt["effective_rows"],
        receipt["suppressed_source_rows"],
        receipt["add_rows"],
    ):
        raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")


async def _verify_retention_by_revision(connection, copy_target, candidate, receipt, *, source_stage=None):
    if receipt["revision"] == 3:
        from process.network_factored_membership import verify_factored_retention_rows

        await verify_factored_retention_rows(connection, copy_target, candidate, receipt, source_stage=source_stage)
        return
    if receipt["revision"] == 2:
        await _verify_delta_retention_rows(connection, copy_target, candidate, receipt, source_stage=source_stage)
        return
    source_relation = f'"{copy_target.schema_name}".{SOURCE_TABLE}'
    await _require_source_retention_lock(connection, source_relation)
    if await connection.fetchval(f"SELECT count(*) FROM {source_relation}") != receipt["source_rows"]:
        raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")


async def verify_registry_source_retention_rows(connection, copy_target, candidate, *, source_stage=None):
    """Check the native source row count before sealing."""
    receipt = verify_registry_source_retention(candidate)
    if receipt is None:
        if source_stage is not None:
            raise RegistrySourceRetentionError("registry_source_retention_unregistered")
        return None
    fields = ("dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name")
    if (
        type(copy_target) is not MembershipCopyTarget
        or not connection.is_in_transaction()
        or any(str(candidate[field]) != getattr(copy_target, field) for field in fields)
    ):
        raise RegistrySourceRetentionError("registry_source_retention_scope_invalid")
    if candidate["state"] == "open" and source_stage is None:
        raise RegistrySourceRetentionError("registry_source_retention_stage_required")
    from process.network_phase_transactions import optional_build_settings_scope

    try:
        async with optional_build_settings_scope(connection):
            await _verify_retention_by_revision(connection, copy_target, candidate, receipt, source_stage=source_stage)
    except asyncpg.PostgresError as error:
        raise RegistrySourceRetentionError("registry_source_retention_source_invalid") from error
    return receipt


async def _require_source_retention_lock(connection, source_relation):
    """Keep the named relation available while validating its complete data."""
    await connection.execute(f"LOCK TABLE {source_relation} IN ACCESS SHARE MODE")
