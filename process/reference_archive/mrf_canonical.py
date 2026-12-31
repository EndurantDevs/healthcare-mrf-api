# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MRF canonical address merge and selected-archive validation views."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

from sqlalchemy import text

from db import models
from process.ext.address_canon import archive_table_name
from process.mrf_address_publication import STAGE_TABLE

from .catalog_utils import _lock_family, _quoted, _require_transaction, _schema_name
from .compat import archive_attr, archive_override
from .models import ReferenceFamilyArchiveError, ReferenceFamilyStageOwnership, reference_family_spec


async def _validate_mrf_canonical_address_merge(session: Any, stage: str, archive: str) -> None:
    """Reject mutable or mismatched canonical-address contributions before merge."""
    conflict = await session.scalar(
        text(f"""
        SELECT count(*) FROM {stage} AS source JOIN {archive} AS target USING (address_key)
        WHERE target.merged_into IS NOT NULL
           OR source.payload->>'merged_into' IS NOT NULL
           OR jsonb_build_array(
                source.payload->'identity_key', source.payload->'identity_version',
                source.payload->'precision', source.payload->'premise_key',
                source.payload->'line1_norm', source.payload->'unit_norm',
                source.payload->'city_norm', source.payload->'state_code',
                source.payload->'zip5', source.payload->'zip4', source.payload->'country_code'
              ) IS DISTINCT FROM jsonb_build_array(
                to_jsonb(target)->'identity_key', to_jsonb(target)->'identity_version',
                to_jsonb(target)->'precision', to_jsonb(target)->'premise_key',
                to_jsonb(target)->'line1_norm', to_jsonb(target)->'unit_norm',
                to_jsonb(target)->'city_norm', to_jsonb(target)->'state_code',
                to_jsonb(target)->'zip5', to_jsonb(target)->'zip4', to_jsonb(target)->'country_code'
              )
    """)
    )
    if conflict:
        raise ReferenceFamilyArchiveError("MRF canonical destination key conflicts")
    source_invalid = await session.scalar(
        text(f"""
        SELECT count(*) FROM {stage}
        WHERE ((payload->>'source_bits')::integer & 16) IS DISTINCT FROM 16
           OR payload->>'merged_into' IS NOT NULL
    """)
    )
    if source_invalid:
        raise ReferenceFamilyArchiveError("MRF canonical source contribution is invalid")


async def _merge_mrf_canonical_address(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
    destination_schema: str,
    auxiliary: Any,
) -> None:
    """Merge only source-owned canonical contributions inside the cutover transaction."""
    archive_name_fn = archive_override("archive_table_name", archive_table_name)
    relation_oid_fn = archive_attr("_relation_oid")
    lock_family_fn = archive_override("_lock_family", _lock_family)
    validate_merge_fn = archive_override("_validate_mrf_canonical_address_merge", _validate_mrf_canonical_address_merge)

    archive_name = archive_name_fn()
    if archive_name != auxiliary["archive_name"]:
        raise ReferenceFamilyArchiveError("MRF canonical archive name differs")
    if await relation_oid_fn(session, destination_schema, archive_name) is None:
        raise ReferenceFamilyArchiveError("MRF destination canonical archive is unavailable")
    stage = f"{_quoted(ownership.schema_name)}.{_quoted(STAGE_TABLE)}"
    archive = f"{_quoted(destination_schema)}.{_quoted(archive_name)}"
    await lock_family_fn(session, destination_schema, (archive_name,), "SHARE ROW EXCLUSIVE")
    await validate_merge_fn(session, stage, archive)
    await session.execute(
        text(f"""
        INSERT INTO {archive}
        SELECT (jsonb_populate_record(NULL::{archive},
            jsonb_set(jsonb_set(source.payload, '{{source_bits}}', '16'::jsonb),
                '{{strict_source_bits}}', to_jsonb(coalesce((source.payload->>'strict_source_bits')::integer, 0) & 16)))).*
        FROM {stage} AS source
        WHERE NOT EXISTS (SELECT 1 FROM {archive} AS target WHERE target.address_key=source.address_key)
    """)
    )
    await session.execute(
        text(f"""
        UPDATE {archive} AS target SET source_bits=target.source_bits | 16
        FROM {stage} AS source WHERE target.address_key=source.address_key
          AND (target.source_bits & 16) <> 16
    """)
    )
    has_strict_bits = await session.scalar(
        text("""
        SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_attribute
            WHERE attrelid=to_regclass(:archive) AND attname='strict_source_bits'
              AND attnum>0 AND NOT attisdropped
        )
    """),
        {"archive": archive},
    )
    if has_strict_bits:
        await session.execute(
            text(f"""
            UPDATE {archive} AS target
               SET strict_source_bits=target.strict_source_bits |
                   (coalesce((source.payload->>'strict_source_bits')::integer, 0) & 16)
              FROM {stage} AS source WHERE target.address_key=source.address_key
        """)
        )
    await session.execute(text(f"DROP TABLE {stage} RESTRICT"))


def _selected_canonical_sources(
    inventories: Mapping[str, Mapping[str, Any]],
    selected_relations: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, str]], dict[str, str]]:
    """Resolve only complete protected native families selected by the existing role pins."""
    from process.mrf_address_publication import CANONICAL_POLICIES
    from process.npi_result_archive import npi_archive_names

    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    selected_rel_fn = archive_override("_selected_canonical_relations", _selected_canonical_relations)
    expected_names_by_importer = {
        "npi": npi_archive_names(canonical=True),
        "mrf": spec_fn("mrf", canonical=True).table_names,
    }
    relations: list[dict[str, str]] = []
    contributions: dict[str, str] = {}
    for importer in sorted(inventories):
        family = selected_rel_fn(
            inventories[importer], selected_relations[importer], expected_names_by_importer[importer]
        )
        relations.extend(family)
        contribution = next(
            relation for relation in family if relation["relation_name"] == CANONICAL_POLICIES[importer][0]
        )
        contributions[importer] = f"{_quoted(contribution['schema_name'])}.{_quoted(contribution['relation_name'])}"
    return relations, contributions


def _selected_canonical_relations(
    inventory: Mapping[str, Any],
    selected: Mapping[str, Any],
    expected_names: Sequence[str],
) -> list[dict[str, str]]:
    """Bind the complete named family to its admitted logical Address role."""
    relations = inventory["relations"]
    if (
        len(relations) != len(expected_names)
        or {entry["relation_name"] for entry in relations} != set(expected_names)
        or len({entry["schema_name"] for entry in relations}) != 1
    ):
        raise ReferenceFamilyArchiveError("selected canonical complete family differs")
    for entry in relations:
        _schema_name(entry["schema_name"])
    match = next((entry for entry in relations if entry["relation_name"] == selected["table_name"]), None)
    if match is None or match["schema_name"] != selected["schema_name"]:
        raise ReferenceFamilyArchiveError("selected canonical role identity differs")
    return [{"schema_name": entry["schema_name"], "relation_name": entry["relation_name"]} for entry in relations]


@asynccontextmanager
async def selected_mrf_canonical_archive(
    session: Any,
    *,
    schema_name: str,
    selected_relation: Mapping[str, Any],
    authenticate_inventory: Callable[[Any], Awaitable[Mapping[str, Any] | None]],
) -> AsyncGenerator[tuple[str, str] | None]:
    """Validate an authenticated auxiliary's future coverage without publishing canonical data.

    The callback rechecks the complete protected selected family in this owning
    transaction; metadata alone is not admission. SHARE locks preserve ordinary
    readers. A failed validation rolls back its private view with the caller's
    transaction; success drops it before returning. No shared heap/index changes.
    """
    archive_name_fn = archive_override("archive_table_name", archive_table_name)
    selected_mrf_fn = archive_override("_selected_mrf_relations", _selected_mrf_relations)
    require_catalog_fn = archive_attr("_require_selected_mrf_catalog")
    validate_merge_fn = archive_override("_validate_mrf_canonical_address_merge", _validate_mrf_canonical_address_merge)
    projection_sql_fn = archive_override("_mrf_archive_projection_sql", _mrf_archive_projection_sql)

    _require_transaction(session)
    if not callable(authenticate_inventory):
        raise ReferenceFamilyArchiveError("selected MRF publisher authority differs")
    inventory = await authenticate_inventory(session)
    archive = f"{_quoted(schema_name)}.{_quoted(archive_name_fn())}"
    await session.execute(text(f"LOCK TABLE {archive} IN ACCESS SHARE MODE NOWAIT"))
    if inventory is None:
        # Only the authenticating callback may select an already-installed MRF.
        yield None
        return
    relations = selected_mrf_fn(inventory, selected_relation)
    await session.execute(
        text(
            "LOCK TABLE "
            + ", ".join(
                f"{_quoted(relation['schema_name'])}.{_quoted(relation['relation_name'])}" for relation in relations
            )
            + " IN ACCESS SHARE MODE NOWAIT"
        )
    )
    await require_catalog_fn(session, relations)
    auxiliary = next(relation for relation in relations if relation["relation_name"] == STAGE_TABLE)
    stage = f"{_quoted(auxiliary['schema_name'])}.{_quoted(STAGE_TABLE)}"
    await validate_merge_fn(session, stage, archive)
    view_name = "address_mrf_archive_validation"
    await session.execute(text(f"CREATE TEMP VIEW {_quoted(view_name)} AS " + projection_sql_fn(stage, archive)))
    temporary_schema = await session.scalar(
        text("SELECT nspname::text FROM pg_catalog.pg_namespace WHERE oid=pg_catalog.pg_my_temp_schema()")
    )
    validated_temp_schema = _schema_name(temporary_schema)
    try:
        yield (validated_temp_schema, view_name)
    except BaseException:
        # Failed SQL can abort the owning transaction. Do not mask its error
        # with cleanup SQL; rollback removes this attempt's uncommitted view.
        raise
    else:
        await session.execute(text(f"DROP VIEW {_quoted(validated_temp_schema)}.{_quoted(view_name)} RESTRICT"))


def _mrf_archive_projection_sql(stage: str, archive: str) -> str:
    """Preserve the auxiliary's indexed native key and the exact canonical merge precedence."""
    columns = tuple(column.name for column in models.AddressArchiveV2.__table__.columns)
    canonical_columns = ", ".join(_quoted(name) for name in columns)
    auxiliary_columns = ", ".join(
        "source.address_key" if name == "address_key" else "typed." + _quoted(name) for name in columns
    )
    return (
        f"SELECT {canonical_columns} FROM {archive} UNION ALL SELECT {auxiliary_columns} FROM {stage} AS source "
        f"CROSS JOIN LATERAL jsonb_populate_record(NULL::{archive},source.payload) AS typed "
        f"WHERE NOT EXISTS(SELECT 1 FROM {archive} AS target WHERE target.address_key=source.address_key)"
    )


def _selected_mrf_relations(
    inventory: Mapping[str, Any],
    selected_relation: Mapping[str, Any],
) -> list[dict[str, str]]:
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    selected_rel_fn = archive_override("_selected_canonical_relations", _selected_canonical_relations)
    return sorted(
        selected_rel_fn(inventory, selected_relation, spec_fn("mrf").archive_names),
        key=lambda entry: (entry["schema_name"], entry["relation_name"]),
    )
