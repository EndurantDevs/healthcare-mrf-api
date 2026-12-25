# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native command stages and set-based effective membership construction."""

import hashlib
import io
import json
import re
from dataclasses import dataclass
from uuid import UUID, uuid5

from process.network_approved_membership_source import (
    ApprovedMembershipSource,
    read_approved_membership_commands,
)
from process.network_membership_candidate_lifecycle import _control_namespace, _locked_candidate, _require_open
from process.network_membership_copy import COPY_COLUMNS
from process.registry_source_retention import (
    ADDED_MEMBERSHIP_TABLE,
    SOURCE_TABLE,
    SUPPRESSED_SOURCE_TABLE,
    RegistrySourceRetentionError,
    _stage_projection,
    _stage_relation,
    verify_registry_source_retention,
)


@dataclass(frozen=True)
class RegistryMembershipCommandStage:
    source: ApprovedMembershipSource
    add_table: str
    remove_table: str
    add_rows: int
    remove_rows: int

    def __post_init__(self):
        if type(self.source) is not ApprovedMembershipSource or any(
            type(count) is not int or not 0 <= count < 2**63 for count in (self.add_rows, self.remove_rows)
        ):
            raise RegistrySourceRetentionError("registry_composition_command_stage_invalid")
        for name, prefix in ((self.add_table, "add"), (self.remove_table, "remove")):
            if type(name) is not str or re.fullmatch("registry_command_" + prefix + "_[0-9a-f]{32}", name) is None:
                raise RegistrySourceRetentionError("registry_composition_command_stage_invalid")
        if self.add_table.rsplit("_", 1)[1] != self.remove_table.rsplit("_", 1)[1]:
            raise RegistrySourceRetentionError("registry_composition_command_stage_invalid")
        if self.add_rows + self.remove_rows != self.source.total_rows:
            raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")


def _relation(table_name):
    return 'pg_temp."' + table_name + '"'


async def _copy_commands(connection, table_name, copy_bytes, row_count):
    if row_count:
        with io.BytesIO(copy_bytes) as stream:
            status = await connection.copy_to_table(
                table_name, schema_name="pg_temp", columns=COPY_COLUMNS, format="binary", source=stream
            )
            if status != f"COPY {row_count}" or stream.tell() != len(copy_bytes):
                raise RegistrySourceRetentionError("registry_composition_command_copy_invalid")


async def stage_approved_membership_commands(connection, approved_source, request_id, *, control_schema=None):
    """Read each complete document once and COPY its two native partitions."""
    if type(request_id) is not UUID or not request_id.int or type(approved_source) is not ApprovedMembershipSource:
        raise RegistrySourceRetentionError("registry_composition_command_stage_invalid")
    if not connection.is_in_transaction():
        raise RegistrySourceRetentionError("registry_composition_requires_transaction")
    suffix = uuid5(request_id, "commands:" + approved_source.generation_id).hex
    tables = ("registry_command_add_" + suffix, "registry_command_remove_" + suffix)
    async with connection.transaction():
        for table in tables:
            await connection.execute(f"""CREATE TEMP TABLE {_relation(table)} (
              network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,
              location_id uuid NOT NULL,evidence_id text NOT NULL)""")
        await connection.execute(
            f"ALTER TABLE {_relation(tables[1])} ADD PRIMARY KEY(network_id,provider_system,provider_id,location_id)"
        )
        cursor, additions, removals = None, 0, 0
        while True:
            batch = await read_approved_membership_commands(
                connection, approved_source, after_network_key=cursor, control_schema=control_schema
            )
            if batch is None:
                break
            if batch.source != approved_source or hashlib.sha256(batch.input_bytes).hexdigest() != batch.input_sha256:
                raise RegistrySourceRetentionError("registry_composition_command_stage_invalid")
            await _copy_commands(connection, tables[0], batch.additions_copy_bytes, batch.additions_count)
            await _copy_commands(connection, tables[1], batch.removals_copy_bytes, batch.removals_count)
            additions += batch.additions_count
            removals += batch.removals_count
            cursor = batch.network_key
        return RegistryMembershipCommandStage(approved_source, *tables, additions, removals)


def _source_stage_relation(source_stage):
    from process.registry_source_recipe_composition import RegistrySourceRecipeStage

    if (
        type(source_stage) is not RegistrySourceRecipeStage
        or type(source_stage.table_name) is not str
        or re.fullmatch("registry_source_page_[0-9a-f]{32}", source_stage.table_name) is None
    ):
        raise RegistrySourceRetentionError("registry_source_retention_stage_invalid")
    return _relation(source_stage.table_name)


def _allowed_source(source_relation, command_stage):
    return f"""SELECT source.* FROM {source_relation} source WHERE NOT EXISTS (
      SELECT 1 FROM {_relation(command_stage.remove_table)} removed
      WHERE (removed.network_id,removed.provider_system,removed.provider_id,removed.location_id)=
            (source.network_id,source.provider_system,source.provider_id,source.location_id))"""


def _suppressed_source(source_relation, command_stage):
    return f"""SELECT source.* FROM {source_relation} source WHERE EXISTS (
      SELECT 1 FROM {_relation(command_stage.remove_table)} removed
      WHERE (removed.network_id,removed.provider_system,removed.provider_id,removed.location_id)=
            (source.network_id,source.provider_system,source.provider_id,source.location_id))"""


async def _build_factored_source_retention(connection, source_stage, command_stage):
    from process.network_factored_membership import (
        FACTORED_MEMBERSHIP_TABLE,
        FACTORED_RETENTION_REVISION,
        factored_stage_membership_relation,
    )
    from process.network_phase_transactions import fetch_parallel_row, optional_build_settings_scope
    from process.registry_source_recipe_composition import RegistrySourceRecipeStage

    if (
        type(source_stage) is not RegistrySourceRecipeStage
        or type(source_stage.table_name) is not str
        or re.fullmatch(r"registry_factored_membership_[0-9a-f]{32}", source_stage.table_name) is None
        or type(source_stage.factored_sets_table) is not str
        or re.fullmatch(r"registry_factored_sets_[0-9a-f]{32}", source_stage.factored_sets_table) is None
    ):
        raise RegistrySourceRetentionError("registry_source_retention_stage_invalid")
    if command_stage.add_rows != 0 or command_stage.remove_rows != 0:
        raise RegistrySourceRetentionError("registry_composition_factored_commands_unsupported")
    stage_mem = factored_stage_membership_relation(source_stage)
    additions, removals = _relation(command_stage.add_table), _relation(command_stage.remove_table)
    async with optional_build_settings_scope(connection):
        counts = await fetch_parallel_row(
            connection,
            f"""SELECT COALESCE(sum(membership_rows),0)::bigint AS source_rows,
              0::bigint AS suppressed_source_rows,
              (SELECT count(*) FROM {additions}) AS add_rows,
              (SELECT count(*) FROM {removals}) AS remove_rows
            FROM {stage_mem}""",
        )
    if (counts["source_rows"], counts["add_rows"], counts["remove_rows"]) != (
        source_stage.membership_rows,
        command_stage.add_rows,
        command_stage.remove_rows,
    ):
        raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
    return {
        "component": "registry_source_retention",
        "revision": FACTORED_RETENTION_REVISION,
        "table_name": FACTORED_MEMBERSHIP_TABLE,
        "source_generation_sha256": source_stage.generation_sha256,
        **dict(counts),
        "effective_rows": counts["source_rows"] + counts["add_rows"],
    }


async def build_registry_source_retention(connection, source_stage, command_stage, *, delta_only=False):
    """Account for all source observations before applying approved removals."""
    if type(command_stage) is not RegistryMembershipCommandStage or not connection.is_in_transaction():
        raise RegistrySourceRetentionError("registry_composition_command_stage_invalid")
    from process.network_factored_membership import is_factored_source_stage
    from process.network_phase_transactions import optional_build_settings_scope

    if is_factored_source_stage(source_stage):
        return await _build_factored_source_retention(connection, source_stage, command_stage)
    staged_projection = _stage_projection(_source_stage_relation(source_stage), stage=source_stage)
    removals, additions = _relation(command_stage.remove_table), _relation(command_stage.add_table)
    suppressed_sql = "0::bigint" if command_stage.remove_rows == 0 else "count(removed.network_id)"
    join_sql = (
        ""
        if command_stage.remove_rows == 0
        else f" LEFT JOIN {removals} removed USING(network_id,provider_system,provider_id,location_id)"
    )
    async with optional_build_settings_scope(connection):
        counts = await connection.fetchrow(f"""SELECT count(*) AS source_rows,
            {suppressed_sql} AS suppressed_source_rows,
            (SELECT count(*) FROM {additions}) AS add_rows,
            (SELECT count(*) FROM {removals}) AS remove_rows
          FROM ({staged_projection}) staged{join_sql}""")
    if (counts["source_rows"], counts["add_rows"], counts["remove_rows"]) != (
        source_stage.membership_rows,
        command_stage.add_rows,
        command_stage.remove_rows,
    ):
        raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
    return {
        "component": "registry_source_retention",
        "revision": 2 if delta_only else 1,
        "table_name": "network_membership" if delta_only else SOURCE_TABLE,
        "source_generation_sha256": source_stage.generation_sha256,
        **dict(counts),
        "effective_rows": counts["source_rows"] - counts["suppressed_source_rows"] + counts["add_rows"],
    }


def _command_scope(candidate, command_stage):
    receipt = verify_registry_source_retention(candidate)
    generations = candidate["source_generations"]
    generations = json.loads(generations) if type(generations) is str else generations
    if (
        receipt is None
        or type(command_stage) is not RegistryMembershipCommandStage
        or candidate["approved_custom_revision"] != command_stage.source.approved_revision
        or generations.get("custom_membership") != command_stage.source.generation_id
        or (receipt["add_rows"], receipt["remove_rows"]) != (command_stage.add_rows, command_stage.remove_rows)
    ):
        raise RegistrySourceRetentionError("registry_composition_command_scope_invalid")
    return receipt


async def _materialize_delta_tables(connection, schema_name, staged_projection, command_stage, receipt):
    suppressed_table = f'"{schema_name}".{SUPPRESSED_SOURCE_TABLE}'
    added_table = f'"{schema_name}".{ADDED_MEMBERSHIP_TABLE}'
    await connection.execute(f"LOCK TABLE {suppressed_table},{added_table} IN ACCESS EXCLUSIVE MODE")
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT 1 FROM {suppressed_table}) OR EXISTS(SELECT 1 FROM {added_table})"
    ):
        raise RegistrySourceRetentionError("registry_composition_effective_not_empty")
    if command_stage.remove_rows:
        suppressed_sql = _suppressed_source(f"({staged_projection})", command_stage)
        status = await connection.execute(f"INSERT INTO {suppressed_table} {suppressed_sql}")
        if status != f"INSERT 0 {receipt['suppressed_source_rows']}":
            raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
        if receipt["suppressed_source_rows"]:
            await connection.execute(
                f"CREATE INDEX IF NOT EXISTS network_membership_suppressed_pair_idx ON {suppressed_table}"
                "(provider_system,provider_id,location_id)"
            )
            await connection.execute(f"ANALYZE {suppressed_table}")
    if command_stage.add_rows:
        status = await connection.execute(
            f"INSERT INTO {added_table} SELECT * FROM {_relation(command_stage.add_table)}"
        )
        if status != f"INSERT 0 {receipt['add_rows']}":
            raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
        if receipt["add_rows"]:
            await connection.execute(
                f"CREATE INDEX IF NOT EXISTS network_membership_added_pair_idx ON {added_table}"
                "(provider_system,provider_id,location_id)"
            )
            await connection.execute(f"ANALYZE {added_table}")


async def _create_typed_effective_indexes(connection, candidate, table):
    from process.network_compact_layout import is_independent_network_candidate
    from process.registry_typed_membership_parity import create_order_index

    if is_independent_network_candidate(candidate):
        await connection.execute(
            f"CREATE INDEX IF NOT EXISTS network_membership_network_idx ON {table}"
            '(network_id,provider_system COLLATE "C",provider_id COLLATE "C",location_id)'
        )
    else:
        await create_order_index(connection, table, "typed_effective_membership_order_idx", allow_populated=True)
    await connection.execute(
        f"CREATE INDEX IF NOT EXISTS network_membership_projection_idx ON {table}"
        "(provider_system,provider_id,location_id,network_id)"
    )
    await connection.execute(f"ANALYZE {table}")


def _effective_membership_plan(copy_target, source_stage, command_stage, receipt):
    is_delta_retention = receipt.get("revision", 1) == 2
    if is_delta_retention:
        staged_projection = _stage_projection(_stage_relation(source_stage, receipt), stage=source_stage)
        base_query = (
            staged_projection
            if command_stage.remove_rows == 0
            else _allowed_source(f"({staged_projection})", command_stage)
        )
    else:
        source_relation = '"' + copy_target.schema_name + '".' + SOURCE_TABLE
        staged_projection = None
        base_query = (
            f"SELECT * FROM {source_relation}"
            if command_stage.remove_rows == 0
            else _allowed_source(source_relation, command_stage)
        )
    effective_query = (
        base_query
        if command_stage.add_rows == 0
        else base_query + " UNION ALL SELECT * FROM " + _relation(command_stage.add_table)
    )
    return is_delta_retention, staged_projection, effective_query


async def materialize_registry_composition(
    connection, copy_target, command_stage, *, control_schema=None, source_stage=None, prebuilt=None
):
    """Set-insert effective output once; the caller seals and closes it atomically."""
    if not connection.is_in_transaction():
        raise RegistrySourceRetentionError("registry_composition_requires_transaction")
    namespace = _control_namespace(control_schema)
    candidate = await _locked_candidate(connection, copy_target, namespace)
    _require_open(candidate)
    receipt = _command_scope(candidate, command_stage)
    table = '"' + copy_target.schema_name + '".network_membership'
    await connection.execute(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")
    if candidate["accepted_rows"] or await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {table})"):
        raise RegistrySourceRetentionError("registry_composition_effective_not_empty")
    from process.network_phase_transactions import build_settings_scope
    from process.registry_typed_membership_parity import is_typed_candidate

    has_adopted_factored = False
    if receipt.get("revision") == 3:
        if prebuilt is not None:
            from process.network_factored_composition_parallel import has_adopted_prebuilt_factored_composition

            has_adopted_factored = await has_adopted_prebuilt_factored_composition(
                connection, copy_target, prebuilt, source_stage, command_stage, receipt
            )
        if not has_adopted_factored:
            from process.network_factored_membership import materialize_factored_composition

            await materialize_factored_composition(
                connection, copy_target.schema_name, source_stage, command_stage, receipt
            )
    else:
        is_delta_retention, staged_projection, effective_query = _effective_membership_plan(
            copy_target, source_stage, command_stage, receipt
        )
        async with build_settings_scope(connection):
            if is_delta_retention:
                await _materialize_delta_tables(
                    connection, copy_target.schema_name, staged_projection, command_stage, receipt
                )
            status = await connection.execute(f"INSERT INTO {table} {effective_query}")
            if status != f"INSERT 0 {receipt['effective_rows']}":
                raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
            if is_typed_candidate(candidate):
                await _create_typed_effective_indexes(connection, candidate, table)
    await connection.execute(
        f"UPDATE {namespace}.network_membership_candidate SET accepted_rows=$2 WHERE candidate_id=$1",
        UUID(copy_target.candidate_id),
        receipt["effective_rows"],
    )
    return has_adopted_factored


async def drop_registry_command_stage(connection, command_stage):
    """Remove only this invocation's two exact temporary command heaps."""
    for name in (command_stage.add_table, command_stage.remove_table):
        await connection.execute(f"DROP TABLE {_relation(name)}")
