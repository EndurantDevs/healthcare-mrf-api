# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Copy selected predecessor offices into writable compact carrier storage."""

from uuid import UUID

from process.network_address_projection import _identifier, retained_address_copy_columns
from process.registry_network_preservation_policy import verify_network_preservation_receipt


async def prepare_carrier_score_column(connection, relation):
    """Preserve retained payer weights on the caller's isolated carrier table."""
    await connection.execute(f"ALTER TABLE {relation} ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb")


def _predecessor_address_relations(predecessor) -> list[str]:
    """Return ordered predecessor address relations (custom carrier first, then base)."""
    if predecessor.compact_layout is None:
        return [
            _identifier(predecessor.address_relation.schema_name)
            + "."
            + _identifier(predecessor.address_relation.table_name)
        ]
    address_relations: list[str] = []
    if predecessor.compact_layout.custom is not None:
        address_relations.append(
            _identifier(predecessor.compact_layout.custom.schema_name)
            + "."
            + _identifier(predecessor.compact_layout.custom.table_name)
        )
    address_relations.append(
        _identifier(predecessor.compact_layout.base.schema_name)
        + "."
        + _identifier(predecessor.compact_layout.base.table_name)
    )
    return address_relations


async def _fetch_missing_preservation_keys(connection, cand_ns: str, base_rel: str) -> list[str]:
    """Return candidate binding location_keys absent from the current base address heap."""
    from process.network_phase_transactions import optional_build_settings_scope

    async with optional_build_settings_scope(
        connection, extra_settings=(("work_mem", "1GB"), ("enable_mergejoin", "off"))
    ):
        missing_rows = await connection.fetch(
            f"""SELECT DISTINCT b.location_key
            FROM ONLY {cand_ns}.provider_location_binding b
            WHERE NOT EXISTS (
                SELECT 1 FROM {base_rel} base WHERE base.location_key = b.location_key
            )"""
        )
    return [entry["location_key"] for entry in missing_rows]


async def fill_network_preservation_addresses(
    connection,
    copy_target,
    physical_base,
    *,
    control_schema: str,
) -> int:
    """Copy carried non-base address rows into pg_temp carrier staging when base address edition changed."""
    control_ns = _identifier(control_schema)
    candidate_row = await connection.fetchrow(
        f"SELECT validation_json, source_generations FROM {control_ns}.network_membership_candidate WHERE candidate_id = $1",
        UUID(copy_target.candidate_id),
    )
    if candidate_row is None:
        return 0
    receipt_doc = verify_network_preservation_receipt(dict(candidate_row))
    if receipt_doc is None or receipt_doc["carried_address_rows"] == 0:
        return 0
    from process.network_serving_read import resolve_network_serving_manifest

    predecessor = await resolve_network_serving_manifest(
        connection,
        generation_id=receipt_doc["predecessor_generation"],
        control_schema=control_schema,
    )
    cand_ns = _identifier(copy_target.schema_name)
    base_rel = _identifier(physical_base.schema_name) + "." + _identifier(physical_base.table_name)
    missing_key_list = await _fetch_missing_preservation_keys(connection, cand_ns, base_rel)
    if not missing_key_list:
        return 0
    await prepare_carrier_score_column(connection, "pg_temp.entity_address_unified")
    copied_total = 0
    for priority_rel in _predecessor_address_relations(predecessor):
        columns = await retained_address_copy_columns(
            connection, f"SELECT * FROM {priority_rel}", "pg_temp.entity_address_unified"
        )
        status = await connection.execute(
            f"""INSERT INTO pg_temp.entity_address_unified
            SELECT {columns} FROM {priority_rel} a
            WHERE a.location_key = ANY($1::varchar[])
            ON CONFLICT (location_key) DO NOTHING""",
            missing_key_list,
        )
        copied_total += int(status.rsplit(" ", 1)[-1])
    await connection.execute(
        f"""INSERT INTO pg_temp.provider_location_binding
        SELECT b.provider_system, b.provider_id, b.location_id, b.location_key, b.entity_type, b.entity_id
        FROM ONLY {cand_ns}.provider_location_binding b
        WHERE b.location_key = ANY($1::varchar[])
        ON CONFLICT (provider_system, provider_id, location_id) DO NOTHING""",
        missing_key_list,
    )
    return copied_total
