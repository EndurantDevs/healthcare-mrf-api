# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reference-group loading and shaping for exact PTG snapshot controls."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from db.plan_registry_schema import plan_registry_schema
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.source_snapshot_predecessor_retirement import _control_schema_name

ReferenceRowLoader = Callable[..., Awaitable[list[Any]]]

_SCHEMA_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")


@dataclass(frozen=True)
class ControlReferenceSchemas:
    """Resolved optional control-plane schemas for release bindings and pins."""

    binding_schemas: tuple[str, ...] = ()
    pin_schemas: tuple[str, ...] = ()


def _control_plane_schema() -> str | None:
    schema = _control_schema_name()
    if not schema:
        return None
    if _SCHEMA_IDENT_RE.fullmatch(schema) is None:
        raise ValueError("Control schema identifier is invalid")
    return schema


def _catalog_row_dict(raw_row: Any) -> dict[str, Any]:
    return dict(raw_row if isinstance(raw_row, dict) else raw_row._mapping)


async def _load_source_binding_catalog_state(
    executor: Any, projection_schema: str
) -> tuple[str | None, dict[str, Any]]:
    registry_schema = plan_registry_schema()
    header = f"{_quote_ident(projection_schema)}.plan_release_serving_revision"
    catalog_rows = await executor.all(
        "SELECT to_regclass(:source_header) IS NOT NULL AS source_header_exists, "
        "to_regclass(:bindings) IS NOT NULL AS bindings_exist, "
        "to_regclass(:header) IS NOT NULL AS header_exists",
        source_header=(
            f"{_quote_ident(registry_schema)}.hp_plan_serving_revision" if registry_schema is not None else None
        ),
        bindings=(f"{_quote_ident(registry_schema)}.hp_plan_release_binding" if registry_schema is not None else None),
        header=header,
    )
    return registry_schema, _catalog_row_dict(catalog_rows[0])


async def _load_control_catalog_state(
    executor: Any, projection_schema: str
) -> tuple[str | None, str | None, dict[str, Any]]:
    registry_schema = plan_registry_schema()
    control_schema = _control_plane_schema()
    header = f"{_quote_ident(projection_schema)}.plan_release_serving_revision"
    catalog_rows = await executor.all(
        "SELECT to_regclass(:source_header) IS NOT NULL AS source_header_exists, "
        "to_regclass(:bindings) IS NOT NULL AS bindings_exist, "
        "to_regclass(:header) IS NOT NULL AS header_exists, "
        "to_regclass(:registry_pins) IS NOT NULL AS registry_pins_exist, "
        "to_regclass(:control_bindings) IS NOT NULL AS control_bindings_exist, "
        "to_regclass(:control_pins) IS NOT NULL AS control_pins_exist",
        source_header=(
            f"{_quote_ident(registry_schema)}.hp_plan_serving_revision" if registry_schema is not None else None
        ),
        bindings=(f"{_quote_ident(registry_schema)}.hp_plan_release_binding" if registry_schema is not None else None),
        header=header,
        registry_pins=(f"{_quote_ident(registry_schema)}.hp_snapshot_pin" if registry_schema is not None else None),
        control_bindings=(
            f"{_quote_ident(control_schema)}.hp_plan_release_binding" if control_schema is not None else None
        ),
        control_pins=(f"{_quote_ident(control_schema)}.hp_snapshot_pin" if control_schema is not None else None),
    )
    return registry_schema, control_schema, _catalog_row_dict(catalog_rows[0])


async def _validate_source_binding_catalog(
    executor: Any,
    projection_schema: str,
    registry_schema: str | None,
    catalog_by_field: dict[str, Any],
) -> str | None:
    if catalog_by_field.get("bindings_exist"):
        return registry_schema
    if catalog_by_field.get("source_header_exists"):
        raise RuntimeError("Source release binding storage is missing")
    if catalog_by_field.get("header_exists"):
        header = f"{_quote_ident(projection_schema)}.plan_release_serving_revision"
        claim_rows = await executor.all(
            f"SELECT EXISTS(SELECT FROM {header} WHERE CAST(source_manifest AS jsonb) ? 'binding_storage') AS claimed"
        )
        if _catalog_row_dict(claim_rows[0]).get("claimed"):
            raise RuntimeError("Claimed Source release binding storage is missing")
    return None


async def source_binding_schema(executor: Any, projection_schema: str) -> str | None:
    """Omit absent Source storage only when neither serving header claims it."""
    registry_schema, catalog_by_field = await _load_source_binding_catalog_state(
        executor,
        projection_schema,
    )
    return await _validate_source_binding_catalog(
        executor,
        projection_schema,
        registry_schema,
        catalog_by_field,
    )


async def control_reference_schemas(executor: Any, projection_schema: str) -> ControlReferenceSchemas:
    """Resolve installed control-plane binding and pin schemas across registry and control plane."""
    registry_schema, control_schema, catalog_by_field = await _load_control_catalog_state(
        executor,
        projection_schema,
    )
    binding_schema = await _validate_source_binding_catalog(
        executor,
        projection_schema,
        registry_schema,
        catalog_by_field,
    )
    binding_schemas: list[str] = []
    if binding_schema is not None:
        binding_schemas.append(binding_schema)
    if (
        control_schema is not None
        and catalog_by_field.get("control_bindings_exist")
        and control_schema not in binding_schemas
    ):
        binding_schemas.append(control_schema)
    pin_schemas: list[str] = []
    if registry_schema is not None and catalog_by_field.get("registry_pins_exist"):
        pin_schemas.append(registry_schema)
    if control_schema is not None and catalog_by_field.get("control_pins_exist") and control_schema not in pin_schemas:
        pin_schemas.append(control_schema)
    return ControlReferenceSchemas(
        binding_schemas=tuple(binding_schemas),
        pin_schemas=tuple(pin_schemas),
    )


async def _append_control_reference_rows(
    reference_rows_by_kind: dict[str, list[Any]],
    *,
    schema: str,
    snapshot_id: str,
    loader: ReferenceRowLoader,
    executor: Any,
    include_control_pins: bool,
) -> None:
    if not include_control_pins:
        control_schema = await source_binding_schema(executor, schema)
        if control_schema is not None:
            reference_rows_by_kind["release_binding"].extend(
                await loader(
                    control_schema,
                    snapshot_id,
                    table="hp_plan_release_binding",
                    selected_fields="serving_revision_id, role, ordinal AS binding_ordinal",
                    order_fields="serving_revision_id, role, ordinal",
                )
            )
        return
    control_schemas = await control_reference_schemas(executor, schema)
    reference_rows_by_kind["control_pin"] = []
    for binding_schema in control_schemas.binding_schemas:
        reference_rows_by_kind["release_binding"].extend(
            await loader(
                binding_schema,
                snapshot_id,
                table="hp_plan_release_binding",
                selected_fields="serving_revision_id, role, ordinal AS binding_ordinal",
                order_fields="serving_revision_id, role, ordinal",
            )
        )
    for pin_schema in control_schemas.pin_schemas:
        reference_rows_by_kind["control_pin"].extend(
            await loader(
                pin_schema,
                snapshot_id,
                table="hp_snapshot_pin",
                selected_fields="owner_type, owner_id",
                order_fields="owner_type, owner_id",
            )
        )


async def load_snapshot_reference_rows(
    schema: str,
    snapshot_id: str,
    loader: ReferenceRowLoader,
    executor: Any,
    *,
    include_control_pins: bool = False,
) -> dict[str, list[Any]]:
    """Load every local and control-plane pointer, pin, and release-binding reference group."""

    reference_specs = (
        ("global", "ptg2_current_snapshot", "slot", "snapshot_id"),
        ("source", "ptg2_current_source_snapshot", "source_key", "snapshot_id"),
        ("plan", "ptg2_current_plan_source", "plan_source_key", "snapshot_id"),
        ("previous_global", "ptg2_current_snapshot", "slot", "previous_snapshot_id"),
        ("previous_source", "ptg2_current_source_snapshot", "source_key", "previous_snapshot_id"),
        ("previous_plan", "ptg2_current_plan_source", "plan_source_key", "previous_snapshot_id"),
        ("pin", "ptg2_snapshot_pin", "owner_type, owner_id", "snapshot_id"),
        (
            "release_binding",
            "plan_release_snapshot_binding",
            "serving_revision_id, role, binding_ordinal",
            "snapshot_id",
        ),
    )
    reference_rows_by_kind: dict[str, list[Any]] = {}
    for kind, table, selected_fields, reference_field in reference_specs:
        reference_rows_by_kind[kind] = await loader(
            schema,
            snapshot_id,
            table=table,
            selected_fields=selected_fields,
            reference_field=reference_field,
        )
    reference_rows_by_kind["pin"].extend(
        await loader(
            schema,
            snapshot_id,
            table="plan_release_snapshot_pin",
            selected_fields="'plan_release_serving_revision'::text AS owner_type, serving_revision_id AS owner_id",
            order_fields="serving_revision_id",
        )
    )
    await _append_control_reference_rows(
        reference_rows_by_kind,
        schema=schema,
        snapshot_id=snapshot_id,
        loader=loader,
        executor=executor,
        include_control_pins=include_control_pins,
    )
    return reference_rows_by_kind


def reference_string_values(
    reference_rows: list[Any],
    field: str,
    row_mapping: Callable[[Any], dict[str, Any]],
) -> list[str]:
    """Return one stable string value from every loaded reference row."""

    return [str(row_mapping(reference_row).get(field)) for reference_row in reference_rows]
