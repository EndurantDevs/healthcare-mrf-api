# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Prepare exact directory inputs for a caller-owned native address cutover."""

from __future__ import annotations

import asyncio
import importlib
import os
import re
import time
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import date
from typing import TYPE_CHECKING, Any

from db.models.entity_address_unified import (
    ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX,
    ENTITY_ADDRESS_SERVING_ZIP5_NPI_INDEX,
)
from process import entity_address_overlay_scope_fast as overlay_scope_fast
from process import entity_address_preparation_admission as admitted
from process import entity_address_prepared_doctors as prepared_doctors
from process import entity_address_source_preparation as source_preparation
from process import provider_directory_named_edition as named_source_editions
from process.provider_directory_address_overlay_collapse import member_dataset_exists_sql

if TYPE_CHECKING:
    from process.provider_directory_cms_overlay_projection import DesiredOverlayProjection


@dataclass(frozen=True)
class ProviderDirectoryAddressDatasetPin:
    source_id: str
    endpoint_id: str
    dataset_id: str
    dataset_hash: str
    acquisition_root_run_id: str


@dataclass(frozen=True)
class ProviderDirectoryAddressPreparationInput:
    """Internal desired inputs; this is never decoded from a worker task."""

    dataset_pins: tuple[ProviderDirectoryAddressDatasetPin, ...]
    overlay_table: str
    address_alias_generation: int
    relation_overrides: tuple[tuple[str, str], ...] = ()
    semantic_as_of: str | None = None
    ordinary_serving_peer_pins: tuple[ProviderDirectoryAddressDatasetPin, ...] = ()


@dataclass
class PreparedEntityAddressGeneration:
    """Declared finalized stages, retained until the caller commits."""

    db_schema: str
    swaps: list
    patch_statements: list[tuple[str, str]]
    relation_names: list[str]
    required_names: list[str]
    stage_relations: tuple[tuple[str, str], ...]
    context: dict
    publish_validation: dict
    preparation_input: ProviderDirectoryAddressPreparationInput
    incumbent_overlay_fence: tuple[int, tuple[str, str], str] | None
    committed: bool = False
    native_dependencies: prepared_doctors.PreparedAddressDependencies | None = None
    source_preparation: object = field(default=None, repr=False, compare=False)
    named_editions: tuple = ()

    @property
    def native_receipt(self) -> dict | None:
        """Expose the provisional native receipt for the caller's commit recovery."""
        return self.context.get("result_generation")

    async def mark_committed(self) -> None:
        """Release stage ownership only after verifying the outer commit's native receipt."""
        native = _native()
        if native.db._transaction_binding() is not None or self.native_receipt is None:
            raise RuntimeError("entity-address prepared generation has not committed")
        async with native.db.transaction() as session:
            authority = await native.result_generation.read_entity_address_result_generation_authority(
                session, schema_name=self.db_schema
            )
            await native.result_generation._current_relation_names(native.db, self.db_schema)
            expected_by_field = {key: value for key, value in self.native_receipt.items() if key != "relation_oids"}
            actual_by_field = {key: value for key, value in authority.as_dict().items() if key != "relation_oids"}
            if actual_by_field != expected_by_field:
                raise RuntimeError("entity-address prepared generation has not committed")
        self.committed = True
        self.context["publication_state"] = "published"


_PREPARATION: ContextVar[ProviderDirectoryAddressPreparationInput | None] = ContextVar(
    "entity_address_candidate_preparation", default=None
)
_NATIVE_DEPENDENCIES: ContextVar[prepared_doctors.PreparedAddressDependencies | None] = ContextVar(
    "entity_address_candidate_dependencies", default=None
)
_NAMED_EDITIONS: ContextVar[tuple] = ContextVar("entity_address_candidate_named_editions", default=())


@dataclass(frozen=True)
class ProviderDirectoryAddressSourceQueryInput:
    """Read-only SQL inputs with no staged relation identity or preparation authority."""

    dataset_pins: tuple[ProviderDirectoryAddressDatasetPin, ...]
    relation_overrides: tuple[tuple[str, str], ...]
    semantic_as_of: str
    overlay: DesiredOverlayProjection


_SOURCE_QUERY: ContextVar[ProviderDirectoryAddressSourceQueryInput | None] = ContextVar(
    "entity_address_source_query", default=None
)


def has_source_query() -> bool:
    """Identify SQL-only scope without implying an owned physical preparation."""
    return _SOURCE_QUERY.get() is not None


@contextmanager
def source_query_scope(inputs: ProviderDirectoryAddressSourceQueryInput):
    """Generate source SQL only; this scope never satisfies physical preparation checks."""
    from process.provider_directory_cms_overlay_projection import DesiredOverlayProjection

    if current() is not None or has_source_query() or not isinstance(inputs, ProviderDirectoryAddressSourceQueryInput):
        raise RuntimeError("entity-address source query scope is invalid")
    if not isinstance(inputs.overlay, DesiredOverlayProjection) or not inputs.semantic_as_of:
        raise RuntimeError("entity-address source query requires an exact desired overlay")
    _validate_semantic_date(inputs.semantic_as_of)
    _validate_source_inputs(inputs.dataset_pins, inputs.relation_overrides)
    token = _SOURCE_QUERY.set(inputs)
    try:
        yield
    finally:
        _SOURCE_QUERY.reset(token)


_RELATION_OVERRIDES = frozenset(
    {
        "provider_directory_practitioner",
        "provider_directory_organization",
        "provider_directory_location",
        "provider_directory_practitioner_role",
        "provider_directory_insurance_plan",
        "provider_directory_healthcare_service",
        "provider_directory_organization_affiliation",
        "provider_directory_network_catalog",
        "doctor_clinician_address",
        "address_archive_v2",
    }
)


def _native():
    return importlib.import_module("process.entity_address_unified")


async def _preparation_scalar(statement, **parameters):
    """Use the actual admitted SOURCE transaction for candidate identity and set checks."""
    scope = admitted._ADMISSION.get()
    if scope is not None and scope.source_preparation is not None:
        return await admitted.read_scalar(_native().db, statement, **parameters)
    return await _native().db.scalar(statement, **parameters)


def current() -> ProviderDirectoryAddressPreparationInput | None:
    """Return desired inputs only in the internal preparation task's scope."""
    return _PREPARATION.get()


def geo_dependency_options() -> dict:
    """Pass exact desired native inputs to the existing held-dependency geo projection."""
    dependencies = _NATIVE_DEPENDENCIES.get()
    if dependencies is None:
        return {}
    return {
        "dependency_bindings": prepared_doctors._named_bindings(dependencies.schema, dependencies.dependency_bindings)
    }


def has_prepared_doctors() -> bool:
    """Keep native backend guarding inactive for ordinary canonical-source imports."""
    dependencies = _NATIVE_DEPENDENCIES.get()
    return dependencies is not None and (dependencies.doctors is not None or dependencies.archive is not None)


async def lock_prepared_doctors(database) -> None:
    """Bind each executing backend to the exact immutable source heaps it may read."""
    dependencies = _NATIVE_DEPENDENCIES.get()
    if dependencies is not None and (dependencies.doctors is not None or dependencies.archive is not None):
        await prepared_doctors.lock_prepared_relations(database, dependencies)


def _validate_semantic_date(value: str | None) -> None:
    """Require the exact canonical date carried by the desired serving selection."""
    if value is not None and (
        not isinstance(value, str)
        or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value)
        or date.fromisoformat(value).isoformat() != value
    ):
        raise ValueError("entity-address semantic date is invalid")


def semantic_now_sql() -> str:
    """Use midnight UTC for semantic address timestamps; ordinary imports retain NOW()."""
    inputs = _SOURCE_QUERY.get() or current()
    semantic_date = inputs.semantic_as_of if inputs is not None else None
    _validate_semantic_date(semantic_date)
    return f"TIMESTAMP '{semantic_date} 00:00:00'" if semantic_date is not None else "NOW()"


def overlay_updated_at_sql() -> str:
    """Exclude a new overlay's publication clock from pinned source freshness."""
    inputs = _SOURCE_QUERY.get() or current()
    timestamp_sources = "overlay.source_updated_at"
    if inputs is None or inputs.semantic_as_of is None:
        timestamp_sources += ", overlay.published_at"
    return f"COALESCE({timestamp_sources}, {semantic_now_sql()})::timestamp"


def source_observed_at_sql(expression: str) -> str:
    """Interpret pinned address timestamps as UTC when writing timestamped evidence."""
    inputs = _SOURCE_QUERY.get() or current()
    if inputs is None or inputs.semantic_as_of is None:
        return f"{expression}::timestamptz"
    return f"({expression} AT TIME ZONE 'UTC')"


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", value):
        raise ValueError("entity-address preparation relation is invalid")
    return value


def _validate_pin(pin: ProviderDirectoryAddressDatasetPin) -> None:
    if not isinstance(pin, ProviderDirectoryAddressDatasetPin):
        raise ValueError("entity-address preparation dataset pin is invalid")
    for value in (pin.source_id, pin.endpoint_id, pin.dataset_id, pin.acquisition_root_run_id):
        if not isinstance(value, str) or not value or value != value.strip() or len(value) > 160:
            raise ValueError("entity-address preparation dataset identity is invalid")
    if not isinstance(pin.dataset_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", pin.dataset_hash):
        raise ValueError("entity-address preparation dataset hash is invalid")


def validate_preparation_input(inputs: ProviderDirectoryAddressPreparationInput) -> None:
    """Reject ambiguous source vectors or unsafe relation substitutions."""
    if not isinstance(inputs, ProviderDirectoryAddressPreparationInput):
        raise ValueError("entity-address preparation input is invalid")
    if not isinstance(inputs.dataset_pins, tuple) or not isinstance(inputs.relation_overrides, tuple):
        raise ValueError("entity-address preparation inputs must be immutable")
    _identifier(inputs.overlay_table)
    if inputs.overlay_table == "provider_directory_address_overlay":
        raise ValueError("entity-address preparation requires a staged overlay")
    if type(inputs.address_alias_generation) is not int or inputs.address_alias_generation < 0:
        raise ValueError("entity-address preparation alias generation is invalid")
    _validate_semantic_date(inputs.semantic_as_of)
    _validate_source_inputs(inputs.dataset_pins, inputs.relation_overrides)
    _validate_source_inputs(inputs.ordinary_serving_peer_pins, ())
    if inputs.ordinary_serving_peer_pins:
        from process.provider_directory_published_replacement_inputs import validate_peer_preparation

        validate_peer_preparation(inputs)


def _validate_source_inputs(dataset_pins, relation_overrides) -> None:
    """Share exact pin and override validation between physical and query-only inputs."""
    if not isinstance(dataset_pins, tuple) or not isinstance(relation_overrides, tuple):
        raise ValueError("entity-address preparation inputs must be immutable")
    sources, endpoints = set(), {}
    for pin in dataset_pins:
        _validate_pin(pin)
        if pin.source_id in sources or endpoints.get(pin.endpoint_id, pin.dataset_id) != pin.dataset_id:
            raise ValueError("entity-address preparation source vector is ambiguous")
        sources.add(pin.source_id)
        endpoints[pin.endpoint_id] = pin.dataset_id
    seen_relations = set()
    for logical, staged in relation_overrides:
        if logical not in _RELATION_OVERRIDES or logical in seen_relations:
            raise ValueError("entity-address preparation relation override is invalid")
        _identifier(staged)
        seen_relations.add(logical)


def table_name(logical: str) -> str:
    """Resolve a staged source name while leaving ordinary worker reads unchanged."""
    inputs = current()
    if inputs is None:
        return logical
    if logical == "provider_directory_address_overlay":
        return inputs.overlay_table
    return dict(inputs.relation_overrides).get(logical, logical)


def source_sql(db_schema: str, statement: str) -> str:
    """Resolve only the closed source-relation set during internal preparation."""
    inputs = _SOURCE_QUERY.get() or current()
    if inputs is None:
        return statement
    for logical, staged in inputs.relation_overrides:
        statement = re.sub(
            rf"\b{re.escape(db_schema)}\.{re.escape(logical)}\b",
            f"{db_schema}.{staged}",
            statement,
        )
    return statement


def _pins_sql(inputs: ProviderDirectoryAddressPreparationInput) -> str:
    quote = _native()._sql_literal
    if not inputs.dataset_pins:
        return "SELECT NULL::varchar, NULL::varchar, NULL::varchar, NULL::varchar, NULL::varchar WHERE FALSE"
    return "VALUES " + ", ".join(
        "("
        + ", ".join(
            quote(value) + "::varchar"
            for value in (pin.source_id, pin.endpoint_id, pin.dataset_id, pin.dataset_hash, pin.acquisition_root_run_id)
        )
        + ")"
        for pin in inputs.dataset_pins
    )


def _ordinary_serving_peers_sql(db_schema, pins):
    """Retain the ordinary current-alias authority only for explicitly captured peers."""
    if not pins:
        return "FALSE"
    source_ids = _native()._string_array_literal([pin.source_id for pin in pins])
    return (
        f"pin.source_id=ANY({source_ids}) AND dataset.status='published' AND dataset.is_current "
        f"AND EXISTS(SELECT FROM ONLY {db_schema}.provider_directory_source serving_source "
        "WHERE serving_source.source_id=pin.source_id AND serving_source.endpoint_id=dataset.endpoint_id)"
    )


async def _pinned_named_editions(inputs) -> tuple:
    """Locate pinned datasets that are stored only in their own named edition."""
    directory = importlib.import_module("process.provider_directory_fhir")
    editions = await named_source_editions.selected_editions(directory, [pin.source_id for pin in inputs.dataset_pins])
    endpoint_ids = {pin.endpoint_id for pin in inputs.dataset_pins}
    return tuple(edition for edition in editions if edition.endpoint_id in endpoint_ids)


def _desired_datasets_sql(db_schema: str, ordinary_serving_peer_pins=(), editions=()) -> str:
    # The bounded summary of a sealed dataset lists the same sources as its much larger raw document.
    membership = (
        "COALESCE(dataset.publication_metadata_summary_json -> 'source_ids', "
        "(dataset.publication_metadata_json -> 'source_ids')::jsonb) @> jsonb_build_array(pin.source_id)"
    )
    dataset_relation = f"{db_schema}.provider_directory_endpoint_dataset"
    if editions:
        columns = (
            *("dataset_id", "endpoint_id", "dataset_hash", "acquisition_root_run_id", "status", "is_current"),
            *("published_at", "validated_at", "superseded_at"),
            *("publication_metadata_summary_json", "publication_metadata_json"),
        )
        dataset_relation = named_source_editions.source_relation_sql(
            db_schema, named_source_editions.HEADER, editions, columns=columns, only=bool(ordinary_serving_peer_pins)
        )
    if ordinary_serving_peer_pins:
        if not editions:
            dataset_relation = "ONLY " + dataset_relation
        membership = (
            f"CASE WHEN {_ordinary_serving_peers_sql(db_schema, ordinary_serving_peer_pins)} THEN true "
            f"ELSE {membership} END"
        )
    return f"""SELECT pin.source_id, dataset.endpoint_id, dataset.dataset_id,
        dataset.acquisition_root_run_id AS run_id,
        COALESCE(dataset.published_at, dataset.validated_at) AS published_at
      FROM desired_dataset_pins AS pin
      JOIN {dataset_relation} AS dataset
        ON dataset.dataset_id = pin.dataset_id AND dataset.endpoint_id = pin.endpoint_id
       AND dataset.dataset_hash = pin.dataset_hash
       AND dataset.acquisition_root_run_id = pin.run_id
     WHERE dataset.validated_at IS NOT NULL AND dataset.superseded_at IS NULL
       AND ((dataset.status = 'validated' AND dataset.is_current IS FALSE AND dataset.published_at IS NULL)
         OR (dataset.status = 'published' AND dataset.is_current IS TRUE AND dataset.published_at IS NOT NULL))
       AND {membership}"""


def _pins_cte(inputs: ProviderDirectoryAddressPreparationInput) -> str:
    return (
        "desired_dataset_pins(source_id, endpoint_id, dataset_id, dataset_hash, run_id) AS (" + _pins_sql(inputs) + ")"
    )


async def assert_dataset_pins(db_schema: str, inputs: ProviderDirectoryAddressPreparationInput, editions=None) -> None:
    """Require every desired dataset to retain its exact admitted content identity."""
    editions = _NAMED_EDITIONS.get() if editions is None else editions
    matched = await _preparation_scalar(
        f"WITH {_pins_cte(inputs)} SELECT count(*) FROM "
        f"({_desired_datasets_sql(db_schema, inputs.ordinary_serving_peer_pins, editions)}) AS selected"
    )
    if matched != len(inputs.dataset_pins):
        raise RuntimeError("entity-address preparation dataset pins changed")


async def assert_selected_dataset(db_schema: str, source_id: str, dataset_id: str, run_id: str) -> None:
    """Verify a requested source within the closed desired vector, without requiring publication."""
    inputs = current()
    if inputs is None or not any(
        (pin.source_id, pin.dataset_id, pin.acquisition_root_run_id) == (source_id, dataset_id, run_id)
        for pin in inputs.dataset_pins
    ):
        raise RuntimeError("entity-address preparation selected dataset is not pinned")
    await assert_dataset_pins(db_schema, inputs)


FULL_OVERLAY_PREFIX = "/* unfiltered provider overlay */"
FULL_OVERLAY_SCOPED_PREFIX = "/* scoped full provider overlay */"
FULL_OVERLAY_INPUT = "AS overlay_rows)"
FULL_OVERLAY_CTID_MARKER = "/* overlay_ctid_filter */"
_FULL_OVERLAY_CTID_LINE = f"\n               {FULL_OVERLAY_CTID_MARKER}\n"
_ACTIVE_OVERLAY_SCOPE: ContextVar[tuple[ActiveOverlayScopeRow, ...] | None] = ContextVar(
    "active_overlay_scope", default=None
)


@dataclass(frozen=True)
class ActiveOverlayScopeRow:
    """One resolved (source_id, dataset_id, run_id) tuple pointing at a single physical resource schema."""

    source_id: str
    dataset_id: str
    run_id: str
    resource_schema: str


def active_overlay_scope() -> tuple[ActiveOverlayScopeRow, ...] | None:
    """Return the pre-resolved full-refresh overlay scope for the current build, if any."""
    return _ACTIVE_OVERLAY_SCOPE.get()


@contextmanager
def bind_active_overlay_scope(scope: tuple[ActiveOverlayScopeRow, ...] | None):
    """Bind a pre-resolved full-refresh overlay scope for source SQL rendering."""
    token = _ACTIVE_OVERLAY_SCOPE.set(scope)
    try:
        yield
    finally:
        _ACTIVE_OVERLAY_SCOPE.reset(token)


def _safe_sql_literal(value: str) -> str:
    """Quote a SQL string literal without leaving `:name` sequences for SQLAlchemy text parsing."""
    if ":" in value:
        parts = ["'" + part.replace("'", "''") + "'" for part in value.split(":")]
        return "(" + " || chr(58) || ".join(parts) + ")"
    return "'" + value.replace("'", "''") + "'"


_OVERLAY_SCOPE_QUERY_TEMPLATE = """
        WITH requested_sources AS MATERIALIZED (
            SELECT
                source.source_id::varchar AS source_id,
                source.endpoint_id::varchar AS endpoint_id
              FROM {source_ref} AS source
             WHERE source.endpoint_id IS NOT NULL
        ), endpoint_aliases AS MATERIALIZED (
            SELECT
                sibling.source_id::varchar AS source_id,
                sibling.endpoint_id::varchar AS endpoint_id
              FROM {source_ref} AS sibling
              JOIN (
                    SELECT DISTINCT endpoint_id
                      FROM requested_sources
                     WHERE endpoint_id IS NOT NULL
              ) AS selected_endpoint
                ON selected_endpoint.endpoint_id = sibling.endpoint_id
        ), current_endpoint_counts AS MATERIALIZED (
            SELECT dataset.endpoint_id
              FROM {dataset_ref} AS dataset
             WHERE dataset.is_current IS TRUE
          GROUP BY dataset.endpoint_id
            HAVING COUNT(*) = 1
        ), current_datasets AS MATERIALIZED (
            SELECT
                dataset.endpoint_id::varchar AS endpoint_id,
                dataset.dataset_id::varchar AS dataset_id,
                COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)::varchar AS run_id
              FROM {dataset_ref} AS dataset
              JOIN current_endpoint_counts AS current_endpoint
                ON current_endpoint.endpoint_id = dataset.endpoint_id
             WHERE dataset.is_current IS TRUE
               AND dataset.status = 'published'
               AND dataset.published_at IS NOT NULL
               AND dataset.superseded_at IS NULL
               AND COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id) IS NOT NULL
        )
        SELECT DISTINCT
            alias.source_id,
            dataset.dataset_id,
            dataset.run_id
          FROM endpoint_aliases AS alias
          JOIN current_datasets AS dataset
            ON dataset.endpoint_id = alias.endpoint_id
         ORDER BY alias.source_id, dataset.dataset_id, dataset.run_id
        """

_SCOPED_OVERLAY_MEMBER_CTES_TEMPLATE = """{prefix}
WITH overlay_scope(source_id, dataset_id, run_id) AS (
    VALUES
        {scope_values}
), member_overlay AS MATERIALIZED (
    SELECT
        overlay.npi,
        overlay.first_line,
        overlay.second_line,
        overlay.city_name,
        overlay.state_name,
        overlay.state_code,
        overlay.postal_code,
        overlay.country_code,
        overlay.telephone_number,
        overlay.fax_number,
        overlay.formatted_address,
        overlay.lat,
        overlay.long,
        overlay.address_key,
        overlay.source_updated_at,
        overlay.published_at,
        overlay.source_record_id,
        {telehealth_outer_col}
      FROM (
            SELECT
                overlay.source_id,
                overlay.last_seen_run_id,
                overlay.resource_type,
                overlay.resource_id,
                overlay.npi,
                overlay.first_line,
                overlay.second_line,
                overlay.city_name,
                overlay.state_name,
                overlay.state_code,
                overlay.postal_code,
                overlay.country_code,
                overlay.telephone_number,
                overlay.fax_number,
                overlay.formatted_address,
                overlay.lat,
                overlay.long,
                overlay.address_key,
                overlay.source_updated_at,
                overlay.published_at,
                overlay.source_record_id{member_col}{telehealth_inner_col}
              FROM {overlay_ref} AS overlay
             WHERE overlay.npi BETWEEN 1000000000 AND 9999999999{ctid_line}            {inner_fence_sql}
      ) AS overlay
      JOIN overlay_scope AS scope
        ON scope.source_id = overlay.source_id
       AND scope.run_id = overlay.last_seen_run_id
     WHERE {address_predicate}
       AND {membership_exists}
){npi_ctx_start}, shard_npis AS MATERIALIZED (
    SELECT DISTINCT npi
      FROM member_overlay
     ORDER BY npi
), shard_npi_context AS MATERIALIZED (
    SELECT
        sn.npi,
        {entity_name} AS entity_name,
        {entity_subtype} AS entity_subtype,
        {taxonomy_expr} AS taxonomy_array,
        {plans_expr} AS plans_network_array,
        {procedures_expr} AS procedures_array,
        {medications_expr} AS medications_array
      FROM shard_npis AS sn
      {npi_join}
      {lateral_join}
){npi_ctx_end}
{projection_sql}"""


def _scope_query_sql(db_schema: str, editions: tuple[Any, ...]) -> str:
    """Return the active-dataset scope SQL without touching full publication_metadata_json documents."""
    header_columns = (
        "endpoint_id",
        "dataset_id",
        "acquisition_root_run_id",
        "import_run_id",
        "status",
        "is_current",
        "published_at",
        "superseded_at",
    )
    source_ref = named_source_editions.source_registration_sql(db_schema, editions)
    dataset_ref = named_source_editions.source_relation_sql(
        db_schema,
        named_source_editions.HEADER,
        editions,
        columns=header_columns,
    )
    return _OVERLAY_SCOPE_QUERY_TEMPLATE.format(source_ref=source_ref, dataset_ref=dataset_ref)


def _can_resolve_overlay_scope(database: Any) -> bool:
    """Skip scope pre-resolution when a unit-test harness mocks reads without db.all."""
    instance_dict = getattr(database, "__dict__", {})
    if any(name in instance_dict for name in ("status", "scalar", "first")) and "all" not in instance_dict:
        return False
    return True


async def resolve_active_overlay_scope(
    db_schema: str,
    *,
    editions=(),
) -> tuple[ActiveOverlayScopeRow, ...] | None:
    """Resolve active current published dataset tuples once per full refresh."""
    native = _native()
    if not _can_resolve_overlay_scope(native.db):
        return None
    selected_editions = tuple(editions)
    scope_records = await admitted.read_all(native.db, _scope_query_sql(db_schema, selected_editions))
    edition_schema_by_dataset = {edition.dataset_id: edition.schema_name for edition in selected_editions}
    return tuple(
        ActiveOverlayScopeRow(
            source_id=str(record._mapping["source_id"]),
            dataset_id=str(record._mapping["dataset_id"]),
            run_id=str(record._mapping["run_id"]),
            resource_schema=edition_schema_by_dataset.get(str(record._mapping["dataset_id"]), db_schema),
        )
        for record in scope_records
    )


async def prepare_active_overlay_scope(
    db_schema: str,
    available_relation_map: dict[str, Any],
    *,
    editions=(),
    is_partial: bool = False,
    test_limit_per_source: int | None = None,
) -> tuple[ActiveOverlayScopeRow, ...] | None:
    """Resolve active overlay scope only for eligible unmocked full refreshes."""
    if is_partial or test_limit_per_source or current() or has_source_query():
        return None
    if _native()._missing_provider_directory_fence_relations(available_relation_map):
        return None
    return await resolve_active_overlay_scope(db_schema, editions=editions)


@dataclass(frozen=True)
class OverlaySourceSelectionOptions:
    """Grouped selection options for Provider Directory source SQL and fencing."""

    editions: tuple[Any, ...]
    directory: Any
    test_limit_per_source: int | None = None
    has_compatibility_data: bool = False
    is_partial: bool = False


def _serialize_overlay_scope(scope: tuple[ActiveOverlayScopeRow, ...]) -> list[list[str]]:
    """Serialize active overlay scope rows into plain JSON-safe lists for build context."""
    return [[entry.source_id, entry.dataset_id, entry.run_id, entry.resource_schema] for entry in scope]


def _deserialize_overlay_scope(raw_scope: list[list[str]]) -> tuple[ActiveOverlayScopeRow, ...]:
    """Reconstruct active overlay scope rows stored in build context."""
    return tuple(ActiveOverlayScopeRow(*entry) for entry in raw_scope)


def _serialize_overlay_editions(editions: tuple[Any, ...]) -> list[list[Any]]:
    """Serialize named edition descriptors needed to re-check active scope at cutover."""
    return [
        [edition.catalog_schema, edition.endpoint_id, edition.dataset_id, edition.schema_name, list(edition.source_ids)]
        for edition in editions
    ]


def _deserialize_overlay_editions(raw_editions: list[list[Any]]) -> tuple[Any, ...]:
    """Reconstruct lightweight named edition descriptors stored in build context."""
    return tuple(
        named_source_editions.NamedDirectoryEdition(
            catalog_schema=entry[0],
            endpoint_id=entry[1],
            dataset_id=entry[2],
            schema_name=entry[3],
            source_ids=tuple(entry[4]),
            header={},
        )
        for entry in raw_editions
    )


async def confirm_active_overlay_scope(
    db_schema: str,
    initial_scope: tuple[ActiveOverlayScopeRow, ...] | None,
    *,
    editions=(),
) -> None:
    """Refuse a full refresh if active overlay scope drifted before the overlay fence was captured."""
    if initial_scope is None:
        return
    if await resolve_active_overlay_scope(db_schema, editions=editions) != initial_scope:
        raise RuntimeError("entity-address-unified overlay scope changed during source selection")


async def select_and_fence_provider_directory_sources(
    db_schema: str,
    available_relation_map: dict[str, Any],
    base_source_selects: list[str],
    context: dict,
    options: OverlaySourceSelectionOptions,
) -> list[str]:
    """Select source SQL, capture the overlay alias fence, and verify edition and scope stability."""
    native = _native()
    initial_scope = await prepare_active_overlay_scope(
        db_schema,
        available_relation_map,
        editions=options.editions,
        is_partial=options.is_partial,
        test_limit_per_source=options.test_limit_per_source,
    )
    source_ids = context.get("partial_provider_directory_source_ids") if options.is_partial else None
    run_id = context.get("partial_provider_directory_run_id") if options.is_partial else None
    with named_source_editions.address_editions(options.editions), bind_active_overlay_scope(initial_scope):
        source_selects = native._current_provider_directory_source_selects(
            db_schema,
            available_relation_map,
            base_source_selects,
            source_ids=source_ids,
            run_id=run_id,
            test_limit_per_source=options.test_limit_per_source,
            has_compatibility_data=options.has_compatibility_data,
            partial_refresh=options.is_partial,
        )
    await native._capture_provider_directory_overlay_alias_fence(db_schema, source_selects, context)
    if not current() and options.editions != await named_source_editions.selected_editions(options.directory):
        raise RuntimeError("entity-address-unified named editions changed during source selection")
    await confirm_active_overlay_scope(db_schema, initial_scope, editions=options.editions)
    if initial_scope is not None and context.get("provider_directory_overlay_alias_generation") is not None:
        context["provider_directory_overlay_scope"] = _serialize_overlay_scope(initial_scope)
        context["provider_directory_overlay_editions"] = _serialize_overlay_editions(tuple(options.editions))
    else:
        context.pop("provider_directory_overlay_scope", None)
        context.pop("provider_directory_overlay_editions", None)
    return source_selects


def _quoted_resource_relation(schema_name: str, table_name: str = "provider_directory_dataset_resource") -> str:
    """Quote a resource relation schema and table for mixed-case or reserved edition schemas."""
    from db.plan_release_storage import storage_relation

    return storage_relation(schema_name, table_name)


def _scoped_membership_exists_sql(
    db_schema: str,
    active_scope: tuple[ActiveOverlayScopeRow, ...],
    *,
    has_member_record_ids: bool,
    compact_by_schema: dict[str, overlay_scope_fast.CompactEditionMembership] | None = None,
) -> str:
    """Emit a lazy CASE dispatching non-base edition datasets to their schema, else the base schema."""
    datasets_by_schema: dict[str, list[str]] = {}
    seen_datasets: set[str] = set()
    for scope_entry in active_scope:
        if scope_entry.dataset_id in seen_datasets:
            continue
        seen_datasets.add(scope_entry.dataset_id)
        datasets_by_schema.setdefault(scope_entry.resource_schema, []).append(scope_entry.dataset_id)
    non_base_schemas = sorted(name for name in datasets_by_schema if name != db_schema)
    if not non_base_schemas or len(datasets_by_schema) == 1:
        only_schema = non_base_schemas[0] if non_base_schemas else next(iter(datasets_by_schema), db_schema)
        ds_ids = sorted(datasets_by_schema.get(only_schema, ()))
        ds_expr = _safe_sql_literal(ds_ids[0]) if len(ds_ids) == 1 and only_schema != db_schema else "scope.dataset_id"
        table_name, use_c_collation = overlay_scope_fast.schema_membership_spec(only_schema, compact_by_schema)
        return member_dataset_exists_sql(
            "overlay",
            _quoted_resource_relation(only_schema, table_name),
            ds_expr,
            has_member_record_ids=has_member_record_ids,
            use_c_collation=use_c_collation,
        )
    branches: list[str] = []
    for schema_name in non_base_schemas:
        dataset_ids = sorted(datasets_by_schema[schema_name])
        dataset_expr = _safe_sql_literal(dataset_ids[0]) if len(dataset_ids) == 1 else "scope.dataset_id"
        table_name, use_c_collation = overlay_scope_fast.schema_membership_spec(schema_name, compact_by_schema)
        predicate = member_dataset_exists_sql(
            "overlay",
            _quoted_resource_relation(schema_name, table_name),
            dataset_expr,
            has_member_record_ids=has_member_record_ids,
            use_c_collation=use_c_collation,
        )
        if len(dataset_ids) == 1:
            branches.append(f"WHEN scope.dataset_id = {_safe_sql_literal(dataset_ids[0])} THEN {predicate}")
        else:
            literals = ", ".join(_safe_sql_literal(ds_id) for ds_id in dataset_ids)
            branches.append(f"WHEN scope.dataset_id IN ({literals}) THEN {predicate}")
    base_predicate = member_dataset_exists_sql(
        "overlay",
        _quoted_resource_relation(db_schema),
        "scope.dataset_id",
        has_member_record_ids=has_member_record_ids,
    )
    return f"(CASE {' '.join(branches)} ELSE {base_predicate} END)"


_EMPTY_INT_ARRAY_EXPRS: tuple[str, str, str, str] = (
    "ARRAY[0]::int[]",
    "ARRAY[0]::int[]",
    "ARRAY[0]::int[]",
    "ARRAY[0]::int[]",
)


def _scoped_npi_context_sql(
    db_schema: str,
    available_relation_map: dict[str, bool],
    native: Any,
) -> tuple[str, str, str, str, tuple[str, str, str, str]]:
    """Build per-shard distinct-NPI enrichment SQL referencing alias `sn`."""
    npi_join = f"LEFT JOIN {db_schema}.npi AS n ON n.npi = sn.npi" if available_relation_map.get("npi", False) else ""
    entity_name = native._npi_entity_name_expr("n") if npi_join else "NULL::varchar"
    entity_subtype = native._npi_entity_subtype_expr("n") if npi_join else "NULL::varchar"
    if not available_relation_map.get("npi_address", False):
        return npi_join, "", entity_name, entity_subtype, _EMPTY_INT_ARRAY_EXPRS
    lateral_join = f"""
        LEFT JOIN LATERAL (
            SELECT
                pa.taxonomy_array,
                pa.plans_network_array,
                pa.procedures_array,
                pa.medications_array
              FROM {db_schema}.npi_address AS pa
             WHERE pa.npi = sn.npi
               AND pa.type = 'primary'
             ORDER BY pa.checksum
             LIMIT 1
        ) AS pa ON TRUE"""
    arrays = (
        "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[]",
        "COALESCE(pa.plans_network_array, ARRAY[0]::int[])::int[]",
        "COALESCE(pa.procedures_array, ARRAY[0]::int[])::int[]",
        "COALESCE(pa.medications_array, ARRAY[0]::int[])::int[]",
    )
    return npi_join, lateral_join, entity_name, entity_subtype, arrays


def _scoped_overlay_projection_sql(
    native: Any,
    source_from_sql: str,
    *,
    entity_name_expr: str,
    entity_subtype_expr: str,
    array_exprs: tuple[str, str, str, str],
    where_sql: str = "",
    has_telehealth_only: bool = True,
) -> str:
    """Render the unified overlay SELECT column list for both empty and populated scopes."""
    telehealth_expr = (
        "COALESCE(overlay.is_telehealth_only, false)::boolean" if has_telehealth_only else "false::boolean"
    )
    return f"""SELECT
    'npi'::varchar AS entity_type,
    overlay.npi::varchar AS entity_id,
    overlay.npi::bigint AS npi,
    NULL::bigint AS inferred_npi,
    NULL::float8 AS inference_confidence,
    NULL::varchar AS inference_method,
    {entity_name_expr} AS entity_name,
    {entity_subtype_expr} AS entity_subtype,
    'practice'::varchar AS type,
    {array_exprs[0]} AS taxonomy_array,
    {array_exprs[1]} AS plans_network_array,
    {array_exprs[2]} AS procedures_array,
    {array_exprs[3]} AS medications_array,
    ARRAY[]::varchar[] AS aca_plan_array,
    ARRAY[]::varchar[] AS aca_network_array,
    ARRAY[]::varchar[] AS ptg_plan_array,
    ARRAY[]::varchar[] AS ptg_source_array,
    ARRAY[]::varchar[] AS group_plan_array,
    '{native.BASE_ADDRESS_VERSION}'::varchar AS base_address_version,
    overlay.first_line::varchar AS first_line,
    overlay.second_line::varchar AS second_line,
    COALESCE(overlay.city_name, '')::varchar AS city_name,
    COALESCE(overlay.state_name, overlay.state_code, '')::varchar AS state_name,
    overlay.postal_code::varchar AS postal_code,
    COALESCE(NULLIF(overlay.country_code, ''), 'US')::varchar AS country_code,
    overlay.telephone_number::varchar AS telephone_number,
    overlay.fax_number::varchar AS fax_number,
    overlay.formatted_address::varchar AS formatted_address,
    overlay.lat::numeric AS lat,
    overlay.long::numeric AS long,
    NULL::date AS date_added,
    NULL::varchar AS place_id,
    overlay.address_key::uuid AS address_key,
    {overlay_updated_at_sql()} AS updated_at,
    'provider_directory_fhir'::varchar AS address_source,
    overlay.source_record_id::varchar AS source_record_id,
    {telehealth_expr} AS is_telehealth_only
  {source_from_sql}{where_sql}
"""


def _format_overlay_scope_values(active_scope: tuple[ActiveOverlayScopeRow, ...]) -> str:
    """Format active scope rows as a colon-safe inline PostgreSQL VALUES list."""
    return ",\n        ".join(
        f"({_safe_sql_literal(entry.source_id)}::varchar, "
        f"{_safe_sql_literal(entry.dataset_id)}::varchar, "
        f"{_safe_sql_literal(entry.run_id)}::varchar)"
        for entry in active_scope
    )


def _overlay_telehealth_sql_fragments(has_telehealth_only: bool) -> tuple[str, str]:
    if has_telehealth_only:
        return (
            "COALESCE(overlay.is_telehealth_only, false)::boolean AS is_telehealth_only",
            ", overlay.is_telehealth_only",
        )
    return "false::boolean AS is_telehealth_only", ""


def render_partial_overlay_source_sql(
    native: Any,
    db_schema: str,
    available: dict[str, bool],
    *,
    source_ids: list[str] | tuple[str, ...] | None,
    run_id: str | None,
    affected_group_table: str | None,
    has_telehealth: bool,
) -> str:
    """Render the partial Provider Directory overlay source SELECT SQL."""
    npi_join, primary_npi_address_join, array_expressions = native._partial_overlay_npi_context_sql(
        db_schema, available
    )
    entity_name = native._npi_entity_name_expr("n") if npi_join else "NULL::varchar"
    entity_subtype = native._npi_entity_subtype_expr("n") if npi_join else "NULL::varchar"
    address_predicate = native._address_source_keyable_predicate(
        first_line="overlay.first_line",
        city="overlay.city_name",
        state="COALESCE(overlay.state_name, overlay.state_code)",
        zip_code="overlay.postal_code",
        country="COALESCE(NULLIF(overlay.country_code, ''), 'US')",
    )
    overlay_telehealth = "COALESCE(overlay.is_telehealth_only, false)::boolean" if has_telehealth else "false::boolean"
    return _PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE.format(
        current_overlay_ctes=native._provider_directory_current_overlay_ctes_sql(
            db_schema,
            source_ids=source_ids,
            run_id=run_id,
            affected_group_table=affected_group_table,
            has_member_record_ids=bool(available.get("provider_directory_address_overlay.member_record_ids", True)),
        ),
        entity_name=entity_name,
        entity_subtype=entity_subtype,
        taxonomy_array=array_expressions[0],
        plans_network_array=array_expressions[1],
        procedures_array=array_expressions[2],
        medications_array=array_expressions[3],
        base_address_version=native.BASE_ADDRESS_VERSION,
        overlay_updated_at=overlay_updated_at_sql(),
        overlay_telehealth_only=overlay_telehealth,
        npi_join=npi_join,
        primary_npi_address_join=primary_npi_address_join,
        address_predicate=address_predicate,
    )


def _empty_scoped_overlay_source_sql(native: Any, overlay_ref: str, *, has_telehealth_only: bool) -> str:
    empty_projection = _scoped_overlay_projection_sql(
        native,
        f"FROM {overlay_ref} AS overlay",
        entity_name_expr="NULL::varchar",
        entity_subtype_expr="NULL::varchar",
        array_exprs=_EMPTY_INT_ARRAY_EXPRS,
        where_sql="\n WHERE FALSE",
        has_telehealth_only=has_telehealth_only,
    )
    return f"{FULL_OVERLAY_SCOPED_PREFIX}\n{empty_projection}"


def scoped_full_overlay_source_sql(
    native: Any,
    db_schema: str,
    available_relation_map: dict[str, bool],
    active_scope: tuple[ActiveOverlayScopeRow, ...],
    *,
    has_member_record_ids: bool = True,
    has_telehealth_only: bool = True,
    compact_by_schema: dict[str, overlay_scope_fast.CompactEditionMembership] | None = None,
) -> str:
    """Build a full-refresh overlay query with inline scope, fenced ctid scan, and per-shard NPI context."""
    overlay_ref = f"{db_schema}.provider_directory_address_overlay"
    if not active_scope:
        return _empty_scoped_overlay_source_sql(native, overlay_ref, has_telehealth_only=has_telehealth_only)
    membership_exists = _scoped_membership_exists_sql(
        db_schema, active_scope, has_member_record_ids=has_member_record_ids, compact_by_schema=compact_by_schema
    )
    address_predicate = native._address_source_keyable_predicate(
        first_line="overlay.first_line",
        city="overlay.city_name",
        state="COALESCE(overlay.state_name, overlay.state_code)",
        zip_code="overlay.postal_code",
        country="COALESCE(NULLIF(overlay.country_code, ''), 'US')",
    )
    npi_join, lateral_join, entity_name, entity_subtype, arrays = _scoped_npi_context_sql(
        db_schema, available_relation_map, native
    )
    projection_sql = _scoped_overlay_projection_sql(
        native,
        "FROM member_overlay AS overlay\n  JOIN shard_npi_context AS ctx\n    ON ctx.npi = overlay.npi",
        entity_name_expr="ctx.entity_name",
        entity_subtype_expr="ctx.entity_subtype",
        array_exprs=("ctx.taxonomy_array", "ctx.plans_network_array", "ctx.procedures_array", "ctx.medications_array"),
        has_telehealth_only=True,
    )
    telehealth_outer, telehealth_inner = _overlay_telehealth_sql_fragments(has_telehealth_only)
    return _SCOPED_OVERLAY_MEMBER_CTES_TEMPLATE.format(
        prefix=FULL_OVERLAY_SCOPED_PREFIX,
        scope_values=_format_overlay_scope_values(active_scope),
        member_col=", overlay.member_record_ids" if has_member_record_ids else "",
        telehealth_outer_col=telehealth_outer,
        telehealth_inner_col=telehealth_inner,
        overlay_ref=overlay_ref,
        ctid_line=_FULL_OVERLAY_CTID_LINE,
        inner_fence_sql=overlay_scope_fast.overlay_inner_fence_sql(active_scope, compact_by_schema),
        address_predicate=address_predicate,
        membership_exists=membership_exists,
        npi_ctx_start=overlay_scope_fast.OVERLAY_NPI_CTX_START,
        npi_ctx_end=overlay_scope_fast.OVERLAY_NPI_CTX_END,
        entity_name=entity_name,
        entity_subtype=entity_subtype,
        taxonomy_expr=arrays[0],
        plans_expr=arrays[1],
        procedures_expr=arrays[2],
        medications_expr=arrays[3],
        npi_join=npi_join,
        lateral_join=lateral_join,
        projection_sql=projection_sql,
    )


def _affected_overlay_scope(
    db_schema: str,
    overlay_ref: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None,
    run_id: str | None,
    affected_group_table: str | None,
) -> tuple[str, str, str]:
    if affected_group_table:
        ctes = f"""affected_npis AS MATERIALIZED (
    SELECT DISTINCT affected.entity_npi AS npi
      FROM {db_schema}.{affected_group_table} AS affected
     WHERE affected.entity_npi IS NOT NULL
), affected_overlay AS MATERIALIZED (
    SELECT overlay.*
      FROM {overlay_ref} AS overlay
      JOIN affected_npis AS affected_npi
        ON overlay.npi = affected_npi.npi
), """
        return "", ctes, "affected_overlay"
    if not source_ids and not run_id:
        return FULL_OVERLAY_PREFIX, "", f"(SELECT * FROM {overlay_ref} {FULL_OVERLAY_INPUT}"
    return "", "", overlay_ref


async def populate_optional_relation_columns(
    db_schema: str,
    available_relation_map: dict[str, Any],
    has_column: Any,
) -> None:
    """Populate optional column availability flags for unified address inputs."""
    for relation_name in (
        "npi_address",
        "doctor_clinician_address",
        "provider_enrollment_ffs_address",
        "facility_anchor",
        "mrf_address",
        "provider_directory_location",
    ):
        available_relation_map[f"{relation_name}.address_key"] = (
            await has_column(db_schema, relation_name, "address_key")
            if available_relation_map.get(relation_name)
            else False
        )
    available_relation_map["facility_anchor.medicare_ccn"] = (
        await has_column(db_schema, "facility_anchor", "medicare_ccn")
        if available_relation_map.get("facility_anchor")
        else False
    )
    overlay_table = table_name("provider_directory_address_overlay")
    available_relation_map["provider_directory_address_overlay.member_record_ids"] = (
        await has_column(db_schema, overlay_table, "member_record_ids")
        if available_relation_map.get("provider_directory_address_overlay")
        else False
    )
    available_relation_map["provider_directory_address_overlay.is_telehealth_only"] = (
        await has_column(db_schema, overlay_table, "is_telehealth_only")
        if available_relation_map.get("provider_directory_address_overlay")
        else False
    )


def current_overlay_ctes(
    db_schema: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    affected_group_table: str | None = None,
    named_editions=None,
    has_member_record_ids: bool = True,
) -> str:
    """Return CTEs that retain only current, published dataset overlay rows."""
    if current() is not None or has_source_query():
        return desired_overlay_ctes(
            db_schema,
            source_ids=source_ids,
            run_id=run_id,
            affected_group_table=affected_group_table,
            has_member_record_ids=has_member_record_ids,
        )
    source_ref, dataset_ref, dataset_resource_ref = named_source_editions.address_source_relations(
        db_schema, named_editions
    )
    overlay_ref = f"{db_schema}.provider_directory_address_overlay"
    requested_source_filter = (
        f"WHERE source.source_id = ANY({_native()._string_array_literal(list(source_ids))})"
        if source_ids
        else "WHERE source.endpoint_id IS NOT NULL"
    )
    run_filter = f"\n           AND overlay.last_seen_run_id = {_native()._sql_literal(run_id)}" if run_id else ""
    prefix, affected_overlay_ctes, current_overlay_ref = _affected_overlay_scope(
        db_schema, overlay_ref, source_ids=source_ids, run_id=run_id, affected_group_table=affected_group_table
    )
    membership_exists = member_dataset_exists_sql(
        "overlay", dataset_resource_ref, "dataset.dataset_id", has_member_record_ids=has_member_record_ids
    )
    return prefix + _PROVIDER_DIRECTORY_CURRENT_OVERLAY_CTES_TEMPLATE.format(
        source_ref=source_ref,
        requested_source_filter=requested_source_filter,
        dataset_ref=dataset_ref,
        affected_overlay_ctes=affected_overlay_ctes,
        current_overlay_ref=current_overlay_ref,
        run_filter=run_filter,
        membership_exists=membership_exists,
    )


def desired_overlay_ctes(
    db_schema: str,
    *,
    source_ids=None,
    run_id=None,
    affected_group_table=None,
    has_member_record_ids: bool = True,
) -> str:
    """Use exact desired rows without changing the public current-dataset selector."""
    native, inputs = _native(), _SOURCE_QUERY.get() or current()
    overlay_ref = f"({inputs.overlay.statement_sql})" if has_source_query() else f"{db_schema}.{inputs.overlay_table}"
    source_filter = f"WHERE source_id = ANY({native._string_array_literal(list(source_ids))})" if source_ids else ""
    run_filter = f"AND overlay.last_seen_run_id = {native._sql_literal(run_id)}" if run_id else ""
    affected_filter = (
        f"AND EXISTS (SELECT 1 FROM {db_schema}.{affected_group_table} affected WHERE affected.entity_npi = overlay.npi)"
        if affected_group_table
        else ""
    )
    editions = _NAMED_EDITIONS.get()
    _source_ref, _dataset_ref, resource_ref = named_source_editions.address_source_relations(db_schema, editions)
    membership_exists = member_dataset_exists_sql(
        "overlay",
        resource_ref,
        "dataset.dataset_id",
        has_member_record_ids=has_member_record_ids,
    )
    return f"""WITH {_pins_cte(inputs)}, desired_datasets AS MATERIALIZED (
        {_desired_datasets_sql(db_schema, getattr(inputs, "ordinary_serving_peer_pins", ()), editions)}
    ), requested_sources AS MATERIALIZED (
        SELECT source_id, endpoint_id FROM desired_dataset_pins {source_filter}
    ), endpoint_aliases AS MATERIALIZED (
        SELECT pin.source_id, pin.endpoint_id FROM desired_dataset_pins pin
         WHERE pin.endpoint_id IN (SELECT endpoint_id FROM requested_sources)
    ), current_datasets AS MATERIALIZED (
        SELECT DISTINCT endpoint_id, dataset_id, run_id, published_at FROM desired_datasets
    ), current_overlay AS MATERIALIZED (
        SELECT overlay.*, dataset.dataset_id, dataset.run_id AS dataset_run_id,
               dataset.published_at AS dataset_published_at
          FROM {overlay_ref} AS overlay
          JOIN endpoint_aliases alias ON alias.source_id = overlay.source_id
          JOIN current_datasets dataset ON dataset.endpoint_id = alias.endpoint_id
         WHERE overlay.last_seen_run_id = dataset.run_id {run_filter} {affected_filter}
           AND {membership_exists}
    )"""


async def _assert_staged_overlay(db_schema: str, inputs: ProviderDirectoryAddressPreparationInput) -> None:
    native = _native()
    if await native._address_alias_generation(db_schema) != inputs.address_alias_generation:
        raise RuntimeError("entity-address preparation address aliases changed")
    directory = importlib.import_module("process.provider_directory_fhir")
    expected_indexes = [
        directory._address_overlay_index_name(inputs.overlay_table, suffix)
        for suffix in directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES
        if suffix not in {"npi_premise_key_idx", "source_run_resource_idx"}
    ]
    exists = await _preparation_scalar(
        "SELECT EXISTS("
        "  SELECT FROM pg_catalog.pg_class AS c"
        "    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace"
        "   WHERE c.oid = to_regclass(:relation)"
        "     AND c.relpersistence = 'p'"
        "     AND ("
        "       c.relkind = 'r'"
        "       OR ("
        "         c.relkind = 'p' AND NOT c.relispartition"
        "         AND pg_catalog.pg_get_partkeydef(c.oid) = 'LIST (source_id)'"
        "         AND COALESCE(("
        "           SELECT bool_and(pt.level = 1 AND pt.isleaf AND lc.relkind = 'r' AND lc.relpersistence = 'p' AND lc.relnamespace = n.oid)"
        "             FROM pg_catalog.pg_partition_tree(c.oid) AS pt"
        "             JOIN pg_catalog.pg_class AS lc ON lc.oid = pt.relid"
        "            WHERE pt.level > 0"
        "         ), true)"
        "         AND ARRAY(SELECT req FROM unnest(CAST(:expected_indexes AS text[])) AS req"
        "                    WHERE req NOT IN ("
        "                      SELECT ic.relname::text"
        "                        FROM pg_catalog.pg_index AS i"
        "                        JOIN pg_catalog.pg_class AS ic ON ic.oid = i.indexrelid"
        "                       WHERE i.indrelid = c.oid AND i.indisvalid AND i.indisready AND i.indislive"
        "                    )) = ARRAY[]::text[]"
        "       )"
        "     )"
        ")",
        relation=f"{_identifier(db_schema)}.{_identifier(inputs.overlay_table)}",
        expected_indexes=expected_indexes,
    )
    if not exists:
        raise RuntimeError("entity-address preparation overlay changed")


async def capture_overlay_fence(db_schema: str, context: dict) -> None:
    """Keep the incumbent logical fence separate from the selected staged overlay name."""
    native, inputs = _native(), current()
    await assert_dataset_pins(db_schema, inputs)
    await _assert_staged_overlay(db_schema, inputs)
    exists = await _preparation_scalar(
        "SELECT to_regclass(:relation) IS NOT NULL", relation=f"{db_schema}.provider_directory_address_overlay"
    )
    context["incumbent_provider_directory_overlay_fence"] = (
        await native._provider_directory_overlay_alias_fence(db_schema) if exists else None
    )
    context["provider_directory_overlay_alias_generation"] = inputs.address_alias_generation
    context["provider_directory_overlay_relation"] = (db_schema, "provider_directory_address_overlay")


async def capture_selected_overlay_fence(db_schema: str, source_selects: list[str], context: dict) -> None:
    """Fence a selected overlay's logical alias generation before a long address build."""
    native = _native()
    if current() is not None:
        return await capture_overlay_fence(db_schema, context)
    if not native._uses_provider_directory_overlay(db_schema, source_selects):
        context.pop("provider_directory_overlay_alias_generation", None)
        context.pop("provider_directory_overlay_relation", None)
        context.pop("provider_directory_overlay_publication", None)
        context.pop("provider_directory_overlay_scope", None)
        context.pop("provider_directory_overlay_editions", None)
        return
    generation, relation, publication = await native._provider_directory_overlay_alias_fence(db_schema)
    expected_generation = int(context.get("address_alias_generation") or 0)
    if generation != expected_generation:
        raise RuntimeError(
            "Provider Directory address overlay uses a stale address alias generation; "
            "run a full address overlay rebuild before entity-address-unified"
        )
    context["provider_directory_overlay_alias_generation"] = generation
    context["provider_directory_overlay_relation"] = relation
    context["provider_directory_overlay_publication"] = publication


async def assert_selected_overlay_fence(db_schema: str, context: dict) -> None:
    """Recheck the selected logical generation under native cutover locks."""
    native = _native()
    if context.get("provider_directory_overlay_alias_generation") is None:
        return
    expected_generation = int(context["provider_directory_overlay_alias_generation"])
    generation, relation, publication = await native._provider_directory_overlay_alias_fence(db_schema)
    expected_relation = context.get(
        "provider_directory_overlay_relation", (db_schema, "provider_directory_address_overlay")
    )
    if (
        generation != expected_generation
        or tuple(expected_relation) != relation
        or context.get("provider_directory_overlay_publication") != publication
    ):
        raise RuntimeError("Provider Directory address overlay changed during entity-address-unified build")
    raw_scope = context.get("provider_directory_overlay_scope")
    if raw_scope is not None:
        expected_scope = _deserialize_overlay_scope(raw_scope)
        expected_editions = _deserialize_overlay_editions(context.get("provider_directory_overlay_editions") or [])
        if await resolve_active_overlay_scope(db_schema, editions=expected_editions) != expected_scope:
            raise RuntimeError("Provider Directory overlay dataset scope changed during entity-address-unified build")


async def bind_published_overlay(prepared, stages):
    """Bind the exact staged overlay just installed by the coupled publisher."""
    native = _native()
    native.require_caller_owned_cutover_transaction(native.db)
    matches = [
        stage
        for stage in stages
        if (stage.schema, stage.target_relation, stage.stage_table)
        == (prepared.db_schema, "provider_directory_address_overlay", prepared.preparation_input.overlay_table)
    ]
    if len(matches) != 1 or await native.db.scalar(
        "SELECT to_regclass(:relation) IS NOT NULL",
        relation=f"{prepared.db_schema}.{prepared.preparation_input.overlay_table}",
    ):
        raise RuntimeError("entity-address prepared overlay has not been published")
    generation, relation, publication = await native._provider_directory_overlay_alias_fence(prepared.db_schema)
    if generation != prepared.preparation_input.address_alias_generation:
        raise RuntimeError("entity-address prepared overlay alias generation changed")
    prepared.context["provider_directory_overlay_relation"] = relation
    prepared.context["provider_directory_overlay_publication"] = publication


def scope_index_sql(statement: str) -> str:
    """Check the staged overlay's required index definition independently of its temporary name."""
    inputs = current()
    if inputs is None:
        return statement
    return statement.replace(
        "table_meta.relname = 'provider_directory_address_overlay'",
        f"table_meta.relname = {_native()._sql_literal(inputs.overlay_table)}",
    ).replace(
        f"AND index_relation.relname = {_native()._sql_literal(_native().PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX)}", ""
    )


async def _require_stage_indexes(db_schema: str, stage_cls) -> None:
    native = _native()
    index_names = [
        native._stage_index_name(stage_cls.__tablename__, index.get("name", "_".join(index["index_elements"])))
        for index in getattr(stage_cls, "__my_additional_indexes__", ())
        if index.get("name") != ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX
    ]
    if not index_names:
        return
    valid_count = await _preparation_scalar(
        "SELECT count(*) FROM pg_index i JOIN pg_class idx ON idx.oid=i.indexrelid "
        "WHERE i.indrelid=to_regclass(:relation) AND idx.relname=ANY(CAST(:names AS text[])) "
        "AND i.indisvalid AND i.indisready AND i.indislive",
        relation=f"{db_schema}.{stage_cls.__tablename__}",
        names=index_names,
    )
    if valid_count != len(index_names):
        raise RuntimeError("entity-address preparation requires all serving indexes")


async def vacuum_address_covering_index(db_schema: str, table_name: str, *, context: dict, published: bool) -> None:
    """Set heap visibility for covering serving indexes."""
    native = _native()
    relation = f"{db_schema}.{table_name}"
    index_name = native._stage_index_name(table_name, ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX)
    serving_zip_index_name = native._stage_index_name(table_name, ENTITY_ADDRESS_SERVING_ZIP5_NPI_INDEX)
    has_covering_index = await admitted.read_scalar(
        native.db,
        "SELECT EXISTS (SELECT 1 FROM pg_index WHERE indrelid=to_regclass(:relation) "
        "AND indexrelid IN (to_regclass(:index), to_regclass(:serving_zip_index)) AND indisvalid)",
        relation=relation,
        index=f"{db_schema}.{index_name}",
        serving_zip_index=f"{db_schema}.{serving_zip_index_name}",
    )
    if has_covering_index:
        started = time.monotonic()
        options = "SKIP_LOCKED, TRUNCATE OFF, INDEX_CLEANUP OFF" if published else "SKIP_LOCKED"
        await native.db.execute_ddl(f"VACUUM ({options}) {relation};")
        table_state = "published" if published else "staged"
        native._record_phase_timing(
            context, f"entity-address-unified vacuuming {table_state} main table", time.monotonic() - started, None
        )


async def refresh_published_address_serving(db_schema: str, context: dict) -> None:
    """Refresh lookup visibility and ZIP coverage after the dependency transaction has closed."""
    native = _native()
    if not context.get("test_mode"):
        try:
            await vacuum_address_covering_index(
                db_schema, native.EntityAddressUnified.__main_table__, context=context, published=True
            )
        except Exception:
            native.logger.exception("Could not refresh visibility for the published address covering index")
    await native.provider_geo_search.refresh_after_publication("address", test_mode=bool(context.get("test_mode")))


@asynccontextmanager
async def snapshot_publication_progress(context: dict, run_id: str):
    """Record progress around the final snapshot publication block."""
    native = _native()
    phase = "entity-address-unified preparing snapshot publication"
    await native._emit_phase_progress(
        run_id, phase, unit="operations", done=0, total=1, message="validating finalized snapshot for publication"
    )
    started = time.monotonic()
    yield
    native._record_phase_timing(context, phase, time.monotonic() - started, context.get("staged_rows"))
    await native._emit_phase_progress(
        run_id, phase, unit="operations", done=1, total=1, message="snapshot publication preparation complete"
    )


async def analyze_staged_address_table(db_schema: str, stage_cls, *, context: dict, phase: str) -> None:
    """Analyze the stage and prepare visibility for the optional covering index."""
    native = _native()
    table_name = stage_cls.__tablename__
    if getattr(stage_cls, "__main_table__", None) == native.EntityAddressUnified.__main_table__:
        await vacuum_address_covering_index(db_schema, table_name, context=context, published=False)
    await native._run_sql_phase(f"ANALYZE {db_schema}.{table_name};", context=context, phase=phase)


def _cutover_plan(db_schema, stage_cls, support_stage_class_map, context):
    """Reuse the native replacement plan for admission and final prepared authority."""
    return _native()._entity_address_cutover_plan(
        db_schema,
        stage_cls,
        support_stage_class_map,
        partial_support_patch=False,
        affected_group_table="",
        context=context,
    )


async def _capture_stage_relations(db_schema, swaps):
    """Capture each declared target/name after confirming its native heap exists."""
    stage_relations = []
    for swap in swaps:
        stage = _identifier(swap.stage_cls.__tablename__)
        exists = await _preparation_scalar(
            "SELECT EXISTS(SELECT FROM pg_class WHERE oid=to_regclass(:relation) AND relkind='r')",
            relation=f"{_identifier(db_schema)}.{stage}",
        )
        if exists:
            stage_relations.append((swap.live_cls.__main_table__, stage))
    return tuple(stage_relations)


async def _register_admitted_stages(ctx):
    """Bind the completed native build to its exact admission before geo compaction logs it."""
    scope = admitted._ADMISSION.get()
    if scope is None:
        return
    native = _native()
    if scope.db_schema is None:
        raise RuntimeError("entity-address admitted build has no owned stages")
    context = ctx.get("context") or {}
    stage_cls = native.make_class(native.EntityAddressUnified, ctx["import_date"])
    support_classes = {} if context.get("serving_only_refresh") else native._support_stage_classes(ctx["import_date"])
    plan = _cutover_plan(scope.db_schema, stage_cls, support_classes, context)
    scope.stage_relations = await _capture_stage_relations(scope.db_schema, plan[0])
    if len(scope.stage_relations) != len(plan[0]):
        raise RuntimeError("entity-address prepared stage is missing")
    if scope.owned_relations != {name for _target, name in scope.stage_relations}:
        raise RuntimeError("entity-address prepared stage was not created by this build")
    fhir = importlib.import_module("process.provider_directory_fhir")
    await scope.admission.register_address_stages(
        fhir, scope.db_schema, scope.stage_relations, input_hash=scope.native_input_hash
    )


async def freeze_ordinary_prepared_stages(db_schema, stage_cls, support_stage_class_map):
    """Close ordinary candidate writes before its final validation and prepared wait."""
    from sqlalchemy import text

    from db.plan_release_storage import storage_relation
    from process.entity_address_publication_permissions import make_relation_read_only

    scope = admitted._ADMISSION.get()
    if source_preparation.require_building(scope) is not None:
        return
    async with _native().db.transaction() as session:
        await session.execute(text("SET LOCAL lock_timeout='100ms'"))
        candidates = sorted((stage_cls, *support_stage_class_map.values()), key=lambda item: item.__tablename__)
        await session.execute(
            text(
                "LOCK TABLE "
                + ", ".join(storage_relation(db_schema, item.__tablename__) for item in candidates)
                + " IN SHARE ROW EXCLUSIVE MODE"
            )
        )
        for candidate in candidates:
            await make_relation_read_only(session, db_schema, candidate.__tablename__)


async def prepare_finalized_generation(db_schema, stage_cls, support_stage_class_map, *, context):
    """Prepare persistence and the exact named swap plan after full finalization."""
    native, inputs = _native(), current()
    if inputs is None or context.get("publish_validation_deferred"):
        raise RuntimeError("entity-address candidate preparation is incomplete")
    await assert_dataset_pins(db_schema, inputs)
    await _assert_staged_overlay(db_schema, inputs)
    plan = _cutover_plan(db_schema, stage_cls, support_stage_class_map, context)
    stage_relations = await _capture_stage_relations(db_schema, plan[0])
    if len(stage_relations) != len(plan[0]):
        raise RuntimeError("entity-address prepared stage is missing")
    scope = admitted._ADMISSION.get()
    if scope is not None and (db_schema != scope.db_schema or stage_relations != scope.stage_relations):
        raise RuntimeError("entity-address prepared stages changed after admission")
    for swap in plan[0]:
        await _require_stage_indexes(db_schema, swap.stage_cls)
        await native._ensure_promoted_stage_logged(db_schema, swap.stage_cls.__tablename__)
        await analyze_staged_address_table(
            db_schema,
            swap.stage_cls,
            context=context,
            phase="entity-address-unified analyzing prepared table",
        )
    context.update(stage_persistence="p", result_generation_mode="ordinary", publication_state="prepared")
    prepared = PreparedEntityAddressGeneration(
        db_schema,
        *plan,
        stage_relations,
        context,
        context["publish_validation"],
        inputs,
        context.get("incumbent_provider_directory_overlay_fence"),
        native_dependencies=_NATIVE_DEPENDENCIES.get(),
        named_editions=_NAMED_EDITIONS.get(),
    )
    await source_preparation.freeze_source_generation(native.db, prepared, scope)
    return prepared


def _assert_archive_admission(archive, scope):
    """Require the prepared archive's exact original native reservation before dependency capture."""
    if archive is not None and (
        scope is None
        or getattr(archive, "admission", None) is not scope.admission
        or getattr(archive, "native_input_hash", None) != scope.native_input_hash
    ):
        raise RuntimeError("entity-address archive differs from its admission")


async def prepare_provider_directory_entity_address(
    ctx,
    task,
    *,
    preparation_input,
    admission=None,
    native_input_hash=None,
    doctors=None,
    dependency_bindings=None,
    archive=None,
):
    """Build and fully validate a native replacement without publishing any table."""
    if has_source_query():
        raise RuntimeError("entity-address source query cannot prepare stages")
    validate_preparation_input(preparation_input)
    native = _native()
    if native.db._transaction_binding() is not None:
        raise RuntimeError("entity-address preparation must precede the cutover transaction")
    scope = admitted._admitted_preparation(admission, native_input_hash)
    task_options_by_name = {**task, "publish": True, "skip_publish": False}
    if scope is not None:
        admitted.assert_full_recipe(ctx, task_options_by_name)
        if preparation_input.semantic_as_of != scope.admission.plan.desired_profile_as_of:
            raise RuntimeError("entity-address semantic date differs from its admission")
    if doctors is not None and scope is None:
        admitted.assert_full_recipe(ctx, task_options_by_name)
    _assert_archive_admission(archive, scope)
    dependencies = await _capture_dependencies(preparation_input, scope, doctors, dependency_bindings, archive)
    editions_token = _NAMED_EDITIONS.set(await _pinned_named_editions(preparation_input))
    token = _PREPARATION.set(preparation_input)
    admission_token = admitted._ADMISSION.set(scope)
    dependency_token = _NATIVE_DEPENDENCIES.set(dependencies)
    try:
        await native.process_entity_address_unified_data(ctx, task_options_by_name)
        await _register_admitted_stages(ctx)
        return await _finish_preparation(ctx, scope, dependencies)
    except BaseException as error:
        if scope is not None and scope.owned_relations:
            try:
                await _drain_owned_stages(
                    scope.db_schema, scope.cleanup_relations, source_input=scope.source_preparation
                )
            except BaseException as cleanup_error:
                raise BaseExceptionGroup(
                    "entity-address preparation and cleanup failed", [error, cleanup_error]
                ) from error
        raise
    finally:
        _NATIVE_DEPENDENCIES.reset(dependency_token)
        admitted._ADMISSION.reset(admission_token)
        _PREPARATION.reset(token)
        _NAMED_EDITIONS.reset(editions_token)


async def _capture_dependencies(inputs, scope, doctors, dependency_bindings, archive):
    """Authenticate native desired inputs on SOURCE before the first candidate DDL."""
    native = _native()
    options_by_name = dict(doctors=doctors, dependency_bindings=dependency_bindings, archive=archive)
    if scope is not None and scope.source_preparation is not None:
        async with source_preparation.preparation_transaction(native.db, scope):
            return await prepared_doctors.capture_dependencies(
                native.db, os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", inputs.relation_overrides, **options_by_name
            )
    return await prepared_doctors.capture_dependencies(
        native.db, os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", inputs.relation_overrides, **options_by_name
    )


async def _finish_preparation(ctx, scope, dependencies):
    """Keep final dependency reads on the issued SOURCE session after native closure."""
    native = _native()
    prepared = await native.publish_entity_address_unified_generation(ctx, prepare_only=True)
    if not isinstance(prepared, PreparedEntityAddressGeneration):
        raise RuntimeError("entity-address candidate finalization did not prepare a generation")
    if scope is not None and scope.source_preparation is not None:
        async with source_preparation.preparation_transaction(native.db, scope, phases=("prepared",)):
            await prepared_doctors.assert_prepared_dependencies(native.db, dependencies)
    else:
        await prepared_doctors.assert_prepared_dependencies(native.db, dependencies)
    return prepared


async def _assert_prepared_stages(prepared):
    native = _native()
    expected_names = tuple((swap.live_cls.__main_table__, swap.stage_cls.__tablename__) for swap in prepared.swaps)
    if prepared.stage_relations != expected_names:
        raise RuntimeError("entity-address prepared stage changed")
    for swap, (_target, stage) in zip(prepared.swaps, prepared.stage_relations, strict=True):
        exists = await native.db.scalar(
            "SELECT EXISTS(SELECT FROM pg_class WHERE oid=to_regclass(:relation) AND relkind='r' AND relpersistence='p')",
            relation=f"{prepared.db_schema}.{stage}",
        )
        if not exists:
            raise RuntimeError("entity-address prepared stage changed")
        await _require_stage_indexes(prepared.db_schema, swap.stage_cls)


async def publish_prepared_entity_address_generation(prepared, *, callbacks=None):
    """Swap the prepared local result in the coordinator's transaction, without committing."""
    native = _native()
    native.require_caller_owned_cutover_transaction(native.db)
    if prepared.committed:
        raise RuntimeError("entity-address prepared generation is already committed")

    async def verify_locked_stages():
        """Check prepared identities after native locks and before the first swap."""
        await assert_dataset_pins(prepared.db_schema, prepared.preparation_input, prepared.named_editions)
        await _assert_prepared_stages(prepared)
        applied_bindings = await prepared_doctors.assert_applied_dependencies(native.db, prepared.native_dependencies)
        if applied_bindings is not None:
            stage = next(swap.stage_cls for swap in prepared.swaps if swap.live_cls is native.EntityAddressUnified)
            await prepared_doctors.record_applied_geo_assurance_candidate(
                native.db,
                prepared.db_schema,
                stage.__tablename__,
                prepared.context["geo_assurance_projected_rows"],
                applied_bindings,
            )
        if callbacks is not None and callbacks.before_cutover is not None:
            await callbacks.before_cutover()
        prepared.context.pop("result_generation", None)

    native_callbacks = native.EntityAddressCutoverCallbacks(
        before_cutover=verify_locked_stages,
        after_publish=callbacks.after_publish if callbacks is not None else None,
    )
    await native._run_entity_address_cutover(
        prepared.db_schema,
        prepared.swaps,
        prepared.patch_statements,
        prepared.relation_names,
        prepared.required_names,
        prepared.context,
        callbacks=native_callbacks,
        require_caller_owned_transaction=True,
    )
    if prepared.native_receipt is None:
        raise RuntimeError("entity-address prepared publication requires native result authority")
    return prepared.native_receipt


async def cleanup_prepared_entity_address_generation(prepared):
    """Finish bounded cleanup of declared candidate names before propagating cancellation."""
    native = _native()
    if native.db._transaction_binding() is not None:
        raise RuntimeError("entity-address stage cleanup requires the outer transaction to finish")
    if prepared.committed:
        return
    source_input = prepared.source_preparation
    if source_input is not None:
        source_preparation.require_source_cleanup(prepared)
    await _drain_owned_stages(prepared.db_schema, prepared.stage_relations, source_input=source_input)


async def _drain_owned_stages(db_schema, stage_relations, *, source_input=None):
    """Wait for the bounded owned cleanup even if the owner task is cancelled."""
    task = asyncio.create_task(_cleanup_stage_family(db_schema, stage_relations, source_input=source_input))
    cancellation = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            cancellation = error
    task.result()
    if cancellation is not None:
        raise cancellation


async def _cleanup_stage_family(db_schema, stage_relations, *, source_input=None):
    """Drop captured names only while the native transaction holds their exclusive locks."""
    token = admitted._ADMISSION.set(None)
    dependency_token = _NATIVE_DEPENDENCIES.set(None)
    try:
        async with asyncio.timeout(10):
            for _target, stage in stage_relations:
                await _drop_owned_stage(db_schema, stage, source_input=source_input)
    finally:
        _NATIVE_DEPENDENCIES.reset(dependency_token)
        admitted._ADMISSION.reset(token)


async def _drop_owned_stage(db_schema, stage, *, source_input=None):
    """Drop only the declared candidate QName through bounded native access and locks."""
    native = _native()
    relation = f"{_identifier(db_schema)}.{_identifier(stage)}"
    async with source_preparation.cleanup_transaction(native.db, source_input, relation=(db_schema, stage)):
        await native.db.status("SET LOCAL lock_timeout='500ms'")
        await native.db.status("SET LOCAL statement_timeout='5s'")
        if not await native.db.scalar("SELECT to_regclass(:relation) IS NOT NULL", relation=relation):
            return
        await native._acquire_cutover_locks(db_schema, [stage], [stage], read_only=True)
        await native.db.status(f"DROP TABLE {relation} RESTRICT")


# OFFSET 0 keeps membership a per-row index probe; as a semi join every NPI shard walks all edition resources.
_PROVIDER_DIRECTORY_CURRENT_OVERLAY_CTES_TEMPLATE = """
WITH requested_sources AS MATERIALIZED (
    SELECT
        source.source_id::varchar AS source_id,
        source.endpoint_id::varchar AS endpoint_id
      FROM {source_ref} AS source
      {requested_source_filter}
), endpoint_aliases AS MATERIALIZED (
    SELECT
        sibling.source_id::varchar AS source_id,
        sibling.endpoint_id::varchar AS endpoint_id
      FROM {source_ref} AS sibling
      JOIN (
            SELECT DISTINCT endpoint_id
              FROM requested_sources
             WHERE endpoint_id IS NOT NULL
      ) AS selected_endpoint
        ON selected_endpoint.endpoint_id = sibling.endpoint_id
), current_endpoint_counts AS MATERIALIZED (
    SELECT dataset.endpoint_id
      FROM {dataset_ref} AS dataset
     WHERE dataset.is_current IS TRUE
  GROUP BY dataset.endpoint_id
    HAVING COUNT(*) = 1
), current_datasets AS MATERIALIZED (
    SELECT
        dataset.endpoint_id::varchar AS endpoint_id,
        dataset.dataset_id::varchar AS dataset_id,
        COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)::varchar AS run_id,
        dataset.published_at
      FROM {dataset_ref} AS dataset
      JOIN current_endpoint_counts AS current_endpoint
        ON current_endpoint.endpoint_id = dataset.endpoint_id
     WHERE dataset.is_current IS TRUE
       AND dataset.status = 'published'
       AND dataset.published_at IS NOT NULL
       AND dataset.superseded_at IS NULL
       AND COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id) IS NOT NULL
), {affected_overlay_ctes}current_overlay AS MATERIALIZED (
    SELECT
        overlay.*,
        dataset.dataset_id,
        dataset.run_id AS dataset_run_id,
        dataset.published_at AS dataset_published_at
      FROM {current_overlay_ref} AS overlay
      JOIN endpoint_aliases AS alias
        ON alias.source_id = overlay.source_id
      JOIN current_datasets AS dataset
        ON dataset.endpoint_id = alias.endpoint_id
     WHERE overlay.last_seen_run_id = dataset.run_id
       {run_filter}
       AND {membership_exists}
)
"""

_PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE = """
{current_overlay_ctes}
SELECT
    'npi'::varchar AS entity_type,
    overlay.npi::varchar AS entity_id,
    overlay.npi::bigint AS npi,
    NULL::bigint AS inferred_npi,
    NULL::float8 AS inference_confidence,
    NULL::varchar AS inference_method,
    {entity_name} AS entity_name,
    {entity_subtype} AS entity_subtype,
    'practice'::varchar AS type,
    {taxonomy_array} AS taxonomy_array,
    {plans_network_array} AS plans_network_array,
    {procedures_array} AS procedures_array,
    {medications_array} AS medications_array,
    ARRAY[]::varchar[] AS aca_plan_array,
    ARRAY[]::varchar[] AS aca_network_array,
    ARRAY[]::varchar[] AS ptg_plan_array,
    ARRAY[]::varchar[] AS ptg_source_array,
    ARRAY[]::varchar[] AS group_plan_array,
    '{base_address_version}'::varchar AS base_address_version,
    overlay.first_line::varchar AS first_line,
    overlay.second_line::varchar AS second_line,
    COALESCE(overlay.city_name, '')::varchar AS city_name,
    COALESCE(overlay.state_name, overlay.state_code, '')::varchar AS state_name,
    overlay.postal_code::varchar AS postal_code,
    COALESCE(NULLIF(overlay.country_code, ''), 'US')::varchar AS country_code,
    overlay.telephone_number::varchar AS telephone_number,
    overlay.fax_number::varchar AS fax_number,
    overlay.formatted_address::varchar AS formatted_address,
    overlay.lat::numeric AS lat,
    overlay.long::numeric AS long,
    NULL::date AS date_added,
    NULL::varchar AS place_id,
    overlay.address_key::uuid AS address_key,
    {overlay_updated_at} AS updated_at,
    'provider_directory_fhir'::varchar AS address_source,
    overlay.source_record_id::varchar AS source_record_id,
    {overlay_telehealth_only} AS is_telehealth_only
  FROM current_overlay AS overlay
  {npi_join}
  {primary_npi_address_join}
 WHERE overlay.npi BETWEEN 1000000000 AND 9999999999
   AND {address_predicate}
"""
