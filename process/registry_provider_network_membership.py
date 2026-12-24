# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fast office-level network membership check for one provider NPI."""

from __future__ import annotations

import re
from dataclasses import dataclass

from db.plan_release_storage import storage_identifier
from db.registry_schema import registry_schema
from process.network_compact_layout import compact_identifier
from process.network_provider_only_projection import (
    INVENTORY_TABLE as PROVIDER_ONLY_INVENTORY_TABLE,
)
from process.network_provider_only_projection import (
    TABLE_NAME as PROVIDER_ONLY_EVIDENCE_TABLE,
)
from process.network_provider_only_projection import (
    provider_only_identity_networks_sql,
)
from process.registry_effective_network_catalog import (
    current_catalog_records_sql,
    effective_catalog_bindings_sql,
    effective_catalog_networks_sql,
)
from process.registry_network_catalog_read import (
    RegistryNetworkCatalogError,
    catalog_exclusions,
    catalog_integer,
)
from process.registry_source_contribution_store import SUMMARY_KEY

MAX_MEMBERSHIP_NETWORK_IDS = 100
_ALLOWED_MEMBERSHIP_KEYS = frozenset({"npi", "network_ids", "office_only", "network_generation"})
_NPI_RE = re.compile(r"^[0-9]{10}$")


@dataclass(frozen=True)
class ProviderNetworkMembershipQuery:
    """Validated query checking which canonical networks include an office for one NPI."""

    npi: str
    network_ids: tuple[int, ...]
    office_only: bool = True
    generation_id: int | None = None

    def __post_init__(self) -> None:
        if type(self.npi) is not str or _NPI_RE.fullmatch(self.npi) is None:
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        if (
            type(self.network_ids) is not tuple
            or not 1 <= len(self.network_ids) <= MAX_MEMBERSHIP_NETWORK_IDS
            or len(set(self.network_ids)) != len(self.network_ids)
            or any(type(nid) is not int or not 1 <= nid <= 2_147_483_647 for nid in self.network_ids)
        ):
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        if type(self.office_only) is not bool:
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        if self.generation_id is not None:
            catalog_integer(self.generation_id, 9_223_372_036_854_775_807, minimum=1)


def parse_provider_network_membership_query(document: dict) -> tuple[ProviderNetworkMembershipQuery, int | None]:
    """Parse and validate a POST query for provider network membership."""
    if type(document) is not dict or not {"npi", "network_ids"} <= set(document) <= _ALLOWED_MEMBERSHIP_KEYS:
        raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
    raw_ids = document["network_ids"]
    if type(raw_ids) is not list or any(type(nid) is not int for nid in raw_ids):
        raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
    generation: int | None = None
    if "network_generation" in document:
        raw_gen = document["network_generation"]
        if type(raw_gen) is not str or re.fullmatch(r"[1-9][0-9]{0,18}", raw_gen) is None:
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        generation = int(raw_gen)
    query = ProviderNetworkMembershipQuery(
        npi=document["npi"],
        network_ids=tuple(sorted(raw_ids)),
        office_only=document.get("office_only", True),
        generation_id=generation,
    )
    return query, generation


async def _active_candidate_network_ids(
    connection,
    manifest,
    schema: str,
    revision: int,
    candidate_ids: list[int],
) -> list[int]:
    """Filter candidate network IDs to active non-archived canonical networks."""
    networks_rel = await effective_catalog_networks_sql(connection, manifest, schema)
    if networks_rel is not None:
        active_rows = await connection.fetch(
            f"SELECT network_id FROM {networks_rel} n "
            f"WHERE n.approved_revision=$1 AND n.network_id=ANY($2::integer[]) AND NOT n.archived",
            revision,
            candidate_ids,
        )
    else:
        control = storage_identifier(schema)
        active_rows = await connection.fetch(
            f"SELECT (record_json->>'network_id')::integer AS network_id "
            f"FROM ONLY {control}.registry_approved_record "
            f"WHERE approved_revision=$1 AND record_kind='network' "
            f"AND record_key=ANY($2::text[]) AND record_json->'archived'='false'::jsonb",
            revision,
            [str(nid) for nid in candidate_ids],
        )
    return sorted(int(active_row["network_id"]) for active_row in active_rows)


async def read_provider_network_membership(
    connection,
    query: ProviderNetworkMembershipQuery,
    *,
    excluded_network_ids=(),
    control_schema: str | None = None,
    manifest=None,
) -> dict:
    """Return sorted active visible network IDs where npi has at least one participating office."""
    if manifest is None:
        raise RegistryNetworkCatalogError("registry_network_catalog_source_changed")
    exclusions = set(catalog_exclusions(excluded_network_ids))
    candidate_ids = [nid for nid in query.network_ids if nid not in exclusions]
    revision = manifest.approved_custom_revision
    schema = control_schema or registry_schema()

    if not candidate_ids:
        return {
            "generation": str(manifest.generation_id),
            "approved_custom_revision": str(revision),
            "npi": query.npi,
            "matched_network_ids": [],
        }

    active_ids = await _active_candidate_network_ids(connection, manifest, schema, revision, candidate_ids)
    if not active_ids:
        return {
            "generation": str(manifest.generation_id),
            "approved_custom_revision": str(revision),
            "npi": query.npi,
            "matched_network_ids": [],
        }

    matched_ids = await _matched_office_network_ids(connection, manifest, int(query.npi), active_ids)
    if not query.office_only:
        remaining_ids = [nid for nid in active_ids if nid not in set(matched_ids)]
        if remaining_ids:
            provider_only_ids = await _matched_provider_only_network_ids(
                connection, manifest, "npi", query.npi, remaining_ids, control_schema=schema
            )
            matched_ids = sorted({*matched_ids, *provider_only_ids})
    return {
        "generation": str(manifest.generation_id),
        "approved_custom_revision": str(revision),
        "npi": query.npi,
        "matched_network_ids": matched_ids,
    }


async def _matched_provider_only_network_ids(
    connection,
    manifest,
    provider_system: str,
    provider_id: str,
    active_ids: list[int],
    *,
    control_schema: str | None = None,
    approved_revision: int | None = None,
) -> list[int]:
    """Probe binding-verified provider-only evidence for one identity across active networks.

    PK-probes evidence before catalog binding verification so misses return immediately.
    Fails closed (503) on partial table presence, unprojected source summaries, or privilege errors.
    """
    schema_ident = compact_identifier(manifest.schema_name)
    evidence_table = f"{schema_ident}.{compact_identifier(PROVIDER_ONLY_EVIDENCE_TABLE)}"
    inventory_table = f"{schema_ident}.{compact_identifier(PROVIDER_ONLY_INVENTORY_TABLE)}"
    table_state = await connection.fetchrow(
        "SELECT to_regclass($1) IS NOT NULL AS has_evidence, to_regclass($2) IS NOT NULL AS has_inventory",
        evidence_table,
        inventory_table,
    )
    has_evidence = bool(table_state and table_state["has_evidence"])
    has_inventory = bool(table_state and table_state["has_inventory"])
    if not has_evidence and not has_inventory:
        if SUMMARY_KEY in getattr(manifest, "source_generations", {}):
            raise RegistryNetworkCatalogError("registry_network_catalog_source_changed")
        return []
    if has_evidence != has_inventory:
        raise RegistryNetworkCatalogError("registry_network_catalog_source_changed")
    hit_rows = await connection.fetch(
        f"SELECT DISTINCT network_id FROM ONLY {evidence_table} "
        "WHERE network_id=ANY($1::integer[]) AND provider_system=$2 AND provider_id=$3",
        active_ids,
        provider_system,
        provider_id,
    )
    hit_ids = sorted(int(hit_row["network_id"]) for hit_row in hit_rows)
    if not hit_ids:
        return []
    schema_name = control_schema or registry_schema()
    scoped_records = current_catalog_records_sql()
    if scoped_records is not None and "$2::integer[]" in scoped_records:
        catalog_records = scoped_records
    else:
        catalog_records = await effective_catalog_bindings_sql(
            connection, manifest, schema_name, selected_networks="$2::integer[]"
        )
    query_sql = provider_only_identity_networks_sql(
        manifest.schema_name, control_schema=schema_name, catalog_records=catalog_records
    )
    revision = manifest.approved_custom_revision if approved_revision is None else approved_revision
    matched_rows = await connection.fetch(query_sql, revision, hit_ids, provider_system, provider_id)
    return sorted(int(matched_row["network_id"]) for matched_row in matched_rows)


async def _matched_artifact_network_ids(
    connection,
    layout,
    artifact,
    offices_sql: str,
    ref_map: str,
    npi_int: int,
    active_ids: list[int],
) -> list[int]:
    """Query office-level membership inside one compact layout artifact."""
    if layout.slice_contract_version == 2:
        dict_table = compact_identifier(artifact.schema_name) + ".network_office_dict"
        if layout.has_dict_network_ids:
            matched_rows = await connection.fetch(
                f"WITH npi_offices AS MATERIALIZED ({offices_sql}) "
                f"SELECT DISTINCT nid AS network_id "
                f"FROM npi_offices o "
                f"JOIN ONLY {dict_table} d ON d.location_key=o.location_key "
                f"CROSS JOIN LATERAL unnest(d.network_ids) AS nid "
                f"WHERE d.network_ids && $2::integer[] AND nid=ANY($2::integer[])",
                npi_int,
                active_ids,
            )
        else:
            matched_rows = await connection.fetch(
                f"WITH npi_offices AS MATERIALIZED ({offices_sql}) "
                f"SELECT DISTINCT ref.network_id "
                f"FROM npi_offices o "
                f"JOIN ONLY {dict_table} d ON d.location_key=o.location_key "
                f"JOIN ONLY {ref_map} ref "
                f"  ON ref.artifact_candidate_id=$3::uuid "
                f" AND ref.network_id=ANY($2::integer[]) "
                f" AND ref.office_bucket=(get_byte(sha256(convert_to(o.location_key,'UTF8')),0)&63) "
                f" AND d.office_id=ANY(ref.office_ids)",
                npi_int,
                active_ids,
                artifact.candidate_id,
            )
    else:
        edge_table = compact_identifier(artifact.schema_name) + "." + compact_identifier(layout.edge_table_name)
        matched_rows = await connection.fetch(
            f"WITH npi_offices AS MATERIALIZED ({offices_sql}) "
            f"SELECT DISTINCT ref.network_id "
            f"FROM npi_offices o "
            f"JOIN ONLY {edge_table} e ON e.location_key=o.location_key "
            f"JOIN ONLY {ref_map} ref "
            f"  ON ref.artifact_candidate_id=$3::uuid "
            f" AND ref.network_id=ANY($2::integer[]) "
            f" AND ref.slice_id=e.slice_id",
            npi_int,
            active_ids,
            artifact.candidate_id,
        )
    return [int(matched_row["network_id"]) for matched_row in matched_rows]


async def _matched_office_network_ids(connection, manifest, npi_int: int, active_ids: list[int]) -> list[int]:
    """Query office-level membership using the generation's compact layout or legacy address table."""
    layout = manifest.compact_layout
    if layout is None:
        address_table = storage_identifier(manifest.schema_name) + ".entity_address_unified"
        legacy_rows = await connection.fetch(
            f"SELECT DISTINCT nid AS network_id "
            f"FROM ONLY {address_table} office "
            f"CROSS JOIN LATERAL unnest(office.canonical_network_ids) AS nid "
            f"WHERE coalesce(office.npi, office.inferred_npi)=$1 "
            f"AND office.canonical_network_ids && $2::integer[] "
            f"AND nid=ANY($2::integer[])",
            npi_int,
            active_ids,
        )
        return sorted(int(legacy_row["network_id"]) for legacy_row in legacy_rows)

    base_rel = compact_identifier(layout.base.schema_name) + "." + compact_identifier(layout.base.table_name)
    office_arms = [f"SELECT location_key FROM ONLY {base_rel} WHERE coalesce(npi, inferred_npi)=$1"]
    if layout.custom is not None:
        custom_rel = compact_identifier(layout.custom.schema_name) + "." + compact_identifier(layout.custom.table_name)
        office_arms.append(f"SELECT location_key FROM ONLY {custom_rel} WHERE coalesce(npi, inferred_npi)=$1")
    offices_sql = " UNION ".join(office_arms)

    matched_ids: set[int] = set()
    ref_map = compact_identifier(layout.ref_map.schema_name) + "." + compact_identifier(layout.ref_map.table_name)
    for artifact in layout.artifacts:
        artifact_ids = await _matched_artifact_network_ids(
            connection,
            layout,
            artifact,
            offices_sql,
            ref_map,
            npi_int,
            active_ids,
        )
        matched_ids.update(artifact_ids)
    return sorted(matched_ids)
