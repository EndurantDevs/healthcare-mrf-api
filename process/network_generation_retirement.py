# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""List or explicitly retire selected older network generations and their published catalogs."""

import argparse
import asyncio
import json
import math
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from uuid import UUID

import asyncpg

from db.plan_release_storage import storage_identifier, storage_relation
from db.registry_schema import registry_schema
from process.network_compact_layout import INDEPENDENT_STORAGE, INDEPENDENT_STORAGE_KEY
from process.network_compact_retention import _MAX_METADATA_BYTES, _candidate_dependencies, _page_sql, _walk_references

_TYPED_SCHEMA_PATTERN = re.compile(r"registry_fhir_typed_([0-9a-f]{32})")
_BOOTSTRAP_SCHEMA_PATTERN = re.compile(r"network_bootstrap_([0-9a-f]{32})")
_NATIVE_PROVIDER_SCHEMA_PATTERN = re.compile(r"registry_native_provider_([0-9a-f]{32})")
_FHIR_CAPTURE_SCHEMA_PATTERN = re.compile(r"registry_fhir_capture_([0-9a-f]{32})")
_TYPED_COMMENT_PREFIXES = (
    "registry_fhir_typed_capture:7:",
    "registry_fhir_typed_capture:6:",
    "registry_fhir_typed_capture:5:",
    "registry_fhir_typed_capture:4:",
)
_NATIVE_PROVIDER_COMMENT_PREFIXES = ("registry-native-provider-capture-v1:",)
_FHIR_CAPTURE_COMMENT_PREFIXES = ("retained-normalized-fhir-v1:",)
_MAX_TYPED_COMMENT_BYTES = 262144
_DROP_LOCK_TIMEOUT_MS = 50
_DRAIN_POLL_SECONDS = 0.25


class NetworkGenerationRetirementError(ValueError):
    """The selection changed or a reader, build or retained consumer still needs it."""


def _require(condition, reason):
    if not condition:
        raise NetworkGenerationRetirementError("network_retirement_" + reason)


async def _has_network_binding_table(connection, control):
    return bool(
        await connection.fetchval(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL", f"{control}.registry_network_binding"
        )
    )


async def _control_versions(connection, control):
    # Compare MVCC row versions only across this inventory and its final locked check.
    binding_union = (
        f"UNION ALL SELECT 'binding',binding_id::text,xmin::text FROM {control}.registry_network_binding WHERE NOT archived"
        if await _has_network_binding_table(connection, control)
        else ""
    )
    return await connection.fetch(
        f"""SELECT 'candidate' AS source,candidate_id::text AS key,xmin::text AS version
        FROM {control}.network_membership_candidate WHERE state<>'rejected'
        UNION ALL SELECT 'manifest',generation_id::text,xmin::text FROM {control}.network_serving_manifest
        UNION ALL SELECT 'catalog',metadata_generation,xmin::text FROM {control}.registry_fhir_catalog_snapshot
        UNION ALL SELECT 'head',id::text,xmin::text FROM {control}.network_serving_control
        UNION ALL SELECT 'revision',id::text,approved_revision::text FROM {control}.registry_revision_control
        UNION ALL SELECT 'request',request_id::text,xmin::text FROM {control}.registry_publication_request
        WHERE state IN ('queued','running')
        {binding_union}
        ORDER BY source,key"""
    )


async def _selection(connection, control, generations, expected_head):
    head = await connection.fetchrow(
        f"""SELECT h.generation_id,h.metadata_generation,
          m.source_generations->>'fhir_catalog' AS native_metadata_generation,
          (h.metadata_generation IS NULL AND m.source_generations->>'fhir_catalog' IS NULL
             AND c.source_generations->>'fhir_catalog' IS NULL
           OR s.published_at IS NOT NULL AND s.network_generation=h.generation_id AND s.manifest_sha256=m.manifest_sha256
             AND c.source_generations->>'fhir_catalog' IS NOT DISTINCT FROM m.source_generations->>'fhir_catalog'
             AND (h.metadata_generation IS NOT DISTINCT FROM m.source_generations->>'fhir_catalog'
               OR NOT (s.accounting_json ? 'imported_source_inventory'))
             AND (m.source_generations->>'fhir_catalog' IS NULL
               OR (native.published_at IS NOT NULL
                 AND native.metadata_approved_revision<=m.approved_custom_revision))) AS paired
        FROM {control}.network_serving_control h
        JOIN {control}.network_serving_manifest m USING(generation_id)
        JOIN {control}.network_membership_candidate c USING(candidate_id)
        LEFT JOIN {control}.registry_fhir_catalog_snapshot s ON s.metadata_generation=h.metadata_generation
        LEFT JOIN {control}.registry_fhir_catalog_snapshot native
          ON native.metadata_generation=m.source_generations->>'fhir_catalog'
        WHERE h.id=1 AND m.eligible AND c.state='published'"""
    )
    _require(head is not None and head["generation_id"] == expected_head, "head_changed")
    _require(head["paired"] is True, "active_catalog_changed")
    networks = await connection.fetch(
        f"""SELECT m.generation_id,m.candidate_id,m.manifest_sha256,c.schema_name,
          c.validation_json#>>'{{address_source,schema_name}}' AS address_schema
        FROM {control}.network_serving_manifest m JOIN {control}.network_membership_candidate c USING(candidate_id)
        WHERE m.generation_id=ANY($1::bigint[]) AND c.state='published' ORDER BY m.generation_id""",
        generations,
    )
    _require([network["generation_id"] for network in networks] == generations, "target_unavailable")
    _require(
        all(network["schema_name"] == "network_candidate_" + network["candidate_id"].hex for network in networks),
        "schema_invalid",
    )
    catalogs = await connection.fetch(
        f"""SELECT s.metadata_generation,s.schema_name,s.manifest_sha256=m.manifest_sha256 AS paired
        FROM {control}.registry_fhir_catalog_snapshot s JOIN {control}.network_serving_manifest m
        ON m.generation_id=s.network_generation WHERE s.network_generation=ANY($1::bigint[])
        AND (s.published_at IS NOT NULL OR (NOT m.eligible AND s.accounting_json ? 'retirement_withdrawn_published_at'))
        ORDER BY s.metadata_generation""",
        generations,
    )
    _require(all(catalog["paired"] is True for catalog in catalogs), "catalog_pair_changed")
    _require(
        all(re.fullmatch(r"fhir_catalog_[0-9a-f]{32}", catalog["schema_name"]) for catalog in catalogs),
        "schema_invalid",
    )
    _require(
        all(
            catalog["metadata_generation"] not in (head["metadata_generation"], head["native_metadata_generation"])
            for catalog in catalogs
        ),
        "active_catalog",
    )
    return networks, catalogs


async def _target_relations(connection, schemas):
    rows = await connection.fetch(
        """SELECT n.nspname AS schema,c.relname AS name FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=ANY($1::text[]) AND c.relkind IN ('r','p') ORDER BY n.nspname,c.relname""",
        schemas,
    )
    relations = {(row["schema"], row["name"]) for row in rows}
    _require({schema for schema, _ in relations} == set(schemas), "storage_missing")
    return relations


async def _require_catalog_sources(connection, control, retired_metadata, generations, schemas):
    # Published and staged catalog source tables are immutable after the snapshot enters the ledger.
    survivors = await connection.fetch(
        f"SELECT schema_name FROM {control}.registry_fhir_catalog_snapshot WHERE NOT(metadata_generation=ANY($1::text[]))",
        retired_metadata,
    )
    for row in survivors:
        sources = storage_relation(row["schema_name"], "registry_fhir_catalog_source")
        referenced = await connection.fetchval(
            f"""SELECT EXISTS(SELECT FROM {sources} WHERE
            jsonb_path_exists(descriptor_json,'$.**.retained_manifest.generation_id ? (@ == $ids[*])',
                jsonb_build_object('ids',$1::bigint[])) OR
            jsonb_path_exists(descriptor_json,'$.**.schema ? (@ == $names[*])',jsonb_build_object('names',$2::text[])) OR
            jsonb_path_exists(descriptor_json,'$.**.schema_name ? (@ == $names[*])',jsonb_build_object('names',$2::text[])))""",
            generations,
            schemas,
        )
        _require(not referenced, "catalog_source_referenced")


async def _require_consumers(connection, control, generations, candidates, manifests, metadata):
    generation_strings = [str(generation) for generation in generations]
    conflict = await connection.fetchval(
        f"""SELECT CASE WHEN EXISTS(SELECT FROM {control}.network_membership_candidate c
          WHERE c.state<>'rejected' AND NOT(c.candidate_id=ANY($2::uuid[])) AND (
            c.source_generations->>'fhir_catalog'=ANY($4::text[]) OR
            (c.state<>'published' AND c.expected_head=ANY($1::bigint[])) OR
            ((c.state<>'published' OR c.source_generations->>$6::text IS DISTINCT FROM $7::text)
               AND c.source_generations->>'retained_network_source'=ANY($3::text[]))))
          THEN 'generation_referenced'
        WHEN EXISTS(SELECT FROM {control}.registry_fhir_catalog_snapshot
          WHERE published_at IS NULL AND NOT(metadata_generation=ANY($4::text[]))
            AND custody_json#>>'{{preparation,previous_metadata_generation}}'=ANY($4::text[]))
          THEN 'catalog_preparation_referenced'
        WHEN EXISTS(SELECT FROM {control}.registry_publication_request q
          LEFT JOIN {control}.registry_publication_request preview ON preview.request_id::text=q.command_json->>'preview_request_id'
          WHERE q.state IN ('queued','running') AND (
            q.command_json->>'target_generation'=ANY($5::text[]) OR q.command_json->>'expected_serving_generation'=ANY($5::text[])
            OR q.command_json#>>'{{selector,retained_generation_id}}'=ANY($5::text[])
            OR preview.command_json->>'target_generation'=ANY($5::text[])
            OR q.command_json->>'metadata_generation'=ANY($4::text[]) OR q.command_json->>'expected_metadata_generation'=ANY($4::text[])))
          THEN 'request_referenced'
        WHEN EXISTS(SELECT FROM {control}.registry_site_binding WHERE NOT archived AND source_generation=ANY($1::bigint[]))
          OR EXISTS(SELECT FROM {control}.registry_approved_record r WHERE r.record_kind='site_binding'
            AND r.record_json->'archived'='false'::jsonb AND r.record_json->>'source_generation'=ANY($5::text[])
            AND (r.approved_revision=(SELECT approved_revision FROM {control}.registry_revision_control WHERE id=1)
              OR EXISTS(SELECT FROM {control}.network_membership_candidate c WHERE c.state<>'rejected'
                AND NOT(c.candidate_id=ANY($2::uuid[])) AND c.approved_custom_revision=r.approved_revision)))
          OR EXISTS(SELECT FROM {control}.registry_ptg_office_hold WHERE hold_json#>>'{{retained_serving,generation_id}}'=ANY($5::text[]))
          OR EXISTS(SELECT FROM {control}.registry_ptg_office_approval WHERE approval_json#>>'{{command,retained_generation_id}}'=ANY($5::text[]))
          THEN 'office_referenced' END""",
        generations,
        candidates,
        manifests,
        metadata,
        generation_strings,
        INDEPENDENT_STORAGE_KEY,
        INDEPENDENT_STORAGE,
    )
    _require(conflict is None, conflict)


async def _preparations(connection, schema, networks, catalogs, schemas):
    network_ids = [network["candidate_id"] for network in networks]
    catalog_ids = [UUID(catalog["schema_name"].removeprefix("fhir_catalog_")) for catalog in catalogs]
    matching = await connection.fetch(
        """SELECT preparation_id,node_id,importer_id,state FROM hp_snapshot_retention.preparation
        WHERE preparation_id=ANY($1::uuid[])""",
        network_ids + catalog_ids,
    )
    for preparation in matching:
        is_network = preparation["preparation_id"] in network_ids
        _require(
            preparation["node_id"] == schema and preparation["importer_id"] == ("network" if is_network else "catalog"),
            "preparation_referenced",
        )
        # Membership publication pairs an imported catalog after its named preparation reaches validated.
        _require(
            preparation["state"] == "published" or (not is_network and preparation["state"] == "validated"),
            "preparation_busy",
        )
    ids = [preparation["preparation_id"] for preparation in matching]
    conflict = await connection.fetchval(
        """SELECT EXISTS(SELECT FROM hp_snapshot_retention.relation WHERE schema_name=ANY($1::text[]))
        OR EXISTS(SELECT FROM hp_snapshot_retention.preparation_relation
          WHERE (schema_name=ANY($1::text[])) <> (preparation_id=ANY($2::uuid[])))
        OR EXISTS(SELECT FROM hp_snapshot_retention.preparation WHERE state<>'abandoned' AND (
          (expected_generation_id=ANY($2::uuid[]) AND NOT(preparation_id=ANY($2::uuid[]))) OR
          (node_id=$3 AND importer_id='office' AND handoff#>>'{snapshot,retained_generation_id}'=ANY($4::text[]))))""",
        schemas,
        ids,
        schema,
        [str(network["generation_id"]) for network in networks],
    )
    _require(not conflict, "preparation_referenced")
    return ids


async def _require_no_legacy_readers(connection, control, *, check_catalogs):
    """Defer retirement if another transaction pinned control metadata without locking its snapshot table."""
    has_legacy_network_reader = await connection.fetchval(
        """SELECT EXISTS(
            SELECT 1 FROM pg_catalog.pg_locks l
            WHERE l.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
              AND l.locktype='relation'
              AND l.relation=pg_catalog.to_regclass($1::text)
              AND l.granted AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
              AND (
                NOT EXISTS(
                  SELECT 1 FROM pg_catalog.pg_locks p
                  JOIN pg_catalog.pg_class c ON c.oid=p.relation
                  JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                  WHERE p.database=l.database AND p.pid=l.pid AND p.locktype='relation' AND p.granted
                    AND (n.nspname LIKE 'network_candidate_%' OR n.nspname LIKE 'fhir_catalog_%')
                )
                OR (
                  EXISTS(
                    SELECT 1 FROM pg_catalog.pg_locks cand
                    WHERE cand.database=l.database AND cand.pid=l.pid AND cand.locktype='relation'
                      AND cand.relation=pg_catalog.to_regclass($2::text) AND cand.granted
                  )
                  AND NOT EXISTS(
                    SELECT 1 FROM pg_catalog.pg_locks p
                    JOIN pg_catalog.pg_class c ON c.oid=p.relation
                    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE p.database=l.database AND p.pid=l.pid AND p.locktype='relation' AND p.granted
                      AND n.nspname LIKE 'network_candidate_%'
                  )
                )
              )
        )""",
        f"{control}.network_serving_manifest",
        f"{control}.network_membership_candidate",
    )
    _require(not has_legacy_network_reader, "pin_or_writer_active")
    if not check_catalogs:
        return
    has_legacy_catalog_reader = await connection.fetchval(
        """SELECT EXISTS(
            SELECT 1 FROM pg_catalog.pg_locks l
            WHERE l.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
              AND l.locktype='relation'
              AND l.relation=pg_catalog.to_regclass($1::text)
              AND l.granted AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
              AND NOT EXISTS(
                SELECT 1 FROM pg_catalog.pg_locks p
                JOIN pg_catalog.pg_class c ON c.oid=p.relation
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE p.database=l.database AND p.pid=l.pid AND p.locktype='relation' AND p.granted
                  AND n.nspname LIKE 'fhir_catalog_%'
              )
        )""",
        f"{control}.registry_fhir_catalog_snapshot",
    )
    _require(not has_legacy_catalog_reader, "pin_or_writer_active")


async def _has_target_locks(connection, relations):
    """Return whether another session holds any lock on a retiring table."""
    sorted_relations = sorted(relations)
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1 FROM pg_catalog.pg_locks l
                JOIN pg_catalog.pg_class c ON c.oid=l.relation
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE l.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
                  AND l.locktype='relation' AND l.granted AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
                  AND (n.nspname,c.relname) IN (
                    SELECT schema_name,table_name FROM unnest($1::text[],$2::text[]) AS t(schema_name,table_name)
                  )
            )""",
            [schema_name for schema_name, _ in sorted_relations],
            [table_name for _, table_name in sorted_relations],
        )
    )


async def _require_no_target_locks(connection, relations):
    """Fail fast without taking ACCESS EXCLUSIVE if another session holds any lock on a retiring table."""
    _require(not await _has_target_locks(connection, relations), "pin_or_writer_active")


async def _has_pre_withdrawal_snapshots(
    connection, withdraw_xid, retiring_schemas, *, control_schema=None, withdraw_committed_at=None
):
    """Return whether any pre-withdrawal client snapshot could still read retiring rows."""
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1 FROM pg_catalog.pg_stat_activity a
                WHERE a.datname=current_database()
                  AND a.usesysid IS NOT NULL
                  AND a.pid<>pg_catalog.pg_backend_pid()
                  AND a.backend_xmin IS NOT NULL
                  AND pg_catalog.age(a.backend_xmin)>=pg_catalog.age($1::text::xid)
                  AND ($3::timestamptz IS NULL OR a.xact_start IS NULL OR a.xact_start<=$3::timestamptz)
                  AND NOT (
                    EXISTS(
                      SELECT 1 FROM pg_catalog.pg_locks w
                      JOIN pg_catalog.pg_class wc ON wc.oid=w.relation
                      JOIN pg_catalog.pg_namespace wn ON wn.oid=wc.relnamespace
                      WHERE w.database=a.datid AND w.pid=COALESCE(a.leader_pid,a.pid)
                        AND w.locktype='relation' AND w.granted AND w.mode<>'AccessShareLock'
                        AND ($4::text IS NULL OR wn.nspname<>$4::text)
                        AND wn.nspname<>'information_schema'
                        AND wn.nspname NOT LIKE 'pg_%'
                        AND NOT (wn.nspname=ANY($2::text[]))
                    )
                    AND NOT EXISTS(
                      SELECT 1 FROM pg_catalog.pg_locks r
                      JOIN pg_catalog.pg_class rc ON rc.oid=r.relation
                      JOIN pg_catalog.pg_namespace rn ON rn.oid=rc.relnamespace
                      WHERE r.database=a.datid AND (r.pid=a.pid OR r.pid=a.leader_pid)
                        AND r.locktype='relation' AND r.granted
                        AND (($4::text IS NOT NULL AND rn.nspname=$4::text) OR rn.nspname=ANY($2::text[]))
                    )
                  )
            )""",
            withdraw_xid,
            retiring_schemas,
            withdraw_committed_at,
            control_schema,
        )
    )


async def _require_no_pre_withdrawal_snapshots(
    connection, withdraw_xid, retiring_schemas, *, control_schema=None, withdraw_committed_at=None
):
    """Defer physical drop while any client snapshot older than visibility withdrawal could still read retiring rows."""
    has_snapshot = await _has_pre_withdrawal_snapshots(
        connection,
        withdraw_xid,
        retiring_schemas,
        control_schema=control_schema,
        withdraw_committed_at=withdraw_committed_at,
    )
    _require(not has_snapshot, "pin_or_writer_active")


async def _set_local_lock_timeout_ms(connection, max_ms):
    """Cap lock_timeout for the current transaction without relaxing a tighter caller limit."""
    await connection.execute(
        "SELECT set_config('lock_timeout',"
        "LEAST(CASE WHEN setting::bigint=0 THEN $1::bigint ELSE setting::bigint END,$1::bigint)::text,true) "
        "FROM pg_settings WHERE name='lock_timeout'",
        max_ms,
    )


async def _require_no_external_partitions(connection, schemas):
    """Refuse to drop a partitioned parent whose partitions live outside the retiring schema set."""
    external_child = await connection.fetchval(
        """SELECT EXISTS(SELECT FROM pg_catalog.pg_class p JOIN pg_catalog.pg_namespace pn ON pn.oid=p.relnamespace
        CROSS JOIN LATERAL pg_catalog.pg_partition_tree(p.oid) branch
        JOIN pg_catalog.pg_class child ON child.oid=branch.relid
        JOIN pg_catalog.pg_namespace cn ON cn.oid=child.relnamespace
        WHERE p.relkind='p' AND pn.nspname=ANY($1::text[]) AND NOT(cn.nspname=ANY($1::text[])))""",
        schemas,
    )
    _require(not external_child, "external_partition")


async def _lock_controls(connection, control):
    """Acquire SHARE ROW EXCLUSIVE NOWAIT on control and retention tables without blocking live API SELECTs."""
    await _set_local_lock_timeout_ms(connection, 1000)
    controls = (
        "network_serving_manifest",
        "registry_fhir_catalog_snapshot",
        "network_serving_control",
        "network_membership_candidate",
        "registry_publication_request",
        "registry_site_binding",
        "registry_approved_record",
        "registry_revision_control",
        "registry_ptg_office_hold",
        "registry_ptg_office_approval",
    )
    if await _has_network_binding_table(connection, control):
        controls = (*controls, "registry_network_binding")
    reservations = ("preparation", "preparation_relation", "preparation_claim", "relation")
    await connection.execute(
        "LOCK TABLE "
        + ",".join(
            [f"{control}.{name}" for name in controls] + [f"hp_snapshot_retention.{name}" for name in reservations]
        )
        + " IN SHARE ROW EXCLUSIVE MODE NOWAIT"
    )


async def _retire(connection, control, preparation_ids, selection, relations):
    await _require_no_external_partitions(connection, selection.schemas)
    for table in ("preparation_relation", "preparation_claim", "preparation"):
        await connection.execute(
            f"DELETE FROM hp_snapshot_retention.{table} WHERE preparation_id=ANY($1::uuid[])", preparation_ids
        )
    await connection.execute(
        f"DELETE FROM {control}.registry_fhir_catalog_snapshot WHERE metadata_generation=ANY($1::text[])",
        selection.metadata,
    )
    for table in (
        "network_membership_batch",
        "network_candidate_custody",
        "network_serving_manifest",
        "network_membership_candidate",
    ):
        await connection.execute(
            f"DELETE FROM {control}.{table} WHERE candidate_id=ANY($1::uuid[])", selection.candidates
        )
    schema_sql = ",".join(storage_identifier(schema) for schema in selection.schemas)
    await connection.execute("GRANT USAGE ON SCHEMA " + schema_sql + " TO CURRENT_USER")
    await connection.execute(
        "DROP TABLE " + ",".join(storage_relation(*relation) for relation in sorted(relations)) + " RESTRICT"
    )
    await connection.execute("DROP SCHEMA " + schema_sql + " RESTRICT")


def _composition_schemas(networks):
    schemas = []
    for network in networks:
        address_schema = network["address_schema"]
        if address_schema is not None and address_schema.startswith("network_composition_"):
            _require(re.fullmatch(r"network_composition_[0-9a-f]{32}", address_schema) is not None, "schema_invalid")
            schemas.append(address_schema)
    return list(dict.fromkeys(schemas))


def _classify_optional_schema(schema_name):
    for prefix, pattern, kind in (
        ("registry_fhir_typed_", _TYPED_SCHEMA_PATTERN, "typed"),
        ("network_bootstrap_", _BOOTSTRAP_SCHEMA_PATTERN, "bootstrap"),
        ("registry_native_provider_", _NATIVE_PROVIDER_SCHEMA_PATTERN, "native_provider"),
        ("registry_fhir_capture_", _FHIR_CAPTURE_SCHEMA_PATTERN, "fhir_capture"),
    ):
        if schema_name.startswith(prefix):
            _require(pattern.fullmatch(schema_name) is not None, "schema_invalid")
            return kind
    return None


def _address_schema_from_candidate(candidate_row):
    raw_validation = candidate_row.get("validation_json")
    validation = json.loads(raw_validation) if type(raw_validation) is str else raw_validation
    if type(validation) is not dict:
        return None
    address_source = validation.get("address_source")
    return address_source.get("schema_name") if type(address_source) is dict else None


def _record_candidate_schemas(row_schemas, *, is_retiring, retiring_by_kind, surviving_schemas):
    """Classify candidate schemas into retiring vs surviving dependency sets."""
    if not is_retiring:
        surviving_schemas.update(row_schemas)
        return
    for candidate_schema in sorted(row_schemas):
        kind = _classify_optional_schema(candidate_schema)
        if kind is not None:
            retiring_by_kind[kind].add(candidate_schema)


async def _collect_candidate_schema_sets(connection, control, schema, retiring_candidates, retiring_generations):
    """Collect optional dependency schemas referenced only by retiring generations."""
    retiring_by_kind = {"typed": set(), "bootstrap": set(), "native_provider": set(), "fhir_capture": set()}
    surviving_schemas = set()
    after = None
    while True:
        candidate_rows = await connection.fetch(_page_sql(control), after, _MAX_METADATA_BYTES)
        if not candidate_rows:
            return {kind: names - surviving_schemas for kind, names in retiring_by_kind.items()}
        for candidate_row in candidate_rows:
            _require(candidate_row["bounded"] is True, "schema_invalid")
            candidate_by_field = dict(candidate_row)
            is_retiring = candidate_row["candidate_id"] in retiring_candidates
            dependencies = await _candidate_dependencies(
                connection,
                candidate_by_field,
                schema,
                () if is_retiring else retiring_generations,
            )
            row_schemas = {dep_schema for dep_schema, _ in dependencies}
            addr_schema = _address_schema_from_candidate(candidate_by_field)
            if type(addr_schema) is str:
                row_schemas.add(addr_schema)
            _record_candidate_schemas(
                row_schemas,
                is_retiring=is_retiring,
                retiring_by_kind=retiring_by_kind,
                surviving_schemas=surviving_schemas,
            )
        after = candidate_rows[-1]["candidate_id"]


async def _unrequested_existing_schemas(connection, control, candidate_schemas):
    """Return existing schemas that are not referenced by queued or running publication requests."""
    if not candidate_schemas:
        return []
    existing_schemas = [
        namespace_row["nspname"]
        for namespace_row in await connection.fetch(
            "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname=ANY($1::text[]) ORDER BY nspname",
            sorted(candidate_schemas),
        )
    ]
    if not existing_schemas:
        return []
    request_rows = await connection.fetch(
        f"""SELECT q.command_json::text AS cmd,preview.command_json::text AS preview_cmd
        FROM {control}.registry_publication_request q
        LEFT JOIN {control}.registry_publication_request preview
          ON preview.request_id::text=q.command_json->>'preview_request_id'
        WHERE q.state IN ('queued','running')"""
    )
    active_blobs = [
        blob.lower()
        for request_row in request_rows
        for blob in (request_row["cmd"], request_row["preview_cmd"])
        if blob
    ]
    kept_schemas = []
    for candidate_schema in existing_schemas:
        capture_uuid = str(UUID(candidate_schema.rsplit("_", 1)[1]))
        if not any(candidate_schema in blob or capture_uuid in blob for blob in active_blobs):
            kept_schemas.append(candidate_schema)
    return kept_schemas


def _parse_prefixed_comment(metadata, prefixes):
    if type(metadata) is not str:
        return None
    for prefix in prefixes:
        if metadata.startswith(prefix):
            try:
                document = json.loads(metadata[len(prefix) :])
            except ValueError:
                return None
            return document if type(document) is dict else None
    return None


def _typed_source_key(metadata):
    document = _parse_prefixed_comment(metadata, _TYPED_COMMENT_PREFIXES)
    descriptor = document.get("catalog_descriptor") if document is not None else None
    coords = descriptor.get("coordinates") if type(descriptor) is dict else None
    if type(descriptor) is not dict or type(coords) is not dict:
        return None
    key_parts = (
        coords.get("source_id"),
        coords.get("dataset_schema"),
        coords.get("dataset_id"),
        descriptor.get("dataset_sha256"),
    )
    return key_parts if all(type(part) is str for part in key_parts) else None


def _native_provider_source_key(metadata):
    document = _parse_prefixed_comment(metadata, _NATIVE_PROVIDER_COMMENT_PREFIXES)
    source_data = document.get("source_data") if document is not None else None
    coords = source_data.get("coordinates") if type(source_data) is dict else None
    if type(coords) is not dict:
        return None
    key_parts = (
        coords.get("source_id"),
        coords.get("dataset_schema"),
        coords.get("dataset_id"),
        coords.get("edition_id"),
    )
    return key_parts if all(type(part) is str for part in key_parts) else None


def _fhir_capture_source_key(metadata):
    document = _parse_prefixed_comment(metadata, _FHIR_CAPTURE_COMMENT_PREFIXES)
    origin = document.get("origin") if document is not None else None
    if type(origin) is not dict:
        return None
    key_parts = (
        origin.get("source_id"),
        origin.get("schema_name"),
        origin.get("dataset_id"),
        origin.get("dataset_sha256"),
    )
    return key_parts if all(type(part) is str for part in key_parts) else None


async def _filter_reusable_catalog_schemas(connection, control, retired_metadata, schemas, *, key_parser, extra_expr):
    """Exclude capture schemas whose source edition still matches a surviving catalog snapshot."""
    if not schemas:
        return []
    comment_rows = await connection.fetch(
        """SELECT n.nspname,
          CASE WHEN pg_catalog.octet_length(pg_catalog.obj_description(n.oid,'pg_namespace'))<=$2
               THEN pg_catalog.obj_description(n.oid,'pg_namespace') END AS metadata
        FROM pg_catalog.pg_namespace n WHERE n.nspname=ANY($1::text[]) ORDER BY n.nspname""",
        schemas,
        _MAX_TYPED_COMMENT_BYTES,
    )
    key_by_schema = {comment_row["nspname"]: key_parser(comment_row["metadata"]) for comment_row in comment_rows}
    valid_schemas = [schema_item for schema_item in schemas if key_by_schema.get(schema_item) is not None]
    if not valid_schemas:
        return []
    survivors = await connection.fetch(
        f"SELECT schema_name FROM {control}.registry_fhir_catalog_snapshot WHERE NOT(metadata_generation=ANY($1::text[]))",
        retired_metadata,
    )
    if not survivors:
        return valid_schemas
    distinct_keys = sorted({key_by_schema[schema_item] for schema_item in valid_schemas})
    reusable_keys = set()
    for survivor in survivors:
        catalog_table = storage_relation(survivor["schema_name"], "registry_fhir_catalog_source")
        matched_entries = await connection.fetch(
            f"""SELECT k.source_id,k.dataset_schema,k.dataset_id,k.extra_key
            FROM unnest($1::text[],$2::text[],$3::text[],$4::text[])
              AS k(source_id,dataset_schema,dataset_id,extra_key)
            WHERE EXISTS(SELECT FROM {catalog_table} s
              WHERE s.descriptor_json#>>'{{coordinates,source_id}}'=k.source_id
                AND s.descriptor_json#>>'{{coordinates,dataset_schema}}'=k.dataset_schema
                AND s.descriptor_json#>>'{{coordinates,dataset_id}}'=k.dataset_id
                AND {extra_expr}=k.extra_key)""",
            [entry[0] for entry in distinct_keys],
            [entry[1] for entry in distinct_keys],
            [entry[2] for entry in distinct_keys],
            [entry[3] for entry in distinct_keys],
        )
        for match_entry in matched_entries:
            reusable_keys.add(
                (
                    match_entry["source_id"],
                    match_entry["dataset_schema"],
                    match_entry["dataset_id"],
                    match_entry["extra_key"],
                )
            )
    return [schema_item for schema_item in valid_schemas if key_by_schema[schema_item] not in reusable_keys]


def _collect_nested_schema_names(value, found_schemas):
    """Collect every schema or schema_name string nested anywhere inside a canonical recipe document."""
    if type(value) is dict:
        for key, item in value.items():
            if key in {"schema", "schema_name"} and type(item) is str:
                found_schemas.add(item)
            else:
                _collect_nested_schema_names(item, found_schemas)
    elif type(value) is list:
        for item in value:
            _collect_nested_schema_names(item, found_schemas)


def _standing_grant_capture_schemas(standing_grants):
    """Return every physical schema referenced by enumerated standing grant recipes, or None when not enumerated."""
    if standing_grants is None:
        return None
    from process.registry_fhir_catalog_grant import FHIRCatalogStandingGrant
    from process.registry_source_recipe_store import canonical_registry_source_recipes

    _require(
        type(standing_grants) in (tuple, list)
        and all(type(grant) is FHIRCatalogStandingGrant for grant in standing_grants),
        "standing_grants_invalid",
    )
    protected_schemas = set()
    for grant in standing_grants:
        if grant.retained_sources:
            _collect_nested_schema_names(
                json.loads(canonical_registry_source_recipes(grant.retained_sources)),
                protected_schemas,
            )
    return frozenset(protected_schemas)


async def _approved_generic_capture_schemas(connection, control, retiring_candidates):
    """Collect FHIR capture schemas still referenced by surviving approved or active generic network bindings."""
    edition_rows = await connection.fetch(
        f"""SELECT DISTINCT r.record_json->>'edition_id' AS edition_id
        FROM {control}.registry_approved_record r
        WHERE r.record_kind='network_binding'
          AND r.record_json->'archived'='false'::jsonb
          AND r.record_json->>'source_system'='fhir'
          AND r.record_json->>'producer_id'='registry-retained-normalized-fhir-v1'
          AND (
            r.approved_revision=(SELECT approved_revision FROM {control}.registry_revision_control WHERE id=1)
            OR EXISTS(
              SELECT FROM {control}.network_membership_candidate c
              WHERE c.state<>'rejected' AND NOT(c.candidate_id=ANY($1::uuid[]))
                AND c.approved_custom_revision=r.approved_revision
            )
          )""",
        list(retiring_candidates),
    )
    edition_ids = [entry["edition_id"] for entry in edition_rows if type(entry["edition_id"]) is str]
    if await _has_network_binding_table(connection, control):
        head_rows = await connection.fetch(
            f"""SELECT DISTINCT edition_id
            FROM {control}.registry_network_binding
            WHERE NOT archived AND source_system='fhir'
              AND producer_id='registry-retained-normalized-fhir-v1'"""
        )
        edition_ids.extend(entry["edition_id"] for entry in head_rows if type(entry["edition_id"]) is str)
    protected_schemas = set()
    for edition_id in edition_ids:
        try:
            parsed = UUID(edition_id)
        except ValueError:
            continue
        if parsed.int and str(parsed) == edition_id:
            protected_schemas.add("registry_fhir_capture_" + parsed.hex)
    return frozenset(protected_schemas)


async def _filter_catalog_referenced_schemas(connection, control, retired_metadata, schemas):
    """Exclude candidate schemas referenced anywhere inside surviving catalog snapshot descriptors."""
    if not schemas:
        return []
    survivors = await connection.fetch(
        f"SELECT schema_name FROM {control}.registry_fhir_catalog_snapshot WHERE NOT(metadata_generation=ANY($1::text[]))",
        retired_metadata,
    )
    if not survivors:
        return list(schemas)
    referenced_schemas = set()
    for survivor in survivors:
        catalog_table = storage_relation(survivor["schema_name"], "registry_fhir_catalog_source")
        matched_rows = await connection.fetch(
            f"""SELECT candidate_schema FROM unnest($1::text[]) AS candidate_schema
            WHERE EXISTS(
              SELECT FROM {catalog_table} s
              WHERE jsonb_path_exists(s.descriptor_json,'$.**.schema ? (@ == $name)',
                  jsonb_build_object('name',candidate_schema))
                OR jsonb_path_exists(s.descriptor_json,'$.**.schema_name ? (@ == $name)',
                  jsonb_build_object('name',candidate_schema))
            )""",
            list(schemas),
        )
        referenced_schemas.update(match_row["candidate_schema"] for match_row in matched_rows)
    return [schema_item for schema_item in schemas if schema_item not in referenced_schemas]


async def _retirable_dependency_schemas(
    connection, control, schema, retiring_candidates, retiring_generations, metadata, *, grant_capture_schemas=None
):
    raw_by_kind = await _collect_candidate_schema_sets(
        connection, control, schema, retiring_candidates, retiring_generations
    )
    grant_protected = frozenset() if grant_capture_schemas is None else grant_capture_schemas
    typed_existing = await _unrequested_existing_schemas(connection, control, raw_by_kind["typed"] - grant_protected)
    typed_unreferenced = await _filter_catalog_referenced_schemas(connection, control, metadata, typed_existing)
    typed_schemas = await _filter_reusable_catalog_schemas(
        connection,
        control,
        metadata,
        typed_unreferenced,
        key_parser=_typed_source_key,
        extra_expr="s.descriptor_json->>'dataset_sha256'",
    )
    bootstrap_existing = await _unrequested_existing_schemas(
        connection, control, raw_by_kind["bootstrap"] - grant_protected
    )
    bootstrap_schemas = await _filter_catalog_referenced_schemas(connection, control, metadata, bootstrap_existing)
    native_existing = await _unrequested_existing_schemas(
        connection, control, raw_by_kind["native_provider"] - grant_protected
    )
    native_unreferenced = await _filter_catalog_referenced_schemas(connection, control, metadata, native_existing)
    native_provider_schemas = await _filter_reusable_catalog_schemas(
        connection,
        control,
        metadata,
        native_unreferenced,
        key_parser=_native_provider_source_key,
        extra_expr="s.descriptor_json#>>'{coordinates,edition_id}'",
    )
    if grant_capture_schemas is None:
        fhir_capture_schemas = []
    else:
        binding_protected = await _approved_generic_capture_schemas(connection, control, retiring_candidates)
        capture_candidates = raw_by_kind["fhir_capture"] - grant_protected - binding_protected
        capture_existing = await _unrequested_existing_schemas(connection, control, capture_candidates)
        capture_unreferenced = await _filter_catalog_referenced_schemas(connection, control, metadata, capture_existing)
        fhir_capture_schemas = await _filter_reusable_catalog_schemas(
            connection,
            control,
            metadata,
            capture_unreferenced,
            key_parser=_fhir_capture_source_key,
            extra_expr="s.descriptor_json->>'dataset_sha256'",
        )
    return typed_schemas, bootstrap_schemas, native_provider_schemas, fhir_capture_schemas


def _retirement_report(execute, generations, selection):
    return {
        "state": "retired" if execute else "listed",
        "generation_ids": generations,
        "network_schemas": selection.network_schemas,
        "metadata_generations": selection.metadata,
        "catalog_schemas": selection.catalog_schemas,
        **({"composition_schemas": selection.composition_schemas} if selection.composition_schemas else {}),
        **({"typed_schemas": list(selection.typed_schemas)} if selection.typed_schemas else {}),
        **({"bootstrap_schemas": list(selection.bootstrap_schemas)} if selection.bootstrap_schemas else {}),
        **(
            {"native_provider_schemas": list(selection.native_provider_schemas)}
            if selection.native_provider_schemas
            else {}
        ),
        **({"fhir_capture_schemas": list(selection.fhir_capture_schemas)} if selection.fhir_capture_schemas else {}),
    }


@dataclass(frozen=True)
class _RetirementTargets:
    """Resolved generation schemas and dependent artifacts for one retirement batch."""

    networks: list
    catalogs: list
    candidates: list
    manifests: list
    metadata: list
    network_schemas: list
    catalog_schemas: list
    composition_schemas: list
    typed_schemas: list
    bootstrap_schemas: list
    native_provider_schemas: list
    fhir_capture_schemas: list
    schemas: list


async def _retirement_targets(connection, control, schema, generations, expected_head, *, grant_capture_schemas=None):
    networks, catalogs = await _selection(connection, control, generations, expected_head)
    candidates = [network["candidate_id"] for network in networks]
    manifests = [network["manifest_sha256"] for network in networks]
    metadata = [catalog["metadata_generation"] for catalog in catalogs]
    network_schemas = [network["schema_name"] for network in networks]
    catalog_schemas = [catalog["schema_name"] for catalog in catalogs]
    composition_schemas = _composition_schemas(networks)
    (
        typed_schemas,
        bootstrap_schemas,
        native_provider_schemas,
        fhir_capture_schemas,
    ) = await _retirable_dependency_schemas(
        connection,
        control,
        schema,
        set(candidates),
        set(generations),
        metadata,
        grant_capture_schemas=grant_capture_schemas,
    )
    schemas = (
        network_schemas
        + catalog_schemas
        + composition_schemas
        + typed_schemas
        + bootstrap_schemas
        + native_provider_schemas
        + fhir_capture_schemas
    )
    return _RetirementTargets(
        networks=networks,
        catalogs=catalogs,
        candidates=candidates,
        manifests=manifests,
        metadata=metadata,
        network_schemas=network_schemas,
        catalog_schemas=catalog_schemas,
        composition_schemas=composition_schemas,
        typed_schemas=typed_schemas,
        bootstrap_schemas=bootstrap_schemas,
        native_provider_schemas=native_provider_schemas,
        fhir_capture_schemas=fhir_capture_schemas,
        schemas=schemas,
    )


@dataclass(frozen=True)
class _RetirementPlan:
    """Validated target batch carried across visibility withdrawal and physical drop phases."""

    control: str
    schema: str
    generations: list
    selection: _RetirementTargets
    relations: set


@dataclass(frozen=True)
class _WithdrawnVisibility:
    """Committed Phase 1 withdrawal receipt used to gate pre-withdrawal snapshots or restore on abort."""

    withdraw_xid: str
    versions: list
    manifests: list
    catalogs: list
    withdraw_committed_at: object = None


@asynccontextmanager
async def _catalog_advisory_lock(connection, schema):
    """Serialize retirement against catalog builds across both visibility withdrawal and physical drop."""
    lock_key = "registry-fhir-catalog:" + schema
    _require(
        await connection.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock_key),
        "catalog_build_active",
    )
    try:
        yield
    finally:
        if not connection.is_closed():
            await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", lock_key)


async def _verify_plan_invariants(connection, plan, expected_versions):
    """Re-verify control versions, storage relations, consumers, generic bindings, and preparations."""
    selection = plan.selection
    _require(await _control_versions(connection, plan.control) == expected_versions, "controls_changed")
    _require(await _target_relations(connection, selection.schemas) == plan.relations, "storage_changed")
    await _require_consumers(
        connection, plan.control, plan.generations, selection.candidates, selection.manifests, selection.metadata
    )
    if selection.fhir_capture_schemas:
        protected_bindings = await _approved_generic_capture_schemas(connection, plan.control, selection.candidates)
        _require(not set(selection.fhir_capture_schemas).intersection(protected_bindings), "capture_binding_referenced")
    return await _preparations(connection, plan.schema, selection.networks, selection.catalogs, selection.schemas)


async def _prepare_retirement_plan(connection, control, schema, generations, expected_head, grant_capture_schemas):
    """Build and verify the read-only retirement plan inside the caller's transaction."""
    versions = await _control_versions(connection, control)
    selection = await _retirement_targets(
        connection,
        control,
        schema,
        generations,
        expected_head,
        grant_capture_schemas=grant_capture_schemas,
    )
    _require(schema not in selection.schemas, "schema_invalid")
    relations = await _target_relations(connection, selection.schemas)
    await _walk_references(
        connection,
        relations,
        schema,
        retiring_candidates=set(selection.candidates),
        retiring_generations=set(generations),
    )
    await _require_catalog_sources(connection, control, selection.metadata, generations, selection.schemas)
    return _RetirementPlan(control, schema, generations, selection, relations), versions


async def _withdraw_retiring_visibility(connection, plan, versions):
    """Phase 1: hide retiring generations and catalogs under SHARE ROW EXCLUSIVE so no new reader can pin them."""
    selection = plan.selection
    await _lock_controls(connection, plan.control)
    await _verify_plan_invariants(connection, plan, versions)
    await _require_no_external_partitions(connection, selection.schemas)
    await _require_no_target_locks(connection, plan.relations)
    await _require_no_legacy_readers(connection, plan.control, check_catalogs=bool(selection.metadata))
    prior_manifests = await connection.fetch(
        f"SELECT candidate_id,eligible FROM {plan.control}.network_serving_manifest WHERE candidate_id=ANY($1::uuid[])",
        selection.candidates,
    )
    prior_catalogs = (
        await connection.fetch(
            f"SELECT metadata_generation,published_at FROM {plan.control}.registry_fhir_catalog_snapshot "
            "WHERE metadata_generation=ANY($1::text[])",
            selection.metadata,
        )
        if selection.metadata
        else []
    )
    manifest_xids = await connection.fetch(
        f"UPDATE {plan.control}.network_serving_manifest SET eligible=false "
        "WHERE candidate_id=ANY($1::uuid[]) RETURNING xmin::text AS xid",
        selection.candidates,
    )
    _require(bool(manifest_xids), "target_unavailable")
    if selection.metadata:
        await connection.execute(
            f"UPDATE {plan.control}.registry_fhir_catalog_snapshot "
            "SET published_at=NULL,"
            "accounting_json=jsonb_set("
            "coalesce(accounting_json,'{}'::jsonb),"
            "'{retirement_withdrawn_published_at}',"
            "to_jsonb(published_at)) "
            "WHERE metadata_generation=ANY($1::text[]) AND published_at IS NOT NULL",
            selection.metadata,
        )
    withdrawn_versions = await _control_versions(connection, plan.control)
    return _WithdrawnVisibility(manifest_xids[0]["xid"], withdrawn_versions, prior_manifests, prior_catalogs)


async def _restore_withdrawn_visibility(connection, control, withdrawn):
    """Restore manifest eligibility and catalog publication timestamps if Phase 2 aborts before physical drop."""
    if connection.is_closed():
        return
    async with connection.transaction(isolation="read_committed"):
        for manifest_row in withdrawn.manifests:
            await connection.execute(
                f"UPDATE {control}.network_serving_manifest SET eligible=$2 WHERE candidate_id=$1",
                manifest_row["candidate_id"],
                manifest_row["eligible"],
            )
        for catalog_row in withdrawn.catalogs:
            if catalog_row["published_at"] is None:
                continue
            await connection.execute(
                f"UPDATE {control}.registry_fhir_catalog_snapshot "
                "SET published_at=$2,"
                "accounting_json=coalesce(accounting_json,'{}'::jsonb)-'retirement_withdrawn_published_at' "
                "WHERE metadata_generation=$1",
                catalog_row["metadata_generation"],
                catalog_row["published_at"],
            )


async def _drain_withdrawn_readers(connection, plan, withdrawn, drain_timeout_seconds):
    """Wait outside any transaction for pre-withdrawal snapshots and target locks to clear before Phase 2."""
    deadline = time.monotonic() + drain_timeout_seconds
    while True:
        has_snapshot = await _has_pre_withdrawal_snapshots(
            connection,
            withdrawn.withdraw_xid,
            plan.selection.schemas,
            control_schema=plan.schema,
            withdraw_committed_at=withdrawn.withdraw_committed_at,
        )
        has_target_lock = await _has_target_locks(connection, plan.relations)
        if not has_snapshot and not has_target_lock:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        await asyncio.sleep(min(_DRAIN_POLL_SECONDS, remaining))


async def _finalize_withdrawn_retirement(connection, plan, withdrawn):
    """Phase 2: after pre-withdrawal readers have drained, drop withdrawn storage under a bounded lock timeout."""
    selection = plan.selection
    async with connection.transaction(isolation="read_committed"):
        await _lock_controls(connection, plan.control)
        preparation_ids = await _verify_plan_invariants(connection, plan, withdrawn.versions)
        await _require_no_legacy_readers(connection, plan.control, check_catalogs=bool(selection.metadata))
        await _require_no_pre_withdrawal_snapshots(
            connection,
            withdrawn.withdraw_xid,
            selection.schemas,
            control_schema=plan.schema,
            withdraw_committed_at=withdrawn.withdraw_committed_at,
        )
        await _require_no_target_locks(connection, plan.relations)
        await _set_local_lock_timeout_ms(connection, _DROP_LOCK_TIMEOUT_MS)
        await _retire(connection, plan.control, preparation_ids, selection, plan.relations)


async def _execute_retirement(
    connection, control, schema, generations, expected_head, grant_capture_schemas, *, drain_timeout_seconds=0.0
):
    """Run lock-free two-phase retirement with automatic visibility restore if physical drop defers or fails."""
    async with _catalog_advisory_lock(connection, schema):
        async with connection.transaction(isolation="read_committed"):
            plan, versions = await _prepare_retirement_plan(
                connection, control, schema, generations, expected_head, grant_capture_schemas
            )
            withdrawn = await _withdraw_retiring_visibility(connection, plan, versions)
        try:
            withdraw_committed_at = await connection.fetchval("SELECT clock_timestamp()")
            withdrawn = replace(withdrawn, withdraw_committed_at=withdraw_committed_at)
            if drain_timeout_seconds > 0:
                await _drain_withdrawn_readers(connection, plan, withdrawn, drain_timeout_seconds)
            await _finalize_withdrawn_retirement(connection, plan, withdrawn)
        except BaseException:
            await _restore_withdrawn_visibility(connection, control, withdrawn)
            raise
        return plan.selection


async def select_retirable_network_generations(connection, *, keep_recent=2, control_schema=None):
    """Return (expected_head, generation_ids) older than the newest keep_recent published generations."""
    _require(not connection.is_in_transaction(), "invalid_call")
    _require(type(keep_recent) is int and 1 <= keep_recent < 1000, "keep_recent_invalid")
    schema = registry_schema() if control_schema is None else control_schema
    control = storage_identifier(schema)
    head = await connection.fetchval(f"SELECT generation_id FROM {control}.network_serving_control WHERE id=1")
    _require(type(head) is int and 0 < head < 2**63, "head_changed")
    rows = await connection.fetch(
        f"""SELECT m.generation_id
        FROM {control}.network_serving_manifest m
        JOIN {control}.network_membership_candidate c USING(candidate_id)
        WHERE c.state='published' AND m.generation_id<=$1
        ORDER BY m.generation_id DESC""",
        head,
    )
    published_ids = [row["generation_id"] for row in rows]
    _require(head in published_ids, "head_changed")
    kept_ids = set(published_ids[:keep_recent])
    return head, sorted(generation for generation in published_ids if generation < head and generation not in kept_ids)


async def retire_superseded_network_generations(
    connection,
    *,
    keep_recent=2,
    control_schema=None,
    execute=False,
    standing_grants=None,
    drain_timeout_seconds=0.0,
):
    """List or retire published generations outside the newest keep_recent window."""
    _require(type(execute) is bool, "invalid_call")
    expected_head, generation_ids = await select_retirable_network_generations(
        connection, keep_recent=keep_recent, control_schema=control_schema
    )
    if not generation_ids:
        return {
            "state": "noop",
            "expected_head": expected_head,
            "keep_recent": keep_recent,
            "generation_ids": [],
            "network_schemas": [],
            "metadata_generations": [],
            "catalog_schemas": [],
        }
    return await retire_network_generations(
        connection,
        generation_ids=generation_ids,
        expected_head=expected_head,
        control_schema=control_schema,
        execute=execute,
        standing_grants=standing_grants,
        drain_timeout_seconds=drain_timeout_seconds,
    )


async def retire_network_generations(
    connection,
    *,
    generation_ids,
    expected_head,
    control_schema=None,
    execute=False,
    standing_grants=None,
    drain_timeout_seconds=0.0,
):
    """List or atomically retire an explicit older batch. The administrative caller owns authorization."""
    _require(
        not connection.is_in_transaction()
        and type(execute) is bool
        and type(drain_timeout_seconds) in (int, float)
        and math.isfinite(drain_timeout_seconds)
        and 0 <= drain_timeout_seconds <= 3600,
        "invalid_call",
    )
    _require(type(expected_head) is int and 0 < expected_head < 2**63, "head_invalid")
    _require(
        type(generation_ids) in (tuple, list)
        and bool(generation_ids)
        and all(type(generation) is int and 0 < generation < expected_head for generation in generation_ids)
        and len(set(generation_ids)) == len(generation_ids),
        "selection_invalid",
    )
    grant_capture_schemas = _standing_grant_capture_schemas(standing_grants)
    generations = sorted(generation_ids)
    schema = registry_schema() if control_schema is None else control_schema
    control = storage_identifier(schema)
    try:
        if execute:
            selection = await _execute_retirement(
                connection,
                control,
                schema,
                generations,
                expected_head,
                grant_capture_schemas,
                drain_timeout_seconds=float(drain_timeout_seconds),
            )
        else:
            async with connection.transaction(isolation="read_committed"):
                plan, versions = await _prepare_retirement_plan(
                    connection, control, schema, generations, expected_head, grant_capture_schemas
                )
                await _verify_plan_invariants(connection, plan, versions)
                selection = plan.selection
    except asyncpg.LockNotAvailableError as error:
        raise NetworkGenerationRetirementError("network_retirement_pin_or_writer_active") from error
    return _retirement_report(execute, generations, selection)


async def _main(arguments):
    from db.connection import db

    await db.connect()
    try:
        async with db.acquire_driver() as connection:
            if arguments.keep_recent is not None:
                report = await retire_superseded_network_generations(
                    connection,
                    keep_recent=arguments.keep_recent,
                    execute=arguments.execute,
                    drain_timeout_seconds=arguments.drain_seconds,
                )
            else:
                report = await retire_network_generations(
                    connection,
                    generation_ids=arguments.generation,
                    expected_head=arguments.expected_head,
                    execute=arguments.execute,
                    drain_timeout_seconds=arguments.drain_seconds,
                )
    finally:
        await db.disconnect()
    print(json.dumps(report, sort_keys=True))


def main(argv=None):
    """Run the explicit retirement command against the configured registry."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generation", type=int, action="append", help="older generation ID; repeat for each target")
    parser.add_argument("--expected-head", type=int)
    parser.add_argument(
        "--keep-recent", type=int, help="automatically select published generations older than the newest K"
    )
    parser.add_argument(
        "--drain-seconds",
        type=float,
        default=0.0,
        help="seconds to wait outside locks for in-flight pre-withdrawal readers before Phase 2 drop",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="withdraw publication visibility, then drop storage for all selected generations (safe to retry)",
    )
    arguments = parser.parse_args(argv)
    if not math.isfinite(arguments.drain_seconds) or not 0 <= arguments.drain_seconds <= 3600:
        parser.error("--drain-seconds must be between 0 and 3600")
    if arguments.keep_recent is not None:
        if arguments.generation is not None or arguments.expected_head is not None:
            parser.error("--keep-recent cannot be combined with --generation or --expected-head")
    elif not arguments.generation or arguments.expected_head is None:
        parser.error("provide either --keep-recent or both --generation and --expected-head")
    asyncio.run(_main(arguments))


if __name__ == "__main__":
    main()
