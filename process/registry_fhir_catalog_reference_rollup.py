# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Aggregate normalized provider reference facts in bounded native SQL pages."""

import json
import re
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from uuid import uuid4

import asyncpg

from process.registry_fhir_catalog_extraction import (
    DEFAULT_BYTES,
    MAX_BYTES,
    FHIRCatalogPlanTierEdge,
    FHIRCatalogReferenceEdge,
    fhir_catalog_resource_relation,
    fhir_catalog_text,
    fhir_network_reference_target,
    fhir_source_uri,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

RESOURCE_TYPES = ("OrganizationAffiliation", "PractitionerRole")
MAX_SOURCE_ROWS = 5000
MAX_PAGE_REFERENCES = 100_000
MAX_MEMORY_DISTINCT_REFERENCES = 200_000
MAX_OUTPUT_ROWS = 1000
_FLUSH_CHUNK_ROWS = 10_000
_COLUMNS = """resource_type varchar(64) COLLATE "C" NOT NULL,
reference_key text COLLATE "C" NOT NULL,network_ref text,
resource_id varchar(256) COLLATE "C" NOT NULL,payload_hash varchar(64) NOT NULL,reference_ordinal integer NOT NULL,
 reference_rows bigint NOT NULL"""
_STAGE_COLUMNS = f"""{_COLUMNS},PRIMARY KEY(resource_type,reference_key),
UNIQUE(resource_type,resource_id,reference_ordinal)"""


class FHIRCatalogReferenceRollupError(ValueError):
    """Reject a malformed source page without replacing last-good metadata."""


@dataclass(frozen=True)
class FHIRCatalogReferenceAccounting:
    source_rows: int
    reference_rows: int
    distinct_references: int
    source_without_references: int
    source_bytes: int
    resource_counts: dict[str, int]


@dataclass(frozen=True)
class FHIRCatalogReferenceRollup:
    edge: FHIRCatalogReferenceEdge
    reference_rows: int
    reference_ordinal: int


@dataclass
class FHIRCatalogReferenceWorkspace:
    connection: object
    table_name: str
    active: bool = True


@asynccontextmanager
async def fhir_catalog_reference_workspace(connection):
    """Create session-local staging before the caller opens its readonly snapshot."""
    if connection.is_in_transaction():
        _fail("workspace_transaction")
    name = "fhir_catalog_refs_" + uuid4().hex
    workspace = None
    try:
        await connection.execute(_create_stage(name, "PRESERVE ROWS"))
        workspace = FHIRCatalogReferenceWorkspace(connection, name)
        yield workspace
    finally:
        if workspace is not None:
            workspace.active = False
        await drain_operation(_drop_stage(connection, name), preserve_cancellation=False)


def _fail(reason="invalid"):
    raise FHIRCatalogReferenceRollupError("registry_fhir_catalog_reference_" + reason)


def _identifier(value):
    if type(value) is not str or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", value) is None:
        _fail()
    return '"' + value + '"'


def _pages_table(table_name):
    # Partial counts spill here only when distinct references exceed MAX_MEMORY_DISTINCT_REFERENCES, then fold once:
    # upserting hot keys page by page inside one snapshot transaction leaves dead versions every later page walks.
    return table_name + "_pages"


def _create_stage(table_name, on_commit):
    return ";".join(
        f"CREATE TEMP TABLE {_identifier(name)} ({columns}) ON COMMIT {on_commit}"
        for name, columns in ((table_name, _STAGE_COLUMNS), (_pages_table(table_name), _COLUMNS))
    )


_PAGE_SQL = """WITH page AS (
 SELECT resource_type,resource_id,payload_hash,payload_json,
 octet_length(payload_json::text)+128 AS source_bytes
 FROM {resources}
 WHERE dataset_id=$1 AND resource_type=ANY($2::text[])
   AND (resource_type COLLATE "C",resource_id COLLATE "C")>($3::text COLLATE "C",$4::text COLLATE "C")
 ORDER BY resource_type COLLATE "C",resource_id COLLATE "C" LIMIT $5
), sized AS (
 SELECT *,sum(source_bytes) OVER(ORDER BY resource_type COLLATE "C",resource_id COLLATE "C") AS page_bytes,
 row_number() OVER(ORDER BY resource_type COLLATE "C",resource_id COLLATE "C") AS ordinal FROM page
), selected AS MATERIALIZED (
 SELECT resource_type,resource_id,payload_hash,parsed.payload->'network_refs' AS raw_refs,
 CASE WHEN jsonb_typeof(parsed.payload->'network_refs')='array'
   THEN jsonb_array_length(parsed.payload->'network_refs') ELSE 0 END AS raw_ref_count,
 CASE WHEN $8::boolean AND (parsed.payload->>'network_key_id' IS NOT NULL OR parsed.payload->>'network_tier' IS NOT NULL)
 THEN (CASE WHEN jsonb_typeof(parsed.payload->'network_refs')='array' THEN parsed.payload->'network_refs' ELSE '[]'::jsonb END)
 ||jsonb_build_array(jsonb_build_object(
   'kind','uhc_plan_tier_v1','plan_scope',parsed.payload->'plan_scope',
   'network_tier',parsed.payload->'network_tier','network_key_id',parsed.payload->'network_key_id',
   'insurance_plan_refs',parsed.payload->'insurance_plan_refs'))
 ELSE parsed.payload->'network_refs' END AS refs,
 jsonb_typeof(parsed.payload) AS payload_kind,source_bytes,page_bytes,ordinal
 FROM sized
 CROSS JOIN LATERAL (SELECT payload_json::jsonb AS payload OFFSET 0) parsed
 WHERE ordinal=1 OR page_bytes<=$6
), accounting AS MATERIALIZED (
 SELECT count(*)::bigint AS source_rows,coalesce(sum(source_bytes),0)::bigint AS source_bytes,
 count(*) FILTER(WHERE refs IS NULL OR refs='null'::jsonb OR refs='[]'::jsonb)::bigint AS without_refs,
 count(*) FILTER(WHERE source_bytes>$6 OR resource_id IS NULL OR octet_length(resource_id) NOT BETWEEN 1 AND 256
   OR btrim(resource_id)='' OR resource_id ~ '[^ -~]' OR position('/' in resource_id)>0
   OR payload_kind IS DISTINCT FROM 'object'
   OR length(payload_hash)<>64 OR payload_hash ~ '[^0-9a-f]' OR payload_hash IS NULL
   OR (raw_refs IS NOT NULL AND raw_refs<>'null'::jsonb AND jsonb_typeof(raw_refs)<>'array'))::bigint AS invalid_rows,
 coalesce(sum(CASE WHEN jsonb_typeof(refs)='array' THEN jsonb_array_length(refs) ELSE 0 END),0)::bigint AS reference_rows
 FROM selected
), expanded AS (
 SELECT selected.resource_type,selected.ordinal,selected.raw_ref_count,reference.value AS reference_json,
 reference.ordinality-1 AS reference_ordinal
 FROM selected,accounting CROSS JOIN LATERAL jsonb_array_elements(
   CASE WHEN jsonb_typeof(refs)='array' AND accounting.invalid_rows=0 AND accounting.reference_rows<=$7
     THEN refs ELSE '[]'::jsonb END) WITH ORDINALITY reference(value,ordinality)
), grouped AS MATERIALIZED (
 SELECT resource_type,reference_json::text AS reference_key,count(*)::bigint AS reference_rows,
 min(ordinal*4294967296+reference_ordinal) AS min_pos,
 bool_or(reference_ordinal<raw_ref_count) AS has_raw
 FROM expanded GROUP BY resource_type,reference_json::text
), decoded AS MATERIALIZED (
 SELECT resource_type,reference_key,reference_key::jsonb AS reference_json,reference_rows,min_pos,has_raw
 FROM grouped
), invalid_references AS MATERIALIZED (
 SELECT count(*)::bigint AS invalid FROM decoded
 WHERE jsonb_typeof(reference_json) NOT IN ('string','null','object')
 OR (has_raw AND jsonb_typeof(reference_json) NOT IN ('string','null'))
 OR (jsonb_typeof(reference_json)='object' AND octet_length(reference_key)>2048)
 OR (jsonb_typeof(reference_json)='string' AND
   (octet_length(reference_json#>>'{{}}')>2048 OR (reference_json#>>'{{}}') ~ '[[:cntrl:]]'))
)
SELECT accounting.*,invalid_references.invalid AS invalid_references,
 coalesce((SELECT json_agg(json_build_array(
   d.resource_type,d.reference_key,d.reference_json#>>'{{}}',
   s.resource_id,s.payload_hash,(d.min_pos%4294967296)::integer,d.reference_rows))
   FROM decoded d JOIN selected s ON s.ordinal=d.min_pos/4294967296
   WHERE invalid_references.invalid=0),'[]'::json)::text AS page_refs,
 (SELECT resource_type FROM selected ORDER BY resource_type COLLATE "C" DESC,resource_id COLLATE "C" DESC LIMIT 1) AS last_type,
 (SELECT resource_id FROM selected ORDER BY resource_type COLLATE "C" DESC,resource_id COLLATE "C" DESC LIMIT 1) AS last_id,
 (SELECT coalesce(jsonb_object_agg(resource_type,source_rows),'{{}}'::jsonb)::text FROM
   (SELECT resource_type,count(*)::bigint AS source_rows FROM selected GROUP BY resource_type) groups) AS resource_counts
FROM accounting,invalid_references"""

_INSERT_SQL = """WITH inserted AS (
 INSERT INTO {target}
 (resource_type,reference_key,network_ref,resource_id,payload_hash,reference_ordinal,reference_rows)
 SELECT * FROM unnest(
  $1::varchar(64)[],$2::text[],$3::text[],$4::varchar(256)[],$5::varchar(64)[],$6::integer[],$7::bigint[]
 )
 RETURNING 1
) SELECT count(*)::bigint FROM inserted"""

# One representative per reference: the smallest owner id and ordinal, with counts summed over every page.
_FOLD_SQL = """WITH folded AS (
 INSERT INTO {staging}
 (resource_type,reference_key,network_ref,resource_id,payload_hash,reference_ordinal,reference_rows)
 SELECT DISTINCT ON(resource_type,reference_key) resource_type,reference_key,network_ref,resource_id,payload_hash,
 reference_ordinal,(sum(reference_rows) OVER(PARTITION BY resource_type,reference_key))::bigint
 FROM {pages} ORDER BY resource_type,reference_key,resource_id,reference_ordinal
 RETURNING 1
) SELECT count(*)::bigint FROM folded"""


def _plan_tier_edge(record, source_uri):
    from process.registry_fhir_plan_tier import role_plan_tier

    tier = role_plan_tier(json.loads(record["reference_key"]))
    if tier is None:
        _fail()
    base = _edge({**dict(record), "reference_key": "null", "network_ref": None}, source_uri)
    edge = FHIRCatalogPlanTierEdge(
        **{
            **asdict(base.edge),
            "scope_path": "/plan_tier",
            "resolution_reason": None,
            "plan_resource_id": tier["plan_resource_id"],
        },
        plan_scope=tier["plan_scope"],
        plan_tier=tier,
    )
    return FHIRCatalogReferenceRollup(edge, record["reference_rows"], record["reference_ordinal"])


def _edge(record, source_uri):
    if record.get("reference_key", "").startswith("{"):
        return _plan_tier_edge(record, source_uri)
    network_ref = fhir_catalog_text(record["network_ref"], 2048, strip=False)
    target, reason = fhir_network_reference_target(network_ref, source_uri)
    ordinal = record["reference_ordinal"]
    edge = FHIRCatalogReferenceEdge(
        owner_resource_type=record["resource_type"],
        owner_resource_id=record["resource_id"],
        scope_path="/normalized_aggregate/" + str(ordinal),
        network_ref=network_ref,
        network_resource_id=target,
        resolution_reason=reason,
        plan_resource_id=None,
        plan_name=None,
        plan_aliases=(),
        plan_identifiers=(),
        owner_ref=None,
        administrator_ref=None,
        valid_from=None,
        valid_to=None,
        status=None,
        scope_identifiers=(),
        scope_type_codes=(),
        benefits=(),
        geography=(),
        source_hash=record["payload_hash"],
    )
    return FHIRCatalogReferenceRollup(edge, record["reference_rows"], ordinal)


@dataclass
class FHIRCatalogReferenceStage:
    """A bounded temporary reference summary for an active snapshot."""

    connection: object
    table_name: str
    source_uri: str | None
    accounting: FHIRCatalogReferenceAccounting
    active: bool = True

    async def iter_batches(self, *, page_rows=MAX_OUTPUT_ROWS):
        """Yield bounded genuine representative edges while this stage remains active."""
        if type(page_rows) is not int or not 1 <= page_rows <= MAX_OUTPUT_ROWS:
            _fail()
        cursor = ("", "", -1)
        while True:
            if not self.active or not self.connection.is_in_transaction():
                _fail("stage_closed")
            records = await self.connection.fetch(
                f"SELECT * FROM pg_temp.{_identifier(self.table_name)} "
                'WHERE (resource_type COLLATE "C",resource_id COLLATE "C",reference_ordinal)>'
                '($1::text COLLATE "C",$2::text COLLATE "C",$3::integer) '
                'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",reference_ordinal LIMIT $4',
                *cursor,
                page_rows,
            )
            if not records:
                return
            cursor = (records[-1]["resource_type"], records[-1]["resource_id"], records[-1]["reference_ordinal"])
            yield tuple(_edge(record, self.source_uri) for record in records)


async def _merge_page_references(connection, pages, accumulator, page_refs_json):
    is_spilled = False
    for row in json.loads(page_refs_json):
        key = (row[0], row[1])
        existing = accumulator.get(key)
        if existing is not None:
            existing[6] += row[6]
            continue
        if len(accumulator) >= MAX_MEMORY_DISTINCT_REFERENCES:
            await _flush_accumulator(connection, pages, accumulator)
            is_spilled = True
        accumulator[key] = row
    return is_spilled


async def _flush_accumulator(connection, target, accumulator):
    if not accumulator:
        return 0
    rows = list(accumulator.values())
    accumulator.clear()
    query = _INSERT_SQL.format(target=target)
    inserted = 0
    for start in range(0, len(rows), _FLUSH_CHUNK_ROWS):
        columns = tuple(list(column) for column in zip(*rows[start : start + _FLUSH_CHUNK_ROWS], strict=True))
        inserted += await drain_operation(connection.fetchval(query, *columns), preserve_cancellation=True)
    return inserted


def _shrink_fetch_rows(fetch_rows, report):
    effective_rows = min(fetch_rows, max(1, report["source_rows"]))
    if effective_rows <= 1:
        _fail("expansion_bounds")
    scaled = (effective_rows * MAX_PAGE_REFERENCES) // report["reference_rows"]
    return max(1, min(effective_rows - 1, scaled))


def _next_fetch_rows(fetch_rows, max_page_rows, calm_pages, report, page_bytes):
    source_rows = report["source_rows"]
    if source_rows < fetch_rows and report["source_bytes"] * (source_rows + 1) > page_bytes * source_rows:
        return min(max_page_rows, max(source_rows + 1, (source_rows * 5) // 4 + 4)), 0
    if (
        fetch_rows < max_page_rows
        and source_rows == fetch_rows
        and report["reference_rows"] <= MAX_PAGE_REFERENCES // 2
    ):
        if calm_pages + 1 >= 2:
            return min(max_page_rows, max(fetch_rows + 1, fetch_rows * 2)), 0
        return fetch_rows, calm_pages + 1
    return fetch_rows, 0


async def _fill_stage(connection, resources, table_name, dataset_id, page_rows, page_bytes, *, plan_tiers=False):
    stage = "pg_temp." + _identifier(table_name)
    pages = "pg_temp." + _identifier(_pages_table(table_name))
    query = _PAGE_SQL.format(resources=resources)
    totals_by_kind = {"source_rows": 0, "reference_rows": 0, "without_refs": 0, "source_bytes": 0}
    counts_by_type, cursor = {kind: 0 for kind in RESOURCE_TYPES}, ("", "")
    accumulator, use_fold = {}, False
    fetch_rows, calm_pages = page_rows, 0
    while True:
        report = await drain_operation(
            connection.fetchrow(
                query, dataset_id, RESOURCE_TYPES, *cursor, fetch_rows, page_bytes, MAX_PAGE_REFERENCES, plan_tiers
            ),
            preserve_cancellation=True,
        )
        if report["reference_rows"] > MAX_PAGE_REFERENCES:
            fetch_rows = _shrink_fetch_rows(fetch_rows, report)
            calm_pages = 0
            continue
        if report["source_rows"] == 1 and report["source_bytes"] > page_bytes:
            _fail("source_page_bounds")
        if report["invalid_rows"] or report["invalid_references"]:
            _fail("source_page_invalid")
        page_refs = report.get("page_refs")
        if page_refs is None:
            use_fold = True
        if report["source_rows"] == 0:
            break
        for name in totals_by_kind:
            totals_by_kind[name] += report[name]
        for kind, count in json.loads(report["resource_counts"]).items():
            counts_by_type[kind] += count
        if page_refs not in (None, "[]") and await _merge_page_references(connection, pages, accumulator, page_refs):
            use_fold = True
        cursor = (report["last_type"], report["last_id"])
        fetch_rows, calm_pages = _next_fetch_rows(fetch_rows, page_rows, calm_pages, report, page_bytes)
    if use_fold:
        await _flush_accumulator(connection, pages, accumulator)
        distinct = await drain_operation(
            connection.fetchval(_FOLD_SQL.format(staging=stage, pages=pages)), preserve_cancellation=True
        )
    else:
        distinct = await _flush_accumulator(connection, stage, accumulator)
    return FHIRCatalogReferenceAccounting(
        totals_by_kind["source_rows"],
        totals_by_kind["reference_rows"],
        distinct,
        totals_by_kind["without_refs"],
        totals_by_kind["source_bytes"],
        counts_by_type,
    )


async def _drop_stage(connection, table_name):
    if connection.is_closed():
        return
    try:
        await connection.execute(
            f"DROP TABLE IF EXISTS pg_temp.{_identifier(table_name)},pg_temp.{_identifier(_pages_table(table_name))}"
        )
    except asyncpg.InFailedSQLTransactionError:
        # Creation belongs to the caller's failed transaction; its rollback removes the temp table.
        return


def _validate_reference_page(schema_name, dataset_id, page_rows, page_bytes):
    _identifier(schema_name)
    if not dataset_id or fhir_catalog_text(dataset_id, 128) != dataset_id:
        _fail()
    if type(page_rows) is not int or not 1 <= page_rows <= MAX_SOURCE_ROWS:
        _fail()
    if type(page_bytes) is not int or not 1 <= page_bytes <= MAX_BYTES:
        _fail()


async def _verify_reference_workspace(connection, workspace, *, compact_schema=None):
    if not connection.is_in_transaction():
        _fail("transaction_required")
    if compact_schema is None:
        settings = await connection.fetchrow(
            "SELECT current_setting('transaction_isolation') AS isolation,"
            "current_setting('transaction_read_only') AS read_only"
        )
    else:
        schema_sql = _identifier(compact_schema)
        settings = await connection.fetchrow(
            "SELECT current_setting('transaction_isolation') AS isolation,"
            "current_setting('transaction_read_only') AS read_only,"
            "to_regclass($1)::text IS NOT NULL AS compact_format_present,"
            "to_regclass($2)::text IS NOT NULL AS compact_aliases_present",
            schema_sql + '."provider_directory_payload_format"',
            schema_sql + '."provider_directory_resource_output_aliases"',
        )
    if settings["isolation"] not in {"repeatable read", "serializable"}:
        _fail("transaction_required")
    if workspace is None and settings["read_only"] != "off":
        _fail("workspace_required")
    if workspace is not None:
        if type(workspace) is not FHIRCatalogReferenceWorkspace:
            _fail("workspace_invalid")
        if not workspace.active:
            _fail("workspace_closed")
    return bool(
        compact_schema is not None
        and "compact_format_present" in settings
        and settings["compact_format_present"]
        and settings["compact_aliases_present"]
    )


def _compact_probe_schema(schema_name, resource_relation, plan_tiers):
    if plan_tiers:
        return None
    if resource_relation is None:
        return schema_name
    if (
        type(resource_relation) is dict
        and resource_relation.get("name") == "provider_directory_dataset_resource"
        and type(resource_relation.get("schema")) is str
        and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", resource_relation["schema"]) is not None
    ):
        return resource_relation["schema"]
    return None


def staged_fhir_catalog_references(
    connection,
    *,
    schema_name,
    dataset_id,
    page_rows=MAX_SOURCE_ROWS,
    page_bytes=DEFAULT_BYTES,
    source_uri=None,
    resource_relation=None,
    workspace=None,
):
    """Stage bounded references using the original Organization policy."""
    return _staged_references(
        connection, schema_name, dataset_id, (page_rows, page_bytes), (source_uri, resource_relation, workspace), False
    )


def staged_plan_tier_references(
    connection,
    *,
    schema_name,
    dataset_id,
    page_rows=MAX_SOURCE_ROWS,
    page_bytes=DEFAULT_BYTES,
    source_uri=None,
    resource_relation=None,
    workspace=None,
):
    """Stage bounded references using the typed published policy."""
    return _staged_references(
        connection, schema_name, dataset_id, (page_rows, page_bytes), (source_uri, resource_relation, workspace), True
    )


@asynccontextmanager
async def _staged_references(connection, schema_name, dataset_id, bounds, readers, plan_tiers):
    """Roll up admitted normalized rows in the caller's pinned snapshot, without provider payload transfer."""
    page_rows, page_bytes = bounds
    source_uri, resource_relation, workspace = readers
    _validate_reference_page(schema_name, dataset_id, page_rows, page_bytes)
    compact_schema = _compact_probe_schema(schema_name, resource_relation, plan_tiers)
    has_compact_layout = await _verify_reference_workspace(connection, workspace, compact_schema=compact_schema)
    resources = fhir_catalog_resource_relation(schema_name=schema_name, resource_relation=resource_relation)
    source_uri = fhir_source_uri(source_uri)
    table_name = workspace.table_name if workspace is not None else "fhir_catalog_refs_" + uuid4().hex
    stage = None
    try:
        statement = (
            f"DELETE FROM pg_temp.{_identifier(table_name)};DELETE FROM pg_temp.{_identifier(_pages_table(table_name))}"
            if workspace is not None
            else _create_stage(table_name, "DROP")
        )
        await drain_operation(connection.execute(statement), preserve_cancellation=True)
        accounting = None
        if has_compact_layout:
            from process.registry_fhir_catalog_compact_rollup import try_fill_compact_v2_stage

            accounting = await try_fill_compact_v2_stage(
                connection,
                compact_schema,
                "pg_temp." + _identifier(table_name),
                dataset_id,
                page_bytes=page_bytes,
            )
        if accounting is None:
            accounting = await _fill_stage(
                connection, resources, table_name, dataset_id, page_rows, page_bytes, plan_tiers=plan_tiers
            )
        stage = FHIRCatalogReferenceStage(
            connection,
            table_name,
            source_uri,
            accounting,
        )
        yield stage
    finally:
        if stage is not None:
            stage.active = False
        if workspace is None:
            await drain_operation(_drop_stage(connection, table_name), preserve_cancellation=False)
