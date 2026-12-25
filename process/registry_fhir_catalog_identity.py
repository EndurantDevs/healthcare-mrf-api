# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Set-based enduring network allocation from exact source Organization identities."""

import json
import re
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID, uuid4, uuid5

from db.plan_release_storage import storage_identifier

_IDENTITY_STAGE = ContextVar("fhir_catalog_identity_stage", default=None)

_ALLOCATION_DOMAIN = UUID("f2e18149-9c63-54e9-997d-cef910be6311")
ALIAS_SCOPE = "fhir-catalog/v1"
MAX_ROWS = 1000
MAX_BYTES = 8 * 1024 * 1024
_IDENTITY_COLUMNS = (
    "ordinal",
    "organization_id",
    "endpoint_id",
    "source_aliases",
    "evidence_id",
    "legacy_uuid",
    "legacy_scope",
    "allocation_key",
)


@dataclass(frozen=True)
class FHIRNetworkIdentityInput:
    organization_id: str
    endpoint_id: str
    source_aliases: tuple[str, ...]
    evidence_id: str
    legacy_uuid: str | None = None
    legacy_scope: str | None = None


def _validate_identity_source_aliases(source_aliases):
    """Require bounded, unique, sorted source aliases before preparing identity rows."""
    if type(source_aliases) is not tuple or not 1 <= len(source_aliases) <= 100:
        raise ValueError("registry_fhir_catalog_identity_aliases_invalid")
    if tuple(sorted(set(source_aliases))) != source_aliases or any(
        type(identifier) is not str
        or not identifier
        or identifier.strip() != identifier
        or len(identifier.encode()) > 128
        for identifier in source_aliases
    ):
        raise ValueError("registry_fhir_catalog_identity_aliases_invalid")


def _allocation_key(network_identity, identity_kind):
    """Preserve Organization identities and give plan tiers a separate allocation domain."""
    allocation_parts = [network_identity.endpoint_id, network_identity.organization_id]
    if identity_kind == "plan_tier":
        allocation_parts.insert(1, "uhc_plan_tier_v1")
    return uuid5(_ALLOCATION_DOMAIN, json.dumps(allocation_parts, separators=(",", ":")))


def _prepared(identity_inputs, *, identity_kind="organization"):
    """Validate identity inputs and prepare their bounded COPY records without database writes."""
    if (
        identity_kind not in {"organization", "plan_tier"}
        or type(identity_inputs) is not tuple
        or not 0 < len(identity_inputs) <= MAX_ROWS
    ):
        raise ValueError("registry_fhir_catalog_identity_bounds")
    identity_rows = []
    for ordinal, network_identity in enumerate(identity_inputs):
        if (
            type(network_identity) is not FHIRNetworkIdentityInput
            or type(network_identity.organization_id) is not str
            or re.fullmatch(r"[A-Za-z0-9.-]{1,64}", network_identity.organization_id) is None
        ):
            raise ValueError("registry_fhir_catalog_identity_invalid")
        for identifier, maximum in ((network_identity.endpoint_id, 64), (network_identity.evidence_id, 512)):
            if (
                type(identifier) is not str
                or not identifier
                or identifier.strip() != identifier
                or len(identifier.encode()) > maximum
            ):
                raise ValueError("registry_fhir_catalog_identity_invalid")
        _validate_identity_source_aliases(network_identity.source_aliases)
        legacy = None if network_identity.legacy_uuid is None else UUID(network_identity.legacy_uuid)
        if identity_kind == "plan_tier" and (
            legacy is not None or re.fullmatch(r"[0-9a-f]{64}", network_identity.organization_id) is None
        ):
            raise ValueError("registry_fhir_catalog_identity_invalid")
        if legacy is not None and (not legacy.int or str(legacy) != network_identity.legacy_uuid):
            raise ValueError("registry_fhir_catalog_identity_legacy_invalid")
        if (
            (legacy is None) != (network_identity.legacy_scope is None)
            or network_identity.legacy_scope is not None
            and (
                type(network_identity.legacy_scope) is not str
                or not network_identity.legacy_scope
                or len(network_identity.legacy_scope.encode()) > 512
            )
        ):
            raise ValueError("registry_fhir_catalog_identity_legacy_invalid")
        allocation = _allocation_key(network_identity, identity_kind)
        identity_rows.append(
            (
                ordinal,
                network_identity.organization_id,
                network_identity.endpoint_id,
                network_identity.source_aliases,
                network_identity.evidence_id,
                legacy,
                network_identity.legacy_scope,
                allocation,
            )
        )
    if len(json.dumps(identity_rows, default=str).encode()) > MAX_BYTES:
        raise ValueError("registry_fhir_catalog_identity_bounds")
    return identity_rows


# OFFSET 0 keeps each lookup on the full alias key even with stale registry statistics.
_RESOLVE_SQL = """WITH enduring AS (
  SELECT s.ordinal,a.network_id FROM {stage} s
  CROSS JOIN LATERAL (VALUES ($3,s.organization_id,$2),
    ('legacy_fhir_uuid',s.legacy_uuid::text,s.legacy_scope)) k(alias_type,alias_value,scope_key)
  CROSS JOIN LATERAL (SELECT network_id FROM {control}.network_registry_alias
    WHERE source_system='fhir' AND source_id=ANY(s.source_aliases)
      AND alias_type=k.alias_type AND alias_value=k.alias_value AND scope_key=k.scope_key OFFSET 0) a
  WHERE k.alias_value IS NOT NULL
  UNION
  SELECT s.ordinal,i.network_id FROM {stage} s JOIN {control}.network_registry_identity i USING(allocation_key)
), enduring_summary AS (
  SELECT ordinal,min(network_id) AS network_id,count(DISTINCT network_id)>1 AS conflict
  FROM enduring GROUP BY ordinal
), manual_matches AS (
  SELECT s.ordinal,(b.record_json->>'network_id')::integer AS network_id,
    (b.record_json->>'archived')::boolean AS archived,b.custom_revision,
    max(b.custom_revision) OVER(PARTITION BY s.ordinal) AS latest
  FROM {stage} s
  JOIN {control}.registry_approved_record b ON b.approved_revision=$1 AND b.record_kind='network_binding'
    AND b.record_json->>'source_system'='fhir' AND b.record_json->>'source_id'=ANY(s.source_aliases)
    AND b.record_json->>'source_key'=CASE WHEN $3='fhir_plan_tier' THEN 'UHCPlanTier/' ELSE '' END||s.organization_id
    AND jsonb_typeof(b.record_json->'archived')='boolean'
), manual_latest AS (
  SELECT ordinal,min(network_id) AS network_id,bool_or(archived) AS archived,
    count(DISTINCT (network_id,archived))>1 AS conflict
  FROM manual_matches WHERE custom_revision=latest GROUP BY ordinal
), manual_active AS (
  SELECT ordinal,network_id,conflict FROM manual_latest WHERE conflict OR NOT archived
), reviewed_remap AS (
  SELECT e.ordinal FROM enduring_summary e
  JOIN manual_active m ON m.ordinal=e.ordinal
  WHERE NOT e.conflict AND NOT m.conflict AND e.network_id<>m.network_id
    AND EXISTS(SELECT FROM {control}.registry_approved_record incumbent
      WHERE incumbent.approved_revision=$1 AND incumbent.record_kind='network'
        AND incumbent.record_key=e.network_id::text
        AND incumbent.record_json->>'network_id'=incumbent.record_key
        AND incumbent.record_json->'archived'='true'::jsonb)
    AND EXISTS(SELECT FROM {control}.registry_approved_record target
      WHERE target.approved_revision=$1 AND target.record_kind='network'
        AND target.record_key=m.network_id::text
        AND target.record_json->>'network_id'=target.record_key
        AND target.record_json->'archived'='false'::jsonb)
), resolved AS (
  SELECT COALESCE(e.ordinal,m.ordinal) AS ordinal,
    CASE WHEN r.ordinal IS NOT NULL THEN e.network_id
      ELSE LEAST(e.network_id,m.network_id) END AS network_id,
    CASE WHEN r.ordinal IS NOT NULL THEN false
      ELSE coalesce(e.conflict,false) OR coalesce(m.conflict,false)
        OR (e.network_id IS NOT NULL AND m.network_id IS NOT NULL AND e.network_id<>m.network_id) END AS conflict
  FROM enduring_summary e
  FULL JOIN manual_active m ON m.ordinal=e.ordinal
  LEFT JOIN reviewed_remap r ON r.ordinal=COALESCE(e.ordinal,m.ordinal)
) UPDATE {stage} s SET network_id=r.network_id,conflict=r.conflict FROM resolved r WHERE r.ordinal=s.ordinal"""


_IDENTITY_STAGE_DDL = (
    "CREATE TEMP TABLE {stage}("
    "ordinal integer PRIMARY KEY,organization_id text NOT NULL,endpoint_id text NOT NULL,"
    "source_aliases text[] NOT NULL,evidence_id text NOT NULL,legacy_uuid uuid,legacy_scope text,"
    "allocation_key uuid NOT NULL,network_id integer,conflict boolean NOT NULL DEFAULT false) ON COMMIT DROP"
)


@asynccontextmanager
async def fhir_catalog_identity_stage(connection):
    """Create one reusable pg_temp identity stage table for the active transaction."""
    if not connection.is_in_transaction():
        raise ValueError("registry_fhir_catalog_identity_transaction_required")
    if _shared_identity_stage(connection) is not None:
        yield
        return
    name = "fhir_catalog_identity_" + uuid4().hex
    stage = "pg_temp." + storage_identifier(name)
    await connection.execute(_IDENTITY_STAGE_DDL.format(stage=stage))
    scope_by_field = {"connection": connection, "name": name, "stage": stage}
    token = _IDENTITY_STAGE.set(scope_by_field)
    has_failed = False
    try:
        yield
    except BaseException:
        has_failed = True
        raise
    finally:
        _IDENTITY_STAGE.reset(token)
        scope_by_field.clear()
        if connection.is_in_transaction():
            if has_failed:
                with suppress(Exception):
                    await connection.execute(f"DROP TABLE IF EXISTS {stage}")
            else:
                await connection.execute(f"DROP TABLE IF EXISTS {stage}")


def _shared_identity_stage(connection):
    scope = _IDENTITY_STAGE.get()
    if scope and scope["connection"] is connection:
        return scope["name"], scope["stage"]
    return None


async def allocate_fhir_catalog_network_ids(
    connection, rows, *, approved_revision, control_schema, identity_kind="organization"
):
    """COPY once, resolve aliases together, allocate only missing keys, append exact aliases."""
    if not connection.is_in_transaction() or type(approved_revision) is not int or approved_revision < 0:
        raise ValueError("registry_fhir_catalog_identity_transaction_required")
    identity_rows = _prepared(rows, identity_kind=identity_kind)
    control = storage_identifier(control_schema)
    stage, is_owned = await _stage_identity_rows(connection, identity_rows)
    alias_type = "fhir_plan_tier" if identity_kind == "plan_tier" else "fhir_organization"
    await connection.execute(
        _RESOLVE_SQL.format(stage=stage, control=control), approved_revision, ALIAS_SCOPE, alias_type
    )
    created = await _allocate_missing(connection, stage, control)
    await _append_aliases(connection, stage, control, alias_type)
    resolved_identities = await connection.fetch(
        f"SELECT organization_id,network_id,conflict FROM {stage} ORDER BY ordinal"
    )
    if is_owned:
        await connection.execute(f"DROP TABLE {stage}")
    return {
        "created_networks": created,
        "rows": tuple(dict(resolved_identity) for resolved_identity in resolved_identities),
    }


async def _stage_identity_rows(connection, identity_rows):
    shared = _shared_identity_stage(connection)
    if shared is not None:
        name, stage = shared
        await connection.execute(f"TRUNCATE {stage}")
        is_owned = False
    else:
        name = "fhir_catalog_identity_" + uuid4().hex
        stage = "pg_temp." + storage_identifier(name)
        await connection.execute(_IDENTITY_STAGE_DDL.format(stage=stage))
        is_owned = True
    await connection.copy_records_to_table(
        name,
        schema_name="pg_temp",
        records=identity_rows,
        columns=_IDENTITY_COLUMNS,
    )
    return stage, is_owned


async def resolve_fhir_catalog_network_ids(
    connection, rows, *, approved_revision, control_schema, identity_kind="organization"
):
    """Resolve existing identities with TEMP-only writes; expose missing and conflicting rows."""
    if not connection.is_in_transaction() or type(approved_revision) is not int or approved_revision < 0:
        raise ValueError("registry_fhir_catalog_identity_transaction_required")
    identity_rows = _prepared(rows, identity_kind=identity_kind)
    control = storage_identifier(control_schema)
    async with connection.transaction():
        stage, is_owned = await _stage_identity_rows(connection, identity_rows)
        await connection.execute(
            _RESOLVE_SQL.format(stage=stage, control=control),
            approved_revision,
            ALIAS_SCOPE,
            "fhir_plan_tier" if identity_kind == "plan_tier" else "fhir_organization",
        )
        resolved_identities = await connection.fetch(
            f"SELECT organization_id,network_id,conflict FROM {stage} ORDER BY ordinal"
        )
        if is_owned:
            await connection.execute(f"DROP TABLE {stage}")
    return tuple(dict(resolved_identity) for resolved_identity in resolved_identities)


async def _allocate_missing(connection, stage, control):
    created = await connection.fetchval(f"""WITH inserted AS (
      INSERT INTO {control}.network_registry_identity(allocation_key)
      SELECT DISTINCT allocation_key FROM {stage} WHERE network_id IS NULL AND NOT conflict
      ON CONFLICT(allocation_key) DO NOTHING RETURNING network_id)
      SELECT count(*) FROM inserted""")
    await connection.execute(f"""UPDATE {stage} s SET network_id=i.network_id
      FROM {control}.network_registry_identity i WHERE s.network_id IS NULL AND NOT s.conflict
      AND i.allocation_key=s.allocation_key""")
    return created


async def _append_aliases(connection, stage, control, alias_type):
    await connection.execute(
        f"""INSERT INTO {control}.network_registry_alias
      (source_system,source_id,alias_type,alias_value,scope_key,network_id,evidence_id)
      SELECT DISTINCT 'fhir',alias,$2,s.organization_id,$1,s.network_id,s.evidence_id
      FROM {stage} s CROSS JOIN LATERAL unnest(s.source_aliases) alias
      WHERE s.network_id IS NOT NULL AND NOT s.conflict
      ON CONFLICT(source_system,source_id,alias_type,alias_value,scope_key) DO NOTHING""",
        ALIAS_SCOPE,
        alias_type,
    )
    invalid = await connection.fetchval(
        f"""SELECT EXISTS(SELECT FROM {stage} s
      CROSS JOIN LATERAL unnest(s.source_aliases) alias_name
      WHERE NOT s.conflict AND (SELECT a.network_id FROM {control}.network_registry_alias a
        WHERE a.source_system='fhir' AND a.source_id=alias_name AND a.alias_type=$2
          AND a.alias_value=s.organization_id AND a.scope_key=$1) IS DISTINCT FROM s.network_id)""",
        ALIAS_SCOPE,
        alias_type,
    )
    if invalid:
        raise ValueError("registry_fhir_catalog_identity_conflict")
