# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Create and publish an isolated compact generation in the caller's transaction."""

import hashlib
import json
import os
import re
from collections import Counter
from dataclasses import dataclass
from itertools import batched

from sqlalchemy import text

from api.plan_pricing_projection_contract import FACTOR_CONTRACT, canonical_json, table
from api.plan_pricing_projection_factor_storage import factor_schema
from process.plan_pricing_control_transaction import pricing_driver
from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot
from process.reference_family_archive import model_family_roles

COUNT_FIELDS = (
    "source_code_count",
    "priced_code_count",
    "source_occurrence_count",
    "provider_factor_count",
    "provider_set_count",
    "factor_edge_count",
    "provider_cell_count",
    "provider_fragment_byte_count",
    "provider_state_count",
    "rate_profile_count",
    "rate_occurrence_count",
    "code_pack_count",
    "code_pack_stored_byte_count",
    "prewarm_shape_count",
)
PACK_COLUMNS = (
    "code_system",
    "code",
    "binding_ordinal",
    "kind",
    "pack_ordinal",
    "record_count",
    "raw_byte_count",
    "payload_digest",
    "payload",
)
INHERITED_TABLES = ("plan_pricing_provider_cell", "plan_pricing_provider_state", "plan_pricing_prewarm_shape")
TABLES = (
    "plan_pricing_factor_code_pack",
    "plan_pricing_factor_set",
    "plan_pricing_factor_provider",
    "plan_pricing_factor_price",
    *INHERITED_TABLES,
)
PRICING_FACTOR_OWNER_ROLE_ENV = "HLTHPRT_PRICING_FACTOR_OWNER_ROLE"
_ROLE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def pricing_factor_roles():
    """Return the configured pricing factor owner role and reader roles."""
    default_owner, readers = model_family_roles()
    configured_owner = (os.getenv(PRICING_FACTOR_OWNER_ROLE_ENV) or "").strip()
    if not configured_owner:
        return default_owner, readers
    if not _ROLE_IDENTIFIER.fullmatch(configured_owner) or len(configured_owner.encode()) > 63:
        raise ValueError("pricing factor owner role declaration is invalid")
    return configured_owner, tuple(dict.fromkeys((configured_owner, *readers)))


@dataclass(frozen=True)
class FactorLimits:
    source_occurrences: int
    factor_edges: int
    candidate_bytes: int
    prewarm_edges: int

    @classmethod
    def load(cls):
        """Read the four operational limits for this pricing worker."""
        try:
            raw = json.loads(os.environ["HLTHPRT_PLAN_PRICING_FACTOR_LIMITS"])
            if (
                not isinstance(raw, dict)
                or raw.keys() != cls.__dataclass_fields__.keys()
                or any(type(n) is not int or not 1 <= n < 2**63 for n in raw.values())
            ):
                raise ValueError
            return cls(**raw)
        except KeyError, TypeError, ValueError:
            raise ValueError("pricing projection factor work limits are not calibrated") from None


def charge(used, limit):
    """Enforce a cumulative allocation or work limit before proceeding."""
    if used > limit:
        raise ValueError("pricing projection factor workload exceeds its calibrated bound")


def identifier(binding_digest, provider_signature):
    """Derive the generation name from its authorized scope and provider data."""
    raw = f"{FACTOR_CONTRACT}\0{binding_digest}\0{provider_signature}"
    return hashlib.sha256(raw.encode("ascii")).hexdigest()


async def create_storage(session, projection_id):
    """Create isolated output relations and acquire the candidate name promptly."""
    schema = factor_schema(projection_id)
    owner, _ = pricing_factor_roles()
    previous_timeout = await session.scalar(text("SELECT current_setting('lock_timeout')"))
    await session.execute(text("SET LOCAL lock_timeout='125ms'"))
    await session.execute(text(f'CREATE SCHEMA "{schema}"'))
    await session.execute(text("SELECT set_config('lock_timeout',:previous,true)"), {"previous": previous_timeout})
    await session.execute(text(f'GRANT CREATE,USAGE ON SCHEMA "{schema}" TO "{owner}"'))
    for name in INHERITED_TABLES:
        # LIKE preserves essential checks and indexes. Existing row hooks and foreign keys are not copied.
        await session.execute(
            text(f'CREATE TABLE "{schema}".{name} (LIKE {table(name)} INCLUDING CONSTRAINTS INCLUDING INDEXES)')
        )
    await session.execute(
        text(f'''CREATE TABLE "{schema}".plan_pricing_factor_provider (
        binding_ordinal integer NOT NULL CHECK(binding_ordinal>=0), npi bigint NOT NULL CHECK(npi>0),
        factors bigint[] NOT NULL CHECK(cardinality(factors)>0),
        packed_factors bytea STORAGE EXTERNAL NOT NULL CHECK(octet_length(packed_factors) BETWEEN 5 AND 4 * cardinality(factors) + 1028),
        PRIMARY KEY(binding_ordinal,npi))''')
    )
    await session.execute(
        text(f'''CREATE TABLE "{schema}".plan_pricing_factor_set (
        binding_ordinal integer NOT NULL CHECK(binding_ordinal>=0), provider_set_key bigint NOT NULL CHECK(provider_set_key>=0),
        membership_count integer NOT NULL CHECK(membership_count>=0),factors bigint[] NOT NULL, provider_set_ref text,
        PRIMARY KEY(binding_ordinal,provider_set_key))''')
    )
    await session.execute(
        text(f'''CREATE TABLE "{schema}".plan_pricing_factor_price (
        binding_ordinal integer NOT NULL CHECK(binding_ordinal>=0),price_key bigint NOT NULL CHECK(price_key>=0),
        price_set_ref text NOT NULL,negotiated_rates numeric[] STORAGE EXTERNAL NOT NULL,rate_multiplicities bigint[] STORAGE EXTERNAL NOT NULL,
        CHECK(cardinality(negotiated_rates)>0 AND cardinality(negotiated_rates)=cardinality(rate_multiplicities)),
        PRIMARY KEY(binding_ordinal,price_key),UNIQUE(binding_ordinal,price_set_ref))''')
    )
    await session.execute(
        text(f'''CREATE TABLE "{schema}".plan_pricing_factor_code_pack (
        code_system text NOT NULL,code text NOT NULL,binding_ordinal integer NOT NULL CHECK(binding_ordinal>=0),
        kind text NOT NULL CHECK(kind IN ('header','profile','profile_tail','occurrence','variant','dense_rows','dense_profile')), pack_ordinal integer NOT NULL CHECK(pack_ordinal>=0),
        record_count integer NOT NULL CHECK(record_count BETWEEN 1 AND CASE WHEN kind IN ('dense_rows','dense_profile') THEN 8192 ELSE 256 END),raw_byte_count integer NOT NULL CHECK(raw_byte_count BETWEEN 1 AND 1048576),
        payload_digest bytea NOT NULL CHECK(octet_length(payload_digest)=32),payload bytea NOT NULL CHECK(octet_length(payload) BETWEEN 1 AND 1049600),
        PRIMARY KEY(code_system,code,binding_ordinal,kind,pack_ordinal))''')
    )
    return schema


@dataclass(frozen=True)
class FactorOutput:
    """A single transaction's candidate destination and cumulative accounting."""

    driver: object
    schema: str
    state: object
    counts: Counter
    limits: FactorLimits

    async def packets(self, packets, geometry):
        """Copy bounded packet groups and hash their complete location and contents."""
        for pack_rows in batched(packets, 16):
            self.counts["code_pack_count"] += len(pack_rows)
            for packet in pack_rows:
                self.counts["code_pack_stored_byte_count"] += len(packet[-1])
                self.state.content_digest.update(canonical_json(packet[:-2]).encode())
                self.state.content_digest.update(packet[-2])
            charge(self.counts["code_pack_stored_byte_count"] + geometry.spool.tell(), self.limits.candidate_bytes)
            await copy_records(self.driver, self.schema, "plan_pricing_factor_code_pack", PACK_COLUMNS, pack_rows)


async def close_source_cursors(session):
    """Release portals after a completed batch on the dedicated pricing transaction.

    SQLAlchemy's asyncpg server-side result closes its client buffer. PostgreSQL
    otherwise keeps its portal and executor memory until this long transaction ends.
    """
    await session.execute(text("CLOSE ALL"))


async def copy_records(driver, schema, table_name, columns, rows):
    """Copy one bounded page and verify the inserted record count."""
    if not rows:
        return
    result = await driver.copy_records_to_table(table_name, schema_name=schema, columns=columns, records=rows)
    if result != f"COPY {len(rows)}":
        raise ValueError("pricing factor COPY accounting differs")


async def index_storage(session, schema):
    """Build serving indexes on the isolated, complete candidate."""
    await session.execute(text(f'CREATE INDEX ON "{schema}".plan_pricing_factor_set USING gin(factors)'))
    await session.execute(text(f'CREATE INDEX ON "{schema}".plan_pricing_provider_cell(geo_cell,npi)'))
    await session.execute(text(f'CREATE INDEX ON "{schema}".plan_pricing_provider_state(state,npi)'))
    for name in TABLES:
        await session.execute(text(f'ANALYZE "{schema}".{name}'))


def registered_receipt(previous):
    """Reconstruct the normal completion result from the immutable ready row."""
    keys = (
        "projection_id",
        "binding_manifest_digest",
        "provider_signature",
        "content_digest",
        "state",
        "build_seconds",
    )
    return {
        "contract": previous["contract_version"],
        **{key: previous[key] for key in keys},
        **{key: previous["counts"][key] for key in COUNT_FIELDS},
    }


async def publish(session, projection_id, binding_digest, bindings, provider_sig, digest, counts, seconds):
    """Freeze all named output and install the immutable ready row together."""
    schema = factor_schema(projection_id)
    owner, readers = pricing_factor_roles()
    driver = await pricing_driver(session)
    await freeze_fhir_source_snapshot(
        driver, schema, namespace_owner=owner, reader_roles=readers, application_roles=(), freeze_schema=True
    )
    receipt_by_field = {
        "contract": FACTOR_CONTRACT,
        "projection_id": projection_id,
        "binding_manifest_digest": binding_digest,
        "provider_signature": provider_sig,
        "content_digest": digest,
        "build_seconds": seconds,
        "state": "ready",
        **{field: counts[field] for field in COUNT_FIELDS},
    }
    await session.execute(
        text(f"""INSERT INTO {table("plan_pricing_factor_generation")}
        (projection_id,contract_version,binding_manifest_digest,binding_manifest,provider_signature,content_digest,counts,build_seconds,state)
        VALUES (:projection_id,:contract,:binding_manifest_digest,CAST(:bindings AS jsonb),:provider_signature,:content_digest,CAST(:counts AS jsonb),:build_seconds,'ready')"""),
        {
            **receipt_by_field,
            "bindings": canonical_json(bindings),
            "counts": canonical_json({field: counts[field] for field in COUNT_FIELDS}),
        },
    )
    return receipt_by_field


async def validate_storage(session, schema, counts, limits):
    """Reconcile physical relation counts and packet checksums before publication."""
    qualified_prefix = f'"{schema}".'
    checked = (
        (
            await session.execute(
                text(f"""SELECT
        (SELECT count(*) FROM {qualified_prefix}plan_pricing_factor_price) AS price_dictionary_rows,
        (SELECT coalesce(sum(cardinality(negotiated_rates)),0) FROM {qualified_prefix}plan_pricing_factor_price) AS price_dictionary_atoms,
        (SELECT count(*) FROM {qualified_prefix}plan_pricing_factor_provider) AS provider_factor_count,
        (SELECT coalesce(sum(octet_length(packed_factors)),0) FROM {qualified_prefix}plan_pricing_factor_provider) AS packed_provider_bytes,
        (SELECT coalesce(bit_xor(('x'||encode(sha256(int4send(binding_ordinal)||int8send(npi)||packed_factors),'hex'))::bit(256)),
                         0::bit(256))::text FROM {qualified_prefix}plan_pricing_factor_provider) AS provider_pack_checksum,
        (SELECT count(*) FROM {qualified_prefix}plan_pricing_factor_set) AS provider_set_count,
        (SELECT coalesce(sum(cardinality(factors)),0) FROM {qualified_prefix}plan_pricing_factor_set)
         +(SELECT coalesce(sum(cardinality(factors)),0) FROM {qualified_prefix}plan_pricing_factor_provider) AS factor_edge_count,
        (SELECT count(*) FROM {qualified_prefix}plan_pricing_provider_cell) AS provider_cell_count,
        (SELECT count(*) FROM {qualified_prefix}plan_pricing_provider_state) AS provider_state_count,
        (SELECT coalesce(sum(octet_length(fragment)),0) FROM {qualified_prefix}plan_pricing_provider_cell)
         +(SELECT coalesce(sum(octet_length(provider_fragment)),0) FROM {qualified_prefix}plan_pricing_provider_state) AS provider_fragment_byte_count,
        (SELECT count(*) FROM {qualified_prefix}plan_pricing_prewarm_shape) AS prewarm_shape_count,
        count(*) AS code_pack_count,coalesce(sum(octet_length(payload)),0) AS code_pack_stored_byte_count,
        count(DISTINCT (code_system,code)) AS source_code_count,
        count(DISTINCT (code_system,code)) FILTER(WHERE kind IN ('profile','dense_profile')) AS priced_code_count,
        coalesce(sum(record_count) FILTER(WHERE kind IN ('profile','dense_profile')),0) AS rate_profile_count,
        coalesce(sum(record_count) FILTER(WHERE kind IN ('occurrence','dense_rows')),0) AS rate_occurrence_count,
        coalesce(bool_and(sha256(payload)=payload_digest),true) AS valid_payload
        FROM {qualified_prefix}plan_pricing_factor_code_pack""")
            )
        )
        .mappings()
        .one()
    )
    if int(checked["provider_pack_checksum"], 2) != counts.get("provider_pack_checksum", 0):
        raise ValueError("stored provider factor packets differ from source")
    if not checked["valid_payload"] or any(
        int(stored_count) != counts.get(k, 0)
        for k, stored_count in checked.items()
        if k not in {"valid_payload", "provider_pack_checksum"}
    ):
        raise ValueError("pricing factor stored counts differ from source")
    size = await session.scalar(
        text("SELECT sum(pg_total_relation_size(x::regclass)) FROM unnest(CAST(:tables AS text[])) x"),
        {"tables": [qualified_prefix + name for name in TABLES]},
    )
    charge(int(size), limits.candidate_bytes)
