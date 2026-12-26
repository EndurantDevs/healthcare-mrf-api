# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Isolated named-edition schema DDL, post-load indexing, and privilege lockdown."""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Sequence
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process.formulary_fhir.repository_shared import strict_text

POINTER_SCHEMA = "formulary_editions"
CURRENT_EDITION_TABLE = "current_edition"
EDITION_BUILD_TABLE = "edition_build"
EDITION_SCHEMA_PREFIX = "formulary_edition_"
EDITION_SCHEMA_PATTERN = re.compile(r"^formulary_edition_[0-9a-f]{32}$")
_RESERVED_SCHEMAS = frozenset({"public", "information_schema"})

EDITION_TABLES: tuple[str, ...] = (
    "edition_header",
    "coverage_plan",
    "drug_plan_alias",
    "medication_codings",
    "medication_metadata",
    "medication",
    "alias_membership",
    "alternative",
)


def validate_catalog_schema(catalog_schema: object) -> str:
    """Validate a bounded non-system catalog schema identifier."""
    if type(catalog_schema) is not str:
        raise ValueError("formulary_catalog_schema_invalid")
    storage_identifier(catalog_schema)
    if catalog_schema in _RESERVED_SCHEMAS or catalog_schema.startswith("pg_"):
        raise ValueError("formulary_catalog_schema_invalid")
    return catalog_schema


def validate_edition_schema_name(schema_name: object) -> str:
    """Validate one deterministic named formulary edition schema identifier."""
    if type(schema_name) is not str or EDITION_SCHEMA_PATTERN.fullmatch(schema_name) is None:
        raise ValueError("formulary_edition_schema_invalid")
    storage_identifier(schema_name)
    return schema_name


def edition_schema_name(catalog_schema: str, source_id: str, dataset_id: str) -> str:
    """Derive a deterministic 32-hex edition schema name scoped by catalog schema."""
    valid_catalog = validate_catalog_schema(catalog_schema)
    valid_source = strict_text(source_id, "source id", 64)
    valid_dataset = strict_text(dataset_id, "dataset id", 64)
    identity_bytes = "\x1f".join((valid_catalog, valid_source, valid_dataset)).encode("utf-8")
    digest_prefix = hashlib.sha256(identity_bytes).hexdigest()[:32]
    return f"{EDITION_SCHEMA_PREFIX}{digest_prefix}"


def _header_table_sql(schema_name: str) -> str:
    relation = storage_relation(schema_name, "edition_header")
    return f"""
    CREATE TABLE {relation} (
        dataset_id varchar(64) NOT NULL,
        source_id varchar(64) NOT NULL,
        run_id varchar(64) NOT NULL,
        previous_dataset_id varchar(64),
        cutoff_at timestamptz NOT NULL,
        acquisition_contract_hash varchar(64) NOT NULL,
        publish_requested boolean NOT NULL,
        seed_eligible boolean NOT NULL,
        list_count integer NOT NULL,
        alias_count integer NOT NULL,
        medication_count bigint NOT NULL,
        alternative_count bigint NOT NULL,
        coverage_hash varchar(64) NOT NULL,
        membership_hash varchar(64) NOT NULL,
        alternative_hash varchar(64) NOT NULL,
        published_at timestamptz,
        coverage_required boolean NOT NULL DEFAULT false,
        coverage_expected_artifact_count integer,
        coverage_included_artifact_count integer,
        coverage_missing_artifact_count integer,
        summary_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
        CONSTRAINT edition_header_counts_check
            CHECK (list_count > 0 AND alias_count > 0 AND medication_count >= 0 AND alternative_count >= 0),
        CONSTRAINT edition_header_intent_check
            CHECK (NOT (publish_requested AND seed_eligible)),
        CONSTRAINT edition_header_contract_hash_check
            CHECK (acquisition_contract_hash ~ '^[0-9a-f]{{64}}$'),
        CONSTRAINT edition_header_coverage_hash_check
            CHECK (coverage_hash ~ '^[0-9a-f]{{64}}$'),
        CONSTRAINT edition_header_membership_hash_check
            CHECK (membership_hash ~ '^[0-9a-f]{{64}}$'),
        CONSTRAINT edition_header_alternative_hash_check
            CHECK (alternative_hash ~ '^[0-9a-f]{{64}}$'),
        CONSTRAINT edition_header_summary_check
            CHECK (jsonb_typeof(summary_json) = 'object'),
        CONSTRAINT edition_header_coverage_check
            CHECK (
                (
                    NOT coverage_required
                    AND coverage_expected_artifact_count IS NULL
                    AND coverage_included_artifact_count IS NULL
                    AND coverage_missing_artifact_count IS NULL
                ) OR (
                    coverage_required
                    AND coverage_expected_artifact_count > 0
                    AND coverage_included_artifact_count >= 1
                    AND coverage_included_artifact_count <= coverage_expected_artifact_count
                    AND coverage_missing_artifact_count
                        = coverage_expected_artifact_count - coverage_included_artifact_count
                )
            )
    )
    """


def _coverage_and_alias_table_statements(schema_name: str) -> tuple[str, ...]:
    plan_rel = storage_relation(schema_name, "coverage_plan")
    alias_rel = storage_relation(schema_name, "drug_plan_alias")
    return (
        f"""
        CREATE TABLE {plan_rel} (
            public_id varchar(31) NOT NULL,
            upstream_list_id varchar(256) NOT NULL,
            canonical_identity text NOT NULL,
            coverage_version_id varchar(64) NOT NULL,
            upstream_version_id varchar(256),
            upstream_last_updated timestamptz NOT NULL,
            status varchar(32),
            title text,
            name text,
            period_start timestamptz,
            period_end timestamptz,
            upstream_date timestamptz,
            content_hash varchar(64) NOT NULL,
            metadata_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
            CONSTRAINT coverage_plan_public_id_check
                CHECK (public_id ~ '^fhir_[a-z2-7]{{26}}$'),
            CONSTRAINT coverage_plan_content_hash_check
                CHECK (content_hash ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT coverage_plan_metadata_check
                CHECK (jsonb_typeof(metadata_json) = 'object')
        )
        """,
        f"""
        CREATE TABLE {alias_rel} (
            alias_id varchar(64) NOT NULL,
            public_id varchar(31) NOT NULL,
            source_plan_identifier varchar(512) NOT NULL,
            alias_version_id varchar(64) NOT NULL,
            expected_count bigint NOT NULL,
            membership_count bigint NOT NULL,
            membership_hash varchar(64) NOT NULL,
            cutoff_at timestamptz NOT NULL,
            acquisition_mode varchar(32) NOT NULL,
            CONSTRAINT drug_plan_alias_id_check
                CHECK (alias_id ~ '^ffa_[0-9a-f]{{48}}$'),
            CONSTRAINT drug_plan_alias_public_id_check
                CHECK (public_id ~ '^fhir_[a-z2-7]{{26}}$'),
            CONSTRAINT drug_plan_alias_version_id_check
                CHECK (alias_version_id ~ '^ffav_[0-9a-f]{{48}}$'),
            CONSTRAINT drug_plan_alias_count_check
                CHECK (expected_count >= 0 AND membership_count >= 0 AND expected_count = membership_count),
            CONSTRAINT drug_plan_alias_membership_hash_check
                CHECK (membership_hash ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT drug_plan_alias_mode_check
                CHECK (acquisition_mode IN ('full', 'delta', 'reuse'))
        )
        """,
    )


def _medication_payload_table_statements(schema_name: str) -> tuple[str, ...]:
    codings_rel = storage_relation(schema_name, "medication_codings")
    metadata_rel = storage_relation(schema_name, "medication_metadata")
    medication_rel = storage_relation(schema_name, "medication")
    return (
        f"""
        CREATE TABLE {codings_rel} (
            codings_hash varchar(64) NOT NULL,
            codings_json jsonb NOT NULL,
            CONSTRAINT medication_codings_hash_check
                CHECK (codings_hash ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT medication_codings_type_check
                CHECK (jsonb_typeof(codings_json) = 'array')
        )
        """,
        f"""
        CREATE TABLE {metadata_rel} (
            metadata_hash varchar(64) NOT NULL,
            metadata_json jsonb NOT NULL,
            CONSTRAINT medication_metadata_hash_check
                CHECK (metadata_hash ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT medication_metadata_type_check
                CHECK (jsonb_typeof(metadata_json) = 'object')
        )
        """,
        f"""
        CREATE TABLE {medication_rel} (
            medication_version_id varchar(64) NOT NULL,
            upstream_medication_id varchar(256) NOT NULL,
            upstream_version_id varchar(256),
            upstream_last_updated timestamptz NOT NULL,
            status varchar(32),
            drug_name text,
            rxnorm_id varchar(64),
            ndc11 varchar(11),
            content_hash varchar(64) NOT NULL,
            codings_hash varchar(64) NOT NULL,
            metadata_hash varchar(64) NOT NULL,
            CONSTRAINT medication_version_id_check
                CHECK (medication_version_id ~ '^ffm_[0-9a-f]{{48}}$'),
            CONSTRAINT medication_ndc11_check
                CHECK (ndc11 IS NULL OR ndc11 ~ '^[0-9]{{11}}$'),
            CONSTRAINT medication_content_hash_check
                CHECK (content_hash ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT medication_codings_hash_check
                CHECK (codings_hash ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT medication_metadata_hash_check
                CHECK (metadata_hash ~ '^[0-9a-f]{{64}}$')
        )
        """,
    )


def _membership_and_alternative_statements(schema_name: str) -> tuple[str, ...]:
    membership_rel = storage_relation(schema_name, "alias_membership")
    alternative_rel = storage_relation(schema_name, "alternative")
    return (
        f"""
        CREATE TABLE {membership_rel} (
            alias_version_id varchar(64) NOT NULL,
            upstream_medication_id varchar(256) NOT NULL,
            medication_version_id varchar(64) NOT NULL,
            rxnorm_id varchar(64),
            drug_tier text,
            prior_authorization boolean,
            step_therapy boolean,
            quantity_limit boolean,
            variant_hash varchar(64) NOT NULL,
            CONSTRAINT alias_membership_variant_hash_check
                CHECK (variant_hash ~ '^[0-9a-f]{{64}}$')
        )
        """,
        f"""
        CREATE TABLE {alternative_rel} (
            alias_version_id varchar(64) NOT NULL,
            upstream_medication_id varchar(256) NOT NULL,
            raw_reference text NOT NULL,
            corrected_reference text,
            resolved_medication_id varchar(256),
            resolved boolean NOT NULL,
            rule_version varchar(64),
            evidence_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
            CONSTRAINT alternative_resolution_check
                CHECK (
                    (resolved AND resolved_medication_id IS NOT NULL)
                    OR (NOT resolved AND resolved_medication_id IS NULL)
                ),
            CONSTRAINT alternative_evidence_check
                CHECK (jsonb_typeof(evidence_json) = 'object')
        )
        """,
    )


def candidate_table_statements(schema_name: str) -> tuple[str, ...]:
    """Return unindexed DDL statements for every table inside a candidate edition schema."""
    valid_schema = validate_edition_schema_name(schema_name)
    return (
        _header_table_sql(valid_schema),
        *_coverage_and_alias_table_statements(valid_schema),
        *_medication_payload_table_statements(valid_schema),
        *_membership_and_alternative_statements(valid_schema),
    )


def post_load_index_statements(schema_name: str) -> tuple[str, ...]:
    """Return PK, UNIQUE, and serving index DDL statements built after COPY finishes."""
    valid_schema = validate_edition_schema_name(schema_name)
    header_rel = storage_relation(valid_schema, "edition_header")
    plan_rel = storage_relation(valid_schema, "coverage_plan")
    alias_rel = storage_relation(valid_schema, "drug_plan_alias")
    codings_rel = storage_relation(valid_schema, "medication_codings")
    metadata_rel = storage_relation(valid_schema, "medication_metadata")
    medication_rel = storage_relation(valid_schema, "medication")
    membership_rel = storage_relation(valid_schema, "alias_membership")
    alternative_rel = storage_relation(valid_schema, "alternative")
    return (
        f"ALTER TABLE {header_rel} ADD PRIMARY KEY (dataset_id)",
        f"ALTER TABLE {plan_rel} ADD PRIMARY KEY (public_id)",
        f"ALTER TABLE {plan_rel} ADD CONSTRAINT coverage_plan_canonical_identity_key UNIQUE (canonical_identity)",
        f"ALTER TABLE {plan_rel} ADD CONSTRAINT coverage_plan_version_key UNIQUE (coverage_version_id)",
        f"ALTER TABLE {alias_rel} ADD PRIMARY KEY (alias_id)",
        f"ALTER TABLE {alias_rel} ADD CONSTRAINT drug_plan_alias_version_key UNIQUE (alias_version_id)",
        f"ALTER TABLE {alias_rel} ADD CONSTRAINT drug_plan_alias_plan_source_key UNIQUE (public_id, source_plan_identifier)",
        f"CREATE INDEX drug_plan_alias_public_alias_idx ON {alias_rel} (public_id, alias_id)",
        f"ALTER TABLE {codings_rel} ADD PRIMARY KEY (codings_hash)",
        f"ALTER TABLE {metadata_rel} ADD PRIMARY KEY (metadata_hash)",
        f"ALTER TABLE {medication_rel} ADD PRIMARY KEY (medication_version_id)",
        f"ALTER TABLE {medication_rel} ADD CONSTRAINT medication_upstream_version_key UNIQUE (upstream_medication_id, medication_version_id)",
        f"ALTER TABLE {medication_rel} ADD CONSTRAINT medication_content_key UNIQUE (upstream_medication_id, content_hash)",
        f"CREATE INDEX medication_rxnorm_idx ON {medication_rel} (rxnorm_id) WHERE rxnorm_id IS NOT NULL",
        f"CREATE INDEX medication_ndc11_idx ON {medication_rel} (ndc11) WHERE ndc11 IS NOT NULL",
        f"ALTER TABLE {membership_rel} ADD PRIMARY KEY (alias_version_id, upstream_medication_id)",
        f"CREATE INDEX alias_membership_serving_idx ON {membership_rel} (alias_version_id, medication_version_id)",
        f"CREATE INDEX alias_membership_rxnorm_idx ON {membership_rel} (alias_version_id, rxnorm_id) WHERE rxnorm_id IS NOT NULL",
        f"ALTER TABLE {alternative_rel} ADD PRIMARY KEY (alias_version_id, upstream_medication_id, raw_reference)",
        f"CREATE INDEX alternative_resolved_target_idx ON {alternative_rel} (alias_version_id, resolved_medication_id) WHERE resolved",
    )


async def create_candidate_schema(connection: Any, schema_name: str) -> None:
    """Create an isolated, unindexed candidate schema ready for bounded COPY."""
    valid_schema = validate_edition_schema_name(schema_name)
    schema_ident = storage_identifier(valid_schema)
    async with connection.transaction():
        await connection.execute(f"CREATE SCHEMA {schema_ident}")
        await connection.execute(f"REVOKE ALL ON SCHEMA {schema_ident} FROM PUBLIC")
        for statement in candidate_table_statements(valid_schema):
            await connection.execute(statement)


async def build_edition_indexes(connection: Any, schema_name: str) -> None:
    """Add PK, UNIQUE, and serving indexes to a closed candidate edition schema."""
    valid_schema = validate_edition_schema_name(schema_name)
    async with connection.transaction():
        for statement in post_load_index_statements(valid_schema):
            await connection.execute(statement)


def _quoted_role_name(role_name: str) -> str:
    if type(role_name) is not str or not role_name or "\x00" in role_name or role_name.upper() == "PUBLIC":
        raise ValueError("formulary_edition_role_invalid")
    return '"' + role_name.replace('"', '""') + '"'


def edition_build_lock_key(schema_name: str) -> str:
    """Return the advisory lock key guarding an active candidate edition build."""
    return f"formulary_edition_build:{validate_edition_schema_name(schema_name)}"


def edition_lifecycle_lock_key(schema_name: str) -> str:
    """Return the advisory lock key serializing pointer publication against retention drops."""
    return f"formulary_edition_lifecycle:{validate_edition_schema_name(schema_name)}"


async def discover_api_reader_roles(
    connection: Any,
    catalog_schema: str,
    *,
    extra_reader_roles: Sequence[str] = (),
) -> tuple[str, ...]:
    """Discover non-superuser API reader roles from pointer/legacy SELECT grants and env."""
    valid_catalog = validate_catalog_schema(catalog_schema)
    discovered_roles: set[str] = set()
    reference_relations = (
        storage_relation(POINTER_SCHEMA, CURRENT_EDITION_TABLE),
        storage_relation(valid_catalog, "fhir_formulary_current"),
    )
    for reference_relation in reference_relations:
        has_relation = await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", reference_relation)
        if not has_relation:
            continue
        role_entries = await connection.fetch(
            "SELECT rolname::text AS role_name "
            "FROM pg_catalog.pg_roles "
            "WHERE NOT rolsuper "
            "  AND rolname <> current_user "
            "  AND left(rolname::text, 3) <> 'pg_' "
            "  AND has_table_privilege(rolname, $1, 'SELECT') "
            "ORDER BY rolname::text",
            reference_relation,
        )
        discovered_roles.update(str(entry["role_name"]) for entry in role_entries if entry["role_name"])

    configured_reader = os.getenv("HLTHPRT_DB_READER_USER", "").strip()
    if configured_reader and configured_reader.upper() != "PUBLIC" and "\x00" not in configured_reader:
        has_configured = await connection.fetchval(
            "SELECT EXISTS ("
            "  SELECT 1 FROM pg_catalog.pg_roles "
            "  WHERE rolname = $1 AND NOT rolsuper AND rolname <> current_user"
            ")",
            configured_reader,
        )
        if has_configured:
            discovered_roles.add(configured_reader)

    for extra_role in extra_reader_roles:
        cleaned_role = extra_role.strip() if isinstance(extra_role, str) else ""
        if cleaned_role and cleaned_role.upper() != "PUBLIC":
            _quoted_role_name(cleaned_role)
            discovered_roles.add(cleaned_role)
    return tuple(sorted(discovered_roles))


async def lockdown_edition_privileges(
    connection: Any,
    schema_name: str,
    catalog_schema: str,
    *,
    reader_roles: Sequence[str] = (),
    writer_roles: Sequence[str] = (),
) -> tuple[str, ...]:
    """Make an edition schema read-only and grant USAGE/SELECT strictly to API readers."""
    valid_schema = validate_edition_schema_name(schema_name)
    schema_ident = storage_identifier(valid_schema)
    resolved_readers = await discover_api_reader_roles(
        connection,
        catalog_schema,
        extra_reader_roles=reader_roles,
    )
    reader_set = set(resolved_readers)
    async with connection.transaction():
        await connection.execute(f"REVOKE ALL ON SCHEMA {schema_ident} FROM PUBLIC")
        await connection.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {schema_ident} FROM PUBLIC")
        for writer_role in sorted(set(writer_roles)):
            quoted_writer = _quoted_role_name(writer_role)
            if writer_role in reader_set:
                await connection.execute(f"REVOKE CREATE ON SCHEMA {schema_ident} FROM {quoted_writer}")
                await connection.execute(
                    f"REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER "
                    f"ON ALL TABLES IN SCHEMA {schema_ident} FROM {quoted_writer}"
                )
            else:
                await connection.execute(f"REVOKE ALL ON SCHEMA {schema_ident} FROM {quoted_writer}")
                await connection.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {schema_ident} FROM {quoted_writer}")
        await connection.execute(f"REVOKE CREATE ON SCHEMA {schema_ident} FROM CURRENT_USER")
        await connection.execute(
            f"REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER "
            f"ON ALL TABLES IN SCHEMA {schema_ident} FROM CURRENT_USER"
        )
        for reader_role in resolved_readers:
            quoted_reader = _quoted_role_name(reader_role)
            await connection.execute(f"REVOKE CREATE ON SCHEMA {schema_ident} FROM {quoted_reader}")
            await connection.execute(
                f"REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER "
                f"ON ALL TABLES IN SCHEMA {schema_ident} FROM {quoted_reader}"
            )
            await connection.execute(f"GRANT USAGE ON SCHEMA {schema_ident} TO {quoted_reader}")
            await connection.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema_ident} TO {quoted_reader}")
    return resolved_readers


__all__ = (
    "CURRENT_EDITION_TABLE",
    "EDITION_BUILD_TABLE",
    "EDITION_SCHEMA_PATTERN",
    "EDITION_SCHEMA_PREFIX",
    "EDITION_TABLES",
    "POINTER_SCHEMA",
    "build_edition_indexes",
    "candidate_table_statements",
    "create_candidate_schema",
    "discover_api_reader_roles",
    "edition_build_lock_key",
    "edition_lifecycle_lock_key",
    "edition_schema_name",
    "lockdown_edition_privileges",
    "post_load_index_statements",
    "validate_catalog_schema",
    "validate_edition_schema_name",
)
