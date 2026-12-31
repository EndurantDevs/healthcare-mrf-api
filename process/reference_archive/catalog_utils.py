# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Catalog locking, metadata serialization, schema identity, and family manifest assembly."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from sqlalchemy import text

from process import entity_address_snapshot_receipt as catalog_identity
from process.entity_address_snapshot_receipt import _projected_row_identity
from process.ext.address_canon import archive_table_name
from process.mrf_address_publication import (
    MODEL_CLOSURE_CONTRACTS,
    STAGE_TABLE,
    canonical_reference_filter,
    canonical_schema_identity,
    referenced_address_filter,
)
from process.reference_family_dictionary import (
    _CLAIMS_SCOPED_MODELS,
    _DRUG_SCOPED_MODELS,
    ClaimsCodeCatalog,
    DrugClaimsCodeCatalog,
    _source_model_name,
    _source_model_predicate,
)
from process.reference_family_dictionary import is_code_catalog_page_index as is_page_index
from process.reference_family_mrf_receipts import (
    _AUX_NATIVE_SET_CONTRACT,
    _AUX_SCHEMA,
    _canonical_model_receipt,
    mrf_publication_digest,
)
from process.reference_family_result_generation import (
    RELATION_NAMES_BY_IMPORTER,
    ReferenceFamilyServingGeneration,
)
from process.reference_family_result_generation import TABLE_NAME as GENERATION_TABLE

from .compat import archive_attr, archive_override
from .models import (
    _CAPTURE_TIMEOUT,
    _IDENTIFIER,
    _LOCK_TIMEOUT,
    _MAX_METADATA_BYTES,
    _OWNED_SEQUENCES,
    CONTRACT,
    MRF_CONTRACT,
    NUCC_CONTRACT,
    TERMINAL_CAPTURE_IMPORTERS,
    TYPED_MRF_CONTRACT,
    ReferenceFamilyArchiveError,
    ReferenceFamilyManifest,
    ReferenceFamilySpec,
    ReferenceTableReceipt,
    reference_family_spec,
)


def _quoted(value: str) -> str:
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    if identifier_re.fullmatch(value) is None:
        raise ReferenceFamilyArchiveError("reference family identifier is invalid")
    return f'"{value}"'


def _schema_name(value: object) -> str:
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    if not isinstance(value, str):
        raise ReferenceFamilyArchiveError("reference family schema is invalid")
    normalized = value.strip()
    if identifier_re.fullmatch(normalized) is None or len(normalized.encode()) > 63:
        raise ReferenceFamilyArchiveError("reference family schema is invalid")
    return normalized


def _canonical_json(value: object) -> bytes:
    try:
        encoded = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("ascii")
    except (TypeError, ValueError, UnicodeEncodeError) as error:
        raise ReferenceFamilyArchiveError("reference family source metadata is invalid") from error
    return encoded


def _source_metadata(value: object) -> tuple[dict[str, Any], str]:
    if not isinstance(value, Mapping) or not value:
        raise ReferenceFamilyArchiveError("reference family source metadata is required")
    encoded = _canonical_json(dict(value))
    if len(encoded) > _MAX_METADATA_BYTES:
        raise ReferenceFamilyArchiveError("reference family source metadata is too large")
    metadata = json.loads(encoded.decode("ascii"))
    if not isinstance(metadata, dict) or not metadata:
        raise ReferenceFamilyArchiveError("reference family source metadata is invalid")
    return metadata, hashlib.sha256(b"reference-family-source-metadata/v1\0" + encoded).hexdigest()


def _schema_digest(receipts: list[ReferenceTableReceipt] | tuple[ReferenceTableReceipt, ...]) -> str:
    schema_receipts = [
        {
            "model_name": receipt.model_name,
            "table_name": receipt.table_name,
            "schema_sha256": receipt.schema_sha256,
        }
        for receipt in receipts
    ]
    return hashlib.sha256(b"reference-family-schema/v1\0" + _canonical_json(schema_receipts)).hexdigest()


async def _restored_mrf_auxiliary_identity(
    session: Any,
    schema_name: str,
    publication: Mapping[str, Any],
) -> tuple[Any, Any, Any, Any]:
    relation_oid_fn = archive_attr("_relation_oid")
    projected_identity_fn = archive_override("_projected_row_identity", _projected_row_identity)
    archive_name = publication["archive_name"]
    relation_oid = await relation_oid_fn(session, schema_name, STAGE_TABLE)
    if relation_oid is None:
        raise ReferenceFamilyArchiveError("MRF canonical auxiliary relation is missing")
    columns = await catalog_identity._catalog_columns(session, relation_oid)
    if [
        (column["attname"], column["type"], column["attnotnull"], column["default_expression"]) for column in columns
    ] != [
        ("address_key", "uuid", True, None),
        ("payload", "jsonb", True, None),
    ]:
        raise ReferenceFamilyArchiveError("MRF canonical auxiliary schema differs")
    primary_keys = await session.scalar(
        text("SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid=:oid AND contype='p'"),
        {"oid": relation_oid},
    )
    if primary_keys != 1:
        raise ReferenceFamilyArchiveError("MRF canonical auxiliary key constraint differs")
    malformed = await session.scalar(
        text(
            f"SELECT count(*) FROM {_quoted(schema_name)}.{_quoted(STAGE_TABLE)} "
            "WHERE payload->>'address_key' IS DISTINCT FROM address_key::text"
        )
    )
    if malformed:
        raise ReferenceFamilyArchiveError("MRF canonical auxiliary key differs")
    if publication.get("contract") == _AUX_NATIVE_SET_CONTRACT:
        count = await session.scalar(text(f"SELECT count(*) FROM {_quoted(schema_name)}.{_quoted(STAGE_TABLE)}"))
        digest = None
    else:
        count, digest = await projected_identity_fn(session, schema_name, STAGE_TABLE, row_json_sql="row_value.payload")
    return archive_name, count, digest, publication["publication_sha256"]


async def _mrf_auxiliary_receipt(
    session: Any,
    schema_name: str,
    *,
    is_source: bool = False,
    publication: Mapping[str, Any] | None = None,
    native_set: bool = False,
) -> dict[str, Any]:
    """Build the portable canonical-address receipt for source or restored data."""
    relation_oid_fn = archive_attr("_relation_oid")
    projected_identity_fn = archive_override("_projected_row_identity", _projected_row_identity)
    if is_source:
        archive_name = archive_override("archive_table_name", archive_table_name)()
        if await relation_oid_fn(session, schema_name, archive_name) is None or publication is None:
            raise ReferenceFamilyArchiveError("MRF canonical source or publication receipt is unavailable")
        where_sql = referenced_address_filter(schema_name, lambda schema, name: f"{_quoted(schema)}.{_quoted(name)}")
        if native_set:
            count = await session.scalar(
                text(f"SELECT count(*) FROM {_quoted(schema_name)}.{_quoted(archive_name)} row_value {where_sql}")
            )
            digest = None
        else:
            count, digest = await projected_identity_fn(
                session, schema_name, archive_name, row_json_sql="to_jsonb(row_value)", where_sql=where_sql
            )
        publication_sha256 = mrf_publication_digest(publication)
    else:
        if publication is None:
            raise ReferenceFamilyArchiveError("MRF canonical source or publication receipt is unavailable")
        archive_name, count, digest, publication_sha256 = await _restored_mrf_auxiliary_identity(
            session, schema_name, publication
        )
    receipt_by_field: dict[str, Any] = {
        "table_name": STAGE_TABLE,
        "archive_name": archive_name,
        "schema_sha256": hashlib.sha256(_AUX_SCHEMA.encode()).hexdigest(),
        "row_count": count,
        "publication_sha256": publication_sha256,
    }
    if digest is None:
        receipt_by_field["contract"] = _AUX_NATIVE_SET_CONTRACT
    else:
        receipt_by_field["content_sha256"] = digest
    return receipt_by_field


def _require_transaction(session: Any) -> None:
    if not callable(getattr(session, "in_transaction", None)) or not session.in_transaction():
        raise ReferenceFamilyArchiveError("reference family operation requires a caller transaction")


async def _timeout_value(session: Any, setting: str) -> str:
    value = await session.scalar(text(f"SHOW {setting}"))
    if not isinstance(value, str) or not value:
        raise ReferenceFamilyArchiveError("reference family timeout state is unavailable")
    return value


async def _set_local_timeout(session: Any, setting: str, value: str) -> None:
    await session.execute(
        text("SELECT pg_catalog.set_config(:setting, :value, true)"),
        {"setting": setting, "value": value},
    )


@asynccontextmanager
async def _bounded_capture(session: Any, *, lock_before_snapshot: bool = False) -> AsyncGenerator[None]:
    """Bind capture timeouts while preserving the caller's snapshot order."""
    timeout_value_fn = archive_override("_timeout_value", _timeout_value)
    set_local_timeout_fn = archive_override("_set_local_timeout", _set_local_timeout)
    previous_lock = await timeout_value_fn(session, "lock_timeout")
    previous_statement = await timeout_value_fn(session, "statement_timeout")
    lock_timeout = archive_override("_LOCK_TIMEOUT", _LOCK_TIMEOUT)
    capture_timeout = archive_override("_CAPTURE_TIMEOUT", _CAPTURE_TIMEOUT)
    if lock_before_snapshot:
        await session.execute(text(f"SET LOCAL lock_timeout = '{lock_timeout}'"))
        await session.execute(text(f"SET LOCAL statement_timeout = '{capture_timeout}'"))
    else:
        await set_local_timeout_fn(session, "lock_timeout", lock_timeout)
        await set_local_timeout_fn(session, "statement_timeout", capture_timeout)
    yield
    await set_local_timeout_fn(session, "lock_timeout", previous_lock)
    await set_local_timeout_fn(session, "statement_timeout", previous_statement)


async def _lock_family(
    session: Any,
    schema_name: str,
    table_names: tuple[str, ...],
    mode: str,
    *,
    nowait: bool = False,
) -> None:
    relations = ", ".join(f"{_quoted(schema_name)}.{_quoted(name)}" for name in table_names)
    await session.execute(text(f"LOCK TABLE {relations} IN {mode} MODE{' NOWAIT' if nowait else ''}"))


async def _lock_source_family(session: Any, spec: ReferenceFamilySpec, schema_name: str) -> None:
    """Pin source relations before summaries; repeatable read pins their row versions."""
    lock_family_fn = archive_override("_lock_family", _lock_family)
    names = RELATION_NAMES_BY_IMPORTER["mrf"] if spec.importer_id == "mrf" else spec.table_names
    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
        await lock_family_fn(
            session, schema_name, tuple(_source_model_name(model) for model in spec.model_types), "SHARE", nowait=True
        )
        return
    if spec.importer_id == "mrf" and STAGE_TABLE in spec.table_names:
        archive_name = archive_override("archive_table_name", archive_table_name)()
        await lock_family_fn(session, schema_name, (*names, archive_name), "SHARE ROW EXCLUSIVE", nowait=True)
        return
    if spec.importer_id == "label":
        # Repeatable-read/exported snapshots pin rows; this lock blocks replacement DDL.
        await lock_family_fn(session, schema_name, names, "ACCESS SHARE", nowait=True)
        return
    await lock_family_fn(session, schema_name, names, "ACCESS SHARE")


async def _has_source_generation_authority(session: Any, spec: ReferenceFamilySpec, schema_name: str) -> bool:
    """Treat pre-ledger/manual source schemas as generation-less."""
    if spec.importer_id == "tiger":
        return schema_name == "tiger"
    if spec.importer_id == "label":
        return True
    return bool(
        await session.scalar(
            text(
                "SELECT to_regclass(format('%I.%I',CAST(:schema_name AS text),CAST(:table_name AS text))) IS NOT NULL"
            ),
            {"schema_name": schema_name, "table_name": GENERATION_TABLE},
        )
    )


async def _table_receipt(
    session: Any,
    *,
    importer_id: str,
    schema_name: str,
    model_type: Any,
    is_source: bool = False,
    frozen_source_projection: tuple[Any, ...] | None = None,
) -> ReferenceTableReceipt:
    relation_oid_fn = archive_attr("_relation_oid")
    family_schema_identity_fn = archive_override("_family_schema_identity", _family_schema_identity)
    table_name = model_type.__tablename__
    storage_name = _source_model_name(model_type) if is_source else table_name
    relation_oid = await relation_oid_fn(session, schema_name, storage_name)
    if relation_oid is None:
        raise ReferenceFamilyArchiveError("reference family relation is missing")
    try:
        omit_index = is_page_index if is_source and model_type in (ClaimsCodeCatalog, DrugClaimsCodeCatalog) else None
        if omit_index is not None or table_name in ("npi_canonical_address", STAGE_TABLE):
            schema_sha256 = await archive_override("canonical_schema_identity", canonical_schema_identity)(
                session, relation_oid, schema_name, omit_index=omit_index
            )
        else:
            schema_sha256 = await family_schema_identity_fn(session, importer_id, relation_oid, schema_name, table_name)
    except Exception as error:
        raise ReferenceFamilyArchiveError("reference family schema identity is unavailable") from error
    predicate = _source_model_predicate(model_type, schema_name) if is_source else ""
    source_sql = f"{_quoted(schema_name)}.{_quoted(storage_name)}"
    if frozen_source_projection is not None:
        frozen_source_query_fn = archive_attr("_frozen_source_query")
        source_sql = "(" + frozen_source_query_fn(frozen_source_projection, model_type) + ")"
    row_count = await session.scalar(text(f"SELECT count(*)::bigint FROM {source_sql} canonical {predicate}"))
    if type(row_count) is not int or row_count < 0:
        raise ReferenceFamilyArchiveError("reference family row count is invalid")
    return ReferenceTableReceipt(model_type.__name__, table_name, schema_sha256, row_count)


async def _family_schema_identity(
    session: Any,
    importer_id: str,
    relation_oid: int,
    schema_name: str,
    table_name: str,
) -> str:
    owned_sequences_map = archive_override("_OWNED_SEQUENCES", _OWNED_SEQUENCES)
    source_owned_seq_fn = archive_override("_source_owned_sequence", _source_owned_sequence)
    if table_name in {model.__tablename__ for model in (*_CLAIMS_SCOPED_MODELS, *_DRUG_SCOPED_MODELS)}:
        # A producer can append source_attribution; match COPY's name-based column semantics.
        return await archive_override("canonical_schema_identity", canonical_schema_identity)(
            session, relation_oid, schema_name
        )
    sequence_by_table = {
        owner_table: (sequence_name, owner_column)
        for sequence_name, owner_table, owner_column in owned_sequences_map.get(importer_id, ())
    }
    if table_name not in sequence_by_table:
        return await catalog_identity._schema_identity(session, relation_oid, schema_name, table_name)
    columns = await catalog_identity._catalog_columns(session, relation_oid)
    constraints = await catalog_identity._catalog_constraints(session, relation_oid, schema_name)
    indexes = await catalog_identity._catalog_indexes(session, relation_oid)
    expected_sequence, expected_column = sequence_by_table[table_name]
    source_sequence = await source_owned_seq_fn(session, relation_oid, expected_column)
    default_pattern = re.compile(
        rf"nextval\('(?:\"?{re.escape(schema_name)}\"?\.)?"
        rf"\"?{re.escape(source_sequence)}\"?\'::regclass\)"
    )
    has_owned_sequence_default = False
    for column in columns:
        default_expression = column.get("default_expression")
        if isinstance(default_expression, str) and "nextval(" in default_expression:
            if (
                has_owned_sequence_default
                or column.get("attname") != expected_column
                or default_pattern.fullmatch(default_expression) is None
            ):
                raise ReferenceFamilyArchiveError("reference family owned sequence default is unsupported")
            has_owned_sequence_default = True
            column["default_expression"] = f"reference-family-owned-sequence:{expected_sequence}"
    if not has_owned_sequence_default:
        raise ReferenceFamilyArchiveError("reference family owned sequence default is unavailable")
    catalog_identity._reject_schema_qualified_expressions(schema_name, columns, constraints, indexes)
    return catalog_identity._canonical_digest(
        {
            "table_name": table_name,
            "columns": columns,
            "constraints": constraints,
            "indexes": indexes,
        }
    )


async def _source_owned_sequence(session: Any, relation_oid: int, column_name: str) -> str:
    """Identify the exact SERIAL sequence owned and referenced by a source column."""
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    sequence_records = list(
        (
            await session.execute(
                text(
                    "SELECT sequence.relname AS sequence_name FROM pg_catalog.pg_class AS owner_table "
                    "JOIN pg_catalog.pg_attribute AS owner_column "
                    "ON owner_column.attrelid=owner_table.oid AND owner_column.attname=:column_name "
                    "JOIN pg_catalog.pg_depend AS ownership "
                    "ON ownership.classid='pg_class'::regclass AND ownership.objid<>owner_table.oid "
                    "AND ownership.objsubid=0 AND ownership.refclassid='pg_class'::regclass "
                    "AND ownership.refobjid=owner_table.oid AND ownership.refobjsubid=owner_column.attnum "
                    "AND ownership.deptype='a' "
                    "JOIN pg_catalog.pg_class AS sequence ON sequence.oid=ownership.objid "
                    "AND sequence.relkind='S' AND sequence.relnamespace=owner_table.relnamespace "
                    "JOIN pg_catalog.pg_attrdef AS default_value "
                    "ON default_value.adrelid=owner_table.oid AND default_value.adnum=owner_column.attnum "
                    "JOIN pg_catalog.pg_depend AS default_reference "
                    "ON default_reference.classid='pg_attrdef'::regclass "
                    "AND default_reference.objid=default_value.oid "
                    "AND default_reference.refclassid='pg_class'::regclass "
                    "AND default_reference.refobjid=sequence.oid AND default_reference.deptype='n' "
                    "WHERE owner_table.oid=:relation_oid"
                ),
                {"relation_oid": relation_oid, "column_name": column_name},
            )
        ).mappings()
    )
    if len(sequence_records) != 1 or identifier_re.fullmatch(sequence_records[0]["sequence_name"]) is None:
        raise ReferenceFamilyArchiveError("reference family owned sequence is unavailable")
    return str(sequence_records[0]["sequence_name"])


async def _canonical_table_receipt(
    session: Any,
    importer_id: str,
    schema_name: str,
    model_type: Any,
) -> ReferenceTableReceipt:
    relation_oid_fn = archive_attr("_relation_oid")
    archive_name = archive_override("archive_table_name", archive_table_name)()
    relation_oid = await relation_oid_fn(session, schema_name, archive_name)
    if relation_oid is None:
        raise ReferenceFamilyArchiveError("canonical source model is unavailable")

    def qualified(schema: str, name: str) -> str:
        """Quote the trusted model's exact SOURCE relation."""
        return f"{_quoted(schema)}.{_quoted(name)}"

    predicate = canonical_reference_filter(importer_id, schema_name, qualified)
    count = await session.scalar(
        text(f"SELECT count(*) FROM {qualified(schema_name, archive_name)} canonical {predicate}")
    )
    return ReferenceTableReceipt(
        model_type.__name__,
        model_type.__tablename__,
        await archive_override("canonical_schema_identity", canonical_schema_identity)(
            session, relation_oid, schema_name
        ),
        count,
    )


async def _family_manifest(
    session: Any,
    *,
    spec: ReferenceFamilySpec,
    schema_name: str,
    source_metadata: Mapping[str, Any],
    dependencies: Mapping[str, str] | None = None,
    auxiliary: Mapping[str, Any] | None = None,
    publication: Mapping[str, Any] | None = None,
    source_serving_generation: ReferenceFamilyServingGeneration | None = None,
) -> ReferenceFamilyManifest:
    table_receipt_fn = archive_override("_table_receipt", _table_receipt)
    canonical_table_receipt_fn = archive_override("_canonical_table_receipt", _canonical_table_receipt)
    is_source = spec.importer_id in TERMINAL_CAPTURE_IMPORTERS and publication is not None
    metadata, metadata_sha256 = _source_metadata(source_metadata)
    receipts = tuple(
        [
            await canonical_table_receipt_fn(session, spec.importer_id, schema_name, model_type)
            if publication is not None and model_type.__tablename__ == STAGE_TABLE
            else await table_receipt_fn(
                session,
                importer_id=spec.importer_id,
                schema_name=schema_name,
                model_type=model_type,
                is_source=is_source,
            )
            for model_type in spec.model_types
        ]
    )
    schema_sha256 = _schema_digest(receipts)
    if spec.importer_id == "mrf" and STAGE_TABLE in spec.table_names:
        auxiliary = (
            _canonical_model_receipt(publication)
            if publication is not None
            else auxiliary or _canonical_model_receipt()
        )
    elif spec.importer_id == "mrf":
        auxiliary = await _mrf_auxiliary_receipt(
            session,
            schema_name,
            is_source=auxiliary is None,
            publication=publication if auxiliary is None else auxiliary,
            native_set=publication is not None and "native_address_coverage" in publication,
        )
    return ReferenceFamilyManifest(
        spec.importer_id,
        receipts,
        metadata,
        metadata_sha256,
        schema_sha256,
        _dependency_packages(spec.importer_id, {} if dependencies is None else dependencies),
        auxiliary,
        "tracked-generation" if source_serving_generation is not None else "manual-only",
        source_serving_generation,
    )


def _dependency_packages(importer_id: str, value: object) -> dict[str, str]:
    """Keep dependency identity portable: exact package hashes, never local OIDs."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    if not isinstance(value, Mapping) or len(value) > 32 or set(value) != set(spec_fn(importer_id).dependencies):
        raise ReferenceFamilyArchiveError("reference family dependencies are invalid")
    if any(
        not isinstance(name, str)
        or re.fullmatch(r"[a-z][a-z0-9_-]{0,127}", name) is None
        or name == importer_id
        or not isinstance(package_id, str)
        or re.fullmatch(r"[0-9a-f]{64}", package_id) is None
        for name, package_id in value.items()
    ):
        raise ReferenceFamilyArchiveError("reference family dependencies are invalid")
    return dict(sorted(value.items()))


def reference_family_profile_contract(manifest: ReferenceFamilyManifest) -> str:
    """Keep legacy row-hash payloads distinct from the explicit native set-proof envelope."""
    if manifest.importer_id == "nucc":
        return archive_override("NUCC_CONTRACT", NUCC_CONTRACT)
    if manifest.importer_id == "mrf":
        if not isinstance(manifest.auxiliary, Mapping):
            raise ReferenceFamilyArchiveError("MRF canonical auxiliary receipt is invalid")
        if manifest.auxiliary.get("contract") in archive_override("MODEL_CLOSURE_CONTRACTS", MODEL_CLOSURE_CONTRACTS):
            return archive_override("TYPED_MRF_CONTRACT", TYPED_MRF_CONTRACT)
        if manifest.auxiliary.get("contract") == archive_override("_AUX_NATIVE_SET_CONTRACT", _AUX_NATIVE_SET_CONTRACT):
            return archive_override("MRF_CONTRACT", MRF_CONTRACT)
    return archive_override("CONTRACT", CONTRACT)
