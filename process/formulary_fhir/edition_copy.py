# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded asyncpg COPY loader and set-based verifier for named formulary editions."""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process.formulary_fhir.edition_schema import (
    CURRENT_EDITION_TABLE,
    EDITION_BUILD_TABLE,
    EDITION_TABLES,
    POINTER_SCHEMA,
    build_edition_indexes,
    create_candidate_schema,
    edition_build_lock_key,
    edition_schema_name,
    lockdown_edition_privileges,
    validate_catalog_schema,
    validate_edition_schema_name,
)
from process.formulary_fhir.parser import resolve_alternative_references
from process.formulary_fhir.repository_admission_proof import ALTERNATIVE_EVIDENCE_DOMAIN
from process.formulary_fhir.repository_batch import medication_version_id
from process.formulary_fhir.repository_proof import CORRECTED_VARIANT_DOMAIN, source_medication_variant_hash
from process.formulary_fhir.repository_shared import (
    PublicationIntent,
    aggregate_hash,
    intent_flags,
    json_object,
    json_text,
    membership_hash,
    stable_id,
    strict_hash,
    strict_text,
    utc_timestamp,
)
from process.formulary_fhir.types import AlternativeCorrection, CoveragePlanRecord, MedicationRecord

DEFAULT_COPY_BATCH_ROWS = 25_000
DEFAULT_COPY_BATCH_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_DEDUP_CACHE_ENTRIES = 250_000

_HEADER_COLUMNS = (
    "dataset_id",
    "source_id",
    "run_id",
    "previous_dataset_id",
    "cutoff_at",
    "acquisition_contract_hash",
    "publish_requested",
    "seed_eligible",
    "list_count",
    "alias_count",
    "medication_count",
    "alternative_count",
    "coverage_hash",
    "membership_hash",
    "alternative_hash",
    "published_at",
    "coverage_required",
    "coverage_expected_artifact_count",
    "coverage_included_artifact_count",
    "coverage_missing_artifact_count",
    "summary_json",
)
_PLAN_COLUMNS = (
    "public_id",
    "upstream_list_id",
    "canonical_identity",
    "coverage_version_id",
    "upstream_version_id",
    "upstream_last_updated",
    "status",
    "title",
    "name",
    "period_start",
    "period_end",
    "upstream_date",
    "content_hash",
    "metadata_json",
)
_ALIAS_COLUMNS = (
    "alias_id",
    "public_id",
    "source_plan_identifier",
    "alias_version_id",
    "expected_count",
    "membership_count",
    "membership_hash",
    "cutoff_at",
    "acquisition_mode",
)
_CODINGS_COLUMNS = ("codings_hash", "codings_json")
_METADATA_COLUMNS = ("metadata_hash", "metadata_json")
_MEDICATION_COLUMNS = (
    "medication_version_id",
    "upstream_medication_id",
    "upstream_version_id",
    "upstream_last_updated",
    "status",
    "drug_name",
    "rxnorm_id",
    "ndc11",
    "content_hash",
    "codings_hash",
    "metadata_hash",
)
_MEMBERSHIP_COLUMNS = (
    "alias_version_id",
    "upstream_medication_id",
    "medication_version_id",
    "rxnorm_id",
    "drug_tier",
    "prior_authorization",
    "step_therapy",
    "quantity_limit",
    "variant_hash",
)
_ALTERNATIVE_COLUMNS = (
    "alias_version_id",
    "upstream_medication_id",
    "raw_reference",
    "corrected_reference",
    "resolved_medication_id",
    "resolved",
    "rule_version",
    "evidence_json",
)
_COLUMNS_BY_TABLE = {
    "edition_header": _HEADER_COLUMNS,
    "coverage_plan": _PLAN_COLUMNS,
    "drug_plan_alias": _ALIAS_COLUMNS,
    "medication_codings": _CODINGS_COLUMNS,
    "medication_metadata": _METADATA_COLUMNS,
    "medication": _MEDICATION_COLUMNS,
    "alias_membership": _MEMBERSHIP_COLUMNS,
    "alternative": _ALTERNATIVE_COLUMNS,
}
_EMPTY_ALTERNATIVE_HASH = hashlib.sha256(f"{ALTERNATIVE_EVIDENCE_DOMAIN}\n".encode("ascii")).hexdigest()
_EMPTY_MEMBERSHIP_HASH = hashlib.sha256(b"").hexdigest()


class NamedEditionVerificationError(RuntimeError):
    """Report a concrete set-based or aggregate proof failure on a candidate edition."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True, slots=True)
class NamedEditionCoverage:
    """Verified artifact coverage embedded directly inside edition_header."""

    expected_artifact_count: int
    included_artifact_count: int
    missing_artifact_count: int

    def __post_init__(self) -> None:
        if (
            type(self.expected_artifact_count) is not int
            or type(self.included_artifact_count) is not int
            or type(self.missing_artifact_count) is not int
            or self.expected_artifact_count <= 0
            or not 1 <= self.included_artifact_count <= self.expected_artifact_count
            or self.missing_artifact_count != self.expected_artifact_count - self.included_artifact_count
        ):
            raise ValueError("formulary_edition_coverage_invalid")


@dataclass(frozen=True, slots=True)
class NamedEditionSpec:
    """Immutable identity and provenance inputs for one named formulary edition build."""

    catalog_schema: str
    source_id: str
    dataset_id: str
    run_id: str
    previous_dataset_id: str | None
    cutoff_at: dt.datetime
    acquisition_contract_hash: str
    intent: PublicationIntent
    alternative_correction: AlternativeCorrection | None = None
    coverage: NamedEditionCoverage | None = None
    summary_extra_by_field: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        validate_catalog_schema(self.catalog_schema)
        strict_text(self.source_id, "source id", 64)
        strict_text(self.dataset_id, "dataset id", 64)
        strict_text(self.run_id, "run id", 64)
        if self.previous_dataset_id is not None:
            strict_text(self.previous_dataset_id, "previous dataset id", 64)
        utc_timestamp(self.cutoff_at, "edition cutoff")
        strict_hash(self.acquisition_contract_hash, "acquisition contract hash")
        intent_flags(self.intent)
        if self.alternative_correction is not None and type(self.alternative_correction) is not AlternativeCorrection:
            raise ValueError("formulary_edition_alternative_correction_invalid")
        if self.coverage is not None and type(self.coverage) is not NamedEditionCoverage:
            raise ValueError("formulary_edition_coverage_invalid")


@dataclass(frozen=True, slots=True)
class NamedEditionBuildResult:
    """Verified aggregate proofs returned after COPY, indexing, and set-based checks."""

    catalog_schema: str
    source_id: str
    dataset_id: str
    run_id: str
    schema_name: str
    list_count: int
    alias_count: int
    medication_count: int
    alternative_count: int
    coverage_hash: str
    membership_hash: str
    alternative_hash: str
    coverage_required: bool
    coverage_expected_artifact_count: int | None
    coverage_included_artifact_count: int | None
    coverage_missing_artifact_count: int | None


@dataclass(frozen=True, slots=True)
class EditionBuildOptions:
    """Optional batching, vacuum, and privilege-lockdown settings for edition builds."""

    copy_batch_rows: int = DEFAULT_COPY_BATCH_ROWS
    copy_batch_bytes: int = DEFAULT_COPY_BATCH_BYTES
    max_dedup_cache_entries: int = DEFAULT_MAX_DEDUP_CACHE_ENTRIES
    should_vacuum: bool = True
    should_lockdown: bool = False
    reader_roles: tuple[str, ...] = ()
    writer_roles: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class EditionPlanBundle:
    """One coverage plan paired with medication tuples keyed by source plan identifier."""

    plan: CoveragePlanRecord
    medications_by_alias: Mapping[str, Sequence[MedicationRecord]]
    acquisition_mode: str = "full"


def _estimate_tuple_bytes(tuple_entry: tuple[Any, ...]) -> int:
    total_bytes = 64
    for element in tuple_entry:
        if isinstance(element, str):
            total_bytes += len(element)
    return total_bytes


def _codings_payload_json(medication: MedicationRecord) -> str:
    return json_text(
        [
            {
                "system": coding.system,
                "code": coding.code,
                "display": coding.display,
                "version": coding.version,
            }
            for coding in medication.codings
        ]
    )


def _metadata_payload_json(medication: MedicationRecord) -> str:
    return json_text(
        {
            "raw_extensions": medication.raw_extensions,
            "source_plan_identifiers": medication.source_plan_identifiers,
            "alternative_references": medication.alternative_references,
        }
    )


def _sha256_text(text_content: str) -> str:
    return hashlib.sha256(text_content.encode("utf-8")).hexdigest()


async def _has_build_table(connection: Any) -> bool:
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    return bool(await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", build_ref))


async def _upsert_build_status(
    connection: Any,
    spec: NamedEditionSpec,
    schema_name: str,
    status: str,
) -> None:
    if not await _has_build_table(connection):
        return
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    async with connection.transaction():
        await connection.execute(
            f"INSERT INTO {build_ref} (schema_name, catalog_schema, source_id, dataset_id, run_id, status, updated_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp()) "
            "ON CONFLICT (schema_name) DO UPDATE SET "
            "catalog_schema = EXCLUDED.catalog_schema, "
            "source_id = EXCLUDED.source_id, "
            "dataset_id = EXCLUDED.dataset_id, "
            "run_id = EXCLUDED.run_id, "
            "status = EXCLUDED.status, "
            "updated_at = clock_timestamp(), "
            "retired_at = CASE WHEN EXCLUDED.status IN ('failed', 'retired') THEN clock_timestamp() ELSE NULL END",
            schema_name,
            spec.catalog_schema,
            spec.source_id,
            spec.dataset_id,
            spec.run_id,
            status,
        )


async def _touch_build_heartbeat(connection: Any, schema_name: str) -> None:
    if not await _has_build_table(connection):
        return
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    await connection.execute(
        f"UPDATE {build_ref} SET updated_at = clock_timestamp() WHERE schema_name = $1 AND status = 'building'",
        schema_name,
    )


async def _is_schema_active_pointer(connection: Any, schema_name: str) -> bool:
    pointer_ref = storage_relation(POINTER_SCHEMA, CURRENT_EDITION_TABLE)
    if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", pointer_ref):
        return False
    return bool(
        await connection.fetchval(
            f"SELECT EXISTS (SELECT 1 FROM {pointer_ref} WHERE schema_name = $1 OR previous_schema_name = $1)",
            schema_name,
        )
    )


async def _drop_abandoned_candidate_schema(connection: Any, schema_name: str) -> None:
    """Drop an unreferenced leftover schema before retrying the same deterministic build."""
    has_namespace = await connection.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
        schema_name,
    )
    if not has_namespace:
        return
    if await _is_schema_active_pointer(connection, schema_name):
        raise RuntimeError("formulary_edition_schema_is_currently_referenced")
    schema_ident = storage_identifier(schema_name)
    async with connection.transaction():
        await connection.execute("SET LOCAL lock_timeout = '250ms'")
        await connection.execute(f"GRANT USAGE ON SCHEMA {schema_ident} TO CURRENT_USER")
        await connection.execute(f"DROP SCHEMA IF EXISTS {schema_ident} CASCADE")


class NamedEditionBuilder:
    """Stream formulary plans and medications into an isolated edition via bounded COPY."""

    def __init__(
        self,
        connection: Any,
        spec: NamedEditionSpec,
        *,
        copy_batch_rows: int = DEFAULT_COPY_BATCH_ROWS,
        copy_batch_bytes: int = DEFAULT_COPY_BATCH_BYTES,
        max_dedup_cache_entries: int = DEFAULT_MAX_DEDUP_CACHE_ENTRIES,
    ) -> None:
        if copy_batch_rows < 1 or copy_batch_bytes < 1024 or max_dedup_cache_entries < 1:
            raise ValueError("formulary_edition_copy_bounds_invalid")
        self._connection = connection
        self.spec = spec
        self.schema_name = edition_schema_name(spec.catalog_schema, spec.source_id, spec.dataset_id)
        self._copy_batch_rows = copy_batch_rows
        self._copy_batch_bytes = copy_batch_bytes
        self._max_dedup_cache_entries = max_dedup_cache_entries
        self._buffers_by_table: dict[str, list[tuple[Any, ...]]] = {
            table_name: [] for table_name in EDITION_TABLES if table_name != "edition_header"
        }
        self._buffer_bytes_by_table: dict[str, int] = {table_name: 0 for table_name in self._buffers_by_table}
        self._seen_codings: set[str] = set()
        self._seen_metadata: set[str] = set()
        self._seen_medications_by_id: dict[str, tuple[str, str]] = {}
        self._has_dedup_overflow: set[str] = set()
        self._expected_aliases_by_key: dict[tuple[str, str], str] = {}
        self._written_alias_keys: set[tuple[str, str]] = set()
        self._seen_public_ids: set[str] = set()
        self._coverage_proof_lines: list[str] = []
        self._membership_proof_lines: list[str] = []
        self._medication_membership_count = 0
        self._alternative_count = 0
        self._has_build_lock = False
        self._is_started = False
        self._is_finalized = False

    async def close(self) -> None:
        """Release the session advisory lock protecting an in-progress build."""
        if not self._has_build_lock:
            return
        self._has_build_lock = False
        lock_key = edition_build_lock_key(self.schema_name)
        with suppress(Exception):
            await self._connection.fetchval("SELECT pg_advisory_unlock(hashtextextended($1, 0))", lock_key)

    async def begin(self) -> str:
        """Register the candidate build and create the unindexed isolated edition schema."""
        if self._is_started:
            raise RuntimeError("formulary_edition_builder_already_started")
        lock_key = edition_build_lock_key(self.schema_name)
        has_lock = bool(
            await self._connection.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", lock_key)
        )
        if not has_lock:
            raise RuntimeError("formulary_edition_build_in_progress")
        self._has_build_lock = True
        try:
            await _drop_abandoned_candidate_schema(self._connection, self.schema_name)
            await _upsert_build_status(self._connection, self.spec, self.schema_name, "building")
            await create_candidate_schema(self._connection, self.schema_name)
        except BaseException:
            await self.close()
            raise
        self._is_started = True
        return self.schema_name

    async def _flush_table(self, table_name: str) -> None:
        buffered = self._buffers_by_table[table_name]
        if not buffered:
            return
        await self._connection.copy_records_to_table(
            table_name,
            schema_name=self.schema_name,
            columns=_COLUMNS_BY_TABLE[table_name],
            records=buffered,
        )
        buffered.clear()
        self._buffer_bytes_by_table[table_name] = 0
        await _touch_build_heartbeat(self._connection, self.schema_name)

    async def _append_copy_row(self, table_name: str, entry: tuple[Any, ...]) -> None:
        self._buffers_by_table[table_name].append(entry)
        self._buffer_bytes_by_table[table_name] += _estimate_tuple_bytes(entry)
        if (
            len(self._buffers_by_table[table_name]) >= self._copy_batch_rows
            or self._buffer_bytes_by_table[table_name] >= self._copy_batch_bytes
        ):
            await self._flush_table(table_name)

    async def add_coverage_plan(self, plan: CoveragePlanRecord) -> dict[str, str]:
        """Buffer one coverage plan and register its expected source-plan aliases."""
        if not self._is_started or self._is_finalized:
            raise RuntimeError("formulary_edition_builder_not_open")
        strict_hash(plan.content_hash, "coverage content hash")
        if plan.public_id in self._seen_public_ids:
            raise RuntimeError("formulary_edition_duplicate_coverage_plan")
        if not plan.source_plan_identifiers:
            raise RuntimeError("formulary_edition_plan_aliases_empty")
        self._seen_public_ids.add(plan.public_id)
        coverage_version_id = stable_id("ffcv_", self.spec.source_id, plan.public_id, plan.content_hash)
        metadata_json = json_text(
            {
                "raw_identifiers": plan.raw_identifiers,
                "raw_extensions": plan.raw_extensions,
                "source_plan_identifiers": plan.source_plan_identifiers,
            }
        )
        await self._append_copy_row(
            "coverage_plan",
            (
                plan.public_id,
                plan.upstream_list_id,
                plan.canonical_identity,
                coverage_version_id,
                plan.upstream_version_id,
                utc_timestamp(plan.upstream_last_updated, "coverage last updated"),
                plan.status,
                plan.title,
                plan.name,
                utc_timestamp(plan.period_start, "coverage period start") if plan.period_start is not None else None,
                utc_timestamp(plan.period_end, "coverage period end") if plan.period_end is not None else None,
                utc_timestamp(plan.upstream_date, "coverage upstream date") if plan.upstream_date is not None else None,
                plan.content_hash,
                metadata_json,
            ),
        )
        self._coverage_proof_lines.append(
            "\x1f".join(
                (
                    self.spec.source_id,
                    plan.public_id,
                    plan.canonical_identity,
                    coverage_version_id,
                    plan.content_hash,
                )
            )
        )
        alias_ids_by_plan_id: dict[str, str] = {}
        for source_plan_identifier in sorted(set(plan.source_plan_identifiers)):
            alias_id = stable_id("ffa_", self.spec.source_id, plan.public_id, source_plan_identifier)
            self._expected_aliases_by_key[(plan.public_id, source_plan_identifier)] = alias_id
            alias_ids_by_plan_id[source_plan_identifier] = alias_id
        return alias_ids_by_plan_id

    async def _buffer_medication_parts(self, medication: MedicationRecord) -> str:
        med_version_id = medication_version_id(self.spec.source_id, medication)
        codings_json = _codings_payload_json(medication)
        codings_hash = _sha256_text(codings_json)
        if codings_hash not in self._seen_codings:
            if len(self._seen_codings) < self._max_dedup_cache_entries:
                self._seen_codings.add(codings_hash)
            else:
                self._has_dedup_overflow.add("medication_codings")
            await self._append_copy_row("medication_codings", (codings_hash, codings_json))

        metadata_json = _metadata_payload_json(medication)
        metadata_hash = _sha256_text(metadata_json)
        if metadata_hash not in self._seen_metadata:
            if len(self._seen_metadata) < self._max_dedup_cache_entries:
                self._seen_metadata.add(metadata_hash)
            else:
                self._has_dedup_overflow.add("medication_metadata")
            await self._append_copy_row("medication_metadata", (metadata_hash, metadata_json))

        identity_pair = (medication.upstream_medication_id, medication.content_hash)
        existing_pair = self._seen_medications_by_id.get(med_version_id)
        if existing_pair is not None:
            if existing_pair != identity_pair:
                raise RuntimeError("formulary_edition_medication_collision")
            return med_version_id
        if len(self._seen_medications_by_id) < self._max_dedup_cache_entries:
            self._seen_medications_by_id[med_version_id] = identity_pair
        else:
            self._has_dedup_overflow.add("medication")
        await self._append_copy_row(
            "medication",
            (
                med_version_id,
                medication.upstream_medication_id,
                medication.upstream_version_id,
                utc_timestamp(medication.upstream_last_updated, "medication last updated"),
                medication.status,
                medication.drug_name,
                medication.rxnorm_id,
                medication.ndc11,
                medication.content_hash,
                codings_hash,
                metadata_hash,
            ),
        )
        return med_version_id

    async def _buffer_alias_alternatives(
        self,
        alias_id: str,
        alias_version_id: str,
        medications: Sequence[MedicationRecord],
        known_medication_ids: set[str],
    ) -> None:
        evidence_json = json_text({"same_alias": True})
        for medication in medications:
            if not medication.alternative_references:
                continue
            evidence_entries = resolve_alternative_references(
                medication.alternative_references,
                known_medication_ids=known_medication_ids,
                correction=self.spec.alternative_correction,
            )
            for evidence in evidence_entries:
                await self._append_copy_row(
                    "alternative",
                    (
                        alias_version_id,
                        medication.upstream_medication_id,
                        evidence.raw_reference,
                        evidence.corrected_reference,
                        evidence.resolved_medication_id,
                        evidence.is_resolved,
                        evidence.rule_version,
                        evidence_json,
                    ),
                )
                self._alternative_count += 1

    def _prepare_alias_records(
        self,
        source_plan_identifier: str,
        medications: Sequence[MedicationRecord],
    ) -> tuple[tuple[MedicationRecord, ...], dict[str, str], str]:
        medications_by_id: dict[str, MedicationRecord] = {}
        for medication in medications:
            strict_hash(medication.content_hash, "medication content hash")
            if medication.source_plan_identifiers and source_plan_identifier not in medication.source_plan_identifiers:
                raise RuntimeError("formulary_edition_medication_source_plan_invalid")
            if medication.upstream_medication_id in medications_by_id:
                raise RuntimeError("formulary_edition_duplicate_alias_medication")
            medications_by_id[medication.upstream_medication_id] = medication
        sorted_medications = tuple(medications_by_id[med_id] for med_id in sorted(medications_by_id))
        variants_by_id = {
            med.upstream_medication_id: source_medication_variant_hash(med, self.spec.alternative_correction)
            for med in sorted_medications
        }
        return sorted_medications, variants_by_id, membership_hash(variants_by_id)

    async def _buffer_alias_memberships(
        self,
        alias_version_id: str,
        sorted_medications: tuple[MedicationRecord, ...],
        variants_by_id: Mapping[str, str],
    ) -> None:
        for medication in sorted_medications:
            med_version_id = await self._buffer_medication_parts(medication)
            await self._append_copy_row(
                "alias_membership",
                (
                    alias_version_id,
                    medication.upstream_medication_id,
                    med_version_id,
                    medication.rxnorm_id,
                    medication.drug_tier,
                    medication.prior_authorization,
                    medication.step_therapy,
                    medication.quantity_limit,
                    variants_by_id[medication.upstream_medication_id],
                ),
            )

    async def add_alias_medications(
        self,
        public_id: str,
        source_plan_identifier: str,
        medications: Sequence[MedicationRecord],
        *,
        acquisition_mode: str = "full",
    ) -> str:
        """Buffer one alias version, its medications, memberships, and alternatives."""
        if not self._is_started or self._is_finalized:
            raise RuntimeError("formulary_edition_builder_not_open")
        alias_key = (public_id, source_plan_identifier)
        alias_id = self._expected_aliases_by_key.get(alias_key)
        if alias_id is None:
            raise RuntimeError("formulary_edition_unknown_alias")
        if alias_key in self._written_alias_keys:
            raise RuntimeError("formulary_edition_duplicate_alias")
        self._written_alias_keys.add(alias_key)

        sorted_medications, variants_by_id, computed_membership_hash = self._prepare_alias_records(
            source_plan_identifier, medications
        )
        alias_version_id = stable_id("ffav_", self.spec.source_id, alias_id, computed_membership_hash)
        expected_count = len(sorted_medications)
        await self._append_copy_row(
            "drug_plan_alias",
            (
                alias_id,
                public_id,
                source_plan_identifier,
                alias_version_id,
                expected_count,
                expected_count,
                computed_membership_hash,
                utc_timestamp(self.spec.cutoff_at, "edition cutoff"),
                acquisition_mode,
            ),
        )
        await self._buffer_alias_memberships(alias_version_id, sorted_medications, variants_by_id)
        await self._buffer_alias_alternatives(alias_id, alias_version_id, sorted_medications, set(variants_by_id))
        self._medication_membership_count += expected_count
        self._membership_proof_lines.append(
            "\x1f".join(
                (
                    self.spec.source_id,
                    public_id,
                    source_plan_identifier,
                    alias_id,
                    alias_version_id,
                    str(expected_count),
                    computed_membership_hash,
                )
            )
        )
        return alias_version_id

    async def _deduplicate_overflow_tables(self) -> None:
        if not self._has_dedup_overflow:
            return
        dedup_specs = (
            ("medication_codings", "codings_hash", "codings_json"),
            ("medication_metadata", "metadata_hash", "metadata_json"),
            ("medication", "medication_version_id", "content_hash"),
        )
        async with self._connection.transaction():
            for table_name, key_col, conflict_col in dedup_specs:
                if table_name not in self._has_dedup_overflow:
                    continue
                relation = storage_relation(self.schema_name, table_name)
                conflict_count = await self._connection.fetchval(
                    f"SELECT count(*) FROM ("
                    f"  SELECT {key_col} FROM {relation} GROUP BY {key_col} HAVING count(DISTINCT {conflict_col}) > 1"
                    f") AS conflicts"
                )
                if int(conflict_count or 0) > 0:
                    raise RuntimeError(f"formulary_edition_{table_name}_collision")
                await self._connection.execute(
                    f"DELETE FROM {relation} AS dup USING ("
                    f"  SELECT ctid FROM ("
                    f"    SELECT ctid, row_number() OVER (PARTITION BY {key_col} ORDER BY ctid) AS rn FROM {relation}"
                    f"  ) ranked WHERE rn > 1"
                    f") AS excess WHERE dup.ctid = excess.ctid"
                )

    async def _stream_computed_alternative_hash(self) -> str:
        if self._alternative_count == 0:
            return _EMPTY_ALTERNATIVE_HASH
        async with self._connection.transaction(readonly=True):
            observed_count, digest_hex = await _stream_alternative_hash(self._connection, self.schema_name)
        if observed_count != self._alternative_count:
            raise NamedEditionVerificationError(
                "alternative_count_mismatch", f"{observed_count} != {self._alternative_count}"
            )
        return digest_hex

    async def _write_edition_header(self) -> None:
        publish_requested, seed_eligible = intent_flags(self.spec.intent)
        computed_coverage_hash = aggregate_hash("fhir-formulary-coverage-v1", self._coverage_proof_lines)
        computed_membership_hash = aggregate_hash("fhir-formulary-membership-v1", self._membership_proof_lines)
        computed_alternative_hash = await self._stream_computed_alternative_hash()
        coverage = self.spec.coverage
        summary_by_field: dict[str, Any] = {
            **dict(self.spec.summary_extra_by_field),
            "acquisition_contract_hash": self.spec.acquisition_contract_hash,
            "list_count": len(self._seen_public_ids),
            "alias_count": len(self._written_alias_keys),
            "medication_membership_count": self._medication_membership_count,
            "alternative_count": self._alternative_count,
        }
        if self.spec.alternative_correction is not None:
            summary_by_field["alternative_correction"] = {
                "prefix": self.spec.alternative_correction.prefix,
                "rule_version": self.spec.alternative_correction.rule_version,
            }
        header_tuple = (
            self.spec.dataset_id,
            self.spec.source_id,
            self.spec.run_id,
            self.spec.previous_dataset_id,
            utc_timestamp(self.spec.cutoff_at, "edition cutoff"),
            self.spec.acquisition_contract_hash,
            publish_requested,
            seed_eligible,
            len(self._seen_public_ids),
            len(self._written_alias_keys),
            self._medication_membership_count,
            self._alternative_count,
            computed_coverage_hash,
            computed_membership_hash,
            computed_alternative_hash,
            None,
            coverage is not None,
            coverage.expected_artifact_count if coverage is not None else None,
            coverage.included_artifact_count if coverage is not None else None,
            coverage.missing_artifact_count if coverage is not None else None,
            json_text(summary_by_field),
        )
        await self._connection.copy_records_to_table(
            "edition_header",
            schema_name=self.schema_name,
            columns=_HEADER_COLUMNS,
            records=(header_tuple,),
        )

    async def finalize(
        self,
        *,
        should_vacuum: bool = True,
        should_lockdown: bool = False,
        reader_roles: Sequence[str] = (),
        writer_roles: Sequence[str] = (),
    ) -> NamedEditionBuildResult:
        """Flush buffers, index, verify via set-based anti-joins, and freeze the candidate."""
        if not self._is_started or self._is_finalized:
            raise RuntimeError("formulary_edition_builder_not_open")
        try:
            if not self._seen_public_ids:
                raise NamedEditionVerificationError("empty_coverage_plans", "edition has no coverage plans")
            if self._written_alias_keys != set(self._expected_aliases_by_key):
                raise NamedEditionVerificationError("incomplete_aliases", "not every plan alias was written")
            for table_name in tuple(self._buffers_by_table):
                await self._flush_table(table_name)
            await self._deduplicate_overflow_tables()
            await self._write_edition_header()
            await build_edition_indexes(self._connection, self.schema_name)
            verified = await verify_named_edition(
                self._connection, self.schema_name, catalog_schema=self.spec.catalog_schema
            )
            if should_vacuum:
                await vacuum_freeze_edition(self._connection, self.schema_name)
            if should_lockdown:
                await lockdown_edition_privileges(
                    self._connection,
                    self.schema_name,
                    self.spec.catalog_schema,
                    reader_roles=reader_roles,
                    writer_roles=writer_roles,
                )
            await _upsert_build_status(self._connection, self.spec, self.schema_name, "verified")
            self._is_finalized = True
            return verified
        except BaseException:
            await _upsert_build_status(self._connection, self.spec, self.schema_name, "failed")
            raise
        finally:
            await self.close()


def _plan_and_alias_anti_join_queries(schema_name: str) -> dict[str, str]:
    plan_rel = storage_relation(schema_name, "coverage_plan")
    alias_rel = storage_relation(schema_name, "drug_plan_alias")
    mem_rel = storage_relation(schema_name, "alias_membership")
    return {
        "orphan_alias_plan": (
            f"SELECT count(*) FROM {alias_rel} a "
            f"WHERE NOT EXISTS (SELECT 1 FROM {plan_rel} p WHERE p.public_id = a.public_id)"
        ),
        "plan_alias_metadata_invalid": (
            f"SELECT count(*) FROM {plan_rel} p "
            "WHERE jsonb_typeof(p.metadata_json->'source_plan_identifiers') IS DISTINCT FROM 'array' "
            "   OR jsonb_array_length(p.metadata_json->'source_plan_identifiers') = 0 "
            "   OR (SELECT count(DISTINCT elem) FROM jsonb_array_elements_text(p.metadata_json->'source_plan_identifiers') elem) "
            "      <> jsonb_array_length(p.metadata_json->'source_plan_identifiers')"
        ),
        "plan_alias_set_mismatch": (
            "SELECT count(*) FROM ("
            f"  SELECT p.public_id, elem AS source_plan_identifier "
            f"  FROM {plan_rel} p, LATERAL jsonb_array_elements_text(p.metadata_json->'source_plan_identifiers') elem "
            "  EXCEPT "
            f"  SELECT a.public_id, a.source_plan_identifier FROM {alias_rel} a"
            ") AS missing_aliases"
        ),
        "plan_alias_extra_mismatch": (
            "SELECT count(*) FROM ("
            f"  SELECT a.public_id, a.source_plan_identifier FROM {alias_rel} a "
            "  EXCEPT "
            f"  SELECT p.public_id, elem AS source_plan_identifier "
            f"  FROM {plan_rel} p, LATERAL jsonb_array_elements_text(p.metadata_json->'source_plan_identifiers') elem"
            ") AS extra_aliases"
        ),
        "orphan_membership_alias": (
            f"SELECT count(*) FROM {mem_rel} m "
            f"WHERE NOT EXISTS (SELECT 1 FROM {alias_rel} a WHERE a.alias_version_id = m.alias_version_id)"
        ),
        "alias_membership_count_mismatch": (
            f"SELECT count(*) FROM {alias_rel} a "
            f"LEFT JOIN (SELECT alias_version_id, count(*)::bigint AS actual_count FROM {mem_rel} GROUP BY alias_version_id) c "
            "ON c.alias_version_id = a.alias_version_id "
            "WHERE coalesce(c.actual_count, 0) <> a.expected_count OR coalesce(c.actual_count, 0) <> a.membership_count"
        ),
    }


def _medication_anti_join_queries(schema_name: str) -> dict[str, str]:
    codings_rel = storage_relation(schema_name, "medication_codings")
    metadata_rel = storage_relation(schema_name, "medication_metadata")
    med_rel = storage_relation(schema_name, "medication")
    mem_rel = storage_relation(schema_name, "alias_membership")
    alt_rel = storage_relation(schema_name, "alternative")
    return {
        "orphan_membership_medication": (
            f"SELECT count(*) FROM {mem_rel} m "
            f"WHERE NOT EXISTS ("
            f"  SELECT 1 FROM {med_rel} med "
            f"  WHERE med.upstream_medication_id = m.upstream_medication_id "
            f"    AND med.medication_version_id = m.medication_version_id"
            f")"
        ),
        "orphan_medication_codings": (
            f"SELECT count(*) FROM {med_rel} med "
            f"WHERE NOT EXISTS (SELECT 1 FROM {codings_rel} c WHERE c.codings_hash = med.codings_hash)"
        ),
        "orphan_medication_metadata": (
            f"SELECT count(*) FROM {med_rel} med "
            f"WHERE NOT EXISTS (SELECT 1 FROM {metadata_rel} md WHERE md.metadata_hash = med.metadata_hash)"
        ),
        "orphan_alternative_owner": (
            f"SELECT count(*) FROM {alt_rel} alt "
            f"WHERE NOT EXISTS ("
            f"  SELECT 1 FROM {mem_rel} m "
            f"  WHERE m.alias_version_id = alt.alias_version_id "
            f"    AND m.upstream_medication_id = alt.upstream_medication_id"
            f")"
        ),
        "orphan_alternative_target": (
            f"SELECT count(*) FROM {alt_rel} alt "
            f"WHERE alt.resolved AND NOT EXISTS ("
            f"  SELECT 1 FROM {mem_rel} m "
            f"  WHERE m.alias_version_id = alt.alias_version_id "
            f"    AND m.upstream_medication_id = alt.resolved_medication_id"
            f")"
        ),
    }


async def _check_anti_joins(connection: Any, schema_name: str) -> None:
    checks_by_code = {
        **_plan_and_alias_anti_join_queries(schema_name),
        **_medication_anti_join_queries(schema_name),
    }
    for error_code, sql_text in checks_by_code.items():
        violation_count = int(await connection.fetchval(sql_text) or 0)
        if violation_count != 0:
            raise NamedEditionVerificationError(error_code, f"{violation_count} invalid rows")


def _header_alternative_correction(header_by_field: Mapping[str, Any]) -> dict[str, str] | None:
    summary_by_field = json_object(header_by_field.get("summary_json") or "{}")
    raw_correction = summary_by_field.get("alternative_correction")
    if raw_correction is None:
        return None
    if not isinstance(raw_correction, Mapping):
        raise NamedEditionVerificationError("invalid_alternative_correction", "summary alternative_correction invalid")
    prefix = raw_correction.get("prefix")
    rule_version = raw_correction.get("rule_version")
    if not isinstance(prefix, str) or not isinstance(rule_version, str):
        raise NamedEditionVerificationError("invalid_alternative_correction", "summary alternative_correction invalid")
    return {"prefix": prefix, "rule_version": rule_version}


def _recomputed_variant_hash(
    membership_entry: Mapping[str, Any],
    correction_by_field: Mapping[str, str] | None,
) -> str:
    variant_by_field = {
        "medication_content_hash": membership_entry["medication_content_hash"],
        "rxnorm_id": membership_entry["rxnorm_id"],
        "drug_tier": membership_entry["drug_tier"],
        "prior_authorization": membership_entry["prior_authorization"],
        "step_therapy": membership_entry["step_therapy"],
        "quantity_limit": membership_entry["quantity_limit"],
    }
    base_hash = hashlib.sha256(json_text(variant_by_field).encode("utf-8")).hexdigest()
    if correction_by_field is None:
        return base_hash
    proof_by_field = {
        "alternative_correction": dict(correction_by_field),
        "medication_variant_hash": base_hash,
    }
    digest = hashlib.sha256()
    digest.update(CORRECTED_VARIANT_DOMAIN.encode("ascii"))
    digest.update(b"\n")
    digest.update(json_text(proof_by_field).encode("utf-8"))
    return digest.hexdigest()


async def _verify_alias_membership_hashes(
    connection: Any,
    schema_name: str,
    header_by_field: Mapping[str, Any],
) -> None:
    alias_rel = storage_relation(schema_name, "drug_plan_alias")
    mem_rel = storage_relation(schema_name, "alias_membership")
    med_rel = storage_relation(schema_name, "medication")
    correction_by_field = _header_alternative_correction(header_by_field)
    async for mem_entry in connection.cursor(
        f"SELECT m.variant_hash, med.content_hash AS medication_content_hash, m.rxnorm_id, "
        "m.drug_tier, m.prior_authorization, m.step_therapy, m.quantity_limit "
        f"FROM {mem_rel} m JOIN {med_rel} med ON med.medication_version_id = m.medication_version_id"
    ):
        expected_hash = _recomputed_variant_hash(mem_entry, correction_by_field)
        if str(mem_entry["variant_hash"]) != expected_hash:
            raise NamedEditionVerificationError(
                "alias_membership_variant_hash_mismatch",
                "stored alias_membership coverage fields do not match variant_hash",
            )
    alias_hash_mismatches = int(
        await connection.fetchval(
            f"SELECT count(*) FROM {alias_rel} a "
            "LEFT JOIN ("
            "  SELECT m.alias_version_id, encode(sha256("
            "    string_agg("
            "      convert_to(m.upstream_medication_id, 'UTF8') || decode('00', 'hex') "
            "      || convert_to(m.variant_hash, 'UTF8') || decode('0a', 'hex'), "
            "      ''::bytea ORDER BY m.upstream_medication_id COLLATE \"C\""
            "    )"
            "  ), 'hex') AS computed_hash "
            f"  FROM {mem_rel} m GROUP BY m.alias_version_id"
            ") calc ON calc.alias_version_id = a.alias_version_id "
            "WHERE coalesce(calc.computed_hash, $1) IS DISTINCT FROM a.membership_hash",
            _EMPTY_MEMBERSHIP_HASH,
        )
        or 0
    )
    if alias_hash_mismatches != 0:
        raise NamedEditionVerificationError("alias_membership_hash_mismatch", f"{alias_hash_mismatches} aliases")


async def _verify_header_aggregate_hashes(
    connection: Any,
    schema_name: str,
    header_by_field: Mapping[str, Any],
) -> None:
    plan_rel = storage_relation(schema_name, "coverage_plan")
    alias_rel = storage_relation(schema_name, "drug_plan_alias")
    source_id = str(header_by_field["source_id"])
    computed_coverage_hash = await connection.fetchval(
        "SELECT encode(sha256("
        "  convert_to('fhir-formulary-coverage-v1', 'UTF8') || decode('0a', 'hex') || coalesce("
        "    string_agg("
        "      convert_to(proof_line, 'UTF8') || decode('0a', 'hex'), ''::bytea ORDER BY proof_line COLLATE \"C\""
        "    ), ''::bytea"
        "  )"
        "), 'hex') FROM ("
        "  SELECT $1 || chr(31) || public_id || chr(31) || canonical_identity "
        "    || chr(31) || coverage_version_id || chr(31) || content_hash AS proof_line "
        f"  FROM {plan_rel}"
        ") AS coverage_proof",
        source_id,
    )
    if computed_coverage_hash != header_by_field["coverage_hash"]:
        raise NamedEditionVerificationError("coverage_hash_mismatch", "edition_header coverage_hash mismatch")

    computed_membership_hash = await connection.fetchval(
        "SELECT encode(sha256("
        "  convert_to('fhir-formulary-membership-v1', 'UTF8') || decode('0a', 'hex') || coalesce("
        "    string_agg("
        "      convert_to(proof_line, 'UTF8') || decode('0a', 'hex'), ''::bytea ORDER BY proof_line COLLATE \"C\""
        "    ), ''::bytea"
        "  )"
        "), 'hex') FROM ("
        "  SELECT $1 || chr(31) || public_id || chr(31) || source_plan_identifier "
        "    || chr(31) || alias_id || chr(31) || alias_version_id "
        "    || chr(31) || expected_count::text || chr(31) || membership_hash AS proof_line "
        f"  FROM {alias_rel}"
        ") AS membership_proof",
        source_id,
    )
    if computed_membership_hash != header_by_field["membership_hash"]:
        raise NamedEditionVerificationError("membership_hash_mismatch", "edition_header membership_hash mismatch")


async def _stream_alternative_hash(connection: Any, schema_name: str) -> tuple[int, str]:
    alias_rel = storage_relation(schema_name, "drug_plan_alias")
    alt_rel = storage_relation(schema_name, "alternative")
    digest = hashlib.sha256()
    digest.update(f"{ALTERNATIVE_EVIDENCE_DOMAIN}\n".encode("ascii"))
    observed_count = 0
    async for alt_entry in connection.cursor(
        f"SELECT a.alias_id, alt.alias_version_id, alt.upstream_medication_id, alt.raw_reference, "
        "alt.corrected_reference, alt.resolved_medication_id, alt.resolved, alt.rule_version, alt.evidence_json "
        f"FROM {alt_rel} alt JOIN {alias_rel} a ON a.alias_version_id = alt.alias_version_id "
        'ORDER BY a.alias_id COLLATE "C", alt.alias_version_id COLLATE "C", '
        'alt.upstream_medication_id COLLATE "C", alt.raw_reference COLLATE "C"'
    ):
        proof_by_field = {
            "alias_id": alt_entry["alias_id"],
            "alias_version_id": alt_entry["alias_version_id"],
            "corrected_reference": alt_entry["corrected_reference"],
            "evidence": json_object(alt_entry["evidence_json"]),
            "raw_reference": alt_entry["raw_reference"],
            "resolved": alt_entry["resolved"],
            "resolved_medication_id": alt_entry["resolved_medication_id"],
            "rule_version": alt_entry["rule_version"],
            "upstream_medication_id": alt_entry["upstream_medication_id"],
        }
        digest.update(json_text(proof_by_field).encode("utf-8"))
        digest.update(b"\n")
        observed_count += 1
    return observed_count, digest.hexdigest()


async def _verify_alternative_hash(connection: Any, schema_name: str, header_by_field: Mapping[str, Any]) -> None:
    expected_count = int(header_by_field["alternative_count"])
    expected_hash = str(header_by_field["alternative_hash"])
    if expected_count == 0:
        if expected_hash != _EMPTY_ALTERNATIVE_HASH:
            raise NamedEditionVerificationError("alternative_hash_mismatch", "empty alternative hash mismatch")
        return
    observed_count, computed_hash = await _stream_alternative_hash(connection, schema_name)
    if observed_count != expected_count or computed_hash != expected_hash:
        raise NamedEditionVerificationError("alternative_hash_mismatch", "edition_header alternative_hash mismatch")


async def _verify_aggregate_counts(connection: Any, schema_name: str, header_by_field: Mapping[str, Any]) -> None:
    plan_rel = storage_relation(schema_name, "coverage_plan")
    alias_rel = storage_relation(schema_name, "drug_plan_alias")
    mem_rel = storage_relation(schema_name, "alias_membership")
    alt_rel = storage_relation(schema_name, "alternative")
    count_entry = await connection.fetchrow(
        f"SELECT (SELECT count(*)::bigint FROM {plan_rel}) AS list_count, "
        f"(SELECT count(*)::bigint FROM {alias_rel}) AS alias_count, "
        f"(SELECT count(*)::bigint FROM {mem_rel}) AS medication_count, "
        f"(SELECT count(*)::bigint FROM {alt_rel}) AS alternative_count"
    )
    expected_counts = (
        int(header_by_field["list_count"]),
        int(header_by_field["alias_count"]),
        int(header_by_field["medication_count"]),
        int(header_by_field["alternative_count"]),
    )
    observed_counts = (
        int(count_entry["list_count"]),
        int(count_entry["alias_count"]),
        int(count_entry["medication_count"]),
        int(count_entry["alternative_count"]),
    )
    if observed_counts != expected_counts:
        raise NamedEditionVerificationError("aggregate_count_mismatch", f"{observed_counts} != {expected_counts}")


async def verify_named_edition(
    connection: Any,
    schema_name: str,
    *,
    catalog_schema: str = "mrf",
) -> NamedEditionBuildResult:
    """Run indexed set-based anti-join, count, and cryptographic hash checks on an edition."""
    valid_schema = validate_edition_schema_name(schema_name)
    valid_catalog = validate_catalog_schema(catalog_schema)
    header_rel = storage_relation(valid_schema, "edition_header")

    async with connection.transaction(readonly=True):
        headers = await connection.fetch(f"SELECT * FROM {header_rel} LIMIT 2")
        if len(headers) != 1:
            raise NamedEditionVerificationError("invalid_header_cardinality", f"expected 1 header, got {len(headers)}")
        header_by_field = dict(headers[0])
        await _check_anti_joins(connection, valid_schema)
        await _verify_aggregate_counts(connection, valid_schema, header_by_field)
        await _verify_alias_membership_hashes(connection, valid_schema, header_by_field)
        await _verify_header_aggregate_hashes(connection, valid_schema, header_by_field)
        await _verify_alternative_hash(connection, valid_schema, header_by_field)

    return NamedEditionBuildResult(
        catalog_schema=valid_catalog,
        source_id=str(header_by_field["source_id"]),
        dataset_id=str(header_by_field["dataset_id"]),
        run_id=str(header_by_field["run_id"]),
        schema_name=valid_schema,
        list_count=int(header_by_field["list_count"]),
        alias_count=int(header_by_field["alias_count"]),
        medication_count=int(header_by_field["medication_count"]),
        alternative_count=int(header_by_field["alternative_count"]),
        coverage_hash=str(header_by_field["coverage_hash"]),
        membership_hash=str(header_by_field["membership_hash"]),
        alternative_hash=str(header_by_field["alternative_hash"]),
        coverage_required=bool(header_by_field["coverage_required"]),
        coverage_expected_artifact_count=header_by_field["coverage_expected_artifact_count"],
        coverage_included_artifact_count=header_by_field["coverage_included_artifact_count"],
        coverage_missing_artifact_count=header_by_field["coverage_missing_artifact_count"],
    )


async def vacuum_freeze_edition(connection: Any, schema_name: str) -> None:
    """Run VACUUM (FREEZE, ANALYZE) across every isolated table inside a candidate edition."""
    valid_schema = validate_edition_schema_name(schema_name)
    for table_name in EDITION_TABLES:
        relation = storage_relation(valid_schema, table_name)
        await connection.execute(f"VACUUM (FREEZE, ANALYZE) {relation}")


async def build_named_edition(
    connection: Any,
    spec: NamedEditionSpec,
    plan_bundles: Iterable[EditionPlanBundle],
    *,
    options: EditionBuildOptions | None = None,
) -> NamedEditionBuildResult:
    """Load, index, verify, and freeze one complete named formulary edition."""
    resolved = options if options is not None else EditionBuildOptions()
    builder = NamedEditionBuilder(
        connection,
        spec,
        copy_batch_rows=resolved.copy_batch_rows,
        copy_batch_bytes=resolved.copy_batch_bytes,
        max_dedup_cache_entries=resolved.max_dedup_cache_entries,
    )
    await builder.begin()
    try:
        for bundle in plan_bundles:
            await builder.add_coverage_plan(bundle.plan)
            for source_plan_identifier in sorted(bundle.plan.source_plan_identifiers):
                medications = bundle.medications_by_alias.get(source_plan_identifier)
                if medications is None:
                    raise NamedEditionVerificationError("missing_alias_medications", source_plan_identifier)
                await builder.add_alias_medications(
                    bundle.plan.public_id,
                    source_plan_identifier,
                    medications,
                    acquisition_mode=bundle.acquisition_mode,
                )
        return await builder.finalize(
            should_vacuum=resolved.should_vacuum,
            should_lockdown=resolved.should_lockdown,
            reader_roles=resolved.reader_roles,
            writer_roles=resolved.writer_roles,
        )
    except BaseException:
        await _upsert_build_status(connection, spec, builder.schema_name, "failed")
        raise
    finally:
        await builder.close()


__all__ = (
    "DEFAULT_COPY_BATCH_BYTES",
    "DEFAULT_COPY_BATCH_ROWS",
    "DEFAULT_MAX_DEDUP_CACHE_ENTRIES",
    "EditionBuildOptions",
    "EditionPlanBundle",
    "NamedEditionBuildResult",
    "NamedEditionBuilder",
    "NamedEditionCoverage",
    "NamedEditionSpec",
    "NamedEditionVerificationError",
    "build_named_edition",
    "vacuum_freeze_edition",
    "verify_named_edition",
)
