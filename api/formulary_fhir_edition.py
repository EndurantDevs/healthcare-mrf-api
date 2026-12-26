# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named-edition discovery, validation, and single-edition SQL readers for API serving."""

from __future__ import annotations

import contextlib
import datetime as dt
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import String, bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.exc import SQLAlchemyError

from api.formulary_fhir_catalog_sql import current as legacy_current_table
from api.formulary_fhir_serving import (
    FHIRFormularyServingUnavailableError,
    PublicFHIRFormularyCoverage,
    _required_timestamp,
    validate_public_fhir_formulary_coverage,
)
from db.plan_release_storage import storage_relation
from process.formulary_fhir.edition_schema import (
    CURRENT_EDITION_TABLE,
    POINTER_SCHEMA,
    validate_catalog_schema,
    validate_edition_schema_name,
)
from process.formulary_fhir.repository_shared import configured_schema, strict_hash, strict_text
from process.formulary_fhir.uhc_source import UHC_FORMULARY_SOURCE_ID

_DATASET_ID_PATTERN = re.compile(r"^ffd_[0-9a-f]{48}$")


@dataclass(frozen=True, slots=True)
class NamedFormularyEdition:
    """Validated pointer and self-contained header for one active named formulary edition."""

    catalog_schema: str
    source_id: str
    dataset_id: str
    schema_name: str
    generation: int
    published_at: dt.datetime
    cutoff_at: dt.datetime
    list_count: int
    alias_count: int
    medication_count: int
    coverage_required: bool
    coverage_expected_artifact_count: int | None
    coverage_included_artifact_count: int | None
    coverage_missing_artifact_count: int | None

    def coverage_fields(self) -> dict[str, object]:
        """Project coverage columns matching the legacy serving SQL mapping shape."""
        return {
            "coverage_required": self.coverage_required,
            "coverage_expected_artifact_count": self.coverage_expected_artifact_count,
            "coverage_receipt_expected_artifact_count": self.coverage_expected_artifact_count,
            "coverage_included_artifact_count": self.coverage_included_artifact_count,
            "coverage_missing_artifact_count": self.coverage_missing_artifact_count,
        }

    def coverage(self) -> PublicFHIRFormularyCoverage | None:
        """Return validated public coverage aggregate or None when not applicable."""
        if not self.coverage_required:
            return None
        expected = self.coverage_expected_artifact_count
        included = self.coverage_included_artifact_count
        missing = self.coverage_missing_artifact_count
        if type(expected) is not int or type(included) is not int or type(missing) is not int:
            raise FHIRFormularyServingUnavailableError("FHIR formulary coverage evidence is invalid")
        return validate_public_fhir_formulary_coverage(
            PublicFHIRFormularyCoverage(
                status="complete" if missing == 0 else "partial",
                expected_artifact_count=expected,
                included_artifact_count=included,
                missing_artifact_count=missing,
            )
        )


def _sqlstate(exc: BaseException) -> str | None:
    orig = getattr(exc, "orig", exc)
    code = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    return str(code) if code is not None else None


def _translated_catalog_schema(bind: Any, model_schema: str) -> str | None:
    for candidate in (bind, getattr(bind, "sync_engine", None), getattr(bind, "engine", None)):
        if candidate is None:
            continue
        get_opts = getattr(candidate, "get_execution_options", None)
        options_by_name = get_opts() if callable(get_opts) else getattr(candidate, "_execution_options", None)
        if not isinstance(options_by_name, Mapping):
            continue
        translate_by_schema = options_by_name.get("schema_translate_map")
        if isinstance(translate_by_schema, Mapping):
            mapped_schema = translate_by_schema.get(model_schema)
            if isinstance(mapped_schema, str) and mapped_schema:
                return validate_catalog_schema(mapped_schema)
    return None


def resolve_session_catalog_schema(session: Any) -> str:
    """Resolve the active catalog schema from session schema_translate_map or runtime env."""
    model_schema = legacy_current_table.schema or configured_schema()
    get_bind = getattr(session, "get_bind", None)
    if callable(get_bind):
        try:
            bind = get_bind()
        except Exception:
            bind = None
        if bind is not None:
            translated = _translated_catalog_schema(bind, model_schema)
            if translated is not None:
                return translated
    return validate_catalog_schema(configured_schema())


async def _has_accessible_relation(session: Any, qualified_name: str) -> bool:
    has_savepoint = hasattr(session, "begin_nested")
    try:
        async with session.begin_nested() if has_savepoint else contextlib.nullcontext():
            exists_flag = (
                await session.execute(
                    text("SELECT to_regclass(:relation) IS NOT NULL"),
                    {"relation": qualified_name},
                )
            ).scalar()
        return exists_flag is True
    except SQLAlchemyError as exc:
        if _sqlstate(exc) in {"42501", "42P01"} and has_savepoint:
            return False
        raise


async def has_legacy_formulary_tables(session: Any) -> bool:
    """Return True when the legacy fhir_formulary_current table exists and is readable."""
    if not callable(getattr(session, "get_bind", None)):
        return True
    catalog_schema = resolve_session_catalog_schema(session)
    legacy_ref = storage_relation(catalog_schema, "fhir_formulary_current")
    return await _has_accessible_relation(session, legacy_ref)


def _validate_header_evidence(
    source_id: str,
    dataset_id: str,
    header_by_field: Mapping[str, Any],
) -> tuple[dt.datetime, int, int, int, bool]:
    cutoff_at = _required_timestamp(header_by_field.get("cutoff_at"))
    strict_hash(header_by_field.get("coverage_hash"), "coverage hash")
    strict_hash(header_by_field.get("membership_hash"), "membership hash")
    strict_hash(header_by_field.get("alternative_hash"), "alternative hash")
    list_count = header_by_field.get("list_count")
    alias_count = header_by_field.get("alias_count")
    medication_count = header_by_field.get("medication_count")
    alternative_count = header_by_field.get("alternative_count")
    is_publishable = bool(header_by_field.get("publish_requested")) != bool(header_by_field.get("seed_eligible"))
    coverage_required = header_by_field.get("coverage_required")
    is_valid = (
        header_by_field.get("source_id") == source_id
        and header_by_field.get("dataset_id") == dataset_id
        and is_publishable
        and type(list_count) is int
        and list_count > 0
        and type(alias_count) is int
        and alias_count > 0
        and type(medication_count) is int
        and medication_count >= 0
        and type(alternative_count) is int
        and alternative_count >= 0
        and type(coverage_required) is bool
        and coverage_required == (source_id == UHC_FORMULARY_SOURCE_ID)
    )
    if not is_valid:
        raise ValueError("edition header invalid")
    return cutoff_at, list_count, alias_count, medication_count, coverage_required


def _validated_edition(
    catalog_schema: str,
    pointer_by_field: Mapping[str, Any],
    header_by_field: Mapping[str, Any],
) -> NamedFormularyEdition:
    try:
        source_id = strict_text(pointer_by_field.get("source_id"), "source id", 64)
        dataset_id = strict_text(pointer_by_field.get("dataset_id"), "dataset id", 64)
        if _DATASET_ID_PATTERN.fullmatch(dataset_id) is None:
            raise ValueError("dataset id pattern invalid")
        schema_name = validate_edition_schema_name(pointer_by_field.get("schema_name"))
        generation = pointer_by_field.get("generation")
        if type(generation) is not int or generation <= 0:
            raise ValueError("generation invalid")
        published_at = _required_timestamp(pointer_by_field.get("published_at"))
        cutoff_at, list_count, alias_count, medication_count, coverage_required = _validate_header_evidence(
            source_id, dataset_id, header_by_field
        )
        edition = NamedFormularyEdition(
            catalog_schema=catalog_schema,
            source_id=source_id,
            dataset_id=dataset_id,
            schema_name=schema_name,
            generation=generation,
            published_at=published_at,
            cutoff_at=cutoff_at,
            list_count=list_count,
            alias_count=alias_count,
            medication_count=medication_count,
            coverage_required=coverage_required,
            coverage_expected_artifact_count=header_by_field.get("coverage_expected_artifact_count"),
            coverage_included_artifact_count=header_by_field.get("coverage_included_artifact_count"),
            coverage_missing_artifact_count=header_by_field.get("coverage_missing_artifact_count"),
        )
        edition.coverage()
        return edition
    except FHIRFormularyServingUnavailableError:
        raise
    except Exception:
        raise FHIRFormularyServingUnavailableError("FHIR formulary named edition evidence is invalid") from None


async def load_named_formulary_editions(session: Any) -> tuple[NamedFormularyEdition, ...]:
    """Load and validate all current named editions for the session's catalog schema."""
    if not callable(getattr(session, "get_bind", None)):
        return ()
    pointer_ref = storage_relation(POINTER_SCHEMA, CURRENT_EDITION_TABLE)
    if not await _has_accessible_relation(session, pointer_ref):
        return ()
    catalog_schema = resolve_session_catalog_schema(session)
    has_savepoint = hasattr(session, "begin_nested")
    try:
        async with session.begin_nested() if has_savepoint else contextlib.nullcontext():
            pointer_entries = tuple(
                (
                    await session.execute(
                        text(
                            f"SELECT source_id, dataset_id, schema_name, generation, published_at "
                            f"FROM {pointer_ref} WHERE catalog_schema = :catalog_schema ORDER BY source_id"
                        ),
                        {"catalog_schema": catalog_schema},
                    )
                )
                .mappings()
                .all()
            )
    except SQLAlchemyError as exc:
        if _sqlstate(exc) in {"42501", "42P01"} and has_savepoint:
            return ()
        raise
    if not pointer_entries:
        return ()
    editions: list[NamedFormularyEdition] = []
    for pointer_by_field in pointer_entries:
        try:
            schema_name = validate_edition_schema_name(pointer_by_field.get("schema_name"))
            header_rel = storage_relation(schema_name, "edition_header")
            headers = tuple((await session.execute(text(f"SELECT * FROM {header_rel} LIMIT 2"))).mappings().all())
        except ValueError, SQLAlchemyError:
            raise FHIRFormularyServingUnavailableError("FHIR formulary named edition is unavailable") from None
        if len(headers) != 1:
            raise FHIRFormularyServingUnavailableError("FHIR formulary named edition header is invalid")
        editions.append(_validated_edition(catalog_schema, pointer_by_field, headers[0]))
    return tuple(editions)


def _detail_projection_entry(edition: NamedFormularyEdition, plan_by_field: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "formulary_id": plan_by_field["formulary_id"],
        "status": plan_by_field["status"],
        "title": plan_by_field["title"],
        "name": plan_by_field["name"],
        "period_start": plan_by_field["period_start"],
        "period_end": plan_by_field["period_end"],
        "last_updated": plan_by_field["last_updated"],
        "as_of": edition.cutoff_at,
        "published_at": edition.published_at,
        **edition.coverage_fields(),
    }


async def read_edition_detail(
    session: Any,
    edition: NamedFormularyEdition,
    formulary_id: str,
) -> tuple[dict[str, Any], ...]:
    """Read one exact coverage plan detail from a single validated named edition."""
    plan_rel = storage_relation(edition.schema_name, "coverage_plan")
    plan_entries = (
        (
            await session.execute(
                text(
                    "SELECT public_id AS formulary_id, status, title, name, period_start, period_end, "
                    f"upstream_last_updated AS last_updated FROM {plan_rel} "
                    "WHERE public_id = :public_id AND upstream_last_updated IS NOT NULL LIMIT 2"
                ),
                {"public_id": formulary_id},
            )
        )
        .mappings()
        .all()
    )
    return tuple(_detail_projection_entry(edition, entry) for entry in plan_entries)


async def read_edition_catalog_markers(
    session: Any,
    edition: NamedFormularyEdition,
) -> tuple[dict[str, Any], ...]:
    """Read sorted catalog marker rows from a single validated named edition."""
    plan_rel = storage_relation(edition.schema_name, "coverage_plan")
    plan_entries = (
        (
            await session.execute(
                text(
                    f"SELECT public_id AS formulary_id FROM {plan_rel} "
                    "WHERE upstream_last_updated IS NOT NULL ORDER BY public_id"
                )
            )
        )
        .mappings()
        .all()
    )
    return tuple(
        {
            "dataset_id": edition.dataset_id,
            "formulary_id": entry["formulary_id"],
            "published_at": edition.published_at,
        }
        for entry in plan_entries
    )


def edition_dataset_count_entry(edition: NamedFormularyEdition) -> dict[str, Any]:
    """Build the dataset-count mapping expected by _catalog_marker."""
    return {
        "dataset_id": edition.dataset_id,
        "list_count": edition.list_count,
        **edition.coverage_fields(),
    }


async def read_edition_formulary_page(
    session: Any,
    edition: NamedFormularyEdition,
    *,
    last_id: str,
    page_limit: int,
) -> tuple[dict[str, Any], ...]:
    """Read one keyset page of coverage plans from a single named edition."""
    plan_rel = storage_relation(edition.schema_name, "coverage_plan")
    plan_entries = (
        (
            await session.execute(
                text(
                    "SELECT public_id AS formulary_id, status, title, name, period_start, period_end, "
                    f"upstream_last_updated AS last_updated FROM {plan_rel} "
                    "WHERE upstream_last_updated IS NOT NULL AND public_id > :last_id "
                    "ORDER BY public_id LIMIT :page_limit"
                ),
                {"last_id": last_id, "page_limit": page_limit},
            )
        )
        .mappings()
        .all()
    )
    return tuple(_detail_projection_entry(edition, entry) for entry in plan_entries)


async def read_edition_formulary_context(
    session: Any,
    edition: NamedFormularyEdition,
    formulary_id: str,
) -> tuple[dict[str, Any], ...]:
    """Read formulary context for alias listing from one named edition."""
    plan_rel = storage_relation(edition.schema_name, "coverage_plan")
    plan_entries = (
        (
            await session.execute(
                text(
                    f"SELECT public_id AS formulary_id FROM {plan_rel} "
                    "WHERE public_id = :public_id AND upstream_last_updated IS NOT NULL LIMIT 2"
                ),
                {"public_id": formulary_id},
            )
        )
        .mappings()
        .all()
    )
    return tuple(
        {
            "source_id": edition.source_id,
            "dataset_id": edition.dataset_id,
            "formulary_id": entry["formulary_id"],
            "generation": edition.generation,
            "published_at": edition.published_at,
            "schema_name": edition.schema_name,
            **edition.coverage_fields(),
        }
        for entry in plan_entries
    )


async def read_edition_alias_page(
    session: Any,
    schema_name: str,
    *,
    formulary_id: str,
    last_id: str,
    page_limit: int,
) -> tuple[Mapping[str, Any], ...]:
    """Read one keyset page of opaque aliases from a single named edition."""
    alias_rel = storage_relation(validate_edition_schema_name(schema_name), "drug_plan_alias")
    return tuple(
        (
            await session.execute(
                text(
                    f"SELECT public_id AS formulary_id, alias_id, membership_count AS drug_count "
                    f"FROM {alias_rel} "
                    "WHERE public_id = :public_id AND alias_id > :last_id "
                    "ORDER BY alias_id LIMIT :page_limit"
                ),
                {"public_id": formulary_id, "last_id": last_id, "page_limit": page_limit},
            )
        )
        .mappings()
        .all()
    )


async def read_edition_alias_context(
    session: Any,
    edition: NamedFormularyEdition,
    formulary_id: str,
    alias_id: str,
) -> tuple[dict[str, Any], ...]:
    """Resolve one alias context inside a single named edition."""
    plan_rel = storage_relation(edition.schema_name, "coverage_plan")
    alias_rel = storage_relation(edition.schema_name, "drug_plan_alias")
    alias_entries = (
        (
            await session.execute(
                text(
                    f"SELECT p.public_id AS formulary_id, a.alias_id, a.alias_version_id "
                    f"FROM {plan_rel} p JOIN {alias_rel} a ON a.public_id = p.public_id "
                    "WHERE p.public_id = :public_id AND a.alias_id = :alias_id "
                    "AND p.upstream_last_updated IS NOT NULL LIMIT 2"
                ),
                {"public_id": formulary_id, "alias_id": alias_id},
            )
        )
        .mappings()
        .all()
    )
    return tuple(
        {
            "source_id": edition.source_id,
            "dataset_id": edition.dataset_id,
            "formulary_id": entry["formulary_id"],
            "alias_id": entry["alias_id"],
            "alias_version_id": entry["alias_version_id"],
            "generation": edition.generation,
            "published_at": edition.published_at,
            "schema_name": edition.schema_name,
            **edition.coverage_fields(),
        }
        for entry in alias_entries
    )


async def read_edition_drugs(
    session: Any,
    schema_name: str,
    *,
    alias_version_id: str,
    filters: Any,
    parameters_by_name: Mapping[str, Any],
    exact_drug_id: str | None = None,
) -> tuple[Mapping[str, Any], ...]:
    """Query narrow medication + membership tables in one named edition without TOAST reads."""
    valid_schema = validate_edition_schema_name(schema_name)
    mem_rel = storage_relation(valid_schema, "alias_membership")
    med_rel = storage_relation(valid_schema, "medication")
    predicates = [
        "m.alias_version_id = :alias_version_id",
        "m.medication_version_id > :last_id" if exact_drug_id is None else "m.medication_version_id = :drug_id",
    ]
    columns_by_filter = {
        "rxnorm_id": "m.rxnorm_id",
        "ndc11": "med.ndc11",
        "tier": "m.drug_tier",
        "prior_authorization": "m.prior_authorization",
        "step_therapy": "m.step_therapy",
        "quantity_limit": "m.quantity_limit",
    }
    for filter_name, column_expr in columns_by_filter.items():
        if getattr(filters, filter_name) is not None:
            predicates.append(f"{column_expr} = :{filter_name}")
    where_clause = " AND ".join(predicates)
    limit_clause = "2" if exact_drug_id is not None else ":page_size"
    sql_text = (
        "SELECT CAST(:public_id AS varchar) AS formulary_id, "
        "CAST(:alias_id AS varchar) AS alias_id, "
        "m.upstream_medication_id, "
        "med.medication_version_id AS drug_id, "
        "med.status, "
        "med.drug_name AS name, "
        "m.rxnorm_id, "
        "med.ndc11, "
        "med.upstream_last_updated AS last_updated, "
        "m.drug_tier AS tier, "
        "m.prior_authorization, "
        "m.step_therapy, "
        "m.quantity_limit "
        f"FROM {mem_rel} m "
        f"JOIN {med_rel} med "
        "  ON med.upstream_medication_id = m.upstream_medication_id "
        " AND med.medication_version_id = m.medication_version_id "
        f"WHERE {where_clause} "
        "ORDER BY m.medication_version_id "
        f"LIMIT {limit_clause}"
    )
    query_params_by_name = {**parameters_by_name, "alias_version_id": alias_version_id}
    if exact_drug_id is not None:
        query_params_by_name["drug_id"] = exact_drug_id
    return tuple((await session.execute(text(sql_text), query_params_by_name)).mappings().all())


async def read_edition_alternatives(
    session: Any,
    schema_name: str,
    *,
    alias_version_id: str,
    owner_drug_ids: Sequence[str],
    alternative_limit: int,
) -> tuple[Mapping[str, Any], ...]:
    """Hydrate resolved and unresolved alternatives for visible drugs in one named edition."""
    valid_schema = validate_edition_schema_name(schema_name)
    mem_rel = storage_relation(valid_schema, "alias_membership")
    alt_rel = storage_relation(valid_schema, "alternative")
    statement = text(
        "SELECT m.medication_version_id AS owner_drug_id, "
        "alt.resolved, "
        "target_mem.medication_version_id AS target_drug_id "
        f"FROM {mem_rel} m "
        f"JOIN {alt_rel} alt "
        "  ON alt.alias_version_id = m.alias_version_id "
        " AND alt.upstream_medication_id = m.upstream_medication_id "
        f"LEFT JOIN {mem_rel} target_mem "
        "  ON target_mem.alias_version_id = alt.alias_version_id "
        " AND target_mem.upstream_medication_id = alt.resolved_medication_id "
        "WHERE m.alias_version_id = :alias_version_id "
        "  AND m.medication_version_id = ANY(:owner_drug_ids) "
        "ORDER BY m.medication_version_id, alt.raw_reference "
        "LIMIT :alternative_limit"
    ).bindparams(bindparam("owner_drug_ids", type_=ARRAY(String)))
    return tuple(
        (
            await session.execute(
                statement,
                {
                    "alias_version_id": alias_version_id,
                    "owner_drug_ids": list(owner_drug_ids),
                    "alternative_limit": alternative_limit,
                },
            )
        )
        .mappings()
        .all()
    )


__all__ = (
    "NamedFormularyEdition",
    "edition_dataset_count_entry",
    "has_legacy_formulary_tables",
    "load_named_formulary_editions",
    "read_edition_alias_context",
    "read_edition_alias_page",
    "read_edition_alternatives",
    "read_edition_catalog_markers",
    "read_edition_detail",
    "read_edition_drugs",
    "read_edition_formulary_context",
    "read_edition_formulary_page",
    "resolve_session_catalog_schema",
)
